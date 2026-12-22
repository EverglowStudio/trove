//! A single authorization survives process death, owner handoff and cancellation.
//! Reservation is deliberately irreversible even if the RPC is never sent.
use super::*;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Used {
    task: String,
    started_at_ms: i64,
}

impl Config {
    pub(super) fn validate_single(&self) -> Result<()> {
        if let Some(task) = &self.single_task_id
            && (self.mode != Mode::Single
                || !task.strip_prefix("ext:quality-task:").is_some_and(|hex| {
                    hex.len() == 64
                        && hex
                            .bytes()
                            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
                }))
        {
            return Err(Error::Invalid("invalid single quality task"));
        }
        match (&self.mode, &self.single_request) {
            (Mode::Single, Some(check))
                if check.expires_at_ms > 0 && self.allowance_check.is_none() =>
            {
                store::uuid(&check.request_id)
            }
            (Mode::Preview | Mode::Continuous, None) => Ok(()),
            _ => Err(Error::Invalid("invalid single quality request")),
        }
    }
}

impl Plan {
    pub(super) fn may_send(&self, now: i64) -> bool {
        match self.config.mode {
            Mode::Preview => false,
            Mode::Continuous => true,
            Mode::Single => self
                .config
                .single_request
                .as_ref()
                .is_some_and(|c| now < c.expires_at_ms),
        }
    }

    // Only the operator can issue a new, explicitly pinned request. A consumed
    // permit never selects another task. Success, pending data and uncertain
    // outcomes keep this pass closed, even if the policy file has been edited.
    pub(super) async fn refresh_spent(
        &mut self,
        store: &ManagementStore,
        spent: &str,
    ) -> Result<bool> {
        if self.config.single_task_id.is_none() {
            return Ok(false);
        }
        let root = self.root.clone();
        let Some(mut next) = tokio::task::spawn_blocking(move || Config::load(&root)).await??
        else {
            return Ok(false);
        };
        if next == self.config || next.mode != Mode::Single {
            return Ok(false);
        }
        next.validate_single()?;
        let (Some(request), Some(task)) = (&next.single_request, &next.single_task_id) else {
            return Ok(false);
        };
        if task == spent
            || request.expires_at_ms <= store.now_ms()
            || self
                .config
                .single_request
                .as_ref()
                .is_some_and(|old| old.request_id == request.request_id)
        {
            return Ok(false);
        }
        if !store
            .quality_source_unavailable(
                &self.config.workspace,
                &self.config.provider,
                SOURCE_VARIANT,
                spent,
            )
            .await?
        {
            return Ok(false);
        }
        // Compare the entire remaining scope, including future policy fields.
        let task = next.single_task_id.clone();
        let request = next.single_request.take();
        next.single_task_id = self.config.single_task_id.clone();
        next.single_request = self.config.single_request.clone();
        if next != self.config {
            return Ok(false);
        }
        self.config.single_task_id = task;
        self.config.single_request = request;
        Ok(true)
    }

    fn single_path(&self) -> Result<PathBuf> {
        let check = self.config.single_request.as_ref().ok_or(Error::Disabled)?;
        store::uuid(&check.request_id)?;
        Ok(self
            .root
            .join(format!("quality-single-{}.json", check.request_id)))
    }

    // A spent ticket may resume publishing its own staged file only.
    pub(super) async fn single_target(&self) -> Result<Option<String>> {
        if self.config.mode != Mode::Single {
            return Ok(None);
        }
        let path = self.single_path()?;
        match tokio::fs::symlink_metadata(&path).await {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
            Ok(meta) if !meta.is_file() || meta.len() > 1024 => return Err(Error::Schema),
            Ok(_) => (),
        }
        let bytes = tokio::fs::read(path).await?;
        let used: Used = serde_json::from_slice(&bytes).map_err(|_| Error::Schema)?;
        if self
            .config
            .single_task_id
            .as_ref()
            .is_some_and(|id| id != &used.task)
        {
            return Err(Error::Schema);
        }
        Ok(Some(used.task))
    }

    pub(super) async fn consume_single(&self, manager: &Management, task: &str) -> Result<()> {
        if self.config.mode != Mode::Single {
            return Ok(());
        }
        let root = self.root.clone();
        let current = tokio::task::spawn_blocking(move || Config::load(&root)).await??;
        let now = manager.store.now_ms();
        if current.as_ref() != Some(&self.config)
            || !self.may_send(now)
            || self
                .config
                .single_task_id
                .as_deref()
                .is_some_and(|id| id != task)
        {
            return Err(Error::Disabled);
        }
        self.reserve_single(task, now).await
    }

    async fn reserve_single(&self, task: &str, now: i64) -> Result<()> {
        let path = self.single_path()?;
        let used = Used {
            task: task.to_owned(),
            started_at_ms: now,
        };
        let entry = serde_json::to_value(used).map_err(|_| Error::Schema)?;
        // The no-clobber publication and both fsyncs precede dispatch. A racing
        // runner or a lost future cannot release the ticket or issue a second RPC.
        if !tokio::task::spawn_blocking(move || allowance::persist(&path, &entry, true)).await?? {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(mode: &str) -> Config {
        serde_json::from_value(serde_json::json!({
            "mode": mode, "workspace":"work","provider":"fixture","execution_node_id":"local",
            "account_ref": ::uuid::Uuid::now_v7().to_string(), "route":"direct",
            "single_request":{"request_id": ::uuid::Uuid::now_v7().to_string(),"expires_at_ms":15}
        }))
        .unwrap()
    }

    #[test]
    fn a_single_request_is_exclusive_and_requires_a_deadline() {
        for name in ["preview", "continuous"] {
            assert!(config(name).validate_single().is_err());
        }
        let mut single = config("single");
        single.validate_single().unwrap();
        single.allowance_check = config("single").single_request;
        assert!(single.validate_single().is_err());
        single.allowance_check = None;
        single.single_request.as_mut().unwrap().expires_at_ms = 0;
        assert!(single.validate_single().is_err());
        single.single_request = None;
        assert!(single.validate_single().is_err());
    }

    #[test]
    fn targeted_permit_rejects_invalid_ids_and_mixed_modes() {
        let mut single = config("single");
        for invalid in [
            "",
            "ext:quality-task:",
            &format!("ext:quality-task:{}", "A".repeat(64)),
            &format!("ext:quality-task:{}", "0".repeat(65)),
        ] {
            single.single_task_id = Some(invalid.to_owned());
            assert!(single.validate_single().is_err());
        }
        single.single_task_id = Some(format!("ext:quality-task:{}", "b".repeat(64)));
        single.validate_single().unwrap();
        single.single_request = None;
        for mode in [Mode::Preview, Mode::Continuous] {
            single.mode = mode;
            assert!(single.validate_single().is_err());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn competing_owners_spend_only_once_and_a_damaged_receipt_stays_closed() {
        let dir = tempfile::tempdir().unwrap();
        let plan = Plan {
            config: config("single"),
            root: dir.path().to_owned(),
            evidence: Evidence::default(),
        };
        assert!(plan.may_send(14));
        assert!(!plan.may_send(15));
        assert!(plan.single_target().await.unwrap().is_none());
        let (left, right) =
            tokio::join!(plan.reserve_single("a", 12), plan.reserve_single("b", 13));
        assert_ne!(left.is_ok(), right.is_ok());
        let winner = if left.is_ok() { "a" } else { "b" };
        assert_eq!(plan.single_target().await.unwrap().as_deref(), Some(winner));
        assert!(plan.reserve_single("c", 14).await.is_err());
        let path = plan.single_path().unwrap();
        std::fs::write(&path, b"{").unwrap();
        assert!(plan.single_target().await.is_err());
        assert!(plan.reserve_single("d", 14).await.is_err());
        assert_eq!(std::fs::read(path).unwrap(), b"{");
    }
}
