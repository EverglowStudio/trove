use super::*;
use sea_orm::sea_query::Alias;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderHold {
    version: u32,
    until_ms: i64,
}

impl ProviderHold {
    fn checked_until(self) -> Result<i64> {
        if self.version != EXT_VERSION || self.until_ms <= 0 {
            return Err(Error::Schema);
        }
        Ok(self.until_ms)
    }
}

pub(crate) fn remote_key(workspace: &str, provider: &str, account: &str) -> Result<String> {
    text(workspace, 256)?;
    text(provider, 128)?;
    uuid(account)?;
    let key = serde_json::to_vec(&("provider-hold.v1", workspace, provider, account))
        .expect("provider hold remote key");
    Ok(blake3::hash(&key).to_hex().to_string())
}

pub(super) fn validate_row(row: &rows::Model) -> Result<()> {
    text(&row.workspace, 256).map_err(|_| Error::Schema)?;
    text(&row.provider, 128).map_err(|_| Error::Schema)?;
    let digest = blake3::Hash::from_hex(&row.remote_key).map_err(|_| Error::Schema)?;
    if digest.to_hex().as_str() != row.remote_key {
        return Err(Error::Schema);
    }
    match row.kind.as_str() {
        KIND_PROVIDER_HOLD => decode_ext::<ProviderHold>(&row.payload)?
            .checked_until()
            .map(|_| ()),
        KIND_PROVIDER_WINDOW => decode_ext::<ProviderWindow>(&row.payload)?.validate(),
        _ => Err(Error::Schema),
    }
}

/// A missing deadline is a write-ahead marker for an open request window.
/// This is independent of an explicit upstream wait, which applies even to
/// the original process and can outlive the process-local budget.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProviderWindow {
    version: u32,
    pub(crate) instance: String,
    pub(crate) until_ms: Option<i64>,
}

impl ProviderWindow {
    pub(crate) fn open(instance: String) -> Self {
        Self {
            version: EXT_VERSION,
            instance,
            until_ms: None,
        }
    }

    fn validate(&self) -> Result<()> {
        let digest = blake3::Hash::from_hex(&self.instance).map_err(|_| Error::Schema)?;
        if self.version != EXT_VERSION
            || self.until_ms.is_some_and(|v| v <= 0)
            || digest.to_hex().as_str() != self.instance
        {
            return Err(Error::Schema);
        }
        Ok(())
    }

    /// Resolve abandoned markers once, under the exclusive recovery fence.
    /// Explicit holds keep their own deadline and apply to every instance.
    pub(crate) async fn recover_open(
        tx: &DatabaseTransaction,
        until_ms: i64,
        active: impl Fn(&str) -> bool,
    ) -> Result<()> {
        let mut after = String::new();
        loop {
            let page = rows::Entity::find()
                .filter(rows::Column::Kind.eq(KIND_PROVIDER_WINDOW))
                .filter(rows::Column::Id.gt(&after))
                .order_by_asc(rows::Column::Id)
                .limit(u64::from(MAX_PAGE))
                .all(tx)
                .await?;
            if page.is_empty() {
                return Ok(());
            }
            for row in page {
                let mut window: Self = decode_ext(&row.payload)?;
                if window.until_ms.is_none() && !active(&row.remote_key) {
                    validate_offline_row(tx, &row).await?;
                    window.until_ms = Some(until_ms);
                    window.validate()?;
                    upsert_ext_in(
                        tx,
                        KIND_PROVIDER_WINDOW,
                        &row.workspace,
                        &row.provider,
                        &row.remote_key,
                        &window,
                    )
                    .await?;
                }
                after = row.id;
            }
        }
    }
}

pub(crate) async fn provider_window(
    db: &impl ConnectionTrait,
    workspace: &str,
    provider: &str,
    account: &str,
) -> Result<Option<ProviderWindow>> {
    let key = remote_key(workspace, provider, account)?;
    let window =
        read_ext_in::<ProviderWindow>(db, KIND_PROVIDER_WINDOW, workspace, provider, &key).await?;
    if let Some(value) = &window {
        value.validate()?;
    }
    Ok(window)
}

pub(crate) async fn save_provider_window(
    tx: &DatabaseTransaction,
    workspace: &str,
    provider: &str,
    account: &str,
    window: Option<&ProviderWindow>,
) -> Result<()> {
    let key = remote_key(workspace, provider, account)?;
    if let Some(value) = window {
        value.validate()?;
        upsert_ext_in(tx, KIND_PROVIDER_WINDOW, workspace, provider, &key, value).await
    } else {
        delete_ext_in(tx, KIND_PROVIDER_WINDOW, workspace, provider, &key).await
    }
}

pub(crate) async fn list_active_provider_holds(
    db: &impl ConnectionTrait,
    now_ms: i64,
) -> Result<Vec<(String, i64)>> {
    let mut active = Vec::new();
    let mut after = String::new();
    loop {
        let page = rows::Entity::find()
            .filter(rows::Column::Kind.eq(KIND_PROVIDER_HOLD))
            .filter(rows::Column::Id.gt(&after))
            .order_by_asc(rows::Column::Id)
            .limit(u64::from(MAX_PAGE))
            .all(db)
            .await?;
        if page.is_empty() {
            return Ok(active);
        }
        for row in page {
            after = row.id;
            let until = decode_ext::<ProviderHold>(&row.payload)?.checked_until()?;
            if until > now_ms {
                active.push((row.remote_key, until));
            }
        }
    }
}

pub(crate) async fn provider_hold_until(
    db: &impl ConnectionTrait,
    workspace: &str,
    provider: &str,
    account: &str,
) -> Result<Option<i64>> {
    let key = remote_key(workspace, provider, account)?;
    read_ext_in(db, KIND_PROVIDER_HOLD, workspace, provider, &key)
        .await?
        .map(ProviderHold::checked_until)
        .transpose()
}

pub(crate) async fn extend_provider_hold(
    tx: &DatabaseTransaction,
    workspace: &str,
    provider: &str,
    account: &str,
    until_ms: i64,
) -> Result<()> {
    if until_ms <= 0 {
        return Err(Error::Invalid("positive provider hold deadline required"));
    }
    let key = remote_key(workspace, provider, account)?;
    let model = rows::ActiveModel {
        id: Set(row_id(KIND_PROVIDER_HOLD, workspace, provider, &key)),
        kind: Set(KIND_PROVIDER_HOLD.into()),
        workspace: Set(workspace.into()),
        provider: Set(provider.into()),
        remote_key: Set(key),
        revision: Set(1),
        payload: Set(encode_ext(&ProviderHold {
            version: EXT_VERSION,
            until_ms,
        })?),
    };
    // Compare against the locked conflict row so concurrent settlements preserve the longer hold.
    let current = json_field(
        tx,
        Expr::col((rows::Entity, rows::Column::Payload)),
        "until_ms",
    )
    .cast_as(Alias::new("int8"));
    rows::Entity::insert(model)
        .on_conflict(
            OnConflict::column(rows::Column::Id)
                .update_column(rows::Column::Payload)
                .value(
                    rows::Column::Revision,
                    Expr::col((rows::Entity, rows::Column::Revision)).add(1i64),
                )
                .action_and_where(current.lt(until_ms))
                .to_owned(),
        )
        .exec_without_returning(tx)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::TransactionTrait;
    use weft_storage::Store;

    const EARLY: i64 = 999_999_999_999;
    const LATE: i64 = EARLY + 1;

    #[tokio::test]
    async fn sqlite_holds_are_scoped_private_and_transactional() {
        let platform = Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let db = &store.connection;
        let account = ::uuid::Uuid::now_v7().to_string();
        let other = ::uuid::Uuid::now_v7().to_string();
        let tx = store.begin().await.unwrap();
        for (id, until) in [("", LATE), (account.as_str(), 0), (account.as_str(), -1)] {
            assert!(matches!(
                extend_provider_hold(&tx, "space", "fixture", id, until).await,
                Err(Error::Invalid(_))
            ));
        }
        assert_eq!(
            provider_hold_until(&tx, "space", "fixture", &account)
                .await
                .unwrap(),
            None
        );
        for until in [EARLY, LATE, EARLY, LATE] {
            extend_provider_hold(&tx, "space", "fixture", &account, until)
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();

        let tx = store.begin().await.unwrap();
        extend_provider_hold(&tx, "space", "fixture", &account, LATE + 1)
            .await
            .unwrap();
        assert_eq!(
            provider_hold_until(&tx, "space", "fixture", &account)
                .await
                .unwrap(),
            Some(LATE + 1)
        );
        tx.rollback().await.unwrap();
        assert_eq!(
            provider_hold_until(db, "space", "fixture", &account)
                .await
                .unwrap(),
            Some(LATE)
        );
        for (workspace, provider, id) in [
            ("elsewhere", "fixture", &account),
            ("space", "other", &account),
            ("space", "fixture", &other),
        ] {
            assert_eq!(
                provider_hold_until(db, workspace, provider, id)
                    .await
                    .unwrap(),
                None
            );
        }

        let mut row = rows::Entity::find()
            .filter(rows::Column::Kind.eq(KIND_PROVIDER_HOLD))
            .one(db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.revision, 2);
        assert!(!row.remote_key.contains(&account));
        assert!(!String::from_utf8_lossy(&row.payload).contains(&account));
        assert!(is_internal_kind(&row.kind));
        assert!(matches!(
            store
                .list(Page {
                    kind: row.kind.clone(),
                    limit: 1,
                    ..Default::default()
                })
                .await,
            Err(Error::Invalid(_))
        ));
        validate_offline_row(db, &row).await.unwrap();
        row.payload = encode_ext(&ProviderHold {
            version: EXT_VERSION,
            until_ms: 0,
        })
        .unwrap();
        assert!(matches!(
            validate_offline_row(db, &row).await,
            Err(Error::Schema)
        ));
    }

    async fn concurrent_holds(url: &str) {
        let first = Store::open(url).await.unwrap();
        let a = ManagementStore::open(&first).await.unwrap();
        let second = Store::open(url).await.unwrap();
        let b = ManagementStore::open(&second).await.unwrap();
        let account = ::uuid::Uuid::now_v7().to_string();
        // Start both transactions before either write, without the management-wide fence.
        let left = a.connection.begin().await.unwrap();
        let right = b.connection.begin().await.unwrap();
        async fn settle(tx: DatabaseTransaction, account: &str, until: i64) {
            extend_provider_hold(&tx, "space", "fixture", account, until)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
        tokio::join!(settle(left, &account, LATE), settle(right, &account, EARLY));
        drop((a, b));
        first.close().await.unwrap();
        second.close().await.unwrap();
        let reopened = Store::open(url).await.unwrap();
        assert_eq!(
            provider_hold_until(reopened.connection(), "space", "fixture", &account)
                .await
                .unwrap(),
            Some(LATE)
        );
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn sqlite_concurrent_settlements_keep_longest_hold_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        concurrent_holds(&format!("sqlite:{}", dir.path().join("holds.db").display())).await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires explicitly provisioned isolated TROVE_TEST_DATABASE_URL"]
    async fn postgres_concurrent_settlements_keep_longest_hold_after_reopen() {
        let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
        assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
        Store::migrate(&url).await.unwrap();
        concurrent_holds(&url).await;
    }
}
