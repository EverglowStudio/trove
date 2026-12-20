//! One admitted attempt owns the route and the provider snapshot from Describe through Read.
use super::*;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use trove_core::library::ItemFile;
use weft_plugin_host::Attempt;
use weft_plugin_sdk::{DiscoverRequest, ReadRequest, ReleaseRequest, Target};
use weft_route::{AcquireRoute, RoutePermit};

const TIMEOUT: Duration = Duration::from_secs(180);
const MAX_BYTES: u64 = 512 * 1024 * 1024;

#[derive(PartialEq, Eq)]
struct Credentials {
    content: store::CredentialSnapshot,
    budget: Option<store::CredentialSnapshot>,
}

impl PageRun<'_> {
    async fn credentials(&self) -> Result<Credentials> {
        let config = &self.plan.config;
        let load = |account| {
            self.manager
                .store
                .credential_snapshot(account, &config.provider)
        };
        Ok(Credentials {
            content: load(&config.account_ref).await?,
            budget: match config.quota_account_ref.as_deref() {
                Some(account) => Some(load(account).await?),
                None => None,
            },
        })
    }

    pub(super) async fn download(&self, phase: &mut Phase) -> Result<Pending> {
        let config = &self.plan.config;
        let plugin = self.manager.ensure_healthy_plugin(&config.provider).await?;
        if !ProviderManifestMetadata::parse(&plugin.manifest().metadata)
            .map_err(catalog_error)?
            .quality_upgrade
        {
            return Err(Error::Disabled);
        }
        let credentials = self.credentials().await?;
        let attempt = Attempt::new(uuid::Uuid::now_v7().to_string(), 1)?;
        attempt.bind_account_ref(Some(&config.account_ref))?;
        let invocation = attempt.invocation();
        let routes = self.manager.routes_runtime().ok_or(Error::Disabled)?;
        let permit = routes
            .acquire(
                AcquireRoute {
                    plugin_id: config.provider.clone(),
                    request_id: invocation.request_id,
                    attempt: invocation.attempt,
                    selection: config.selection()?,
                },
                self.stop.child_token(),
            )
            .await?;
        let revoked = permit.cancellation();
        let result = {
            let mut transfer =
                Box::pin(self.transfer(&plugin, &attempt, &permit, &credentials, phase));
            tokio::select! { biased;
                _ = self.stop.cancelled() => { attempt.cancel(); transfer.await }
                _ = revoked.cancelled() => { attempt.cancel(); transfer.await }
                result = &mut transfer => result,
            }
        };
        Error::combine(result, permit.release().await.map_err(Error::from))
    }

    async fn transfer(
        &self,
        plugin: &PluginHandle,
        attempt: &Attempt,
        permit: &RoutePermit,
        credentials: &Credentials,
        phase: &mut Phase,
    ) -> Result<Pending> {
        let c = &self.claim.candidate;
        let mut input = store::json_context(&credentials.content.payload)?;
        if let Some(second) = &credentials.budget {
            input.insert(
                "quality_account".into(),
                Value::Object(store::json_context(&second.payload)?),
            );
        }
        let skipped = self.skip_keys().await?;
        if !skipped.is_empty() {
            input.insert("skip_keys".into(), json!(skipped));
        }
        input.insert(
            "quality_upgrade".into(),
            json!({
                "work_key": c.work_key, "member_key": c.member_key,
                "source_url": c.source_url, "revision": c.revision, "expected_hash": c.file.hash,
            }),
        );
        input.insert(
            "route".into(),
            serde_json::to_value(permit.lease()).map_err(|_| Error::Schema)?,
        );
        let context = trove_integration_protocol::encode_bounded(&input, store::MAX_CONTEXT_BYTES)?;
        let scratch = tempfile::NamedTempFile::new_in(&self.plan.root)?;
        if &self.credentials().await? != credentials
            || !self.eligible().await?
            || skipped != self.skip_keys().await?
            || self.stop.is_cancelled()
            || permit.cancellation().is_cancelled()
        {
            return Err(Error::Conflict);
        }
        // Describe may spend quota, even if no descriptor ever reaches the host.
        self.manager
            .store
            .quality_mark_dispatched(self.claim)
            .await?;
        *phase = Phase::Dispatched;
        let entry = match plugin
            .describe_when_ready(
                attempt,
                DiscoverRequest {
                    target: c.member_key.clone(),
                    context: context.clone(),
                    ..Default::default()
                },
                TIMEOUT,
            )
            .await
        {
            Ok(entry) => entry,
            Err(error) => {
                phase.describe_error(&error);
                return Err(error.into());
            }
        };
        let checked = (|| {
            let size = entry
                .size
                .filter(|v| (1..=MAX_BYTES).contains(v))
                .ok_or(Error::Schema)?;
            if entry.directory || entry.id != c.member_key {
                return Err(Error::Evidence("mismatched quality target"));
            }
            let metadata: Value =
                serde_json::from_slice(&entry.public_metadata).map_err(|_| Error::Schema)?;
            let (_, _, hash, mime) = publication::proof(c, &metadata)?;
            Ok((
                ItemFile {
                    hash: hash.into(),
                    size,
                    media_type: mime.into(),
                },
                metadata,
            ))
        })();
        let (file, metadata) = match checked {
            Ok(pair) => pair,
            Err(error) if entry.release_lease_id != 0 => {
                return Error::combine(
                    Err(error),
                    plugin
                        .release_when_ready(
                            attempt,
                            ReleaseRequest {
                                target: Some(entry).into(),
                                context,
                                ..Default::default()
                            },
                            TIMEOUT,
                        )
                        .await
                        .map_err(Error::from),
                );
            }
            Err(error) => return Err(error),
        };
        let request = read_request(entry, context);
        let mut stream = plugin.read_when_ready(attempt, request, TIMEOUT).await?;
        let (fd, path) = scratch.into_parts();
        let mut output = tokio::fs::File::from_std(fd);
        let mut digest = Sha256::new();
        let mut hash = blake3::Hasher::new();
        let mut written = 0;
        let result: Result<()> = async {
            while let Some(frame) = stream.message().await? {
                written += frame.data.len() as u64;
                if written > file.size {
                    return Err(Error::Capacity);
                }
                if !frame.data.is_empty() {
                    output.write_all(&frame.data).await?;
                    digest.update(&frame.data);
                    hash.update(&frame.data);
                }
            }
            output.flush().await?;
            Ok(())
        }
        .await;
        if let Err(error) = result {
            return Error::combine(
                Err(error),
                stream.cancel_and_wait().await.map_err(Error::from),
            );
        }
        if written != file.size || hash.finalize().to_hex().as_str() != file.hash {
            return Err(Error::Evidence("quality snapshot changed"));
        }
        let sha = format!("{:x}", digest.finalize());
        let sealed = self
            .manager
            .ingest
            .seal_staged_file(&path, written, &sha)
            .await?;
        if sealed.hash != file.hash || sealed.size != written {
            return Err(Error::Conflict);
        }
        let pending = self.stage(file, metadata).await?;
        *phase = Phase::Staged;
        if &self.credentials().await? != credentials {
            return Err(Error::Conflict);
        }
        Ok(pending)
    }
}

fn read_request(entry: Target, context: Vec<u8>) -> ReadRequest {
    ReadRequest {
        length: entry.size,
        target: Some(entry).into(),
        context,
        ..Default::default()
    }
}
