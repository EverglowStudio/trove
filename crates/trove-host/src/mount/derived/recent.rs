//! The library owner's private, recoverable versions form a flat volume directory.
use super::*;
use trove_management::api::{
    RecentlyDeletedEntries, RecentlyDeletedEntry, RecentlyDeletedKey, RecentlyDeletedPage,
};
use weft_storage::items::{ItemFile, ItemSpaceKey};

pub(crate) const FORMAT: u32 = 2;
pub const NAME: &str = "最近删除";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Revision {
    pub(crate) number: u64,
    pub(crate) next_expiry_ms: Option<i64>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Program {
    workspace: String,
    revision: Option<Revision>,
}

fn encoded(workspace: &str, revision: Option<Revision>) -> CatalogResult<DerivedPlan> {
    let key = encode(
        &("trove:recently-deleted", workspace),
        MAX_DERIVED_KEY_BYTES,
    )?;
    Ok(DerivedPlan {
        format: FORMAT,
        bytes: encode(
            &Program {
                workspace: workspace.into(),
                revision,
            },
            MAX_DERIVED_PLAN_BYTES,
        )?,
        digest: blake3::hash(&key).to_hex().to_string(),
        root: DerivedDirectory { key },
    })
}

pub(crate) fn plan(workspace: &str) -> CatalogResult<DerivedPlan> {
    encoded(workspace, None)
}

fn program(plan: &DerivedPlan) -> CatalogResult<Program> {
    plan.validate()?;
    let value: Program = decode(&plan.bytes, MAX_DERIVED_PLAN_BYTES)?;
    if encoded(&value.workspace, value.revision.clone())? != *plan {
        return Err(CatalogError::Invalid);
    }
    Ok(value)
}

fn check_space(space: &ItemSpaceKey, workspace: &str) -> CatalogResult<()> {
    if space.app_id != "trove" || space.workspace_id != workspace {
        return Err(CatalogError::PermissionDenied);
    }
    Ok(())
}

pub(crate) fn revision(plan: &DerivedPlan) -> CatalogResult<Revision> {
    program(plan)?.revision.ok_or(CatalogError::Invalid)
}

impl Namespace {
    async fn recently_deleted_page(
        &self,
        workspace: &str,
        expected: Option<u64>,
        after: &str,
        limit: u32,
    ) -> CatalogResult<RecentlyDeletedEntries> {
        let authority = self
            .authority
            .as_ref()
            .ok_or(CatalogError::PermissionDenied)?;
        let page = authority
            .list(RecentlyDeletedPage {
                workspace_id: workspace.to_owned(),
                expected_revision: expected,
                after: after.to_owned(),
                limit: limit.min(128),
                ..Default::default()
            })
            .await
            .map_err(|error| match error {
                CatalogError::Conflict => {
                    self.recent_changes.notify_one();
                    CatalogError::StaleDirectory
                }
                other => other,
            })?;
        if expected.is_some_and(|n| n != page.revision) {
            return Err(CatalogError::StaleDirectory);
        }
        Ok(page)
    }

    pub(crate) async fn recently_deleted_revision(
        &self,
        workspace: &str,
    ) -> CatalogResult<(Revision, std::time::Duration)> {
        let page = self.recently_deleted_page(workspace, None, "", 1).await?;
        let interval = page
            .next_expiry_ms
            .map(|deadline| deadline.saturating_sub(page.observed_at_ms))
            .unwrap_or(30_000)
            .clamp(1, 30_000);
        Ok((
            Revision {
                number: page.revision,
                next_expiry_ms: page.next_expiry_ms,
            },
            std::time::Duration::from_millis(interval as u64),
        ))
    }

    pub(super) async fn prepare_recent(
        &self,
        saved: &DerivedPlan,
        input: &DerivedInputVersion,
    ) -> CatalogResult<DerivedPlan> {
        let original = program(saved)?;
        check_space(&input.space, &original.workspace)?;
        let (revision, _) = self.recently_deleted_revision(&original.workspace).await?;
        encoded(&original.workspace, Some(revision))
    }

    pub(super) fn recent_access_key(&self, saved: &DerivedPlan) -> CatalogResult<Vec<u8>> {
        let p = program(saved)?;
        let revision = p.revision.ok_or(CatalogError::Invalid)?;
        encode(&(p.workspace, revision.number), MAX_DERIVED_KEY_BYTES)
    }

    pub(super) async fn check_recent_directory(
        &self,
        space: &ItemSpaceKey,
        key: &[u8],
    ) -> CatalogResult<()> {
        let (workspace, revision): (String, u64) = decode(key, MAX_DERIVED_KEY_BYTES)?;
        check_space(space, &workspace)?;
        self.recently_deleted_page(&workspace, Some(revision), "", 1)
            .await?;
        Ok(())
    }

    pub(super) async fn recent_page(
        &self,
        binding: &DerivedBinding,
        directory: &DerivedDirectory,
        after: &str,
        limit: u32,
    ) -> CatalogResult<DerivedPage> {
        let saved = program(&binding.plan)?;
        check_space(&binding.input.space, &saved.workspace)?;
        if directory != &binding.plan.root || limit == 0 {
            return Err(CatalogError::Invalid);
        }
        let revision = saved.revision.ok_or(CatalogError::Invalid)?;
        let page = self
            .recently_deleted_page(&saved.workspace, Some(revision.number), after, limit)
            .await?;
        let entries = page
            .entries
            .iter()
            .map(|e| entry(&saved.workspace, e))
            .collect::<CatalogResult<_>>()?;
        Ok(DerivedPage {
            entries,
            has_more: !page.next.is_empty(),
            through: page.next,
        })
    }

    pub(super) async fn check_recent_file(
        &self,
        space: &ItemSpaceKey,
        key: &[u8],
        expected: &ItemFile,
    ) -> CatalogResult<()> {
        let key: RecentlyDeletedKey = decode(key, MAX_DERIVED_KEY_BYTES)?;
        check_space(space, &key.workspace_id)?;
        let authority = self
            .authority
            .as_ref()
            .ok_or(CatalogError::PermissionDenied)?;
        let entry = authority.get(key.clone()).await?;
        if entry.deletion.as_option().and_then(|r| r.key.as_option()) != Some(&key)
            || file(&entry)? != *expected
        {
            return Err(CatalogError::Conflict);
        }
        Ok(())
    }
}

fn file(entry: &RecentlyDeletedEntry) -> CatalogResult<ItemFile> {
    let file = entry
        .member
        .as_option()
        .and_then(|m| m.file.as_option())
        .ok_or(CatalogError::Invalid)?;
    Ok(ItemFile {
        hash: file.hash.clone(),
        size: file.size,
        media_type: file.media_type.clone(),
    })
}

fn entry(workspace: &str, value: &RecentlyDeletedEntry) -> CatalogResult<DerivedEntry> {
    let deletion = value.deletion.as_option().ok_or(CatalogError::Invalid)?;
    let key = deletion.key.as_option().ok_or(CatalogError::Invalid)?;
    if key.workspace_id != workspace || key.deletion_revision == 0 {
        return Err(CatalogError::Conflict);
    }
    canonical_uuid(&key.trash_id)?;
    let name = value.display_name.as_ref().ok_or(CatalogError::Invalid)?;
    if weft_mount_catalog::normalize_name(name)? != *name {
        return Err(CatalogError::Invalid);
    }
    let mtime_ns = (deletion.trashed_at_ms > 0)
        .then(|| deletion.trashed_at_ms.checked_mul(1_000_000))
        .flatten();
    let identity = encode(key, MAX_DERIVED_KEY_BYTES)?;
    Ok(DerivedEntry {
        name: name.clone(),
        target: DerivedTarget::GuardedFile {
            object_id: key.trash_id.clone(),
            access_key: identity.clone(),
            file: file(value)?,
        },
        identity,
        mtime_ns,
    })
}
