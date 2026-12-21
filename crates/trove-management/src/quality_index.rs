//! Offline, per-member quality inventory. Authorization and execution belong to the scheduler.

mod evidence;
#[cfg(test)]
mod tests;

use crate::{Error, ManagementStore, Result, recently_deleted::ownership::edge_variant_key, store};
use serde_json::Value;
use trove_core::library::{
    Item, ItemContentKind, ItemEdge, ItemFilter, ItemList, ItemProperties, ItemPropertyFilter,
    ItemPropertyOperator, ItemQuery, ItemQueryScope, ItemScalar, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, EXTERNAL_ID_PROPERTY, ExternalId, FILE_TYPE,
        SOURCE_PROPERTY, WORK_ARTIFACT_RELATION, WORK_TYPE, facts,
        identity::{self, AccountScope, MemberIdentity},
        projection::{
            QUALITY_ARCHIVE, QUALITY_DIRECT, QUALITY_KEY, QUALITY_REVISION_KEY, QUALITY_VERIFIED,
            RESIZED_VARIANT, SOURCE_VARIANT,
        },
    },
};
use weft_core::items::ItemFile;

pub(crate) use evidence::{Evidence, EvidenceRow, Origin};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Candidate {
    pub provider: String,
    pub work_key: String,
    pub member_key: String,
    pub source_url: String,
    pub revision: Option<String>,
    pub file_id: String,
    pub file: ItemFile,
    pub subscription_id: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct LocalChoice {
    artifact_id: String,
    file_id: String,
    file: ItemFile,
    reading: Candidate,
}

#[derive(Debug, Default)]
pub(crate) struct Page {
    pub local: Vec<LocalChoice>,
    pub candidates: Vec<Candidate>,
    pub satisfied: u64,
    pub verified: u64,
    pub unknown: u64,
    pub unlocated: u64,
    pub excluded: u64,
    pub next: Option<String>,
}

enum Status {
    Upgrade(Box<Candidate>),
    Prefer(Box<LocalChoice>),
    Satisfied,
    Verified,
    Unknown,
    Unlocated,
    Excluded,
}

fn catalog(error: weft_core::ConnectError) -> Error {
    Error::Catalog(error.into())
}

fn exact(key: &str, value: &str) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: vec![key.into()],
        operator: ItemPropertyOperator::Eq,
        value: ItemScalar::String(value.into()),
    }
}

async fn query(
    library: &Library,
    scope: ItemQueryScope,
    kind: &str,
    properties: Vec<ItemPropertyFilter>,
    after: &str,
    limit: u32,
) -> Result<ItemList> {
    library
        .query(
            ItemQuery {
                scope,
                predicate: ItemFilter {
                    types: vec![kind.into()],
                    properties,
                }
                .into(),
                order: vec![],
            },
            after.into(),
            limit,
        )
        .await
        .map_err(catalog)
}

/// The cursor belongs to the provider's Artifact query. Neither a long Work nor
/// a member with several representations can straddle a page boundary.
pub(crate) async fn scan(
    library: &Library,
    store: &ManagementStore,
    provider: &str,
    after: &str,
    limit: u32,
    evidence: &Evidence,
) -> Result<Page> {
    let slug = identity::canonical_provider_slug(provider).map_err(catalog)?;
    let artifacts = query(
        library,
        ItemQueryScope::All,
        ARTIFACT_TYPE,
        vec![
            exact(facts::SOURCE_PROVIDER, &slug),
            exact(facts::MEDIA_ROLE, "primary"),
            exact(facts::MEDIA_KIND, "image"),
        ],
        after,
        limit,
    )
    .await?;
    let mut page = Page {
        next: artifacts.has_more.then_some(artifacts.through),
        ..Page::default()
    };
    for entry in artifacts.entries {
        match classify(library, store, provider, &entry.item.id, evidence).await? {
            Status::Upgrade(candidate) => page.candidates.push(*candidate),
            Status::Prefer(choice) => {
                page.local.push(*choice);
                page.satisfied += 1;
            }
            Status::Satisfied => page.satisfied += 1,
            Status::Verified => page.verified += 1,
            Status::Unknown => page.unknown += 1,
            Status::Unlocated => page.unlocated += 1,
            Status::Excluded => page.excluded += 1,
        }
    }
    Ok(page)
}

/// Register a newly projected reading copy while its original receipt and
/// subscription identity are still available. A bounded scan repairs missed writes.
pub(crate) async fn register(
    library: &Library,
    store: &ManagementStore,
    provider: &str,
    public: &trove_core::library::catalog::projection::PublicationMetadata,
    file_id: &str,
) -> Result<()> {
    let member = public.member_external_id(provider).map_err(catalog)?;
    let page = library
        .catalog()
        .lookup(Some(ARTIFACT_TYPE.into()), member, String::new(), 2)
        .await
        .map_err(catalog)?;
    let [entry] = page.entries.as_slice() else {
        return Ok(());
    };
    if let Status::Upgrade(c) = classify(
        library,
        store,
        provider,
        &entry.item.id,
        &Evidence::default(),
    )
    .await?
        && c.file_id == file_id
    {
        store
            .quality_seed(
                &library.space().workspace_id,
                provider,
                SOURCE_VARIANT,
                std::slice::from_ref(c.as_ref()),
                None,
            )
            .await?;
    }
    Ok(())
}

/// Re-read the live graph, suppression and provenance before dispatch. A race
/// with any graph publication invalidates this read, including a concurrent delete.
pub(crate) async fn recheck(
    library: &Library,
    store: &ManagementStore,
    candidate: &Candidate,
    evidence: &Evidence,
) -> Result<bool> {
    let before = library.state().await.map_err(catalog)?;
    recheck_from(library, store, candidate, evidence, before).await
}

async fn recheck_from(
    library: &Library,
    store: &ManagementStore,
    candidate: &Candidate,
    evidence: &Evidence,
    before: trove_core::library::ItemSpaceState,
) -> Result<bool> {
    let member = member_id(
        &candidate.provider,
        &candidate.work_key,
        &candidate.member_key,
    )?;
    let entries = library
        .catalog()
        .lookup(Some(ARTIFACT_TYPE.into()), member, String::new(), 2)
        .await
        .map_err(catalog)?;
    let [entry] = entries.entries.as_slice() else {
        return Ok(false);
    };
    let status = classify(
        library,
        store,
        &candidate.provider,
        &entry.item.id,
        evidence,
    )
    .await?;
    let Status::Upgrade(mut current) = status else {
        return Ok(false);
    };
    if current.subscription_id.is_none()
        && let Some(id) = &candidate.subscription_id
    {
        // Compaction can drop the target receipt, never its recorded scope.
        let artifact = library.get(entry.item.id.clone()).await.map_err(catalog)?;
        let Some(member) = Member::read(&candidate.provider, &artifact) else {
            return Ok(false);
        };
        if !evidence::allowed(library, store, &member, id).await? {
            return Ok(false);
        }
        current.subscription_id = Some(id.clone());
    }
    if current.as_ref() != candidate {
        return Ok(false);
    }
    let after = library.state().await.map_err(catalog)?;
    // A matching candidate observed across a moving snapshot is inconclusive.
    // Keep staged bytes retriable instead of declaring a binding change.
    if before.epoch != after.epoch || before.change_head != after.change_head {
        return Err(Error::Conflict);
    }
    Ok(true)
}

fn external(provider: &str, value: &str) -> Result<ExternalId> {
    Ok(ExternalId {
        namespace: identity::canonical_entity_namespace(provider, &AccountScope::Shared)
            .map_err(catalog)?,
        value: value.to_owned(),
    })
}

fn member_id(provider: &str, work: &str, media: &str) -> Result<ExternalId> {
    MemberIdentity::platform(
        provider,
        AccountScope::Shared,
        external(provider, work)?,
        external(provider, media)?,
    )
    .external_id()
    .map_err(catalog)
}

fn text<'a>(properties: &'a ItemProperties, key: &str) -> Option<&'a str> {
    properties.get(key)?.as_str()
}

fn quality<'a>(edge: &'a ItemEdge, key: &str) -> Option<&'a str> {
    edge.properties.get(facts::EXT_PROPERTY)?.get(key)?.as_str()
}

struct Member<'a> {
    provider: &'a str,
    work: &'a str,
    media: &'a str,
    ordinal: u64,
    id: ExternalId,
    key: String,
}

impl<'a> Member<'a> {
    fn read(provider: &'a str, artifact: &'a Item) -> Option<Self> {
        let props = &artifact.properties;
        let facts = props.get(facts::PRESENTATION_FACTS)?;
        let work = facts.get("provider_work_id")?.as_str()?;
        let media = facts.get("provider_file_id")?.as_str()?;
        let ordinal = props
            .get(facts::PAGE_ORDINAL)?
            .as_u64()
            .filter(|v| *v > 0)?;
        // A provider may use an opaque media ID. For a numbered external
        // page identity, never substitute the local order of an imported volume.
        let numbered = media
            .rsplit_once(":page:")
            .or_else(|| media.strip_prefix("page:").map(|page| (work, page)));
        if let Some((owner, number)) = numbered
            && (owner != work || number.parse::<u64>().ok() != Some(ordinal))
        {
            return None;
        }
        let id = member_id(provider, work, media).ok()?;
        let key = id.key().ok()?;
        if text(props, EXTERNAL_ID_PROPERTY) != Some(&key)
            || text(props, facts::SOURCE_KEY) != Some(&key)
            || !identity::providers_equivalent(provider, text(props, facts::SOURCE_PROVIDER)?)
            || text(props, facts::MEDIA_ROLE) != Some("primary")
            || text(props, facts::MEDIA_KIND) != Some("image")
        {
            return None;
        }
        Some(Self {
            provider,
            work,
            media,
            ordinal,
            id,
            key,
        })
    }

    fn matches(&self, edge: &ItemEdge) -> bool {
        let props = &edge.properties;
        let Some(presentation) = props.get(facts::PRESENTATION_FACTS) else {
            return false;
        };
        presentation.get("provider_work_id").and_then(Value::as_str) == Some(self.work)
            && presentation.get("provider_file_id").and_then(Value::as_str) == Some(self.media)
            && props.get(facts::PAGE_ORDINAL).and_then(Value::as_u64) == Some(self.ordinal)
            && text(props, facts::MEDIA_KIND) == Some("image")
            && text(props, facts::MEDIA_ROLE) == Some("primary")
    }
}

async fn unique(library: &Library, ty: &str, external: ExternalId, id: &str) -> Result<bool> {
    let result = library
        .catalog()
        .lookup(Some(ty.into()), external, String::new(), 2)
        .await
        .map_err(catalog)?;
    Ok(matches!(result.entries.as_slice(), [entry] if entry.item.id == id && entry.item.alive))
}

async fn classify(
    library: &Library,
    store: &ManagementStore,
    provider: &str,
    artifact_id: &str,
    evidence: &Evidence,
) -> Result<Status> {
    let artifact = library.get(artifact_id.to_owned()).await.map_err(catalog)?;
    if !artifact.summary.alive {
        return Ok(Status::Excluded);
    }
    let Some(member) = Member::read(provider, &artifact) else {
        return Ok(Status::Unknown);
    };
    let parents = query(
        library,
        ItemQueryScope::Parents {
            child: artifact_id.to_owned(),
            relation: WORK_ARTIFACT_RELATION.into(),
        },
        WORK_TYPE,
        vec![],
        "",
        2,
    )
    .await?;
    let [parent] = parents.entries.as_slice() else {
        return Ok(Status::Excluded);
    };
    let expected_work = external(provider, member.work)?;
    if !parent.edge.as_ref().is_some_and(|e| {
        e.alive
            && e.visible
            && text(&e.properties, SOURCE_PROPERTY)
                .is_some_and(|p| identity::providers_equivalent(p, provider))
    }) || !unique(library, WORK_TYPE, expected_work, &parent.item.id).await?
    {
        return Ok(Status::Unknown);
    }
    let work = library.get(parent.item.id.clone()).await.map_err(catalog)?;
    if !work.summary.alive
        || !text(&work.properties, facts::SOURCE_PROVIDER)
            .is_some_and(|p| identity::providers_equivalent(p, provider))
    {
        return Ok(Status::Excluded);
    }
    let bindings = query(
        library,
        ItemQueryScope::Children {
            parent: artifact_id.to_owned(),
            relation: ARTIFACT_FILE_RELATION.into(),
        },
        FILE_TYPE,
        vec![],
        "",
        store::MAX_PAGE,
    )
    .await?;
    if bindings.has_more {
        return Ok(Status::Unknown);
    }
    let mut live = Vec::new();
    let mut archive = None;
    for binding in bindings.entries {
        let Some(edge) = binding.edge else { continue };
        let Some(file) = binding.item.file else {
            continue;
        };
        if !edge.alive
            || !edge.visible
            || !binding.item.alive
            || binding.item.kind != ItemContentKind::File
            || file.size == 0
        {
            continue;
        }
        let preferred = edge
            .properties
            .get(facts::IS_PREFERRED)
            .and_then(Value::as_bool)
            == Some(true);
        let variant = edge_variant_key(&edge);
        if !preferred
            && variant != SOURCE_VARIANT
            && text(&edge.properties, facts::MEDIA_ROLE) != Some("primary")
        {
            continue;
        }
        let Ok(claim) = identity::file_external_id(&member.id, variant) else {
            return Ok(Status::Unknown);
        };
        let file_key = claim.key().map_err(catalog)?;
        if !unique(library, FILE_TYPE, claim, &binding.item.id).await? {
            return Ok(Status::Unknown);
        }
        let local = evidence.lookup(&member, &file.hash);
        if quality(&edge, QUALITY_KEY) == Some(QUALITY_ARCHIVE) {
            return Ok(Status::Satisfied);
        }
        if text(&edge.properties, SOURCE_PROPERTY).is_some_and(identity::is_local_provider)
            || local.is_some_and(|row| row.origin == Origin::Archive)
        {
            if archive.is_some()
                || !member.matches(&edge)
                || ManagementStore::recently_deleted_excludes_variant_in_transaction(
                    &store.connection,
                    &library.space().workspace_id,
                    &member.key,
                    variant,
                )
                .await?
            {
                return Ok(Status::Satisfied);
            }
            archive = Some((edge.child, file));
            continue;
        }
        if !member.matches(&edge) {
            return Ok(Status::Unknown);
        }
        if quality(&edge, QUALITY_KEY) == Some(QUALITY_VERIFIED) {
            return Ok(Status::Verified);
        }
        let source = text(&edge.properties, facts::SOURCE_KEY);
        if source != Some(&member.key)
            && !(variant == facts::DEFAULT_VARIANT_KEY && source == Some(&file_key))
        {
            return Ok(Status::Unknown);
        }
        live.push((edge, file, local, preferred));
    }
    // A purchase can only target a unique primary page and an unambiguous
    // original File claim. An additional live page needs reconciliation first.
    let [(edge, file, local, true)] = live.as_slice() else {
        return Ok(if archive.is_some() {
            Status::Satisfied
        } else if live.is_empty() {
            Status::Excluded
        } else {
            Status::Unknown
        });
    };

    let parents = query(
        library,
        ItemQueryScope::Parents {
            child: edge.child.clone(),
            relation: ARTIFACT_FILE_RELATION.into(),
        },
        ARTIFACT_TYPE,
        vec![],
        "",
        2,
    )
    .await?;
    if !matches!(parents.entries.as_slice(), [entry] if entry.item.id == artifact_id) {
        return Ok(Status::Unknown);
    }
    let status =
        evidence::classify_source(library, store, &member, &work, edge, file.clone(), *local)
            .await?;
    let Some((file_id, file)) = archive else {
        return Ok(status);
    };
    Ok(match status {
        Status::Upgrade(reading) => Status::Prefer(Box::new(LocalChoice {
            artifact_id: artifact_id.to_owned(),
            file_id,
            file,
            reading: *reading,
        })),
        _ => Status::Satisfied,
    })
}

/// Re-evaluate both bindings against the same graph version used by the write.
/// A concurrent publication is picked up by the next scan.
pub(crate) async fn prefer_local(
    library: &Library,
    store: &ManagementStore,
    choice: &LocalChoice,
    evidence: &Evidence,
) -> Result<()> {
    let provider = &choice.reading.provider;
    let version = library.state().await.map_err(catalog)?.applied_version;
    if matches!(classify(library, store, provider, &choice.artifact_id, evidence).await?,
        Status::Prefer(current) if current.as_ref() == choice)
    {
        library
            .catalog()
            .prefer_local_quality_at(
                provider,
                &choice.artifact_id,
                &choice.file_id,
                &choice.file,
                version,
            )
            .await
            .map_err(catalog)?;
    }
    Ok(())
}
