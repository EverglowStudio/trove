//! One member, one visible page. A verified replacement is conditional on a
//! previously observed File, unlike a normal additive variant publication.

mod local;

use super::*;
use crate::library::{ItemEdge, ItemEntry};
use members::{edge_is_preferred, edge_variant_key};
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

pub const QUALITY_KEY: &str = "quality";
pub const QUALITY_REVISION_KEY: &str = "quality_revision";
pub const QUALITY_ARCHIVE: &str = "archive";
pub const QUALITY_DIRECT: &str = "direct";
pub const QUALITY_VERIFIED: &str = "verified";
pub const RESIZED_VARIANT: &str = "resized";
pub const SOURCE_VARIANT: &str = "source";

impl PublicationMetadata {
    /// Only an ordinary reading page can be satisfied by an existing primary
    /// copy. A verified upgrade always requires its own publication decision.
    pub fn is_direct_reading_page(&self) -> bool {
        let Some(media) = &self.0.media else {
            return false;
        };
        let field = |key: &str| media.ext.as_ref()?.get(key)?.as_str();
        self.variant_key() == RESIZED_VARIANT
            && media.kind == MediaKind::Image
            && media.role.unwrap_or(MediaRole::Primary) == MediaRole::Primary
            && media.page_ordinal.is_some()
            && field(QUALITY_KEY) == Some(QUALITY_DIRECT)
            && field(QUALITY_REVISION_KEY).is_some_and(|rev| !rev.trim().is_empty())
    }

    /// Match the replacement assertion left by a different-byte quality upgrade.
    pub fn matches_verified_replacement(
        &self,
        edge: &ItemEdge,
        provider: &str,
        member_key: &str,
    ) -> bool {
        let Some(media) = &self.0.media else {
            return false;
        };
        let incoming = media
            .ext
            .as_ref()
            .and_then(|ext| ext.get(QUALITY_REVISION_KEY))
            .and_then(Value::as_str);
        published_by(edge, provider)
            && edge
                .properties
                .get(facts::SOURCE_KEY)
                .and_then(Value::as_str)
                == Some(member_key)
            && primary(edge)
            && edge_is_preferred(edge)
            && edge_variant_key(edge) == SOURCE_VARIANT
            && quality(edge) == Some(QUALITY_VERIFIED)
            && incoming.is_some_and(|rev| !rev.trim().is_empty() && revision(edge) == Some(rev))
    }
}

fn ext_field<'a>(props: &'a ItemProperties, key: &str) -> Option<&'a Value> {
    props.get(facts::EXT_PROPERTY)?.get(key)
}

fn quality(edge: &ItemEdge) -> Option<&str> {
    ext_field(&edge.properties, QUALITY_KEY)?.as_str()
}

fn revision(edge: &ItemEdge) -> Option<&str> {
    ext_field(&edge.properties, QUALITY_REVISION_KEY)?.as_str()
}

fn primary(edge: &ItemEdge) -> bool {
    edge.properties
        .get(facts::MEDIA_ROLE)
        .and_then(Value::as_str)
        == Some("primary")
}

fn same_content(a: &ItemFile, b: &ItemFile) -> bool {
    a.hash == b.hash && a.size == b.size
}

fn set_original_name(
    old: &ItemProperties,
    updated: &mut ItemProperties,
    name: &str,
) -> Result<(), ConnectError> {
    let mut presentation: facts::PresentationFacts = old
        .get(facts::PRESENTATION_FACTS)
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| ConnectError::failed_precondition("invalid page presentation"))?
        .unwrap_or_default();
    presentation.original_name = Some(name.into());
    updated.insert(
        facts::PRESENTATION_FACTS.into(),
        serde_json::to_value(presentation)
            .map_err(|_| ConnectError::internal("invalid page presentation"))?,
    );
    Ok(())
}

fn edit_binding(
    plan: &mut PublicationPlan,
    edge: &ItemEdge,
    properties: ItemProperties,
) -> Result<(), ConnectError> {
    facts::validate_edge_properties(ARTIFACT_FILE_RELATION, &properties)?;
    let mutations = properties
        .into_iter()
        .filter(|(key, value)| edge.properties.get(key) != Some(value))
        .map(|(key, value)| ItemPropertyMutation::MapSet {
            path: vec![],
            value: if key == facts::EXT_PROPERTY {
                ItemPropertyValue::Json(value)
            } else {
                ItemPropertyValue::Atomic(value)
            },
            key,
        })
        .collect();
    plan.snapshots
        .insert(edge.id.clone(), edge.properties.clone());
    plan.mutations.push(ItemMutation::EditEdgeProperties {
        edge_id: edge.id.clone(),
        mutations,
    });
    Ok(())
}

/// Do this before updating the Artifact, its locations or any binding.
/// A normal scan never authorizes replacing a pre-existing page, even if
/// its default variant is indistinguishable from a local import.
pub(super) fn skip_replay(
    media: &PublicMedia,
    variant: &str,
    artifact: Option<&Item>,
    entries: &[ItemEntry],
    file: &Item,
) -> Result<bool, ConnectError> {
    if !matches!(
        variant,
        facts::DEFAULT_VARIANT_KEY | RESIZED_VARIANT | SOURCE_VARIANT
    ) || media.role.unwrap_or(MediaRole::Primary) != MediaRole::Primary
    {
        return Ok(false);
    }
    let field = |key: &str| media.ext.as_ref()?.get(key)?.as_str();
    let incoming = field(QUALITY_KEY);
    let direct = variant == RESIZED_VARIANT && incoming == Some(QUALITY_DIRECT);
    let verified = variant == SOURCE_VARIANT && incoming == Some(QUALITY_VERIFIED);
    if (direct || verified) && field(QUALITY_REVISION_KEY).is_none_or(|rev| rev.trim().is_empty()) {
        return Err(ConnectError::invalid_argument(
            "missing media quality revision",
        ));
    }
    if verified && media.is_preferred != Some(true) {
        return Err(ConnectError::invalid_argument(
            "verified source must be preferred",
        ));
    }
    let Some(artifact) = artifact else {
        return Ok(false);
    };
    // A deleted binding can leave its Artifact visible (e.g. an attachment).
    // An old receipt must never recreate the removed page.
    let mut has_page = false;
    for entry in entries {
        let Some(edge) = &entry.edge else { continue };
        if !primary(edge) {
            continue;
        }
        has_page = true;
        let current = edge_variant_key(edge);
        if quality(edge) == Some(QUALITY_ARCHIVE) {
            return Ok(true);
        }
        if quality(edge) == Some(QUALITY_VERIFIED) {
            if verified
                && (field(QUALITY_REVISION_KEY) != revision(edge)
                    || !entry
                        .item
                        .file
                        .as_ref()
                        .zip(file.summary.file.as_ref())
                        .is_some_and(|(a, b)| same_content(a, b)))
            {
                return Err(ConnectError::failed_precondition(
                    "conflicting verified publication",
                ));
            }
            return Ok(true);
        }
        if direct || verified {
            if direct && current == variant && quality(edge) == Some(QUALITY_DIRECT) {
                if field(QUALITY_REVISION_KEY) != revision(edge) {
                    return Err(ConnectError::failed_precondition(
                        "media quality revision changed",
                    ));
                }
                continue;
            }
            return Ok(true);
        }
        if quality(edge) == Some(QUALITY_DIRECT) && current == RESIZED_VARIANT {
            return Ok(true);
        }
    }
    let previous_quality = ext_field(&artifact.properties, QUALITY_KEY).and_then(Value::as_str);
    Ok(!has_page
        && (direct
            || verified
            || matches!(
                previous_quality,
                Some(QUALITY_DIRECT | QUALITY_VERIFIED | QUALITY_ARCHIVE)
            )))
}

fn verified_media<'a>(
    public: &'a PublicationMetadata,
    revision: &str,
) -> Result<&'a PublicMedia, ConnectError> {
    let media = public
        .0
        .media
        .as_ref()
        .ok_or_else(|| ConnectError::invalid_argument("missing media"))?;
    let field = |key: &str| media.ext.as_ref()?.get(key)?.as_str();
    if public.variant_key() != SOURCE_VARIANT
        || media.is_preferred != Some(true)
        || media.role.unwrap_or(MediaRole::Primary) != MediaRole::Primary
        || field(QUALITY_KEY) != Some(QUALITY_VERIFIED)
        || revision.trim().is_empty()
        || field(QUALITY_REVISION_KEY) != Some(revision)
    {
        return Err(ConnectError::invalid_argument(
            "invalid verified source or revision",
        ));
    }
    Ok(media)
}

fn published_by(edge: &ItemEdge, provider: &str) -> bool {
    edge.alive
        && edge.visible
        && edge.properties.get(SOURCE_PROPERTY).and_then(Value::as_str) == Some(provider)
}

fn unmarked(edge: &ItemEdge) -> bool {
    ext_field(&edge.properties, QUALITY_KEY).is_none()
        && ext_field(&edge.properties, QUALITY_REVISION_KEY).is_none()
}

fn reading_copy(edge: &ItemEdge, expected_revision: Option<&str>) -> bool {
    match edge_variant_key(edge) {
        RESIZED_VARIANT => {
            quality(edge) == Some(QUALITY_DIRECT)
                && revision(edge).is_some_and(|rev| {
                    !rev.trim().is_empty()
                        && expected_revision.is_none_or(|expected| rev == expected)
                })
        }
        // The host must prove direct acquisition for the old default key.
        facts::DEFAULT_VARIANT_KEY => unmarked(edge),
        _ => false,
    }
}

fn visible_page<'a>(
    bindings: &'a [ItemEntry],
    provider: &str,
    ordinal: Option<i64>,
) -> Result<(&'a ItemEdge, &'a ItemFile), ConnectError> {
    let mut pages = bindings.iter().filter_map(|entry| {
        let edge = entry.edge.as_ref()?;
        (primary(edge) || edge_is_preferred(edge) || edge_variant_key(edge) == SOURCE_VARIANT)
            .then_some((edge, &entry.item))
    });
    let Some((edge, current)) = pages.next() else {
        return Err(ConnectError::failed_precondition(
            "quality binding is unavailable",
        ));
    };
    let previous_ordinal = edge
        .properties
        .get(facts::PAGE_ORDINAL)
        .and_then(Value::as_i64);
    if pages.next().is_some()
        || !primary(edge)
        || !edge_is_preferred(edge)
        || !published_by(edge, provider)
        || !current.alive
        || current.kind != ItemContentKind::File
        || ordinal.zip(previous_ordinal).is_some_and(|(a, b)| a != b)
    {
        return Err(ConnectError::failed_precondition(
            "conflicting page binding",
        ));
    }
    let version = current
        .file
        .as_ref()
        .ok_or_else(|| ConnectError::failed_precondition("missing page File version"))?;
    Ok((edge, version))
}

impl Catalog<'_> {
    async fn check_quality_work(
        &self,
        provider: &str,
        artifact_id: &str,
        work_key: &str,
    ) -> Result<(), ConnectError> {
        let work_id = self.lookup_work_id_by_key(work_key).await?;
        let parents = self
            .parents_all(artifact_id, WORK_ARTIFACT_RELATION)
            .await?;
        if !matches!(parents.as_slice(), [parent] if parent.item.alive
            && work_id.as_ref() == Some(&parent.item.id)
            && parent.edge.as_ref().is_some_and(|edge| published_by(edge, provider)))
        {
            return Err(ConnectError::failed_precondition(
                "quality member Work changed",
            ));
        }
        Ok(())
    }

    async fn check_quality_claim(
        &self,
        edge: &ItemEdge,
        member_id: &ExternalId,
        member_key: &str,
    ) -> Result<(), ConnectError> {
        let variant = edge_variant_key(edge);
        let claim = identity::file_external_id(member_id, variant)?;
        let source_key = edge
            .properties
            .get(facts::SOURCE_KEY)
            .and_then(Value::as_str);
        // Native imports identify the original binding by its exact File claim.
        if source_key != Some(member_key)
            && !(variant == facts::DEFAULT_VARIANT_KEY && source_key == Some(&claim.key()?))
        {
            return Err(ConnectError::failed_precondition(
                "quality binding source changed",
            ));
        }
        let claimed = self
            .lookup(Some(FILE_TYPE.into()), claim, String::new(), 2)
            .await?;
        let owners = self
            .parents_all(&edge.child, ARTIFACT_FILE_RELATION)
            .await?;
        if !matches!(claimed.entries.as_slice(), [owner] if owner.item.id == edge.child)
            || !matches!(owners.as_slice(), [owner] if owner.edge.as_ref() == Some(edge))
        {
            return Err(ConnectError::failed_precondition(
                "conflicting page File claim",
            ));
        }
        Ok(())
    }

    /// Publish an already stored and verified File. The host must prove that
    /// a default-key File without quality facts came from direct acquisition.
    pub async fn project_quality_upgrade(
        &self,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        expected_file_id: &str,
        expected_file: &ItemFile,
        expected_revision: &str,
    ) -> Result<(), ConnectError> {
        let version = self.library.state().await?.applied_version;
        self.project_quality_upgrade_at(
            provider,
            file,
            public,
            expected_file_id,
            expected_file,
            expected_revision,
            version,
        )
        .await
    }

    /// Use the version captured *before* the host checked deletion exclusions.
    /// A CAS failure requires the host to repeat admission and plan again.
    #[allow(clippy::too_many_arguments)]
    pub async fn project_quality_upgrade_at(
        &self,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        expected_file_id: &str,
        expected_file: &ItemFile,
        expected_revision: &str,
        version: ItemVersion,
    ) -> Result<(), ConnectError> {
        self.plan_quality_upgrade(
            provider,
            file,
            public,
            expected_file_id,
            expected_file,
            expected_revision,
        )
        .await?
        .apply(self.library, "quality-upgrade", version)
        .await?;
        Ok(())
    }

    /// Plan a single indivisible graph unit. When applying via Management,
    /// use the original expected version and never unhide a retained Work.
    pub async fn plan_quality_upgrade(
        &self,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        expected_file_id: &str,
        expected_file: &ItemFile,
        expected_revision: &str,
    ) -> Result<PublicationPlan, ConnectError> {
        let provider = publication_provider(provider);
        let scope = public
            .effective_account_scope(provider, &AccountScope::from_optional(file.account_scope)?)?;
        public.validate_namespaces(provider, &scope)?;
        let Some(member @ MemberIdentity::Platform(_)) =
            public.member_identity(provider, scope.clone())?
        else {
            return Err(ConnectError::invalid_argument(
                "quality upgrade requires a platform member",
            ));
        };
        let member_id = member.external_id()?;
        let member_key = member_id.key()?;
        let media = verified_media(public, expected_revision)?;
        let stored = file
            .file
            .ok_or_else(|| ConnectError::invalid_argument("missing published File version"))?;
        let target = self.library.get(file.item_id.into()).await?;
        if !target.summary.alive
            || target.summary.kind != ItemContentKind::File
            || target.summary.file.as_ref() != Some(stored)
        {
            return Err(ConnectError::failed_precondition(
                "published source File changed",
            ));
        }
        let artifact = self
            .publication_artifact(&member_id)
            .await?
            .filter(|item| item.summary.alive)
            .ok_or_else(|| ConnectError::failed_precondition("quality member is unavailable"))?;
        let artifact_id = &artifact.summary.id;
        let work_key = public.work_external_id_scoped(provider, &scope)?.key()?;
        self.check_quality_work(provider, artifact_id, &work_key)
            .await?;

        let bindings = self.publication_bindings(artifact_id).await?;
        let (edge, current) = visible_page(&bindings, provider, media.page_ordinal)?;
        self.check_quality_claim(edge, &member_id, &member_key)
            .await?;
        let source_claim = identity::file_external_id(&member_id, SOURCE_VARIANT)?;
        let source_key = source_claim.key()?;
        if file.item_id != edge.child
            && (target
                .properties
                .get(EXTERNAL_ID_PROPERTY)
                .is_some_and(|v| v != &source_key)
                || !self
                    .parents_all(file.item_id, ARTIFACT_FILE_RELATION)
                    .await?
                    .is_empty())
        {
            return Err(ConnectError::failed_precondition(
                "source File is already bound",
            ));
        }
        if quality(edge) == Some(QUALITY_VERIFIED)
            && revision(edge) == Some(expected_revision)
            && same_content(current, stored)
        {
            return Ok(PublicationPlan::default());
        }
        if !reading_copy(edge, Some(expected_revision))
            || edge.child != expected_file_id
            || current != expected_file
        {
            return Err(ConnectError::failed_precondition(
                "observed page or revision changed",
            ));
        }

        let mut plan = PublicationPlan::default();
        let evidence = Map::from_iter([
            (QUALITY_KEY.into(), Value::from(QUALITY_VERIFIED)),
            (QUALITY_REVISION_KEY.into(), Value::from(expected_revision)),
        ]);
        let mut ext = edge
            .properties
            .get(facts::EXT_PROPERTY)
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        ext.extend(evidence.clone());
        let mut properties = edge.properties.clone();
        properties.insert(facts::EXT_PROPERTY.into(), Value::Object(ext));
        let mut patch =
            ItemProperties::from([(facts::EXT_PROPERTY.into(), Value::Object(evidence))]);
        let mime = media.mime.as_deref().unwrap_or(&stored.media_type);
        for (old, updated) in [
            (&edge.properties, &mut properties),
            (&artifact.properties, &mut patch),
        ] {
            updated.insert(facts::MEDIA_MIME.into(), mime.into());
            for (key, value) in [
                (facts::WIDTH, media.width),
                (facts::HEIGHT, media.height),
                (facts::DURATION_MS, media.duration_ms),
            ] {
                if let Some(value) = value {
                    updated.insert(key.into(), value.into());
                }
            }
            set_original_name(old, updated, &media.name)?;
        }
        if artifact.summary.title == edge.name && edge.name != media.name {
            plan.mutations.push(ItemMutation::SetTitle {
                item: ItemRef::Id(artifact_id.clone()),
                title: media.name.clone(),
            });
        }
        if same_content(expected_file, stored) {
            // The original File's variant claim is also owned by Management.
            // In-place verification changes neither its identity nor its bytes.
            if edge.name != media.name {
                plan.mutations.push(ItemMutation::SetEdgeName {
                    edge_id: edge.id.clone(),
                    name: media.name.clone(),
                });
            }
            edit_binding(&mut plan, edge, properties)?;
        } else {
            self.ensure_file_claimed(
                &target,
                &source_claim,
                &source_key,
                &BTreeSet::new(),
                true,
                &mut plan.mutations,
            )
            .await?;
            plan.snapshots.insert(target.summary.id, target.properties);
            properties.insert(facts::SOURCE_KEY.into(), member_key.into());
            properties.insert(facts::VARIANT_KEY.into(), SOURCE_VARIANT.into());
            facts::validate_edge_properties(ARTIFACT_FILE_RELATION, &properties)?;
            plan.mutations.push(ItemMutation::Link {
                temp_id: "quality-source".into(),
                parent: ItemRef::Id(artifact_id.clone()),
                child: ItemRef::Id(file.item_id.into()),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: edge.types.clone(),
                name: media.name.clone(),
                properties,
                order: ItemOrderTarget::Before {
                    edge_id: edge.id.clone(),
                },
            });
            // Retire only this assertion. The File and its bytes remain live.
            plan.mutations.push(ItemMutation::Unlink {
                edge_id: edge.id.clone(),
            });
        }
        update_properties(&artifact, patch, &mut plan.mutations)?;
        plan.snapshots
            .insert(artifact.summary.id, artifact.properties);
        Ok(plan)
    }
}
