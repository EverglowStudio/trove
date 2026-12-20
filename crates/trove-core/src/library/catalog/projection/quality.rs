//! One member, one visible page. A verified replacement is conditional on a
//! previously observed File, unlike a normal additive variant publication.

use super::*;
use crate::library::{ItemEdge, ItemEntry};
use members::{edge_is_preferred, edge_variant_key};
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

pub const QUALITY_KEY: &str = "quality";
pub const QUALITY_REVISION_KEY: &str = "quality_revision";
pub const QUALITY_DIRECT: &str = "direct";
pub const QUALITY_VERIFIED: &str = "verified";
pub const RESIZED_VARIANT: &str = "resized";
pub const SOURCE_VARIANT: &str = "source";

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

/// Do this before updating the Artifact, its locations or any binding.
/// A normal scan never authorizes replacing a pre-existing page, even if
/// its default variant is indistinguishable from a local import.
pub(super) fn skip_replay(
    media: &PublicMedia,
    variant: &str,
    entries: &[ItemEntry],
    file: &Item,
) -> Result<bool, ConnectError> {
    if media.role.unwrap_or(MediaRole::Primary) != MediaRole::Primary {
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
    for entry in entries {
        let Some(edge) = &entry.edge else { continue };
        if !primary(edge) {
            continue;
        }
        let current = edge_variant_key(edge);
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
            return Ok(matches!(
                variant,
                facts::DEFAULT_VARIANT_KEY | RESIZED_VARIANT | SOURCE_VARIANT
            ));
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
        if quality(edge) == Some(QUALITY_DIRECT) && variant == facts::DEFAULT_VARIANT_KEY {
            return Ok(true);
        }
    }
    Ok(false)
}

impl Catalog<'_> {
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
        let Some(MemberIdentity::Platform(member)) =
            public.member_identity(provider, scope.clone())?
        else {
            return Err(ConnectError::invalid_argument(
                "quality upgrade requires a platform member",
            ));
        };
        let member_id = MemberIdentity::Platform(member).external_id()?;
        let media = public.0.media.as_ref().expect("platform member has media");
        let evidence = media
            .ext
            .as_ref()
            .ok_or_else(|| ConnectError::invalid_argument("missing quality evidence"))?;
        if public.variant_key() != SOURCE_VARIANT
            || media.is_preferred != Some(true)
            || media.role.unwrap_or(MediaRole::Primary) != MediaRole::Primary
            || evidence.get(QUALITY_KEY).and_then(Value::as_str) != Some(QUALITY_VERIFIED)
            || expected_revision.trim().is_empty()
            || evidence.get(QUALITY_REVISION_KEY).and_then(Value::as_str) != Some(expected_revision)
        {
            return Err(ConnectError::invalid_argument(
                "invalid verified source or revision",
            ));
        }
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
        let parents = self
            .parents_all(artifact_id, WORK_ARTIFACT_RELATION)
            .await?;
        if !matches!(parents.as_slice(), [parent] if parent.item.alive
            && parent.edge.as_ref().and_then(|e| e.properties.get(SOURCE_PROPERTY)).and_then(Value::as_str) == Some(provider)
            && self.lookup_work_id_by_key(&work_key).await?.as_ref() == Some(&parent.item.id))
        {
            return Err(ConnectError::failed_precondition(
                "quality member Work changed",
            ));
        }

        let bindings = self.publication_bindings(artifact_id).await?;
        let mut pages = bindings
            .iter()
            .filter_map(|entry| entry.edge.as_ref())
            .filter(|edge| {
                primary(edge) || edge_is_preferred(edge) || edge_variant_key(edge) == SOURCE_VARIANT
            });
        let Some(edge) = pages.next() else {
            return Err(ConnectError::failed_precondition(
                "quality binding is unavailable",
            ));
        };
        if pages.next().is_some()
            || !edge.alive
            || !edge.visible
            || !primary(edge)
            || !edge_is_preferred(edge)
            || edge.properties.get(SOURCE_PROPERTY).and_then(Value::as_str) != Some(provider)
            || edge
                .properties
                .get(facts::SOURCE_KEY)
                .and_then(Value::as_str)
                != Some(&member_id.key()?)
            || media
                .page_ordinal
                .zip(
                    edge.properties
                        .get(facts::PAGE_ORDINAL)
                        .and_then(Value::as_i64),
                )
                .is_some_and(|(a, b)| a != b)
        {
            return Err(ConnectError::failed_precondition(
                "conflicting page binding",
            ));
        }
        let current = self.get(edge.child.clone()).await?;
        let variant = edge_variant_key(edge);
        let claim = identity::file_external_id(&member_id, variant)?;
        if !current.summary.alive
            || current.summary.kind != ItemContentKind::File
            || current
                .properties
                .get(EXTERNAL_ID_PROPERTY)
                .and_then(Value::as_str)
                != Some(&claim.key()?)
            || self
                .lookup(Some(FILE_TYPE.into()), claim, String::new(), 2)
                .await?
                .entries
                .len()
                != 1
            || self
                .parents_all(&edge.child, ARTIFACT_FILE_RELATION)
                .await?
                .len()
                != 1
        {
            return Err(ConnectError::failed_precondition(
                "conflicting page File claim",
            ));
        }
        if quality(edge) == Some(QUALITY_VERIFIED)
            && revision(edge) == Some(expected_revision)
            && current
                .summary
                .file
                .as_ref()
                .is_some_and(|v| same_content(v, stored))
        {
            return Ok(PublicationPlan::default());
        }
        let direct = variant == RESIZED_VARIANT
            && quality(edge) == Some(QUALITY_DIRECT)
            && revision(edge) == Some(expected_revision);
        let unmarked = variant == facts::DEFAULT_VARIANT_KEY
            && ext_field(&edge.properties, QUALITY_KEY).is_none()
            && ext_field(&edge.properties, QUALITY_REVISION_KEY).is_none();
        if !(direct || unmarked)
            || edge.child != expected_file_id
            || current.summary.file.as_ref() != Some(expected_file)
        {
            return Err(ConnectError::failed_precondition(
                "observed page or revision changed",
            ));
        }

        let mut plan = PublicationPlan::default();
        let mut properties = edge.properties.clone();
        let mut ext = properties
            .get(facts::EXT_PROPERTY)
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        ext.extend(evidence.clone());
        facts::validate_ext(&ext)?;
        let mut patch =
            ItemProperties::from([(facts::EXT_PROPERTY.into(), Value::Object(evidence.clone()))]);
        if same_content(expected_file, stored) {
            // The original File's variant claim is also owned by Management.
            // In-place verification changes neither its identity nor its bytes.
            plan.snapshots
                .insert(edge.id.clone(), edge.properties.clone());
            plan.mutations.push(ItemMutation::EditEdgeProperties {
                edge_id: edge.id.clone(),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: vec![],
                    key: facts::EXT_PROPERTY.into(),
                    value: ItemPropertyValue::Json(Value::Object(ext)),
                }],
            });
        } else {
            if !self
                .parents_all(file.item_id, ARTIFACT_FILE_RELATION)
                .await?
                .is_empty()
            {
                return Err(ConnectError::failed_precondition(
                    "source File is already bound",
                ));
            }
            let source_claim = identity::file_external_id(&member_id, SOURCE_VARIANT)?;
            self.ensure_file_claimed(
                &target,
                &source_claim,
                &source_claim.key()?,
                &BTreeSet::new(),
                true,
                &mut plan.mutations,
            )
            .await?;
            plan.snapshots.insert(target.summary.id, target.properties);
            properties.insert(facts::EXT_PROPERTY.into(), Value::Object(ext));
            properties.insert(facts::VARIANT_KEY.into(), SOURCE_VARIANT.into());
            let mime = media.mime.as_deref().unwrap_or(&stored.media_type);
            for props in [&mut properties, &mut patch] {
                props.insert(facts::MEDIA_MIME.into(), mime.into());
                if let Some(width) = media.width {
                    props.insert(facts::WIDTH.into(), width.into());
                }
                if let Some(height) = media.height {
                    props.insert(facts::HEIGHT.into(), height.into());
                }
            }
            for (old, updated) in [
                (&edge.properties, &mut properties),
                (&artifact.properties, &mut patch),
            ] {
                if let Some(mut presentation) = old.get(facts::PRESENTATION_FACTS).cloned() {
                    presentation["original_name"] = media.name.clone().into();
                    updated.insert(facts::PRESENTATION_FACTS.into(), presentation);
                }
            }
            if artifact.summary.title == edge.name {
                plan.mutations.push(ItemMutation::SetTitle {
                    item: ItemRef::Id(artifact_id.clone()),
                    title: media.name.clone(),
                });
            }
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
