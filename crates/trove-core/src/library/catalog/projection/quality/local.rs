//! Reconcile two live representations using the host's exact archive evidence.

use super::*;

fn image_page(properties: &ItemProperties) -> Option<(&str, &str, i64)> {
    if properties.get(facts::MEDIA_ROLE)? != "primary"
        || properties.get(facts::MEDIA_KIND)? != "image"
    {
        return None;
    }
    let presentation = properties.get(facts::PRESENTATION_FACTS)?;
    Some((
        presentation.get("provider_work_id")?.as_str()?,
        presentation.get("provider_file_id")?.as_str()?,
        properties
            .get(facts::PAGE_ORDINAL)?
            .as_i64()
            .filter(|n| *n > 0)?,
    ))
}

fn archive_evidence(properties: &ItemProperties) -> Result<Value, ConnectError> {
    let mut ext = properties
        .get(facts::EXT_PROPERTY)
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    // A revision observed on the direct copy cannot attest to the archive.
    ext.remove(QUALITY_REVISION_KEY);
    ext.insert(QUALITY_KEY.into(), QUALITY_ARCHIVE.into());
    facts::validate_ext(&ext)?;
    Ok(Value::Object(ext))
}

impl Catalog<'_> {
    /// The host must capture `version` before proving the member, original
    /// ordinal, archive bytes, direct provenance and deletion exclusions.
    /// Repeat those checks after a version conflict.
    pub async fn prefer_local_quality_at(
        &self,
        provider: &str,
        artifact_id: &str,
        archive_file_id: &str,
        archive_file: &ItemFile,
        version: ItemVersion,
    ) -> Result<(), ConnectError> {
        let provider = publication_provider(provider);
        let artifact = self.library.get(artifact_id.into()).await?;
        let page @ (work_id, media_id, _) = image_page(&artifact.properties)
            .ok_or_else(|| ConnectError::failed_precondition("missing local page identity"))?;
        let namespace = identity::canonical_entity_namespace(provider, &AccountScope::Shared)?;
        let work = ExternalId {
            namespace: namespace.clone(),
            value: work_id.into(),
        };
        let member = MemberIdentity::platform(
            provider,
            AccountScope::Shared,
            work.clone(),
            ExternalId {
                namespace,
                value: media_id.into(),
            },
        )
        .external_id()?;
        let member_key = member.key()?;
        let artifacts = self
            .lookup(Some(ARTIFACT_TYPE.into()), member.clone(), String::new(), 2)
            .await?;
        if !artifact.summary.alive
            || artifact.summary.kind != ItemContentKind::Metadata
            || artifact
                .properties
                .get(facts::SOURCE_KEY)
                .and_then(Value::as_str)
                != Some(&member_key)
            || !matches!(artifacts.entries.as_slice(), [entry] if entry.item.id == artifact_id)
        {
            return Err(ConnectError::failed_precondition(
                "local quality member changed",
            ));
        }
        self.check_quality_work(provider, artifact_id, &work.key()?)
            .await?;

        let bindings = self.publication_bindings(artifact_id).await?;
        let mut pages = bindings.iter().filter_map(|entry| {
            let edge = entry.edge.as_ref()?;
            (primary(edge) || edge_is_preferred(edge)).then_some((edge, &entry.item))
        });
        let (Some(first), Some(second), None) = (pages.next(), pages.next(), pages.next()) else {
            return Err(ConnectError::failed_precondition(
                "expected two page bindings",
            ));
        };
        let ((archive, stored), (reading, current)) = if first.0.child == archive_file_id {
            (first, second)
        } else {
            (second, first)
        };
        if archive.child != archive_file_id
            || reading.child == archive_file_id
            || !stored.alive
            || stored.kind != ItemContentKind::File
            || stored.file.as_ref() != Some(archive_file)
            || archive_file.size == 0
            || !archive.alive
            || !archive.visible
            || !archive
                .properties
                .get(SOURCE_PROPERTY)
                .and_then(Value::as_str)
                .is_some_and(|source| {
                    identity::is_local_provider(source)
                        || identity::providers_equivalent(source, provider)
                })
            || !unmarked(archive)
            || !current.alive
            || current.kind != ItemContentKind::File
            || current.file.as_ref().is_none_or(|file| file.size == 0)
            || !published_by(reading, provider)
            || !reading_copy(reading, None)
            || image_page(&reading.properties) != Some(page)
            || image_page(&archive.properties) != Some(page)
        {
            return Err(ConnectError::failed_precondition(
                "conflicting local page bindings",
            ));
        }
        for edge in [reading, archive] {
            self.check_quality_claim(edge, &member, &member_key).await?;
        }
        archive_plan(artifact, reading, archive, archive_file)?
            .apply(self.library, "prefer-local-quality", version)
            .await?;
        Ok(())
    }
}

fn archive_plan(
    artifact: Item,
    reading: &ItemEdge,
    archive: &ItemEdge,
    archive_file: &ItemFile,
) -> Result<PublicationPlan, ConnectError> {
    let mut plan = PublicationPlan::default();
    let artifact_id = &artifact.summary.id;
    let mut properties = archive.properties.clone();
    properties.insert(facts::IS_PREFERRED.into(), true.into());
    properties.insert(
        facts::EXT_PROPERTY.into(),
        archive_evidence(&archive.properties)?,
    );
    edit_binding(&mut plan, archive, properties)?;
    // Retire just the assertion. The File and its original claim stay live.
    plan.mutations.push(ItemMutation::Unlink {
        edge_id: reading.id.clone(),
    });

    plan.mutations.push(ItemMutation::EditProperties {
        item: ItemRef::Id(artifact_id.clone()),
        mutations: vec![ItemPropertyMutation::MapSet {
            path: vec![],
            key: facts::EXT_PROPERTY.into(),
            value: ItemPropertyValue::Json(archive_evidence(&artifact.properties)?),
        }],
    });
    let mut patch = ItemProperties::new();
    for key in [
        facts::MEDIA_MIME,
        facts::WIDTH,
        facts::HEIGHT,
        facts::DURATION_MS,
    ] {
        if let Some(value) = archive.properties.get(key) {
            patch.insert(key.into(), value.clone());
        } else if key == facts::MEDIA_MIME {
            patch.insert(key.into(), archive_file.media_type.clone().into());
        } else if artifact.properties.contains_key(key) {
            plan.mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Id(artifact_id.clone()),
                key: key.into(),
                value: None,
            });
        }
    }
    set_original_name(&artifact.properties, &mut patch, &archive.name)?;
    if artifact.summary.title == reading.name && archive.name != reading.name {
        plan.mutations.push(ItemMutation::SetTitle {
            item: ItemRef::Id(artifact_id.clone()),
            title: archive.name.clone(),
        });
    }
    update_properties(&artifact, patch, &mut plan.mutations)?;
    plan.snapshots
        .insert(artifact.summary.id, artifact.properties);
    Ok(plan)
}
