//! Directed Work references. Unresolved targets are exact, scoped secondary
//! keys on the source. Never synthesize a Work from a reference.
use super::*;

pub const WORK_REFERENCES_PROPERTY: &str = "trove:work_references";
pub const PENDING_REPLY_PROPERTY: &str = "trove:pending_reply";
pub const PENDING_QUOTE_PROPERTY: &str = "trove:pending_quote";

/// Provider-owned identifiers, relative to the Work's scoped namespace.
/// Omission carries no evidence. In particular a conversation is not a parent.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkReferences {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub conversation_id: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub reply_to: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub reply_author: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub quotes: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub quote_author: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub author_id: Option<String>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub is_reply: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub is_quote: Option<bool>,
}

fn parts(value: &str) -> Result<(&str, &str), ConnectError> {
    let invalid = || ConnectError::invalid_argument("invalid work reference identity");
    nonempty(value, 2048, "work reference")?;
    facts::validate_public_text(value, "work reference")?;
    let mut fields = value.split(':');
    let domain = fields.next().ok_or_else(invalid)?;
    let kind = fields.next().ok_or_else(invalid)?;
    if fields.next().is_none()
        || value.split(':').any(|field| {
            field.is_empty()
                || !field
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._~-".contains(&c))
        })
    {
        return Err(invalid());
    }
    Ok((domain, kind))
}

impl WorkReferences {
    fn targets(&self) -> [(&'static str, &'static str, Option<&str>); 2] {
        [
            ("reply_to", PENDING_REPLY_PROPERTY, self.reply_to.as_deref()),
            ("quotes", PENDING_QUOTE_PROPERTY, self.quotes.as_deref()),
        ]
    }

    pub(super) fn validate(&self, work: &ExternalId) -> Result<(), ConnectError> {
        let (domain, kind) = parts(&work.value)?;
        let namespace = work.namespace.split(':').next().unwrap_or_default();
        if domain != canonical_provider_slug(namespace)? {
            return Err(ConnectError::invalid_argument(
                "reference domain differs from work namespace",
            ));
        }
        for id in [&self.conversation_id, &self.reply_to, &self.quotes]
            .into_iter()
            .flatten()
        {
            if parts(id)? != (domain, kind) {
                return Err(ConnectError::invalid_argument(
                    "reference target outside work domain",
                ));
            }
        }
        for id in [&self.author_id, &self.reply_author, &self.quote_author]
            .into_iter()
            .flatten()
        {
            let (author_domain, author_kind) = parts(id)?;
            if author_domain != domain || author_kind == kind {
                return Err(ConnectError::invalid_argument(
                    "invalid reference author domain",
                ));
            }
        }
        if self
            .targets()
            .iter()
            .any(|(_, _, id)| *id == Some(work.value.as_str()))
            || (self.is_reply == Some(false)
                && (self.reply_to.is_some() || self.reply_author.is_some()))
            || (self.is_quote == Some(false)
                && (self.quotes.is_some() || self.quote_author.is_some()))
        {
            return Err(ConnectError::invalid_argument(
                "inconsistent work references",
            ));
        }
        Ok(())
    }

    /// Read only the typed property. Arbitrary extension and sidecar keys cannot
    /// create catalog edges.
    pub fn from_properties(properties: &ItemProperties) -> Result<Option<Self>, ConnectError> {
        properties
            .get(WORK_REFERENCES_PROPERTY)
            .map(|value| {
                serde_json::from_value(value.clone()).map_err(|_| {
                    ConnectError::failed_precondition("invalid stored work references")
                })
            })
            .transpose()
    }

    fn merge(&mut self, patch: &Self) -> Result<(), ConnectError> {
        for (current, incoming) in [
            (&mut self.author_id, &patch.author_id),
            (&mut self.conversation_id, &patch.conversation_id),
            (&mut self.reply_to, &patch.reply_to),
            (&mut self.reply_author, &patch.reply_author),
            (&mut self.quotes, &patch.quotes),
            (&mut self.quote_author, &patch.quote_author),
        ] {
            if let Some(id) = incoming {
                if current.as_ref().is_some_and(|old| old != id) {
                    return Err(ConnectError::failed_precondition(
                        "conflicting work reference identities",
                    ));
                }
                *current = Some(id.clone());
            }
        }
        // Positive evidence wins over a sparse negative observation.
        self.is_reply = self.is_reply.max(patch.is_reply);
        self.is_quote = self.is_quote.max(patch.is_quote);
        if self.reply_to.is_some() || self.reply_author.is_some() {
            self.is_reply = Some(true);
        }
        if self.quotes.is_some() || self.quote_author.is_some() {
            self.is_quote = Some(true);
        }
        Ok(())
    }
}

impl PublicationMetadata {
    pub fn work_references(&self) -> Option<&WorkReferences> {
        self.0.work.references.as_ref()
    }
}

impl Catalog<'_> {
    async fn reference_work(&self, id: &ExternalId) -> Result<Option<String>, ConnectError> {
        let matches = self
            .lookup(Some(WORK_TYPE.into()), id.clone(), String::new(), 2)
            .await?;
        match matches.entries.as_slice() {
            [] => Ok(None),
            [one] => Ok(Some(one.item.id.clone())),
            _ => Err(ConnectError::failed_precondition(
                "ambiguous reference work identity",
            )),
        }
    }

    pub(super) async fn plan_work_references(
        &self,
        provider: &str,
        work: &ItemRef,
        id: &ExternalId,
        incoming: Option<&WorkReferences>,
        plan: &mut PublicationPlan,
    ) -> Result<(), ConnectError> {
        self.plan_outgoing_references(provider, work, id, incoming, plan)
            .await?;
        // Only canonical external IDs can be targets. Do not probe unrelated publications.
        if !id
            .value
            .starts_with(&format!("{}:", canonical_provider_slug(provider)?))
            || id.value.matches(':').count() < 2
        {
            return Ok(());
        }
        self.resolve_pending_references(provider, work, id, plan)
            .await
    }

    async fn plan_outgoing_references(
        &self,
        provider: &str,
        work: &ItemRef,
        id: &ExternalId,
        incoming: Option<&WorkReferences>,
        plan: &mut PublicationPlan,
    ) -> Result<(), ConnectError> {
        let current = match work {
            ItemRef::Id(key) => plan.snapshots.get(key),
            ItemRef::Temp(_) => None,
        };
        let stored = current
            .map(WorkReferences::from_properties)
            .transpose()?
            .flatten();
        if incoming.is_some() || stored.is_some() {
            let mut refs = stored.unwrap_or_default();
            if let Some(patch) = incoming {
                patch.validate(id)?;
                refs.merge(patch)?;
            }
            refs.validate(id)?;
            let mut properties = ItemProperties::new();
            properties.insert(WORK_REFERENCES_PROPERTY.into(), serde_json::json!(refs));
            for (kind, key, target) in refs.targets() {
                let Some(value) = target else { continue };
                let other = ExternalId {
                    namespace: id.namespace.clone(),
                    value: value.to_owned(),
                };
                if let Some(found) = self.reference_work(&other).await? {
                    self.publication_edge(
                        RELATED_WORK_RELATION,
                        work,
                        &ItemRef::Id(found),
                        provider,
                        EdgePresentation::RelatedWork(kind),
                        &mut plan.mutations,
                    )
                    .await?;
                    if current.is_some_and(|props| props.contains_key(key)) {
                        plan.mutations.push(ItemMutation::SetProperty {
                            item: work.clone(),
                            key: key.into(),
                            value: None,
                        });
                    }
                } else {
                    properties.insert(key.into(), other.key()?.into());
                }
            }
            facts::validate_public_properties(&properties)?;
            match work {
                ItemRef::Temp(temp) => {
                    let created = plan
                        .mutations
                        .iter_mut()
                        .find_map(|m| match m {
                            ItemMutation::Create {
                                temp_id,
                                properties,
                                ..
                            } if temp_id == temp => Some(properties),
                            _ => None,
                        })
                        .ok_or_else(|| ConnectError::internal("missing work creation"))?;
                    created.extend(properties);
                }
                ItemRef::Id(_) => {
                    for (key, value) in properties {
                        if current.and_then(|props| props.get(&key)) != Some(&value) {
                            plan.mutations.push(ItemMutation::SetProperty {
                                item: work.clone(),
                                key,
                                value: Some(value),
                            });
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn resolve_pending_references(
        &self,
        provider: &str,
        work: &ItemRef,
        id: &ExternalId,
        plan: &mut PublicationPlan,
    ) -> Result<(), ConnectError> {
        let target = id.key()?;
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::Or {
                predicates: [PENDING_REPLY_PROPERTY, PENDING_QUOTE_PROPERTY]
                    .into_iter()
                    .map(|key| {
                        ItemFilter {
                            types: vec![WORK_TYPE.into()],
                            properties: vec![equal(key, ItemScalar::String(target.clone()))],
                        }
                        .into()
                    })
                    .collect(),
            },
            order: vec![],
        };
        let mut after = String::new();
        loop {
            let page = self
                .library
                .query(query.clone(), after.clone(), 128)
                .await?;
            for entry in page.entries {
                let source = self.library.get(entry.item.id.clone()).await?;
                let props = source.properties;
                let Some(refs) = WorkReferences::from_properties(&props)? else {
                    continue;
                };
                let Some(raw) = props.get(EXTERNAL_ID_PROPERTY).and_then(Value::as_str) else {
                    continue;
                };
                let source_key = ExternalId::from_key(raw)?;
                if source_key.namespace != id.namespace || source_key == *id {
                    continue;
                }
                refs.validate(&source_key)?;
                let source_ref = ItemRef::Id(entry.item.id.clone());
                let start = plan.mutations.len();
                for (kind, key, value) in refs.targets() {
                    if props.get(key).and_then(Value::as_str) == Some(target.as_str())
                        && value == Some(id.value.as_str())
                    {
                        self.publication_edge(
                            RELATED_WORK_RELATION,
                            &source_ref,
                            work,
                            provider,
                            EdgePresentation::RelatedWork(kind),
                            &mut plan.mutations,
                        )
                        .await?;
                        plan.mutations.push(ItemMutation::SetProperty {
                            item: source_ref.clone(),
                            key: key.into(),
                            value: None,
                        });
                    }
                }
                // Each link and clearing its pending key commit together even for high fan-in.
                plan.snapshots.insert(entry.item.id, props);
                plan.finish_unit(start);
            }
            if !page.has_more {
                break;
            }
            if page.through.is_empty() || page.through == after {
                return Err(ConnectError::internal(
                    "reference pagination did not advance",
                ));
            }
            after = page.through;
        }
        Ok(())
    }

    /// Plan extra mutations for an explicit provider assertion. Pass the live
    /// Work snapshot and apply under its graph version. The caller authorizes
    /// the assertion and any user override of ext.references locks. Both shared
    /// and account-scoped Works resolve only within their exact namespace.
    pub async fn provider_reference_mutations(
        &self,
        work_id: &str,
        props: &ItemProperties,
        value: &Value,
        provider: &str,
    ) -> Result<Vec<ItemMutation>, ConnectError> {
        let work = self.get(work_id.into()).await?;
        if !work.summary.alive || !work.summary.types.iter().any(|ty| ty == WORK_TYPE) {
            return Err(ConnectError::invalid_argument(
                "reference assertion requires a live work",
            ));
        }
        if work.properties != *props {
            return Err(ConnectError::aborted("reference work snapshot changed"));
        }
        self.reference_patch_mutations(work_id, props, value, provider, None)
            .await
    }

    pub(super) async fn reference_patch_mutations(
        &self,
        work_id: &str,
        props: &ItemProperties,
        value: &Value,
        provider: &str,
        lookup_prefix: Option<&str>,
    ) -> Result<Vec<ItemMutation>, ConnectError> {
        let provider = identity::canonical_publication_provider(provider)?;
        let id = ExternalId::from_key(
            props
                .get(EXTERNAL_ID_PROPERTY)
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ConnectError::invalid_argument("reference patch requires work identity")
                })?,
        )?;
        identity::validate_authorized_namespace(&provider, &AccountScope::Shared, &id.namespace)?;
        if canonical_provider_slug(id.namespace.split(':').next().unwrap_or_default())?
            != canonical_provider_slug(&provider)?
            || props
                .get(PUBLICATION_PROVIDER)
                .and_then(Value::as_str)
                .map(identity::canonical_publication_provider)
                .transpose()?
                .is_some_and(|stored| stored != provider)
        {
            return Err(ConnectError::invalid_argument(
                "reference provider differs from work publisher",
            ));
        }
        let refs = serde_json::from_value::<WorkReferences>(value.clone())
            .map_err(|_| ConnectError::invalid_argument("invalid reference patch"))?;
        let mut plan = PublicationPlan::default();
        plan.snapshots.insert(work_id.into(), props.clone());
        self.plan_outgoing_references(
            &provider,
            &ItemRef::Id(work_id.into()),
            &id,
            Some(&refs),
            &mut plan,
        )
        .await?;
        // Keep temporary IDs stable across dry-run and execution, and disjoint
        // across works, assertion sources and split lookup batches.
        for mutation in &mut plan.mutations {
            if let ItemMutation::Link {
                temp_id,
                child,
                properties,
                ..
            } = mutation
            {
                let payload = serde_json::to_vec(&(
                    lookup_prefix,
                    work_id,
                    child,
                    &provider,
                    properties.get(RELATION_KIND_PROPERTY),
                ))
                .map_err(|_| ConnectError::internal("invalid reference link identity"))?;
                *temp_id = format!("work-ref-{}", blake3::hash(&payload));
            }
        }
        Ok(plan.mutations)
    }

    /// Augment an existing work without republishing the work or any file.
    /// Returns false when no change is required. Missing works are never created.
    pub async fn augment_work_references(
        &self,
        provider: &str,
        account_scope: Option<&str>,
        work_external_id: &ExternalId,
        references: &WorkReferences,
    ) -> Result<bool, ConnectError> {
        let provider = publication_provider(provider);
        let scope = AccountScope::from_optional(account_scope)?;
        let id = identity::scoped_work_external_id(provider, &scope, work_external_id)?;
        references.validate(&id)?;
        if parts(&id.value)?.0 != canonical_provider_slug(provider)? {
            return Err(ConnectError::invalid_argument(
                "reference domain differs from provider",
            ));
        }
        for retry in 0..=MAX_PROJECTION_CAS_RETRIES {
            let version = self.library.state().await?.applied_version;
            let key = self
                .reference_work(&id)
                .await?
                .ok_or_else(|| ConnectError::not_found("missing reference source work"))?;
            let source = self.get(key.clone()).await?;
            let locked = facts::read_locked_fields(&source);
            if facts::is_field_locked(&locked, "ext.references") {
                return Ok(false);
            }
            let mut plan = PublicationPlan::default();
            plan.snapshots.insert(key.clone(), source.properties);
            self.plan_work_references(
                provider,
                &ItemRef::Id(key),
                &id,
                Some(references),
                &mut plan,
            )
            .await?;
            let changed = !plan.is_empty();
            match plan.apply(self.library, "work-references", version).await {
                Ok(_) => return Ok(changed),
                Err(error)
                    if error.code == ErrorCode::Aborted && retry < MAX_PROJECTION_CAS_RETRIES =>
                {
                    projection_cas_backoff(retry).await
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("bounded retries")
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use serde_json::json;

    fn metadata(id: u32, refs: Value) -> Result<PublicationMetadata, ConnectError> {
        let mut work = json!({"external_id":{"namespace":"trove.alpha","value":format!("alpha:post:{id}")}, "title":format!("Title {id}")});
        if !refs.is_null() {
            work["references"] = refs;
        }
        PublicationMetadata::parse(&serde_json::to_vec(&json!({"work":work})).unwrap())
    }

    async fn publish(catalog: &Catalog<'_>, scope: &str, id: u32, refs: Value) -> String {
        catalog
            .project_work_metadata(
                "trove.alpha",
                None,
                Some(scope),
                &metadata(id, refs).unwrap(),
            )
            .await
            .unwrap()
    }

    async fn edges(catalog: &Catalog<'_>, id: &str) -> Vec<(String, String)> {
        let mut result: Vec<_> = catalog
            .children_all(id, RELATED_WORK_RELATION)
            .await
            .unwrap()
            .into_iter()
            .map(|e| {
                (
                    e.edge.unwrap().properties[RELATION_KIND_PROPERTY]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                    e.item.id,
                )
            })
            .collect();
        result.sort();
        result
    }

    #[test]
    fn rejects_cross_domain_noncanonical_and_contradictory_references() {
        for refs in [
            json!({"quotes":"other:post:1"}),
            json!({"conversation_id":"alpha:user:1"}),
            json!({"reply_to":"alpha:post:2"}),
            json!({"reply_to":"alpha:post:1","is_reply":false}),
            json!({"quote_author":"other:user:1"}),
            json!({"author_id":"alpha:post:1"}),
            json!({"quotes":null}),
            json!({"is_reply":1}),
            json!({"unknown":"bad"}),
            json!({"reply_to":"alpha:post: 1"}),
            json!({"reply_to":"alpha:post:"}),
            json!({"author_id":"alpha:user:https://example.org"}),
        ] {
            assert!(metadata(2, refs.clone()).is_err(), "{refs}");
        }
    }

    #[tokio::test]
    async fn work_assertions_are_independent_per_source_and_kind() {
        let owner = weft_core::service::Owner::open("sqlite::memory:")
            .await
            .unwrap();
        let lib = Library::local(owner.clone(), "work-assertions");
        let catalog = lib.catalog();
        catalog.initialize().await.unwrap();
        let target = publish(&catalog, "alice", 1, Value::Null).await;
        let source = publish(&catalog, "alice", 2, Value::Null).await;
        for (kind, origin) in [
            ("reply_to", "manual"),
            ("quotes", "manual"),
            ("quotes", "archive"),
        ] {
            catalog
                .link(
                    format!("seed-{kind}-{origin}"),
                    RELATED_WORK_RELATION.into(),
                    source.clone(),
                    target.clone(),
                    Assertion {
                        source: origin.into(),
                        confirmed: true,
                        role: None,
                        properties: [(RELATION_KIND_PROPERTY.into(), kind.into())].into(),
                    },
                )
                .await
                .unwrap();
        }
        let refs = json!({"reply_to":"alpha:post:1", "quotes":"alpha:post:1"});
        for _ in 0..2 {
            assert_eq!(publish(&catalog, "alice", 2, refs.clone()).await, source);
            let mut assertions = Vec::new();
            for entry in catalog
                .children_all(&source, RELATED_WORK_RELATION)
                .await
                .unwrap()
            {
                assert_eq!(entry.item.id, target);
                let props = entry.edge.unwrap().properties;
                assertions.push((
                    props[RELATION_KIND_PROPERTY].as_str().unwrap().to_owned(),
                    props[SOURCE_PROPERTY].as_str().unwrap().to_owned(),
                    props[CONFIRMED_PROPERTY].as_bool().unwrap(),
                ));
            }
            assertions.sort();
            assert_eq!(
                assertions,
                vec![
                    ("quotes".into(), "archive".into(), true),
                    ("quotes".into(), "manual".into(), true),
                    ("quotes".into(), "trove.alpha".into(), false),
                    ("reply_to".into(), "manual".into(), true),
                    ("reply_to".into(), "trove.alpha".into(), false),
                ]
            );
        }
    }

    #[tokio::test]
    async fn late_target_resolves_both_kinds_once_only_within_scope() {
        let owner = weft_core::service::Owner::open("sqlite::memory:")
            .await
            .unwrap();
        let lib = Library::local(owner.clone(), "late-work");
        let catalog = lib.catalog();
        catalog.initialize().await.unwrap();
        let refs = json!({"conversation_id":"alpha:post:1","reply_to":"alpha:post:2","quotes":"alpha:post:2","author_id":"alpha:user-id:4","reply_author":"alpha:user-id:4"});
        let source = publish(&catalog, "alice", 3, refs.clone()).await;
        let source_item = catalog.get(source.clone()).await.unwrap();
        assert!(source_item.properties.contains_key(PENDING_REPLY_PROPERTY));
        assert!(source_item.properties.contains_key(PENDING_QUOTE_PROPERTY));
        publish(&catalog, "alice", 1, Value::Null).await;
        publish(&catalog, "bob", 2, Value::Null).await;
        assert!(edges(&catalog, &source).await.is_empty());
        let target = publish(&catalog, "alice", 2, Value::Null).await;
        assert_eq!(publish(&catalog, "alice", 3, refs).await, source);
        publish(
            &catalog,
            "alice",
            3,
            json!({"quote_author":"alpha:user-id:5"}),
        )
        .await;
        publish(&catalog, "alice", 2, Value::Null).await;
        let source_item = catalog.get(source.clone()).await.unwrap();
        assert!(!source_item.properties.contains_key(PENDING_REPLY_PROPERTY));
        assert!(!source_item.properties.contains_key(PENDING_QUOTE_PROPERTY));
        let stored = WorkReferences::from_properties(&source_item.properties)
            .unwrap()
            .unwrap();
        assert_eq!(stored.author_id, stored.reply_author);
        assert_eq!(stored.is_quote, Some(true));
        assert_eq!(stored.quote_author.as_deref(), Some("alpha:user-id:5"));
        assert_eq!(
            edges(&catalog, &source).await,
            vec![
                ("quotes".into(), target.clone()),
                ("reply_to".into(), target)
            ]
        );
    }

    #[tokio::test]
    async fn media_projection_preserves_references_across_sparse_refreshes() {
        let owner = weft_core::service::Owner::open("sqlite::memory:")
            .await
            .unwrap();
        let lib = Library::local(owner.clone(), "media-work");
        let catalog = lib.catalog();
        catalog.initialize().await.unwrap();
        let target = publish(&catalog, "alice", 1, Value::Null).await;
        let created = lib
            .apply(
                "seed-file".into(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "image.jpg".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: "12".repeat(32),
                        size: 1234,
                        media_type: "image/jpeg".into(),
                    }),
                }],
            )
            .await
            .unwrap();
        let public = PublicationMetadata::parse(&serde_json::to_vec(&json!({
            "work":{"external_id":{"namespace":"trove.alpha","value":"alpha:post:2"},"title":"Title 2",
                "references":{"quotes":"alpha:post:1","is_reply":false}},
            "media":{"external_id":{"namespace":"trove.alpha","value":"alpha:post:2:image:1"},
                "name":"image.jpg","kind":"image","mime":"image/jpeg"}
        })).unwrap()).unwrap();
        catalog
            .project_metadata(
                "trove.alpha",
                PublishedFile {
                    item_id: &created.created_items["file"],
                    account_scope: Some("alice"),
                    ..Default::default()
                },
                &public,
            )
            .await
            .unwrap();
        let id = publish(&catalog, "alice", 2, Value::Null).await;
        assert_eq!(edges(&catalog, &id).await, vec![("quotes".into(), target)]);
        let props = catalog.get(id.clone()).await.unwrap().properties;
        assert_eq!(props[WORK_REFERENCES_PROPERTY]["is_reply"], false);
        assert_eq!(
            catalog
                .children_all(&id, WORK_ARTIFACT_RELATION)
                .await
                .unwrap()
                .len(),
            1
        );
        let conflict = metadata(2, json!({"quotes":"alpha:post:4"})).unwrap();
        assert_eq!(
            catalog
                .project_work_metadata("trove.alpha", None, Some("alice"), &conflict)
                .await
                .unwrap_err()
                .code,
            ErrorCode::FailedPrecondition
        );
    }

    #[tokio::test]
    async fn explicit_and_lookup_patches_share_a_batch_and_keep_unresolved_targets_scoped() {
        let owner = weft_core::service::Owner::open("sqlite::memory:")
            .await
            .unwrap();
        let lib = Library::local(owner.clone(), "mixed-work");
        let catalog = lib.catalog();
        catalog.initialize().await.unwrap();
        let mut ids = vec![];
        for n in 1..=3 {
            ids.push(
                catalog
                    .project_work_metadata(
                        "trove.alpha",
                        None,
                        None,
                        &metadata(n, Value::Null).unwrap(),
                    )
                    .await
                    .unwrap(),
            );
        }
        let refs = json!({"quotes":"alpha:post:1","reply_to":"alpha:post:4"});
        let patch = WorkMetadataPatch {
            ext_set: [("references".into(), refs.clone())].into_iter().collect(),
            ..Default::default()
        };
        let props = catalog.get(ids[1].clone()).await.unwrap().properties;
        let mut edits = catalog
            .provider_reference_mutations(&ids[1], &props, &refs, "alpha")
            .await
            .unwrap();
        let lookup = catalog
            .plan_provider_work_metadata_patch(&ids[2], &patch, None, None, "trove.alpha")
            .await
            .unwrap();
        edits.extend(lookup.mutations);
        lib.apply("mixed".into(), None, edits).await.unwrap();
        publish(&catalog, "alice", 4, Value::Null).await;
        assert_eq!(
            edges(&catalog, &ids[1]).await,
            vec![("quotes".into(), ids[0].clone())]
        );
        let late = catalog
            .project_work_metadata(
                "trove.alpha",
                None,
                None,
                &metadata(4, Value::Null).unwrap(),
            )
            .await
            .unwrap();
        for source in &ids[1..] {
            assert_eq!(
                edges(&catalog, source).await,
                vec![
                    ("quotes".into(), ids[0].clone()),
                    ("reply_to".into(), late.clone())
                ]
            );
        }
    }

    #[tokio::test]
    async fn trusted_lookup_and_existing_work_augmentation_are_idempotent() {
        let owner = weft_core::service::Owner::open("sqlite::memory:")
            .await
            .unwrap();
        let lib = Library::local(owner.clone(), "patch-work");
        let catalog = lib.catalog();
        catalog.initialize().await.unwrap();
        let target = publish(&catalog, "alice", 1, Value::Null).await;
        let source = publish(&catalog, "alice", 2, Value::Null).await;
        let patch = WorkMetadataPatch {
            ext_set: [("references".into(), json!({"reply_to":"alpha:post:1"}))]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let untrusted = catalog
            .plan_work_metadata_patch(&source, &patch, None, None)
            .await
            .unwrap();
        lib.apply("untrusted".into(), None, untrusted.mutations)
            .await
            .unwrap();
        assert!(edges(&catalog, &source).await.is_empty());
        assert!(
            catalog
                .plan_provider_work_metadata_patch(&source, &patch, None, None, "trove.other")
                .await
                .is_err()
        );
        let props = catalog.get(source.clone()).await.unwrap().properties;
        let cli = catalog
            .provider_reference_mutations(&source, &props, &patch.ext_set["references"], "alpha")
            .await
            .unwrap();
        assert!(
            catalog
                .provider_reference_mutations(
                    &source,
                    &props,
                    &patch.ext_set["references"],
                    "other"
                )
                .await
                .is_err()
        );
        assert!(
            catalog
                .provider_reference_mutations(
                    &target,
                    &props,
                    &patch.ext_set["references"],
                    "alpha"
                )
                .await
                .is_err()
        );
        let trusted = catalog
            .plan_provider_work_metadata_patch(&source, &patch, None, Some("lookup"), "trove.alpha")
            .await
            .unwrap();
        let link_id = |muts: &[ItemMutation]| {
            muts.iter()
                .find_map(|m| match m {
                    ItemMutation::Link { temp_id, .. } => Some(temp_id.clone()),
                    _ => None,
                })
                .unwrap()
        };
        assert_ne!(link_id(&cli), link_id(&trusted.mutations));
        lib.apply("trusted".into(), None, trusted.mutations)
            .await
            .unwrap();
        assert_eq!(
            edges(&catalog, &source).await,
            vec![("reply_to".into(), target.clone())]
        );
        let id = metadata(2, Value::Null).unwrap();
        let refs = WorkReferences {
            quotes: Some("alpha:post:1".into()),
            ..Default::default()
        };
        for first in [true, false] {
            assert_eq!(
                catalog
                    .augment_work_references(
                        "trove.alpha",
                        Some("alice"),
                        id.work_external_id(),
                        &refs
                    )
                    .await
                    .unwrap(),
                first
            );
        }
        assert_eq!(
            catalog.get(source.clone()).await.unwrap().summary.title,
            "Title 2"
        );
        assert_eq!(
            edges(&catalog, &source).await,
            vec![
                ("quotes".into(), target.clone()),
                ("reply_to".into(), target)
            ]
        );
        assert_eq!(
            catalog
                .augment_work_references("trove.alpha", Some("bob"), id.work_external_id(), &refs)
                .await
                .unwrap_err()
                .code,
            ErrorCode::NotFound
        );
    }
}
