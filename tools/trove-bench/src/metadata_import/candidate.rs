//! Explicit, frozen source-to-candidate bindings for an existing PostgreSQL space.
use super::{
    Failure, Result, digest,
    journal::Key,
    mapping,
    source::{Row, Source},
    source_records,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};
use trove_core::library::{
    Item, ItemContentKind, ItemFilter, ItemList, ItemMutation, ItemPredicate, ItemProperties,
    ItemPropertyFilter, ItemPropertyOperator, ItemQuery, ItemQueryScope, ItemRef, ItemScalar,
    ItemSpaceState, ItemVersion, Library,
    catalog::{self, ExternalId},
};
use weft_core::{
    items::{
        ApplyItemIntent, ApplyItems, ItemCommandIntent, ItemPropertyMutation, ItemPropertyValue,
        QueryItemIntent,
    },
    service::Owner,
};
use weft_storage::sea_orm::TransactionTrait;

// The NAS role reader is binary-private. Use the same regular-file, mode, inode
// and size checks and translate only its fixed diagnostics at this tool boundary.
mod input {
    pub enum Error {
        Invalid(&'static str),
    }
    pub type Result<T> = std::result::Result<T, Error>;
    impl Error {
        pub fn io(operation: &'static str, _: std::io::Error) -> Self {
            Self::Invalid(operation)
        }
    }
    impl From<Error> for super::Failure {
        fn from(Error::Invalid(message): Error) -> Self {
            Self(message)
        }
    }
    #[allow(dead_code)]
    pub mod private_file {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../crates/trove-host/src/bin/host_support/private_file.rs"
        ));
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub database_url_file: PathBuf,
    pub owner_id: String,
    pub workspace_id: String,
    pub source_id: String,
    pub source_evidence: String,
    pub bindings: Vec<Binding>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub table: String,
    pub key: Vec<Value>,
    pub external_id: Option<ExternalId>,
    pub source_provider: Option<String>,
    pub publication: Option<weft_ingest::jobs::PublicationRef>,
    pub item_id: String,
}

pub struct Candidate {
    pub config: Config,
    pub binding_digest: String,
    entries: BTreeMap<String, BTreeMap<String, usize>>,
    pub frontier: RefCell<Option<ItemVersion>>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub binding_digest: String,
    pub journal_id: String,
    pub epoch: Option<String>,
    pub baseline: Option<Baseline>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Baseline {
    pub items: u64,
    pub edges: u64,
    pub ready_files: u64,
}

pub fn database_url(path: &Path) -> Result<String> {
    let text = input::private_file::text(path, 16 * 1024, true)?;
    let url = text
        .strip_suffix("\r\n")
        .or_else(|| text.strip_suffix('\n'))
        .unwrap_or(&text);
    if !(url.starts_with("postgres://") || url.starts_with("postgresql://"))
        || url.contains(['\n', '\r', '\0'])
    {
        return Err(Failure("candidate_postgres_url"));
    }
    Ok(url.to_owned())
}

impl Candidate {
    pub fn read(path: &Path) -> Result<Self> {
        let bytes = input::private_file::read(path, 64 * 1024 * 1024, true)?;
        let mut config: Config =
            serde_json::from_slice(&bytes).map_err(|_| Failure("candidate_config"))?;
        config.bindings.sort_by(|a, b| a.item_id.cmp(&b.item_id));
        let mut entries = BTreeMap::<String, BTreeMap<String, usize>>::new();
        let mut identities = BTreeSet::new();
        let mut ids = BTreeSet::new();
        for (index, entry) in config.bindings.iter().enumerate() {
            let key =
                serde_json::to_string(&entry.key).map_err(|_| Failure("candidate_source_key"))?;
            let table = super::source::TABLES
                .iter()
                .find(|table| {
                    table.name == entry.table
                        && matches!(table.name, "actor_accounts" | "resources" | "blobs")
                })
                .ok_or(Failure("candidate_source_key"))?;
            table.key_values(&key)?;
            if entry.table == "blobs" {
                if entry.publication.is_none() && entry.external_id.is_none() {
                    return Err(Failure("candidate_file_proof"));
                }
            } else if entry.publication.is_some() || entry.external_id.is_none() {
                return Err(Failure("candidate_identity"));
            }
            if entry.external_id.is_some() != entry.source_provider.is_some()
                || entry.source_provider.as_deref().is_some_and(str::is_empty)
            {
                return Err(Failure("candidate_provider"));
            }
            if let Some(external) = &entry.external_id {
                let identity = external.key().map_err(|_| Failure("candidate_identity"))?;
                if !identities.insert(identity) {
                    return Err(Failure("candidate_ambiguous_binding"));
                }
            }
            if !ids.insert(&entry.item_id)
                || entries
                    .entry(entry.table.clone())
                    .or_default()
                    .insert(key, index)
                    .is_some()
            {
                return Err(Failure("candidate_ambiguous_binding"));
            }
        }
        let binding_digest = digest(&(
            &config.owner_id,
            &config.workspace_id,
            &config.source_id,
            &config.source_evidence,
            &config.bindings,
        ))?;
        Ok(Self {
            config,
            entries,
            binding_digest,
            frontier: Default::default(),
        })
    }

    pub fn check_source(&self, source: &Source) -> Result<()> {
        if self.config.source_id != source.source_id
            || self.config.source_evidence != source.evidence()?
        {
            return Err(Failure("source_changed"));
        }
        Ok(())
    }

    pub fn binding(&self, table: &str, key: &str) -> Option<&Binding> {
        self.entries
            .get(table)?
            .get(key)
            .map(|&index| &self.config.bindings[index])
    }

    pub fn keys(&self) -> Vec<Key> {
        self.entries
            .iter()
            .flat_map(|(table, entries)| {
                entries
                    .keys()
                    .map(move |key| Key::new("entity", table, key))
            })
            .collect()
    }

    pub fn target(&self) -> Target {
        Target {
            binding_digest: self.binding_digest.clone(),
            journal_id: uuid::Uuid::now_v7().to_string(),
            epoch: None,
            baseline: None,
        }
    }

    pub async fn existing_state(&self, owner: &Owner, library: &Library) -> Result<ItemSpaceState> {
        if owner.identity() != self.config.owner_id {
            return Err(Failure("candidate_owner"));
        }
        let space = library.space();
        owner
            .storage(move |store| {
                Box::pin(async move {
                    let tx = store
                        .connection()
                        .begin()
                        .await
                        .map_err(|_| weft_core::ConnectError::internal("candidate read"))?;
                    let state = weft_storage::Store::item_state_in_transaction(&tx, &space).await;
                    tx.rollback()
                        .await
                        .map_err(|_| weft_core::ConnectError::internal("candidate read"))?;
                    state.map_err(|_| {
                        weft_core::ConnectError::failed_precondition("candidate space")
                    })
                })
            })
            .await
            .map_err(|_| Failure("candidate_workspace"))
    }

    /// One receipt ties the two stores together even if a second data root is supplied.
    pub fn journal_intent(
        &self,
        state: &ItemSpaceState,
        target: &Target,
    ) -> Result<QueryItemIntent> {
        let content =
            serde_json::to_vec(&(&target.journal_id, &target.binding_digest, &state.epoch))
                .map_err(|_| Failure("encoding"))?;
        Ok(QueryItemIntent {
            space: state.key.clone(),
            command_id: format!("file-store:journal:{}", self.config.source_id),
            intent: ItemCommandIntent {
                operation: "file-store:metadata-import".into(),
                content_digest: *blake3::hash(&content).as_bytes(),
            },
        })
    }
    pub async fn claim(
        owner: &Owner,
        state: &ItemSpaceState,
        lookup: QueryItemIntent,
    ) -> Result<()> {
        let result = owner
            .item_apply_intent(ApplyItemIntent {
                command: ApplyItems {
                    space: lookup.space,
                    command_id: lookup.command_id,
                    expected_version: Some(state.applied_version.clone()),
                    mutations: vec![],
                },
                intent: lookup.intent,
                outcome: vec![],
            })
            .await
            .map_err(|_| Failure("candidate_journal_conflict"))?;
        if !result.mutation.receipt.durable || !result.mutation.receipt.applied {
            return Err(Failure("command_receipt"));
        }
        Ok(())
    }

    async fn unbound_file(library: &Library, hash: &str) -> Result<()> {
        let page = query(
            library,
            ItemPredicate::FileHash {
                value: hash.into(),
                prefix: false,
            },
            String::new(),
            2,
        )
        .await?;
        Err(Failure(if page.has_more || page.entries.len() > 1 {
            "candidate_ambiguous_file_hash"
        } else {
            "candidate_file_binding_required"
        }))
    }

    pub async fn check_new_files(
        &self,
        library: &Library,
        mutations: &[ItemMutation],
    ) -> Result<()> {
        let files = mutations
            .iter()
            .filter_map(|mutation| match mutation {
                ItemMutation::Create {
                    file: Some(file), ..
                } => Some(ItemPredicate::FileHash {
                    value: file.hash.clone(),
                    prefix: false,
                }),
                _ => None,
            })
            .collect::<Vec<_>>();
        for group in files.chunks(16) {
            let page = query(
                library,
                ItemPredicate::Or {
                    predicates: group.to_vec(),
                },
                String::new(),
                1,
            )
            .await?;
            if let Some(file) = page
                .entries
                .first()
                .and_then(|entry| entry.item.file.as_ref())
            {
                return Self::unbound_file(library, &file.hash).await;
            }
        }
        Ok(())
    }

    pub async fn verify(
        &self,
        library: &Library,
        source: &Source,
        initial: bool,
        owner: &Owner,
    ) -> Result<()> {
        for (table, entries) in &self.entries {
            for (key, &index) in entries {
                let row = source
                    .by_key(table, key)
                    .await?
                    .filter(|row| row.key == *key)
                    .ok_or(Failure("candidate_source_key"))?;
                let binding = &self.config.bindings[index];
                if let Some(reference) = &binding.publication {
                    let reference = reference.clone();
                    let object = owner
                        .storage(move |store| {
                            Box::pin(async move {
                                weft_ingest::jobs::JobStore::new(store)
                                    .publication_object(&reference)
                                    .await
                                    .map_err(|_| {
                                        weft_core::ConnectError::internal("publication lookup")
                                    })
                            })
                        })
                        .await
                        .map_err(|_| Failure("candidate_publication"))?
                        .ok_or(Failure("candidate_publication"))?;
                    if object.item_id != binding.item_id
                        || object.kind != ItemContentKind::File
                        || object.file.as_ref().is_none_or(|file| {
                            Some(file.hash.as_str()) != row.text("hash")
                                || i64::try_from(file.size).ok() != row.integer("size_bytes")
                        })
                    {
                        return Err(Failure("candidate_publication"));
                    }
                }
                self.merge(library, source, &row, binding).await?;
            }
        }
        if initial {
            // Compare existing Files with the frozen source before the first Item write.
            // A single matching hash still requires an explicit publication identity.
            for digit in "0123456789abcdef".chars() {
                let mut after = String::new();
                loop {
                    let page = query(
                        library,
                        ItemPredicate::FileHash {
                            value: digit.to_string(),
                            prefix: true,
                        },
                        after,
                        128,
                    )
                    .await?;
                    for entry in page.entries {
                        let file = entry.item.file.ok_or(Failure("candidate_file"))?;
                        let key = serde_json::to_string(&[&file.hash])
                            .map_err(|_| Failure("encoding"))?;
                        if self.binding("blobs", &key).is_none()
                            && source.by_key("blobs", &key).await?.is_some()
                        {
                            return Self::unbound_file(library, &file.hash).await;
                        }
                    }
                    if !page.has_more {
                        break;
                    }
                    after = page.through;
                }
            }
        }
        Ok(())
    }

    /// Add missing source facts, types and the exact legacy row. Product-owned
    /// fields retain their values, including title, public identity and File MIME.
    pub async fn merge(
        &self,
        library: &Library,
        source: &Source,
        row: &Row,
        binding: &Binding,
    ) -> Result<Vec<ItemMutation>> {
        let external = binding
            .external_id
            .as_ref()
            .map(|identity| identity.key())
            .transpose()
            .map_err(|_| Failure("candidate_identity"))?;
        if row.table.name == "blobs" {
            let hash = row.required_text("hash")?;
            let matches = query(
                library,
                ItemPredicate::FileHash {
                    value: hash.into(),
                    prefix: false,
                },
                String::new(),
                2,
            )
            .await?;
            unique(&matches, &binding.item_id, "candidate_ambiguous_file_hash")?;
            if let Some(external) = &external {
                let page = query(
                    library,
                    ItemFilter {
                        types: vec![],
                        properties: vec![ItemPropertyFilter {
                            path: vec![catalog::EXTERNAL_ID_PROPERTY.into()],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::String(external.clone()),
                        }],
                    }
                    .into(),
                    String::new(),
                    2,
                )
                .await?;
                unique(&page, &binding.item_id, "candidate_ambiguous_identity")?;
            }
        } else {
            let identity = binding
                .external_id
                .clone()
                .ok_or(Failure("candidate_identity"))?;
            let page = library
                .catalog()
                .lookup(None, identity, String::new(), 2)
                .await
                .map_err(|_| Failure("candidate_identity"))?;
            unique(&page, &binding.item_id, "candidate_ambiguous_identity")?;
        }
        let item = library
            .get(binding.item_id.clone())
            .await
            .map_err(|_| Failure("candidate_identity"))?;
        let Some(ItemMutation::Create {
            kind,
            types,
            properties,
            file,
            ..
        }) = mapping::entity(&source.source_id, row)?
        else {
            return Err(Failure("candidate_source_key"));
        };
        if !item.summary.alive
            || item.summary.kind != kind
            || external.as_deref().is_some_and(|expected| {
                item.properties
                    .get(catalog::EXTERNAL_ID_PROPERTY)
                    .and_then(Value::as_str)
                    != Some(expected)
            })
            || binding.source_provider.as_deref().is_some_and(|provider| {
                item.properties
                    .get(catalog::facts::SOURCE_PROVIDER)
                    .and_then(Value::as_str)
                    != Some(provider)
            })
            || (kind == ItemContentKind::Metadata
                && !types.iter().all(|ty| item.summary.types.contains(ty)))
            || file.as_ref().map(|f| (&f.hash, f.size))
                != item.summary.file.as_ref().map(|f| (&f.hash, f.size))
        {
            return Err(Failure("candidate_identity"));
        }
        additions(&item, types, properties)
    }
}

fn unique(page: &ItemList, id: &str, ambiguous: &'static str) -> Result<()> {
    if page.has_more || page.entries.len() > 1 {
        return Err(Failure(ambiguous));
    }
    if page.entries.first().is_none_or(|entry| entry.item.id != id) {
        return Err(Failure("candidate_identity"));
    }
    Ok(())
}

async fn query(
    library: &Library,
    predicate: ItemPredicate,
    after: String,
    limit: u32,
) -> Result<ItemList> {
    library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate,
                order: vec![],
            },
            after,
            limit,
        )
        .await
        .map_err(|_| Failure("candidate_lookup"))
}

fn additions(
    item: &Item,
    types: Vec<String>,
    properties: ItemProperties,
) -> Result<Vec<ItemMutation>> {
    let id = ItemRef::Id(item.summary.id.clone());
    let mut edits = Vec::new();
    if item.properties.contains_key(source_records::RECORD_KEY) {
        return Err(Failure("candidate_source_conflict"));
    }
    for (key, value) in properties {
        if key == catalog::EXTERNAL_ID_PROPERTY {
            continue;
        }
        if let Some(current) = item.properties.get(&key) {
            if key.starts_with("file-store:") && *current != value {
                return Err(Failure("candidate_source_conflict"));
            }
            continue;
        }
        let value = if key == source_records::ROW_KEY
            || key == catalog::facts::DATE_FACTS
            || key == catalog::facts::PRESENTATION_FACTS
        {
            ItemPropertyValue::Atomic(value)
        } else {
            ItemPropertyValue::Json(value)
        };
        edits.push(ItemPropertyMutation::MapSet {
            path: vec![],
            key,
            value,
        });
    }
    let mut mutations = Vec::new();
    if !edits.is_empty() {
        mutations.push(ItemMutation::EditProperties {
            item: id.clone(),
            mutations: edits,
        });
    }
    mutations.extend(
        types
            .into_iter()
            .filter(|ty| !item.summary.types.contains(ty))
            .map(|type_id| ItemMutation::AddType {
                item: id.clone(),
                type_id,
            }),
    );
    Ok(mutations)
}
