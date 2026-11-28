//! One full source row per existing Item or primary assertion Edge. Addresses are
//! importer-owned JSON values, not the platform's Item-only schema Ref type.
use super::{
    Failure, Result, digest,
    mapping::ASSERTION_KEY,
    source::{METADATA_POINTERS_KEY, Row, TABLES},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use trove_core::library::{ItemProperties, Library};
use weft_core::items::{
    ItemContentKind, ItemFilter, ItemMutation, ItemMutationResult, ItemPredicate,
    ItemPropertyDefinition, ItemPropertyFilter, ItemPropertyMutation, ItemPropertyOperator,
    ItemPropertyValue, ItemQuery, ItemQueryScope, ItemRef, ItemScalar, ItemSchemaCardinality,
    ItemSchemaValueType, PROPERTY_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY,
};

pub const RECORD_KEY: &str = "file-store:source_record";
pub const ROW_KEY: &str = "file-store:row";
pub const FINGERPRINT_KEY: &str = "file-store:fingerprint";
const SOURCE_ID_KEY: &str = "file-store:source_id";
const TABLE_KEY: &str = "file-store:table";
const KEY_KEY: &str = "file-store:key";
const FULL_KEYS: [&str; 5] = [SOURCE_ID_KEY, TABLE_KEY, KEY_KEY, ROW_KEY, FINGERPRINT_KEY];

/// Register the actual query used to find assertion anchors. Large source rows,
/// fingerprints and addresses remain complete, with no value-index declaration.
pub async fn initialize(library: &Library) -> Result<ItemMutationResult> {
    let definition = serde_json::to_value(ItemPropertyDefinition {
        name: ASSERTION_KEY.into(),
        value_type: ItemSchemaValueType::String,
        cardinality: ItemSchemaCardinality::One,
        ref_types: Vec::new(),
        value_index: true,
    })
    .map_err(|_| Failure("encoding"))?;
    let receipt = library
        .apply(
            "file-store:schema:v8".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "assertion-index".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![PROPERTY_SCHEMA_TYPE.into()],
                    title: ASSERTION_KEY.into(),
                    properties: [(SCHEMA_DEFINITION_PROPERTY.into(), definition.clone())].into(),
                    file: None,
                },
                ItemMutation::EditProperties {
                    item: ItemRef::Temp("assertion-index".into()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: SCHEMA_DEFINITION_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(definition),
                    }],
                },
            ],
        )
        .await
        .map_err(|_| Failure("assertion_initialize"))?;
    if !receipt.receipt.durable || !receipt.receipt.applied {
        return Err(Failure("assertion_initialize"));
    }
    Ok(receipt)
}

/// Edge identity is its stable source assertion within the exact endpoint/relation
/// scope. It can address an earlier mutation in the same atomic batch without a
/// generated Edge UUID or an extra per-row apply. Resolution rejects ambiguity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Anchor {
    Item {
        id: String,
    },
    Edge {
        parent: String,
        child: String,
        relation: String,
        assertion: String,
    },
}

#[derive(Debug, PartialEq)]
pub struct Record {
    pub source_id: String,
    pub table: String,
    pub key: String,
    pub fingerprint: String,
    pub fields: Map<String, Value>,
}

pub fn properties(source_id: &str, row: &Row) -> ItemProperties {
    [
        (SOURCE_ID_KEY.into(), json!(source_id)),
        (TABLE_KEY.into(), json!(row.table.name)),
        (KEY_KEY.into(), json!(row.key)),
        (ROW_KEY.into(), json!(row.fields)),
        (FINGERPRINT_KEY.into(), json!(row.fingerprint)),
    ]
    .into()
}

impl Anchor {
    pub fn properties(&self) -> Result<ItemProperties> {
        Ok([(
            RECORD_KEY.into(),
            serde_json::to_value(self).map_err(|_| Failure("encoding"))?,
        )]
        .into())
    }

    async fn load(&self, library: &Library) -> Result<ItemProperties> {
        match self {
            Self::Item { id } => {
                let item = library
                    .get(id.clone())
                    .await
                    .map_err(|_| Failure("source_record_anchor"))?;
                if item.summary.id != *id || !item.summary.alive {
                    return Err(Failure("source_record_anchor"));
                }
                Ok(item.properties)
            }
            Self::Edge {
                parent,
                child,
                relation,
                assertion,
            } => {
                let page = library
                    .query(
                        ItemQuery {
                            scope: ItemQueryScope::Children {
                                parent: parent.clone(),
                                relation: relation.clone(),
                            },
                            predicate: ItemPredicate::ScopeEdge {
                                predicate: ItemFilter {
                                    types: Vec::new(),
                                    properties: vec![ItemPropertyFilter {
                                        path: vec![ASSERTION_KEY.into()],
                                        operator: ItemPropertyOperator::Eq,
                                        value: ItemScalar::String(assertion.clone()),
                                    }],
                                }
                                .into(),
                            },
                            order: Vec::new(),
                        },
                        String::new(),
                        2,
                    )
                    .await
                    .map_err(|_| Failure("source_record_anchor"))?;
                if page.has_more || page.entries.len() != 1 {
                    return Err(Failure("source_record_anchor"));
                }
                let edge = page
                    .entries
                    .into_iter()
                    .next()
                    .and_then(|entry| entry.edge)
                    .ok_or(Failure("source_record_anchor"))?;
                if !edge.alive
                    || !edge.visible
                    || edge.parent != *parent
                    || edge.child != *child
                    || edge.relation != *relation
                    || edge.properties.get(ASSERTION_KEY).and_then(Value::as_str)
                        != Some(assertion.as_str())
                {
                    return Err(Failure("source_record_anchor"));
                }
                Ok(edge.properties)
            }
        }
    }
}

impl Record {
    pub(super) fn read(properties: &ItemProperties) -> Result<Self> {
        // A derived assertion cannot become another anchor: no chains or cycles.
        if properties.contains_key(RECORD_KEY) {
            return Err(Failure("source_record_anchor"));
        }
        let text = |key: &str| {
            properties
                .get(key)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or(Failure("source_record"))
        };
        let record = Self {
            source_id: text(SOURCE_ID_KEY)?,
            table: text(TABLE_KEY)?,
            key: text(KEY_KEY)?,
            fingerprint: text(FINGERPRINT_KEY)?,
            fields: properties
                .get(ROW_KEY)
                .and_then(Value::as_object)
                .cloned()
                .ok_or(Failure("source_record"))?,
        };
        let table = TABLES
            .iter()
            .find(|table| table.name == record.table)
            .ok_or(Failure("source_record"))?;
        let columns = table.columns();
        let allowed_pointers = table.metadata_pointers();
        // v8 always saves this map for supported tables, even when every selected
        // pointer is absent. Other tables must retain only their scalar columns.
        let valid_pointers = match record.fields.get(METADATA_POINTERS_KEY) {
            None => allowed_pointers.is_empty(),
            Some(Value::Object(pointers)) if !allowed_pointers.is_empty() => {
                pointers.iter().all(|(pointer, value)| {
                    allowed_pointers
                        .iter()
                        .any(|(allowed, _)| *allowed == pointer.as_str())
                        && !value.is_array()
                        && !value.is_object()
                        && value.as_str().is_none_or(|text| !text.contains('\0'))
                })
            }
            _ => false,
        };
        if record.source_id.is_empty()
            || record.fields.len() != columns.len() + usize::from(!allowed_pointers.is_empty())
            || !valid_pointers
            || columns.iter().any(|(column, kind)| {
                record.fields.get(*column).is_none_or(|value| {
                    !value.is_null()
                        && !match *kind {
                            "i" => value.is_i64(),
                            "r" => value.as_f64().is_some_and(f64::is_finite),
                            "t" | "b" => value.as_str().is_some_and(|text| !text.contains('\0')),
                            _ => false,
                        }
                })
            })
            || table
                .field_key(&record.fields)
                .map_err(|_| Failure("source_record"))?
                != record.key
            || digest(&record.fields)? != record.fingerprint
        {
            return Err(Failure("source_record"));
        }
        if properties.contains_key(ASSERTION_KEY) {
            record.check_assertion(properties)?;
        }
        Ok(record)
    }

    fn check_assertion(&self, properties: &ItemProperties) -> Result<()> {
        let assertion = properties
            .get(ASSERTION_KEY)
            .and_then(Value::as_str)
            .ok_or(Failure("source_record_mismatch"))?;
        let prefix = format!("{}/{}/{}/", self.source_id, self.table, digest(&self.key)?);
        if assertion
            .strip_prefix(&prefix)
            .is_none_or(|slot| slot.is_empty() || slot.contains('/'))
        {
            return Err(Failure("source_record_mismatch"));
        }
        Ok(())
    }

    pub fn check(&self, source_id: &str, row: &Row) -> Result<()> {
        if self.source_id != source_id
            || self.table != row.table.name
            || self.key != row.key
            || self.fingerprint != row.fingerprint
            || self.fields != row.fields
        {
            return Err(Failure("source_record_mismatch"));
        }
        Ok(())
    }
}

/// Read the complete allowlisted row from Library alone. Neither the source DB nor
/// the local import journal is needed to follow an assertion after synchronization.
pub async fn resolve(library: &Library, properties: &ItemProperties) -> Result<Record> {
    match properties.get(RECORD_KEY) {
        Some(value) => {
            if FULL_KEYS.iter().any(|key| properties.contains_key(*key)) {
                return Err(Failure("source_record_anchor"));
            }
            let anchor: Anchor = serde_json::from_value(value.clone())
                .map_err(|_| Failure("source_record_anchor"))?;
            let record = Record::read(&anchor.load(library).await?)?;
            record.check_assertion(properties)?;
            Ok(record)
        }
        None => Record::read(properties),
    }
}
