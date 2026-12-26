use super::network::Directory;
use super::{Error, Result, Source, network::Transport, public_id, validate_label};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::RwLock;
use trove_media_script::CancellationToken;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Permissions {
    network: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Manifest {
    id: String,
    name: Option<String>,
    version: String,
    api_version: Option<u32>,
    entry: Option<String>,
    capabilities: Option<Vec<String>>,
    lookup_keys: Option<Vec<String>>,
    permissions: Option<Permissions>,
    directory: Option<Directory>,
    #[serde(rename = "type")]
    kind: Option<String>,
    base: Option<String>,
    list: Option<String>,
    lookup: Option<String>,
    rows: Option<String>,
    cursor: Option<String>,
    map: Option<BTreeMap<String, String>>,
}

struct Template {
    path: String,
    rows: String,
    cursor: Option<String>,
    fields: BTreeMap<String, String>,
}

#[derive(Clone, Debug)]
pub struct Preview {
    pub id: String,
    pub name: String,
    pub version: String,
    pub digest: String,
    pub capabilities: Vec<String>,
    pub domains: Vec<String>,
    pub base: Option<String>,
}

/// Supplied by the application, never deserialized from a publisher package.
pub struct Approval {
    pub digest: String,
    pub instance: String,
    pub base: String,
    pub allow_local: bool,
    pub allow_post: bool,
    pub scraper_id: Option<String>,
}

pub struct Package {
    pub(super) manifest: String,
    pub(super) id: String,
    pub(super) capabilities: Vec<String>,
    pub(super) lookup_keys: Vec<String>,
    pub(super) script: Option<String>,
    pub(super) directory: Option<Arc<Directory>>,
    template: Option<Template>,
    preview: Preview,
}

impl Package {
    /// Inspect inert bytes. No JS, network access or storage mutation here.
    pub fn parse(manifest: &str, script: Option<&str>) -> Result<Self> {
        if manifest.len() > 64 * 1024
            || script.is_some_and(|s| s.len() > 1024 * 1024 || s.trim().is_empty())
        {
            return Err(Error::Budget);
        }
        let m: Manifest = serde_json::from_str(manifest).map_err(|_| Error::Invalid)?;
        if !public_id(&m.id) || !public_id(&m.version) || m.api_version.is_some_and(|v| v != 1) {
            return Err(Error::Invalid);
        }
        let name = m.name.unwrap_or_else(|| m.id.clone());
        validate_label(&name)?;
        let mut digest = blake3::Hasher::new();
        digest.update(&(manifest.len() as u64).to_le_bytes());
        digest.update(manifest.as_bytes());
        digest.update(script.unwrap_or_default().as_bytes());
        let (template, capabilities, lookup_keys, domains) = if m.kind.as_deref() == Some("webdav")
        {
            if script.is_some()
                || m.entry.is_some()
                || m.permissions.is_some()
                || m.capabilities.is_some()
                || m.base.is_none()
                || m.lookup_keys.is_some()
                || m.list.is_some()
                || m.lookup.is_some()
                || m.map.is_some()
                || m.rows.is_some()
                || m.cursor.is_some()
            {
                return Err(Error::Invalid);
            }
            (None, vec!["webdav".into()], vec![], vec![])
        } else if let Some("http-json") = m.kind.as_deref() {
            if script.is_some()
                || m.entry.is_some()
                || m.permissions.is_some()
                || m.capabilities.is_some()
                || m.base.is_none()
                || m.lookup_keys.is_some()
            {
                return Err(Error::Invalid);
            }
            let (path, cap, keys) = match (m.list, m.lookup) {
                (Some(path), None) => (path, "catalog", vec![]),
                (None, Some(path)) => (path, "lookupMetadata", vec!["title_hints".to_owned()]),
                _ => return Err(Error::Invalid),
            };
            let mut fields = m.map.ok_or(Error::Invalid)?;
            if cap == "lookupMetadata"
                && let Some(key) = fields.remove("key")
            {
                if fields.insert("id".into(), key).is_some() {
                    return Err(Error::Invalid);
                }
            }
            let rows = m.rows.ok_or(Error::Invalid)?;
            let required = if cap == "catalog" { "key" } else { "id" };
            if !path.starts_with('/')
                || path.starts_with("//")
                || !fields.contains_key(required)
                || !fields.contains_key("title")
                || fields
                    .values()
                    .chain([&rows])
                    .chain(m.cursor.iter())
                    .any(|p| !p.starts_with('/'))
            {
                return Err(Error::Invalid);
            }
            (
                Some(Template {
                    path,
                    rows,
                    cursor: m.cursor,
                    fields,
                }),
                vec![cap.to_owned()],
                keys,
                vec![],
            )
        } else {
            if m.api_version != Some(1)
                || m.kind.is_some()
                || m.entry.as_deref() != Some("main.js")
                || script.is_none()
                || m.list.is_some()
                || m.lookup.is_some()
                || m.map.is_some()
                || m.rows.is_some()
                || m.cursor.is_some()
            {
                return Err(Error::Invalid);
            }
            let caps = m.capabilities.ok_or(Error::Invalid)?;
            let domains = m.permissions.ok_or(Error::Invalid)?.network;
            let keys = m.lookup_keys.unwrap_or_default();
            if caps.is_empty()
                || caps.iter().any(|c| {
                    !matches!(
                        c.as_str(),
                        "catalog" | "lookupMetadata" | "resolveStream" | "detail" | "lookupDanmaku"
                    )
                })
                || caps.iter().any(|c| c == "lookupMetadata") == keys.is_empty()
                || keys.iter().any(|k| {
                    !matches!(
                        k.as_str(),
                        "release_code"
                            | "title_hints"
                            | "url"
                            | "canonical_external_id"
                            | "content_hash"
                    )
                })
                || domains
                    .iter()
                    .any(|d| d.len() > 253 || !d.is_ascii() || d.is_empty())
            {
                return Err(Error::Unsupported);
            }
            (None, caps, keys, domains)
        };
        if let Some(directory) = &m.directory {
            if script.is_none()
                || !["catalog", "detail", "resolveStream"]
                    .iter()
                    .all(|name| capabilities.iter().any(|c| c == name))
                || capabilities.len() != 3
            {
                return Err(Error::Invalid);
            }
            directory.validate()?;
        }
        let preview = Preview {
            id: m.id.clone(),
            name,
            version: m.version,
            digest: digest.finalize().to_hex().to_string(),
            capabilities: capabilities.clone(),
            domains,
            base: m.base,
        };
        Ok(Self {
            manifest: manifest.to_owned(),
            id: m.id,
            capabilities,
            lookup_keys,
            script: script.map(str::to_owned),
            directory: m.directory.map(Arc::new),
            template,
            preview,
        })
    }

    pub fn preview(&self) -> &Preview {
        &self.preview
    }

    pub fn approve(self, grant: Approval) -> Result<Arc<Source>> {
        self.with_credential(grant, None)
    }

    pub fn with_credential(
        self,
        grant: Approval,
        credential: Option<super::Credential>,
    ) -> Result<Arc<Source>> {
        if self.preview.digest != grant.digest
            || !public_id(&grant.instance)
            || grant.scraper_id.as_ref().is_some_and(|s| !public_id(s))
            || self.preview.base.as_ref().is_some_and(|b| b != &grant.base)
        {
            return Err(Error::Denied);
        }
        let cancel = CancellationToken::new();
        let http = Transport::new(&grant, &self.preview.domains, cancel.clone(), credential)?;
        let scope = format!("{}\0{}\0{}", self.id, http.base(), grant.instance);
        let instance = blake3::hash(scope.as_bytes()).to_hex().to_string();
        Ok(Arc::new(Source {
            instance,
            scraper_id: grant.scraper_id,
            package: self,
            http: Arc::new(http),
            cancel,
            calls: RwLock::new(()),
            sessions: Default::default(),
        }))
    }

    pub(super) async fn evaluate(
        &self,
        http: &Transport,
        entry: &str,
        query: &Value,
    ) -> Result<Value> {
        let template = self.template.as_ref().ok_or(Error::Invalid)?;
        let title = query["key"]["hints"]["title"]
            .as_str()
            .or(query["title"].as_str())
            .unwrap_or("");
        let encode =
            |s: &str| url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>();
        let path = template.path.replace("{title}", &encode(title)).replace(
            "{cursor}",
            &encode(query["cursor"].as_str().unwrap_or_default()),
        );
        let data = http.json(&path).await?;
        let rows = data
            .pointer(&template.rows)
            .and_then(Value::as_array)
            .ok_or(Error::Invalid)?;
        if rows.len() > 128 {
            return Err(Error::Budget);
        }
        let mut items = vec![];
        for row in rows.iter().take(if entry == "catalog" { 128 } else { 8 }) {
            let mut item = json!({});
            for (key, pointer) in &template.fields {
                if let Some(value) = row.pointer(pointer) {
                    item[key] = match (key.as_str(), value) {
                        ("key" | "id", Value::Number(n)) => Value::String(n.to_string()),
                        ("sourceUrl" | "poster", Value::String(s)) => {
                            Value::String(http.address(s)?.to_string())
                        }
                        _ => value.clone(),
                    };
                }
            }
            items.push(item);
        }
        if entry == "catalog" {
            let cursor = template.cursor.as_ref().and_then(|p| data.pointer(p));
            Ok(json!({"items":items,"cursor":cursor}))
        } else {
            Ok(Value::Array(items))
        }
    }
}
