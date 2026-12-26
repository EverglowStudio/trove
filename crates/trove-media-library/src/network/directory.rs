//! Exact POST routes for approved directory packages. Only the native reader
//! can request a temporary original. Directory responses never cross into JS raw.
use super::{Error, Result, Transport, Url, Value};
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum Directory {
    Mount {
        list: String,
        files: String,
    },
    Drive {
        list: String,
        info: String,
        download: String,
    },
}

fn endpoint(http: &Transport, path: &str) -> Result<Url> {
    http.address(&format!("{}{path}", http.base().trim_end_matches('/')))
}

fn identifier(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|s| {
            !s.is_empty()
                && s.len() <= 192
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        })
        .ok_or(Error::Invalid)
}

fn name(row: &Value) -> Result<&str> {
    let name = row["name"].as_str().ok_or(Error::Invalid)?;
    crate::validate_label(name)?;
    if name.contains(['/', '\\']) || matches!(name, "." | "..") {
        return Err(Error::Invalid);
    }
    Ok(name)
}

fn rows(value: &Value) -> Result<&[Value]> {
    let rows = value.as_array().ok_or(Error::Invalid)?;
    if rows.len() > 128 {
        return Err(Error::Budget);
    }
    Ok(rows)
}

fn mount(data: &Value) -> Result<Value> {
    if data["code"] != 200 {
        return Err(Error::Invalid);
    }
    let data = &data["data"];
    let total = data["total"].as_u64().ok_or(Error::Invalid)?;
    let content = if total == 0 && data.get("content") == Some(&Value::Null) {
        vec![]
    } else {
        rows(&data["content"])?
            .iter()
            .map(|row| {
                let folder = row["is_dir"].as_bool().ok_or(Error::Invalid)?;
                Ok(json!({"name": name(row)?, "is_dir":folder}))
            })
            .collect::<Result<Vec<_>>>()?
    };
    let more = match &data["has_more"] {
        Value::Null => None,
        Value::Bool(flag) => Some(*flag),
        _ => return Err(Error::Invalid),
    };
    Ok(json!({"code":200,"data":{"total":total,"content":content,"has_more":more}}))
}

fn drive(data: &Value) -> Result<Value> {
    let items = rows(&data["items"])?.iter().map(|row| {
        let kind = row["type"].as_str().filter(|s| matches!(*s,"file"|"folder")).ok_or(Error::Invalid)?;
        Ok(json!({"name":name(row)?,"type":kind,"drive_id":identifier(&row["drive_id"])?,
                  "parent_file_id":identifier(&row["parent_file_id"])?,"file_id":identifier(&row["file_id"])?}))
    }).collect::<Result<Vec<_>>>()?;
    let marker = match &data["next_marker"] {
        Value::Null => "",
        Value::String(s)
            if s.len() <= 1024
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_+/=.".contains(&b)) =>
        {
            s
        }
        _ => return Err(Error::Invalid),
    };
    Ok(json!({"items":items,"next_marker":marker}))
}

// Only retain the validated, file-bound POST. Renewal never re-enters script code.
pub(crate) struct Download {
    endpoint: Url,
    body: Value,
}

impl Download {
    pub(super) async fn fetch(&self, http: &Transport) -> Result<Url> {
        let response = http
            .value(http.client.post(self.endpoint.clone()).json(&self.body))
            .await?;
        let raw = crate::string(&response, "url")?;
        let url = Url::parse(raw).map_err(|_| Error::Invalid)?;
        if url.origin() != http.base.origin() && url.host_str() == http.base.host_str() {
            return Err(Error::Denied);
        }
        original(http.media_address(url.as_str())?)
    }
}

// A signed original is never interpreted as a playlist of further requests.
fn original(url: Url) -> Result<Url> {
    if url.path().to_ascii_lowercase().ends_with(".m3u8") {
        return Err(Error::Unsupported);
    }
    Ok(url)
}

impl Directory {
    pub(crate) fn validate(&self) -> Result<()> {
        let paths = match self {
            Self::Mount { list, files } => vec![list, files],
            Self::Drive {
                list,
                info,
                download,
            } => vec![list, info, download],
        };
        for (i, path) in paths.iter().enumerate() {
            if !path.starts_with('/')
                || path[1..].split('/').any(|s| {
                    s.is_empty()
                        || matches!(s, "." | "..")
                        || !s
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
                })
                || paths[..i]
                    .iter()
                    .any(|other| other.eq_ignore_ascii_case(path))
            {
                return Err(Error::Invalid);
            }
        }
        Ok(())
    }

    pub(super) async fn query(&self, http: &Transport, url: Url, body: &Value) -> Result<Value> {
        let fetch = || http.value(http.client.post(url.clone()).json(body));
        match self {
            Self::Mount { list, .. } if url == endpoint(http, list)? => mount(&fetch().await?),
            Self::Drive { info, .. } if url == endpoint(http, info)? && body == &json!({}) => {
                let data = fetch().await?;
                Ok(json!({"default_drive_id":identifier(&data["default_drive_id"])?}))
            }
            Self::Drive { list, .. } if url == endpoint(http, list)? => drive(&fetch().await?),
            _ => Err(Error::Denied),
        }
    }

    pub(crate) async fn resolve(
        &self,
        http: &Transport,
        key: &str,
        plan: Value,
    ) -> Result<(Url, Option<Download>)> {
        match self {
            Self::Mount { files, .. } => {
                let url = http.address(crate::string(&plan, "url")?)?;
                if url.query().is_some()
                    || !url
                        .path()
                        .starts_with(&format!("{}/", endpoint(http, files)?.path()))
                {
                    return Err(Error::Denied);
                }
                Ok((original(url)?, None))
            }
            Self::Drive { download, .. } => {
                let endpoint = endpoint(http, download)?;
                let body = &plan["request"]["body"];
                let drive = identifier(&body["drive_id"])?;
                let file = identifier(&body["file_id"])?;
                let expiry = body["expire_sec"]
                    .as_u64()
                    .filter(|n| (1..=14400).contains(n))
                    .ok_or(Error::Invalid)?;
                if !http.post
                    || key != format!("file:{drive}:{file}")
                    || plan
                        != json!({"request":{"method":"POST","url":endpoint.as_str(),
                        "body":{"drive_id":drive,"file_id":file,"expire_sec":expiry}},"urlPointer":"/url"})
                {
                    return Err(Error::Denied);
                }
                let download = Download {
                    endpoint,
                    body: body.clone(),
                };
                Ok((download.fetch(http).await?, Some(download)))
            }
        }
    }
}
