use super::*;
use crate::{CredentialRefresh, Error};

impl ContextRule {
    pub(super) fn validate(&self, collection: &CollectionRule) -> Result<(), Error> {
        if self.guards.len() + self.replace.len() > MAX_CONTEXT_OPERATIONS
            || self.replace.is_empty()
        {
            return Err(Error::Capacity);
        }
        let mut nodes = 0;
        constant(
            &serde_json::to_value(&self.initial).map_err(|_| Error::Invalid)?,
            0,
            &mut nodes,
        )?;
        for guard in &self.guards {
            match guard {
                ContextGuard::Equals { path, value } => {
                    path_keys(path, false)?;
                    constant(value, 0, &mut nodes)?;
                }
                ContextGuard::Absent { path }
                | ContextGuard::OriginMatches { path }
                | ContextGuard::CookieSession { path, .. } => path_keys(path, false)?,
                ContextGuard::KindIfPresent { path, expected } => {
                    path_keys(path, false)?;
                    validation::identifier(expected)?;
                }
                ContextGuard::AllowedOrigin { path, origins } => {
                    path_keys(path, false)?;
                    if origins.is_empty() || origins.len() > MAX_SCOPES {
                        return Err(Error::Capacity);
                    }
                    for origin in origins {
                        validation::origin(origin)?;
                    }
                }
                ContextGuard::OneOfPresent { paths } => {
                    if paths.len() < 2 || paths.len() > MAX_FIELDS {
                        return Err(Error::Capacity);
                    }
                    for path in paths {
                        path_keys(path, false)?;
                    }
                    let unique: std::collections::BTreeSet<_> = paths.iter().collect();
                    if unique.len() != paths.len() {
                        return Err(Error::Duplicate);
                    }
                }
                ContextGuard::OnlyKeys { path, keys } => {
                    path_keys(path, true)?;
                    if keys.len() > MAX_FIELDS {
                        return Err(Error::Capacity);
                    }
                    for key in keys {
                        context_key(key)?;
                    }
                    let unique: std::collections::BTreeSet<_> = keys.iter().collect();
                    if unique.len() != keys.len() {
                        return Err(Error::Duplicate);
                    }
                }
            }
        }
        let mut paths: Vec<&[String]> = Vec::new();
        for replace in &self.replace {
            path_keys(&replace.path, false)?;
            if paths
                .iter()
                .any(|p| replace.path.starts_with(p) || p.starts_with(&replace.path))
            {
                return Err(Error::Duplicate);
            }
            paths.push(&replace.path);
            value_rule(&replace.value, collection, 0, &mut nodes)?;
        }
        Ok(())
    }
}

impl ValidatedDeclaration {
    /// The owner calls this again under its original CAS lock. Validation of
    /// current material (including a nested Capture's expiry) is never cached.
    pub fn apply_context(
        &self,
        previous: Option<&[u8]>,
        refresh: &CredentialRefresh,
        now_ms: u64,
    ) -> Result<Vec<u8>, Error> {
        refresh.validate(now_ms)?;
        if refresh.provider != self.0.provider
            || refresh.rule_ref != self.rule_ref(&refresh.rule_ref.artifact)?
        {
            return Err(Error::Invalid);
        }
        self.0.collection.validate_materials(refresh, now_ms)?;
        let mut context = if let Some(bytes) = previous {
            if bytes.len() > MAX_CONTEXT_BYTES {
                return Err(Error::Capacity);
            }
            let value: Value = serde_json::from_slice(bytes).map_err(|_| Error::Invalid)?;
            if !value.is_object() {
                return Err(Error::Invalid);
            }
            value
        } else {
            serde_json::to_value(&self.0.context.initial).map_err(|_| Error::Invalid)?
        };
        for guard in &self.0.context.guards {
            guard.check(&context, previous.is_some(), &refresh.origin)?;
        }
        for replace in &self.0.context.replace {
            if replace.if_absent && get(&context, &replace.path)?.is_some() {
                continue;
            }
            let value = replacement(&replace.value, refresh)?;
            put(&mut context, &replace.path, value)?;
        }
        let bytes = serde_json::to_vec(&context).map_err(|_| Error::Invalid)?;
        if bytes.len() > MAX_CONTEXT_BYTES {
            return Err(Error::Capacity);
        }
        Ok(bytes)
    }
}

impl ContextGuard {
    fn check(&self, context: &Value, previous: bool, origin: &str) -> Result<(), Error> {
        let permitted = match self {
            Self::Equals { path, value } => get(context, path)? == Some(value),
            Self::Absent { path } => get(context, path)?.is_none(),
            Self::AllowedOrigin { path, origins } => get(context, path)?.is_none_or(|value| {
                value.as_str().is_some_and(|value| {
                    origins
                        .iter()
                        .any(|origin| value.trim_end_matches('/') == origin)
                })
            }),
            Self::OriginMatches { path } => get(context, path)?.is_none_or(|value| {
                value
                    .as_str()
                    .is_some_and(|value| value.trim_end_matches('/') == origin)
            }),
            Self::OneOfPresent { paths } => {
                let mut count = 0;
                for path in paths {
                    if get(context, path)?.is_some_and(|v| !v.is_null()) {
                        count += 1;
                    }
                }
                count == 1
            }
            Self::CookieSession {
                path,
                allow_anonymous,
            } => {
                !previous
                    || get(context, path)?
                        .and_then(Value::as_object)
                        .is_some_and(|credentials| {
                            (*allow_anonymous
                                && credentials.len() == 1
                                && credentials.get("kind").and_then(Value::as_str)
                                    == Some("anonymous"))
                                || (credentials.get("kind").and_then(Value::as_str)
                                    == Some("session")
                                    && credentials.get("cookie").is_some_and(Value::is_string)
                                    && credentials
                                        .get("user_agent")
                                        .is_none_or(|v| v.is_null() || v.is_string())
                                    && credentials.keys().all(|k| {
                                        matches!(k.as_str(), "kind" | "cookie" | "user_agent")
                                    }))
                        })
            }
            Self::KindIfPresent { path, expected } => get(context, path)?
                .is_none_or(|v| v.get("kind").and_then(Value::as_str) == Some(expected.as_str())),
            Self::OnlyKeys { path, keys } => get(context, path)?
                .and_then(Value::as_object)
                .is_some_and(|map| map.keys().all(|key| keys.contains(key))),
        };
        if permitted {
            Ok(())
        } else {
            Err(Error::Invalid)
        }
    }
}

fn get<'a>(context: &'a Value, path: &[String]) -> Result<Option<&'a Value>, Error> {
    let mut current = context;
    for key in path {
        let object = current.as_object().ok_or(Error::Invalid)?;
        let Some(value) = object.get(key) else {
            return Ok(None);
        };
        current = value;
    }
    Ok(Some(current))
}

fn put(context: &mut Value, path: &[String], value: Value) -> Result<(), Error> {
    let (last, parents) = path.split_last().ok_or(Error::Invalid)?;
    let mut current = context;
    for key in parents {
        current = current
            .as_object_mut()
            .ok_or(Error::Invalid)?
            .entry(key.clone())
            .or_insert_with(|| Value::Object(Default::default()));
    }
    current
        .as_object_mut()
        .ok_or(Error::Invalid)?
        .insert(last.clone(), value);
    Ok(())
}

fn replacement(value: &ContextValue, refresh: &CredentialRefresh) -> Result<Value, Error> {
    match value {
        ContextValue::Field { id } => match refresh
            .materials
            .iter()
            .find(|m| m.id == *id)
            .map(|m| &m.value)
        {
            None => Ok(Value::Null),
            Some(MaterialValue::Text(text)) => Ok(Value::String(text.clone())),
            Some(MaterialValue::CaptureV1(capture)) => {
                serde_json::to_value(capture).map_err(|_| Error::Invalid)
            }
        },
        ContextValue::Origin => Ok(Value::String(refresh.origin.clone())),
        ContextValue::Constant { value } => Ok(value.clone()),
        ContextValue::Object { fields } => fields
            .iter()
            .map(|(key, value)| Ok((key.clone(), replacement(value, refresh)?)))
            .collect::<Result<serde_json::Map<_, _>, Error>>()
            .map(Value::Object),
    }
}

fn value_rule(
    value: &ContextValue,
    collection: &CollectionRule,
    depth: usize,
    nodes: &mut usize,
) -> Result<(), Error> {
    node(depth, nodes)?;
    match value {
        ContextValue::Field { id } => {
            if !collection.fields.iter().any(|field| field.id == *id) {
                return Err(Error::Invalid);
            }
        }
        ContextValue::Origin => {}
        ContextValue::Constant { value } => constant(value, depth, nodes)?,
        ContextValue::Object { fields } => {
            if fields.len() > MAX_FIELDS {
                return Err(Error::Capacity);
            }
            for (key, value) in fields {
                context_key(key)?;
                value_rule(value, collection, depth + 1, nodes)?;
            }
        }
    }
    Ok(())
}

fn constant(value: &Value, depth: usize, nodes: &mut usize) -> Result<(), Error> {
    node(depth, nodes)?;
    match value {
        Value::Object(map) => {
            if map.len() > MAX_FIELDS {
                return Err(Error::Capacity);
            }
            for (key, value) in map {
                context_key(key)?;
                constant(value, depth + 1, nodes)?;
            }
        }
        Value::Array(values) => {
            if values.len() > MAX_FIELDS {
                return Err(Error::Capacity);
            }
            for value in values {
                constant(value, depth + 1, nodes)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn node(depth: usize, nodes: &mut usize) -> Result<(), Error> {
    *nodes += 1;
    if depth > MAX_PATH_DEPTH || *nodes > 256 {
        return Err(Error::Capacity);
    }
    Ok(())
}

fn path_keys(path: &[String], empty: bool) -> Result<(), Error> {
    if (!empty && path.is_empty()) || path.len() > MAX_PATH_DEPTH {
        return Err(Error::Invalid);
    }
    for key in path {
        context_key(key)?;
    }
    Ok(())
}

fn context_key(key: &str) -> Result<(), Error> {
    validation::identifier(key)?;
    if key == "route" {
        return Err(Error::Invalid);
    }
    Ok(())
}
