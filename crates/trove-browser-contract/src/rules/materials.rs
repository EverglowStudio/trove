use std::collections::{BTreeMap, BTreeSet};

use http::HeaderValue;

use super::*;
use crate::{
    CredentialRefresh, Error,
    credential::{MAX_COOKIE_BYTES, MAX_USER_AGENT_BYTES, revision},
    text,
};

impl CollectionRule {
    pub(crate) fn validate_materials(
        &self,
        refresh: &CredentialRefresh,
        now_ms: u64,
    ) -> Result<(), Error> {
        let scope = self.matching_scope(&refresh.origin)?;
        if refresh.materials.len() > MAX_FIELDS {
            return Err(Error::Capacity);
        }
        validation::bounded(&refresh.materials, MAX_MATERIAL_BYTES)?;
        let mut values = BTreeMap::new();
        for material in &refresh.materials {
            if values
                .insert(material.id.as_str(), &material.value)
                .is_some()
            {
                return Err(Error::Duplicate);
            }
            if !self.fields.iter().any(|field| field.id == material.id) {
                return Err(Error::Invalid);
            }
        }
        let scope_requires_cookie = !scope.required_cookies.is_empty();
        for field in &self.fields {
            let Some(value) = values.get(field.id.as_str()) else {
                if field.required
                    || (scope_requires_cookie
                        && matches!(field.validation, MaterialConstraint::Cookie { .. }))
                {
                    return Err(Error::Invalid);
                }
                continue;
            };
            match (value, &field.validation) {
                (MaterialValue::Text(value), MaterialConstraint::Header { max_bytes }) => {
                    header(value, *max_bytes)?
                }
                (MaterialValue::Text(value), MaterialConstraint::PositiveU64) => {
                    if revision(value)? == 0 {
                        return Err(Error::Invalid);
                    }
                }
                (MaterialValue::Text(value), MaterialConstraint::Hex { length }) => {
                    if value.len() != *length
                        || !value
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    {
                        return Err(Error::Invalid);
                    }
                }
                (
                    MaterialValue::Text(value),
                    MaterialConstraint::Cookie {
                        required,
                        allowed,
                        token_values,
                    },
                ) => {
                    cookie(
                        value,
                        required,
                        &scope.required_cookies,
                        &scope.forbidden_cookie_values,
                        allowed.as_deref(),
                        *token_values,
                    )?;
                }
                (MaterialValue::CaptureV1(capture), MaterialConstraint::CaptureV1) => {
                    capture_session(capture, refresh, now_ms)?;
                }
                _ => return Err(Error::Invalid),
            }
            if let FieldSource::CookieValue {
                field: dependency,
                name,
            } = &field.source
            {
                let Some(MaterialValue::Text(cookies)) = values.get(dependency.as_str()).copied()
                else {
                    return Err(Error::Invalid);
                };
                let MaterialValue::Text(actual) = value else {
                    return Err(Error::Invalid);
                };
                let mut matches = cookies
                    .split(';')
                    .filter_map(|pair| pair.trim_matches(' ').split_once('='))
                    .filter(|(key, _)| *key == name);
                if matches.next().map(|(_, v)| v) != Some(actual.as_str())
                    || matches.next().is_some()
                {
                    return Err(Error::HeaderScope);
                }
            }
            if let FieldSource::Header {
                transform: HeaderTransform::StripBearer,
                ..
            } = field.source
            {
                let MaterialValue::Text(token) = value else {
                    return Err(Error::Invalid);
                };
                if token.is_empty() || token.chars().any(char::is_whitespace) {
                    return Err(Error::HeaderScope);
                }
            }
        }
        Ok(())
    }
}

fn header(value: &str, max: usize) -> Result<(), Error> {
    if value.len() > max {
        return Err(Error::Capacity);
    }
    text(value, max)?;
    HeaderValue::from_str(value).map_err(|_| Error::HeaderScope)?;
    Ok(())
}

fn cookie(
    value: &str,
    required: &[String],
    scope_required: &[String],
    scope_forbidden: &[CookieForbiddenValue],
    allowed: Option<&[String]>,
    token_values: bool,
) -> Result<(), Error> {
    header(value, MAX_COOKIE_BYTES)?;
    let is_required =
        |name: &str| required.iter().any(|n| n == name) || scope_required.iter().any(|n| n == name);
    let forbidden_rule = |name: &str| scope_forbidden.iter().find(|rule| rule.name == name);
    let mut names = BTreeSet::new();
    for (index, part) in value.split(';').enumerate() {
        let (name, value) = part
            .trim_matches(' ')
            .split_once('=')
            .ok_or(Error::HeaderScope)?;
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
            || index >= 128
            || (names.contains(name)
                && (is_required(name) || forbidden_rule(name).is_some() || allowed.is_some()))
            || allowed.is_some_and(|names| !names.iter().any(|n| n == name))
            || value
                .bytes()
                .any(|b| !(0x21..=0x7e).contains(&b) || b == b'\\')
        {
            return Err(Error::HeaderScope);
        }
        if token_values
            && (value.is_empty()
                || value.len() > 1024
                || !value
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b)))
        {
            return Err(Error::HeaderScope);
        }
        if is_required(name) && (value.is_empty() || value.contains(['"', ','])) {
            return Err(Error::HeaderScope);
        }
        if forbidden_rule(name).is_some_and(|rule| rule.values.iter().any(|bad| bad == value)) {
            return Err(Error::HeaderScope);
        }
        names.insert(name);
    }
    if required
        .iter()
        .chain(scope_required)
        .any(|name| !names.contains(name.as_str()))
    {
        return Err(Error::HeaderScope);
    }
    Ok(())
}

fn capture_session(
    capture: &Capture,
    refresh: &CredentialRefresh,
    now_ms: u64,
) -> Result<(), Error> {
    capture.validate(now_ms)?;
    crate::credential::validate_uuid(&capture.capture_id)?;
    let expected_provider = refresh
        .provider
        .strip_prefix("trove.")
        .unwrap_or(&refresh.provider);
    if (capture.provider != expected_provider && capture.provider != refresh.provider)
        || capture.capture_id != refresh.request_id
        || capture.captured_at_ms != refresh.captured_at_ms
        || capture.expires_at_ms != refresh.expires_at_ms
        || crate::http_url(&capture.page.url)?
            .origin()
            .ascii_serialization()
            != refresh.origin
        || capture.page.source_key.is_some()
        || !capture.media.is_empty()
        || capture.page_metadata.is_some()
        || !capture.selected_asset_ids.is_empty()
        || capture.observed_snapshot.is_some()
    {
        return Err(Error::Invalid);
    }
    let headers = capture.page.headers.as_ref().ok_or(Error::HeaderScope)?;
    if headers.values.len() != 2 {
        return Err(Error::HeaderScope);
    }
    let mut authorization = false;
    let mut user_agent = false;
    for field in &headers.values {
        match field.name.to_ascii_lowercase().as_str() {
            "authorization" => {
                header(&field.value, MAX_COOKIE_BYTES)?;
                if authorization
                    || !field
                        .value
                        .strip_prefix("Bearer ")
                        .is_some_and(|v| !v.is_empty() && !v.chars().any(char::is_whitespace))
                {
                    return Err(Error::HeaderScope);
                }
                authorization = true;
            }
            "user-agent" => {
                if user_agent {
                    return Err(Error::HeaderScope);
                }
                header(&field.value, MAX_USER_AGENT_BYTES)?;
                user_agent = true;
            }
            _ => return Err(Error::HeaderScope),
        }
    }
    if !authorization || !user_agent {
        return Err(Error::HeaderScope);
    }
    Ok(())
}
