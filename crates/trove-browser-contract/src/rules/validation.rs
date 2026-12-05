use std::collections::BTreeSet;

use http::HeaderName;
use serde::Serialize;
use url::{Host, Url};

use super::*;
use crate::{Error, VERSION, text};

impl Declaration {
    pub fn parse(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() > MAX_RULE_BYTES {
            return Err(Error::Capacity);
        }
        let value: Self = serde_json::from_slice(bytes).map_err(|_| Error::Invalid)?;
        value.validate()?;
        Ok(value)
    }

    pub fn validate(&self) -> Result<ValidatedDeclaration, Error> {
        if self.version != VERSION {
            return Err(Error::Version);
        }
        provider(&self.provider)?;
        bounded(self, MAX_RULE_BYTES)?;
        self.collection.validate()?;
        self.context.validate(&self.collection)?;
        Ok(ValidatedDeclaration(self.clone()))
    }

    pub fn rule_ref(&self, artifact: &str) -> Result<RuleRef, Error> {
        self.validate()?.rule_ref(artifact)
    }

    pub fn apply_context(
        &self,
        previous: Option<&[u8]>,
        refresh: &crate::CredentialRefresh,
        now_ms: u64,
    ) -> Result<Vec<u8>, Error> {
        self.validate()?.apply_context(previous, refresh, now_ms)
    }
}

impl ValidatedDeclaration {
    pub fn provider(&self) -> &str {
        &self.0.provider
    }
    pub fn collection(&self) -> &CollectionRule {
        &self.0.collection
    }

    pub fn rule_ref(&self, artifact: &str) -> Result<RuleRef, Error> {
        text(artifact, 1024)?;
        let mut value = serde_json::to_value(&self.0).map_err(|_| Error::Invalid)?;
        canonical(&mut value);
        let bytes = serde_json::to_vec(&value).map_err(|_| Error::Invalid)?;
        Ok(RuleRef {
            provider: self.0.provider.clone(),
            artifact: artifact.into(),
            declaration_digest: blake3::hash(&bytes).to_hex().to_string(),
        })
    }
}

fn canonical(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.sort_keys();
            for v in map.values_mut() {
                canonical(v);
            }
        }
        Value::Array(array) => {
            for v in array {
                canonical(v);
            }
        }
        _ => {}
    }
}

impl RuleRef {
    pub fn validate(&self) -> Result<(), Error> {
        provider(&self.provider)?;
        text(&self.artifact, 1024)?;
        if self.declaration_digest.len() != 64
            || !self
                .declaration_digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}

impl CollectionRule {
    pub fn validate(&self) -> Result<(), Error> {
        bounded(self, MAX_COLLECTION_BYTES)?;
        if self.page_scopes.is_empty()
            || self.page_scopes.len() > MAX_SCOPES
            || self.fields.is_empty()
            || self.fields.len() > MAX_FIELDS
        {
            return Err(Error::Capacity);
        }
        let mut scopes = BTreeSet::new();
        for scope in &self.page_scopes {
            origin(&scope.origin)?;
            if !scopes.insert(&scope.origin) {
                return Err(Error::Duplicate);
            }
            names_list(&scope.required_cookies, true)?;
            forbidden_cookie_values_list(&scope.forbidden_cookie_values)?;
        }
        let request = match &self.collector {
            Collector::CookiesV1(parameters) => {
                self.cookie_root(&parameters.root)?;
                if let Some(names) = &parameters.names {
                    names_list(names, false)?;
                }
                None
            }
            Collector::RequestHeadersV1(parameters)
            | Collector::TokenIdentityV1(parameters)
            | Collector::SessionCaptureV1(parameters) => {
                self.cookie_root(&parameters.cookie_root)?;
                parameters.scope.validate()?;
                Some(&parameters.scope)
            }
        };
        if let Collector::TokenIdentityV1(parameters) | Collector::SessionCaptureV1(parameters) =
            &self.collector
            && (self
                .page_scopes
                .iter()
                .any(|scope| scope.include_subdomains)
                || !parameters.scope.optional_headers.is_empty())
        {
            return Err(Error::HeaderScope);
        }
        let mut ids = BTreeSet::new();
        for (index, field) in self.fields.iter().enumerate() {
            identifier(&field.id)?;
            if !ids.insert(&field.id) {
                return Err(Error::Duplicate);
            }
            field.validation.validate()?;
            match &field.source {
                FieldSource::CookieHeader => {
                    let Collector::CookiesV1(parameters) = &self.collector else {
                        return Err(Error::Invalid);
                    };
                    let MaterialConstraint::Cookie { allowed, .. } = &field.validation else {
                        return Err(Error::Invalid);
                    };
                    if allowed != &parameters.names {
                        return Err(Error::Invalid);
                    }
                }
                FieldSource::UserAgent => {
                    if !matches!(
                        field.validation,
                        MaterialConstraint::Header {
                            max_bytes: 1..=1024
                        }
                    ) {
                        return Err(Error::Invalid);
                    }
                }
                FieldSource::Header { name, transform } => {
                    header_name(name)?;
                    let scope = request.ok_or(Error::Invalid)?;
                    if !scope.required_headers.contains(name)
                        && !scope.optional_headers.contains(name)
                    {
                        return Err(Error::Invalid);
                    }
                    if name == "cookie" {
                        if *transform != HeaderTransform::None
                            || !matches!(field.validation, MaterialConstraint::Cookie { .. })
                        {
                            return Err(Error::Invalid);
                        }
                    } else if !matches!(field.validation, MaterialConstraint::Header { .. }) {
                        return Err(Error::Invalid);
                    }
                }
                FieldSource::Query { name } => {
                    identifier(name)?;
                    if request.is_none()
                        || matches!(
                            field.validation,
                            MaterialConstraint::CaptureV1 | MaterialConstraint::Cookie { .. }
                        )
                    {
                        return Err(Error::Invalid);
                    }
                }
                FieldSource::CookieValue {
                    field: dependency,
                    name,
                } => {
                    cookie_name(name)?;
                    if !self.fields[..index].iter().any(|f| {
                        f.id == *dependency
                            && matches!(f.validation, MaterialConstraint::Cookie { .. })
                    }) || matches!(
                        field.validation,
                        MaterialConstraint::CaptureV1 | MaterialConstraint::Cookie { .. }
                    ) {
                        return Err(Error::Invalid);
                    }
                }
                FieldSource::AccountIdentity => {
                    if !matches!(self.collector, Collector::TokenIdentityV1(_))
                        || !matches!(field.validation, MaterialConstraint::PositiveU64)
                        || !field.required
                    {
                        return Err(Error::Invalid);
                    }
                }
                FieldSource::SessionCheckKey => {
                    if !matches!(self.collector, Collector::TokenIdentityV1(_))
                        || !matches!(field.validation, MaterialConstraint::Header { .. })
                        || !field.required
                    {
                        return Err(Error::Invalid);
                    }
                }
                FieldSource::SessionCapture => {
                    if !matches!(self.collector, Collector::SessionCaptureV1(_))
                        || !matches!(field.validation, MaterialConstraint::CaptureV1)
                        || !field.required
                    {
                        return Err(Error::Invalid);
                    }
                }
            }
            if matches!(field.validation, MaterialConstraint::CaptureV1)
                && !matches!(field.source, FieldSource::SessionCapture)
            {
                return Err(Error::Invalid);
            }
        }
        if matches!(self.collector, Collector::TokenIdentityV1(_))
            && (!self
                .fields
                .iter()
                .any(|f| f.source == FieldSource::AccountIdentity)
                || !self
                    .fields
                    .iter()
                    .any(|f| f.source == FieldSource::SessionCheckKey))
        {
            return Err(Error::Invalid);
        }
        if matches!(self.collector, Collector::SessionCaptureV1(_))
            && (!self
                .fields
                .iter()
                .any(|f| f.source == FieldSource::SessionCapture)
                || !self.fields.iter().any(|f| {
                    f.source
                        == FieldSource::Query {
                            name: "secret".into(),
                        }
                        && f.required
                        && f.validation == MaterialConstraint::Hex { length: 16 }
                }))
        {
            return Err(Error::Invalid);
        }
        if self.page_scopes.iter().any(|scope| {
            !scope.required_cookies.is_empty() || !scope.forbidden_cookie_values.is_empty()
        }) {
            let cookie_fields: Vec<_> = self
                .fields
                .iter()
                .filter_map(|field| match &field.validation {
                    MaterialConstraint::Cookie { allowed, .. } => Some(allowed.as_deref()),
                    _ => None,
                })
                .collect();
            if cookie_fields.is_empty() {
                return Err(Error::Invalid);
            }
            for scope in &self.page_scopes {
                for name in scope
                    .required_cookies
                    .iter()
                    .chain(scope.forbidden_cookie_values.iter().map(|rule| &rule.name))
                {
                    if cookie_fields
                        .iter()
                        .any(|allowed| allowed.is_some_and(|list| !list.contains(name)))
                    {
                        return Err(Error::Invalid);
                    }
                }
            }
        }
        Ok(())
    }

    pub fn matching_scope(&self, value: &str) -> Result<&PageScope, Error> {
        self.validate()?;
        let selected = origin(value)?;
        let host = selected.host_str().ok_or(Error::HeaderScope)?;
        if let Some(exact) = self.page_scopes.iter().find(|scope| scope.origin == value) {
            return Ok(exact);
        }
        // Choose the most specific subdomain suffix (longest origin) deterministically,
        // independent of declaration array order. Duplicate origins are already rejected
        // by `validate()`, so the longest matching suffix is unique.
        self.page_scopes
            .iter()
            .filter(|scope| {
                if !scope.include_subdomains {
                    return false;
                }
                let root = &scope.origin["https://".len()..];
                host.ends_with(&format!(".{root}"))
            })
            .max_by_key(|scope| scope.origin.len())
            .ok_or(Error::HeaderScope)
    }

    pub fn validate_origin(&self, value: &str) -> Result<(), Error> {
        self.matching_scope(value).map(|_| ())
    }

    fn cookie_root(&self, root: &str) -> Result<(), Error> {
        let url = origin(&format!("https://{root}"))?;
        if url.host_str() != Some(root)
            || !self.page_scopes.iter().any(|scope| {
                let host = &scope.origin["https://".len()..];
                host == root || host.ends_with(&format!(".{root}"))
            })
        {
            return Err(Error::HeaderScope);
        }
        Ok(())
    }
}

impl RequestScope {
    fn validate(&self) -> Result<(), Error> {
        origin(&self.origin)?;
        if self.path.len() < 2
            || self.path.len() > 1024
            || !self.path.starts_with('/')
            || self.path.contains(['*', '?', '#', '\\'])
            || self
                .path
                .chars()
                .any(|c| c.is_control() || c.is_whitespace())
            || self.path.split('/').any(|s| matches!(s, "." | ".."))
        {
            return Err(Error::HeaderScope);
        }
        let request =
            Url::parse(&format!("{}{}", self.origin, self.path)).map_err(|_| Error::HeaderScope)?;
        if request.origin().ascii_serialization() != self.origin || request.path() != self.path {
            return Err(Error::HeaderScope);
        }
        if self.required_headers.is_empty()
            || self.required_headers.len() + self.optional_headers.len() > MAX_FIELDS
        {
            return Err(Error::Capacity);
        }
        let mut names = BTreeSet::new();
        for name in self.required_headers.iter().chain(&self.optional_headers) {
            header_name(name)?;
            if !names.insert(name) {
                return Err(Error::Duplicate);
            }
        }
        Ok(())
    }
}

impl MaterialConstraint {
    fn validate(&self) -> Result<(), Error> {
        match self {
            Self::Header { max_bytes } if !(1..=16 * 1024).contains(max_bytes) => {
                Err(Error::Capacity)
            }
            Self::Hex { length } if !(1..=1024).contains(length) => Err(Error::Capacity),
            Self::Cookie {
                required,
                allowed,
                token_values,
            } => {
                names_list(required, true)?;
                if let Some(allowed) = allowed {
                    names_list(allowed, false)?;
                    if required.iter().any(|name| !allowed.contains(name)) {
                        return Err(Error::Invalid);
                    }
                } else if *token_values {
                    return Err(Error::Invalid);
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

pub(super) fn bounded<T: Serialize>(value: &T, max: usize) -> Result<(), Error> {
    if serde_json::to_vec(value).map_err(|_| Error::Invalid)?.len() > max {
        Err(Error::Capacity)
    } else {
        Ok(())
    }
}

pub(crate) fn identifier(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 64
        || !value.as_bytes()[0].is_ascii_lowercase()
        || !value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        || matches!(value, "__proto__" | "prototype" | "constructor")
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

pub(crate) fn provider(value: &str) -> Result<(), Error> {
    text(value, 64)?;
    if !value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

pub(crate) fn origin(value: &str) -> Result<Url, Error> {
    text(value, 1024)?;
    let url = Url::parse(value).map_err(|_| Error::HeaderScope)?;
    if url.scheme() != "https"
        || url.origin().ascii_serialization() != value
        || url.port().is_some()
        || !matches!(url.host(), Some(Host::Domain(host)) if host.contains('.') && !host.ends_with('.')
            && host.split('.').all(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')))
    {
        return Err(Error::HeaderScope);
    }
    Ok(url)
}

fn names_list(names: &[String], empty: bool) -> Result<(), Error> {
    if (!empty && names.is_empty()) || names.len() > MAX_FIELDS {
        return Err(Error::Capacity);
    }
    let mut seen = BTreeSet::new();
    for name in names {
        cookie_name(name)?;
        if !seen.insert(name) {
            return Err(Error::Duplicate);
        }
    }
    Ok(())
}

fn forbidden_cookie_values_list(rules: &[CookieForbiddenValue]) -> Result<(), Error> {
    if rules.len() > MAX_FIELDS {
        return Err(Error::Capacity);
    }
    let mut seen_names = BTreeSet::new();
    for rule in rules {
        cookie_name(&rule.name)?;
        if !seen_names.insert(&rule.name) {
            return Err(Error::Duplicate);
        }
        if rule.values.is_empty() || rule.values.len() > MAX_FIELDS {
            return Err(Error::Capacity);
        }
        let mut seen_values = BTreeSet::new();
        for value in &rule.values {
            if value.is_empty()
                || value.len() > 1024
                || value
                    .bytes()
                    .any(|b| !(0x21..=0x7e).contains(&b) || b == b'\\' || b == b';')
            {
                return Err(Error::Invalid);
            }
            if !seen_values.insert(value) {
                return Err(Error::Duplicate);
            }
        }
    }
    Ok(())
}

fn cookie_name(value: &str) -> Result<(), Error> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        || matches!(value, "__proto__" | "prototype" | "constructor")
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn header_name(value: &str) -> Result<(), Error> {
    if value.len() > 128
        || HeaderName::from_bytes(value.as_bytes()).is_err()
        || value != value.to_ascii_lowercase()
        || value.starts_with("sec-")
        || value.starts_with("proxy-")
        || value.starts_with("x-forwarded-")
        || matches!(
            value,
            "host"
                | "connection"
                | "content-length"
                | "transfer-encoding"
                | "set-cookie"
                | "__proto__"
                | "prototype"
                | "constructor"
        )
    {
        return Err(Error::HeaderScope);
    }
    Ok(())
}
