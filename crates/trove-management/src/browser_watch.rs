//! Local non-secret browser configuration. Rules and credentials are never stored here.
use crate::{Error, Management, Result, api};
use serde::{Deserialize, Serialize};

pub const MAX_BINDINGS: usize = trove_browser_helper::native::MAX_CREDENTIAL_WATCH_BINDINGS;
const MAX_TAB_ID: u64 = trove_browser_contract::credential::MAX_SAFE_INTEGER;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrowserWatchBinding {
    pub binding_id: String,
    pub account_id: String,
    pub browser_id: String,
    pub tab_id: u64,
    pub page_url: String,
    pub extension_origin: String,
    pub enabled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrowserWatchBindingRecord {
    pub binding: BrowserWatchBinding,
    pub revision: u64,
}

/// A bounded public metadata snapshot. Enrollment must recheck it under the
/// original Store fence; a discovery result alone never authorizes a write.
#[derive(Clone, PartialEq)]
pub(crate) struct EnrollmentSnapshot {
    pub accounts: Vec<api::Record>,
    pub bindings: Vec<BrowserWatchBindingRecord>,
}

impl EnrollmentSnapshot {
    pub fn profile(&self) -> Option<(&str, &str)> {
        let mut profiles = self.bindings.iter().filter(|r| r.binding.enabled).map(|r| {
            (
                r.binding.browser_id.as_str(),
                r.binding.extension_origin.as_str(),
            )
        });
        let first = profiles.next()?;
        profiles.all(|profile| profile == first).then_some(first)
    }

    pub fn candidates(&self) -> Vec<&api::Account> {
        if self.bindings.len() >= MAX_BINDINGS || self.profile().is_none() {
            return Vec::new();
        }
        self.unique_accounts()
            .into_iter()
            .filter(|account| {
                !self
                    .bindings
                    .iter()
                    .any(|r| r.binding.account_id == account.id)
            })
            .collect()
    }

    pub fn rebind_candidates(&self) -> Vec<&api::Account> {
        if self.profile().is_none() {
            return Vec::new();
        }
        self.unique_accounts()
            .into_iter()
            .filter(|account| {
                let mut bindings = self
                    .bindings
                    .iter()
                    .filter(|r| r.binding.account_id == account.id);
                matches!((bindings.next(), bindings.next()), (Some(r), None) if r.binding.enabled)
            })
            .collect()
    }

    fn unique_accounts(&self) -> Vec<&api::Account> {
        let accounts: Vec<_> = self
            .accounts
            .iter()
            .filter_map(|record| match record.value.as_ref()? {
                api::record::Value::Account(account) if account.enabled => Some(account.as_ref()),
                _ => None,
            })
            .collect();
        accounts
            .iter()
            .copied()
            .filter(|account| {
                accounts
                    .iter()
                    .filter(|a| a.provider == account.provider)
                    .count()
                    == 1
            })
            .collect()
    }

    pub fn admits(&self, binding: &BrowserWatchBinding) -> bool {
        self.admission_revision(binding).is_some()
    }

    pub fn admission_revision(&self, binding: &BrowserWatchBinding) -> Option<u64> {
        if !binding.enabled
            || self.profile() != Some((&binding.browser_id, &binding.extension_origin))
        {
            return None;
        }
        if self.candidates().iter().any(|a| a.id == binding.account_id) {
            return Some(0);
        }
        if !self
            .rebind_candidates()
            .iter()
            .any(|a| a.id == binding.account_id)
        {
            return None;
        }
        let old = self
            .bindings
            .iter()
            .find(|r| r.binding.binding_id == binding.binding_id)?;
        let mut expected = old.binding.clone();
        expected.tab_id = binding.tab_id;
        expected.page_url = binding.page_url.clone();
        (expected == *binding).then_some(old.revision)
    }
}

impl BrowserWatchBinding {
    pub fn validate(&self) -> Result<()> {
        crate::store::uuid(&self.binding_id)?;
        crate::store::uuid(&self.account_id)?;
        crate::store::uuid(&self.browser_id)?;
        let url = trove_browser_contract::http_url(&self.page_url)?;
        let extension = self
            .extension_origin
            .strip_prefix("chrome-extension://")
            .ok_or(Error::Invalid("browser extension origin"))?;
        // Match native transport's exact page and extension-origin grammar.
        if self.tab_id > MAX_TAB_ID
            || url.scheme() != "https"
            || url.port().is_some()
            || !url.domain().is_some_and(|host| {
                host.contains('.')
                    && !host.ends_with('.')
                    && host.split('.').all(|part| {
                        !part.is_empty()
                            && part
                                .bytes()
                                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                    })
            })
            || self.page_url.contains('#')
            || url.as_str() != self.page_url
            || extension.len() != 32
            || !extension.bytes().all(|byte| (b'a'..=b'p').contains(&byte))
        {
            return Err(Error::Invalid("browser watch binding"));
        }
        Ok(())
    }
}

impl Management {
    /// Configuration is local-admin only at the RPC boundary. Every enabled
    /// admission uses the current registered rule; the owner prepares again
    /// on start/reconnect and before collecting credentials.
    pub async fn put_browser_watch_binding(
        &self,
        binding: BrowserWatchBinding,
        expected_revision: u64,
    ) -> Result<BrowserWatchBindingRecord> {
        binding.validate()?;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        if binding.enabled {
            let prepared = self.prepare_browser_credential(&binding.account_id).await?;
            let collection: trove_browser_contract::rules::CollectionRule =
                serde_json::from_slice(&prepared.collection_json).map_err(|_| Error::Schema)?;
            let url = trove_browser_contract::http_url(&binding.page_url)?;
            collection.validate_origin(&url.origin().ascii_serialization())?;
        }
        self.store
            .put_browser_watch_binding(binding, expected_revision)
            .await
    }
}

impl TryFrom<api::BrowserWatchBinding> for BrowserWatchBinding {
    type Error = Error;
    fn try_from(value: api::BrowserWatchBinding) -> Result<Self> {
        let binding = Self {
            binding_id: value.binding_id,
            account_id: value.account_id,
            browser_id: value.browser_id,
            tab_id: value.tab_id,
            page_url: value.page_url,
            extension_origin: value.extension_origin,
            enabled: value.enabled,
        };
        binding.validate()?;
        Ok(binding)
    }
}
impl From<BrowserWatchBinding> for api::BrowserWatchBinding {
    fn from(value: BrowserWatchBinding) -> Self {
        Self {
            binding_id: value.binding_id,
            account_id: value.account_id,
            browser_id: value.browser_id,
            tab_id: value.tab_id,
            page_url: value.page_url,
            extension_origin: value.extension_origin,
            enabled: value.enabled,
            ..Default::default()
        }
    }
}
impl From<BrowserWatchBindingRecord> for api::BrowserWatchBindingRecord {
    fn from(value: BrowserWatchBindingRecord) -> Self {
        Self {
            binding: Some(value.binding.into()).into(),
            revision: value.revision,
            ..Default::default()
        }
    }
}

impl TryFrom<api::BrowserWatchBindingRecord> for BrowserWatchBindingRecord {
    type Error = Error;
    fn try_from(value: api::BrowserWatchBindingRecord) -> Result<Self> {
        if value.revision == 0 || value.revision > i64::MAX as u64 {
            return Err(Error::Schema);
        }
        Ok(Self {
            binding: value
                .binding
                .into_option()
                .ok_or(Error::Invalid("browser watch binding required"))?
                .try_into()?,
            revision: value.revision,
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn account(id: &str, provider: &str, enabled: bool) -> api::Record {
        api::Record {
            revision: 1,
            value: Some(api::record::Value::Account(
                api::Account {
                    id: id.into(),
                    provider: provider.into(),
                    enabled,
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        }
    }

    #[test]
    fn enrollment_requires_unique_account_existing_profile_and_no_disabled_binding() {
        let anchor = BrowserWatchBindingRecord {
            binding: binding(),
            revision: 1,
        };
        let id = uuid::Uuid::now_v7().to_string();
        let base = EnrollmentSnapshot {
            accounts: vec![
                account(&anchor.binding.account_id, "anchor", true),
                account(&id, "new", true),
            ],
            bindings: vec![anchor.clone()],
        };
        assert_eq!(base.candidates().len(), 1);
        let mut candidate = anchor.binding.clone();
        candidate.binding_id = uuid::Uuid::now_v7().to_string();
        candidate.account_id = id.clone();
        assert!(base.admits(&candidate));
        let mut ambiguous = base.clone();
        ambiguous
            .accounts
            .push(account(&uuid::Uuid::now_v7().to_string(), "new", true));
        assert!(ambiguous.candidates().is_empty());
        let mut disabled = base.clone();
        candidate.enabled = false;
        disabled.bindings.push(BrowserWatchBindingRecord {
            binding: candidate,
            revision: 1,
        });
        assert!(disabled.candidates().is_empty());
        let mut other_profile = base.clone();
        let mut other = anchor.clone();
        other.binding.browser_id = uuid::Uuid::now_v7().to_string();
        other_profile.bindings.push(other);
        assert!(other_profile.candidates().is_empty());
        let mut no_anchor = base.clone();
        no_anchor.bindings[0].binding.enabled = false;
        assert!(no_anchor.candidates().is_empty());
        let mut full = base;
        full.bindings = vec![anchor; MAX_BINDINGS];
        assert!(full.candidates().is_empty());
    }

    fn binding() -> BrowserWatchBinding {
        BrowserWatchBinding {
            binding_id: uuid::Uuid::now_v7().to_string(),
            account_id: uuid::Uuid::now_v7().to_string(),
            browser_id: uuid::Uuid::now_v7().to_string(),
            tab_id: 0,
            page_url: "https://site.example/account".into(),
            extension_origin: "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            enabled: true,
        }
    }

    #[test]
    fn watch_configuration_requires_exact_native_identity_and_https_page() {
        binding().validate().unwrap();
        for page in [
            "http://site.example/account",
            "https://user:secret@site.example/",
            "https://site.example/#fragment",
            "https://SITE.example/",
            "https://site.example",
            "file:///private",
            "https://site.example:8443/",
            "https://site.example:443/",
            "https://127.0.0.1/",
            "https://localhost/",
            "https://site.example./",
            "https://bad_name.example/",
        ] {
            let mut value = binding();
            value.page_url = page.into();
            assert!(value.validate().is_err());
        }
        for origin in [
            "https://site.example",
            "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/",
            "chrome-extension://qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq",
        ] {
            let mut value = binding();
            value.extension_origin = origin.into();
            assert!(value.validate().is_err());
        }
        let mut value = binding();
        value.tab_id = MAX_TAB_ID;
        value.validate().unwrap();
        value.tab_id += 1;
        assert!(value.validate().is_err());
        for field in ["binding_id", "account_id", "browser_id"] {
            let mut value = serde_json::to_value(binding()).unwrap();
            value[field] = serde_json::json!(uuid::Uuid::nil().to_string());
            assert!(
                serde_json::from_value::<BrowserWatchBinding>(value)
                    .unwrap()
                    .validate()
                    .is_err()
            );
        }
    }

    #[test]
    fn configuration_cannot_carry_credentials_or_rule_snapshots() {
        for field in [
            "context",
            "materials",
            "credentials",
            "rule_ref",
            "collection",
            "dirty",
        ] {
            let mut value = serde_json::to_value(binding()).unwrap();
            value[field] = serde_json::json!({"unexpected":"value"});
            assert!(serde_json::from_value::<BrowserWatchBinding>(value).is_err());
        }
        let record = BrowserWatchBindingRecord {
            binding: binding(),
            revision: 2,
        };
        let wire: api::BrowserWatchBindingRecord = record.clone().into();
        assert_eq!(BrowserWatchBindingRecord::try_from(wire).unwrap(), record);
        let mut wire: api::BrowserWatchBindingRecord = record.into();
        wire.revision = 0;
        assert!(BrowserWatchBindingRecord::try_from(wire).is_err());
    }
}
