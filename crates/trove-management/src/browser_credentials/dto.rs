//! Public declaration identities at the existing Management protobuf boundary.
use crate::api;
use trove_browser_contract::rules::RuleRef;

pub(crate) fn rule_wire(rule: RuleRef) -> api::BrowserCredentialRuleRef {
    api::BrowserCredentialRuleRef {
        provider: rule.provider,
        artifact: rule.artifact,
        declaration_digest: rule.declaration_digest,
        ..Default::default()
    }
}

pub(crate) fn rule_contract(rule: api::BrowserCredentialRuleRef) -> RuleRef {
    RuleRef {
        provider: rule.provider,
        artifact: rule.artifact,
        declaration_digest: rule.declaration_digest,
    }
}
