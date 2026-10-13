#![allow(dead_code)]

use std::path::PathBuf;

use serde_json::{Value, json};
use trove_browser_contract::{
    CredentialRefresh, CredentialTarget, Error,
    rules::{Declaration, MaterialValue},
};

pub const ID: &str = "11111111-1111-4111-8111-111111111111";
pub const NOW: u64 = 1_800_000_000_000;

pub fn bundle_path(provider: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../plugins")
        .join(provider.strip_prefix("trove.").unwrap())
        .join("browser-credentials.v1.json")
}

pub fn declaration(provider: &str) -> Declaration {
    Declaration::parse(&std::fs::read(bundle_path(provider)).unwrap()).unwrap()
}

pub fn target(provider: &str, expires_at_ms: u64) -> CredentialTarget {
    let declaration = declaration(provider);
    CredentialTarget {
        version: 1,
        session_id: ID.into(),
        provider: provider.into(),
        account_id: "22222222-2222-4222-8222-222222222222".into(),
        account_label: "Synthetic browser account".into(),
        remote_id: "selected-remote".into(),
        node_id: "selected-node".into(),
        account_revision: "1".into(),
        credential_revision: "0".into(),
        expires_at_ms,
        rule_ref: declaration.rule_ref("fixture-artifact-v1").unwrap(),
        collection: declaration.collection,
    }
}

/// Fixture inputs only. No collection or context-mapping implementation here.
pub fn refresh_json(provider: &str, origin: &str, fields: Value, now: u64) -> Value {
    let materials: Vec<_> = fields.as_object().unwrap().iter().filter(|(_, value)| !value.is_null())
        .map(|(id, value)| json!({"id":id,"value":{"kind":if id == "capture" {"capture_v1"} else {"text"},"value":value}})).collect();
    json!({"version":1,"request_id":ID,"session_id":ID,"provider":provider,
        "origin":origin,"captured_at_ms":now,"expires_at_ms":now+60_000,
        "rule_ref":declaration(provider).rule_ref("fixture-artifact-v1").unwrap(),"materials":materials})
}

pub fn refresh(provider: &str, origin: &str, fields: Value, now: u64) -> CredentialRefresh {
    serde_json::from_value(refresh_json(provider, origin, fields, now)).unwrap()
}

pub fn check(value: &CredentialRefresh, now: u64) -> Result<(), Error> {
    // The target stays bound to the original declaration even if the submitted
    // provider is changed by a negative case.
    value.validate_for(
        &target(&value.rule_ref.provider, now.saturating_add(300_000)),
        now,
    )
}

pub fn text<'a>(value: &'a CredentialRefresh, id: &str) -> &'a str {
    let MaterialValue::Text(value) = &value.materials.iter().find(|m| m.id == id).unwrap().value
    else {
        panic!("text fixture")
    };
    value
}

pub fn text_mut<'a>(value: &'a mut CredentialRefresh, id: &str) -> &'a mut String {
    let MaterialValue::Text(value) = &mut value
        .materials
        .iter_mut()
        .find(|m| m.id == id)
        .unwrap()
        .value
    else {
        panic!("text fixture")
    };
    value
}

pub fn capture_mut(value: &mut CredentialRefresh) -> &mut trove_browser_contract::Capture {
    let MaterialValue::CaptureV1(value) = &mut value
        .materials
        .iter_mut()
        .find(|m| m.id == "capture")
        .unwrap()
        .value
    else {
        panic!("capture fixture")
    };
    value
}
