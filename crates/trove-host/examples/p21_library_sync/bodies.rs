use super::{
    Result, Stop, check,
    evidence::{self, Recipe},
    io,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::fs::File;
use weft_core::{client::Client, items::*};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proof {
    pub key: ItemBodyKey,
    pub revision: u32,
    pub bytes: usize,
    pub sha256: String,
    pub applied_version: ItemVersion,
}

pub fn key(recipe: &Recipe) -> ItemBodyKey {
    ItemBodyKey {
        space: evidence::space(),
        item_id: recipe.item_id.clone(),
    }
}

pub fn proof(recipe: &Recipe, revision: u32, value: &ItemBodySnapshot) -> Result<Proof> {
    let text = evidence::text(recipe, revision)?;
    check(
        value.state.key == key(recipe)
            && value.state.availability == ItemBodyAvailability::Ready
            && value.state.pending == 0
            && value.text.as_deref() == Some(&text)
            && value.structured.is_none(),
        "actual body text/version/availability mismatch",
    )?;
    Ok(Proof {
        key: key(recipe),
        revision,
        bytes: text.len(),
        sha256: io::sha256(text.as_bytes()),
        applied_version: value.state.applied_version.clone(),
    })
}

pub async fn edit(
    client: &Client,
    recipe: &Recipe,
    revision: u32,
    run_id: &str,
    log: &mut File,
    stop: &Stop,
) -> Result<Proof> {
    stop.check()?;
    let old = client.item_body_get(key(recipe)).await?;
    check(
        old.state.availability == ItemBodyAvailability::Ready && old.state.pending == 0,
        "source body must already be initialized",
    )?;
    if revision == 0 {
        check(
            old.state.head == 1 && !old.state.selected && old.text.as_deref() == Some(""),
            "original source body is not the recorded empty unselected body",
        )?;
    } else {
        proof(recipe, revision - 1, &old)?;
        check(
            !old.state.selected,
            "source selection changed between offline edits",
        )?;
    }
    let command_id = format!("p21-{run_id}-body-{}-{revision}", recipe.ordinal);
    let request = EditItemBody {
        key: key(recipe),
        command_id: command_id.clone(),
        expected_version: Some(old.state.applied_version),
        text: evidence::text(recipe, revision)?,
    };
    // Await the actual commit and its exact command retry; no cancellation race drops it.
    let apply_at = std::time::Instant::now();
    let result = client.item_body_edit(request.clone()).await?;
    let apply_ms = super::ms(apply_at);
    check(
        result.receipt.applied && result.receipt.durable && !result.receipt.duplicate,
        "body commit receipt",
    )?;
    let retry_at = std::time::Instant::now();
    let duplicate = client.item_body_edit(request).await?;
    let retry_ms = super::ms(retry_at);
    check(
        duplicate.receipt.duplicate
            && duplicate.receipt.durable
            && duplicate.receipt.applied
            && duplicate.receipt.batch_id == result.receipt.batch_id
            && duplicate.receipt.sequence == result.receipt.sequence
            && duplicate.snapshot == result.snapshot,
        "body command idempotency",
    )?;
    let proof = proof(recipe, revision, &result.snapshot)?;
    io::line(
        log,
        &json!({"kind":"body", "command_id":command_id, "proof":proof,
        "receipt":result.receipt, "retry_receipt":duplicate.receipt,
        "apply_ms":apply_ms,"retry_ms":retry_ms}),
    )?;
    // Local edit marks its source body selected. Source has no pair; keep its
    // persisted selection explicit and independent of the target's two selections.
    let unselected = client
        .item_body_select(SelectItemBody {
            key: key(recipe),
            selected: false,
        })
        .await?;
    check(!unselected.selected, "source selection did not clear")?;
    Ok(proof)
}

pub async fn verify(
    client: &Client,
    recipes: &[Recipe],
    expected: &[Proof],
    selected: bool,
) -> Result<Vec<ItemBodyState>> {
    check(recipes.len() == 3 && expected.len() == 3, "fixed body set")?;
    let mut states = Vec::new();
    for (i, (recipe, expected)) in recipes.iter().zip(expected).enumerate() {
        let actual = client.item_body_get(key(recipe)).await?;
        if selected && i < 2 {
            let actual_proof = proof(recipe, expected.revision, &actual)?;
            check(
                actual_proof == *expected && actual.state.selected,
                "selected body does not equal complete source text and version",
            )?;
        } else {
            check(
                !actual.state.selected
                    && actual.state.availability != ItemBodyAvailability::Ready
                    && actual.state.head == 0
                    && actual.state.pending == 0
                    && actual.state.applied_version.is_empty()
                    && actual.text.is_none()
                    && actual.structured.is_none(),
                "never-selected body was fetched or fabricated empty",
            )?;
        }
        states.push(actual.state);
    }
    let selection = client
        .item_body_selected(ListItemBodies {
            space: evidence::space(),
            after: String::new(),
            limit: 128,
        })
        .await?;
    let mut actual: Vec<_> = selection
        .entries
        .iter()
        .map(|s| s.key.item_id.clone())
        .collect();
    actual.sort();
    let mut expected_ids: Vec<_> = if selected {
        recipes[..2].iter().map(|r| r.item_id.clone()).collect()
    } else {
        Vec::new()
    };
    expected_ids.sort();
    check(
        !selection.has_more && actual == expected_ids,
        "persistent target selection set",
    )?;
    Ok(states)
}
