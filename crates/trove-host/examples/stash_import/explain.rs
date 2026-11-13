//! Real Store query plans on the host's existing Owner, outside benchmark samples.
use super::{Failure, Result, hex, query};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::Arc,
};
use trove_core::library::{Library, catalog::WORK_TYPE};
use weft_core::{ConnectError, items::*, service::Owner};

pub async fn run(
    snapshot: &str,
    library: &Library,
    owner: &Arc<Owner>,
    seed: u64,
    page_size: u32,
    output: &Path,
) -> Result<Value> {
    if !output.is_absolute() || !(1..=128).contains(&page_size) {
        return Err(Failure("explain_options"));
    }
    let before = library
        .state()
        .await
        .map_err(|_| Failure("explain_state"))?;
    if before.pending != 0 {
        return Err(Failure("explain_pending"));
    }
    let query = query::specification(seed);
    // Catalog::works adds this Work intersection before invoking Library::query.
    let mut page_query = query.clone();
    page_query.predicate = ItemPredicate::And {
        predicates: vec![
            page_query.predicate,
            ItemFilter {
                types: vec![WORK_TYPE.into()],
                properties: Vec::new(),
            }
            .into(),
        ],
    };
    let count_request = ItemSelectionExplainRequest::Count {
        request: ItemSelectionCountRequest {
            scope: ItemSelectionScope {
                selection: ItemSelection::Query { query },
                groups: Vec::new(),
                unit_predicate: Default::default(),
                generation: "stash-benchmark-v1".into(),
            },
            mode: DateCountMode::Exact,
        },
    };
    let space = library.space();
    let actual_query = page_query.clone();
    let actual_count = count_request.clone();
    let (page_plan, count_plan) = owner
        .storage(move |store| {
            Box::pin(async move {
                let page = store
                    .item_query_explain(&space, &actual_query, "", page_size)
                    .await
                    .map_err(|_| ConnectError::internal("page explain failed"))?;
                let count = store
                    .item_selection_explain(&space, &actual_count)
                    .await
                    .map_err(|_| ConnectError::internal("count explain failed"))?;
                Ok((page, count))
            })
        })
        .await
        .map_err(|_| Failure("store_explain"))?;
    if before
        != library
            .state()
            .await
            .map_err(|_| Failure("explain_state"))?
    {
        return Err(Failure("explain_state_changed"));
    }
    let artifact = json!({"format":1,"suite":"stash_import_explain","snapshot_sha256":snapshot,"seed":seed,"page_size":page_size,
        "page":{"query":page_query,"after":"","plan":page_plan},"count":{"request":count_request,"plan":count_plan},
        "sql":null,"sql_status":"not_exposed_by_store_explain_api"});
    let data = serde_json::to_vec_pretty(&artifact).map_err(|_| Failure("explain_encode"))?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(output)
        .map_err(|_| Failure("explain_output_create"))?;
    file.write_all(&data)
        .and_then(|()| file.write_all(b"\n"))
        .and_then(|()| file.sync_all())
        .map_err(|_| Failure("explain_output_write"))?;
    drop(file);
    File::open(output.parent().ok_or(Failure("explain_output_parent"))?)
        .and_then(|file| file.sync_all())
        .map_err(|_| Failure("explain_output_sync"))?;
    let mut hash = Sha256::new();
    hash.update(&data);
    hash.update(b"\n");
    Ok(
        json!({"artifact_sha256":hex(&hash.finalize()),"artifact_bytes":data.len()+1,"page_plan_rows":page_plan.len(),"count_plan_rows":count_plan.len(),
        "seed":seed,"page_size":page_size,"sql_available":false}),
    )
}
