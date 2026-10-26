//! Direct correctness contracts; these are not performance samples or fixture substitutes.
use super::*;
use std::{collections::BTreeMap, io::Write};
use trove_core::library::Library;
use weft_core::items::*;

#[test]
fn fixed_disk_mapping_reopens_and_rejects_unassigned_or_overwritten_slots() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let id = "12345678-abcd-4abc-8abc-123456789abc".to_owned();
    let mut mapping = disk::IdMap::create(directory.path(), "items", 4)?;
    mapping.put(2, &id, 7)?;
    assert!(mapping.put(2, &id, 7).is_err());
    assert!(mapping.put(4, &id, 7).is_err());
    assert!(mapping.get(0).is_err());
    assert!(mapping.put(0, &id.to_uppercase(), 1).is_err());
    mapping.sync()?;
    drop(mapping);
    let mut reopened = disk::IdMap::open(directory.path(), "items", 4)?;
    assert_eq!(reopened.get(2)?, (id, 7));
    assert!(disk::IdMap::open(directory.path(), "items", 3).is_err());
    assert!(disk::IdMap::create(directory.path(), "items", 4).is_err());
    Ok(())
}

#[test]
fn complete_stream_hash_detects_unconsumed_suffix_and_preserves_exact_bytes() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("rows.ndjson");
    let bytes = b"{\"a\":1}\n{\"a\":2}\n";
    std::fs::write(&path, bytes)?;
    let sha = format!("{:x}", Sha256::digest(bytes));
    let mut rows = input::Rows::open(&path)?;
    assert!(rows.next()?.is_some());
    assert!(rows.finish(&sha, bytes.len() as u64, 2).is_err());
    let mut rows = input::Rows::open(&path)?;
    while rows.next()?.is_some() {}
    assert_eq!(rows.finish(&sha, bytes.len() as u64, 2)?.rows, 2);
    std::fs::write(&path, b"{}")?;
    assert!(input::Rows::open(&path)?.next().is_err());
    let mut file = std::fs::File::create(&path)?;
    file.write_all(&vec![b'x'; 64 * 1024 + 1])?;
    assert!(input::Rows::open(&path)?.next().is_err());
    Ok(())
}

#[test]
fn projection_checksum_detects_duplicate_omission_and_expected_edit() -> Result<()> {
    let mut expected = disk::Bag::default();
    expected.add(&"a")?;
    expected.add(&"b")?;
    let mut duplicate = disk::Bag::default();
    duplicate.add(&"a")?;
    duplicate.add(&"a")?;
    assert_ne!(duplicate, expected);
    expected.replace(&"b", &"a")?;
    assert_eq!(duplicate, expected);
    assert!(input::ordinal("input-000000001").is_ok());
    assert!(input::ordinal("input-1").is_err());
    assert!(input::ordinal("input-001000000").is_err());
    Ok(())
}

#[tokio::test]
async fn real_host_typed_receipt_graph_close_strict_reopen_and_raw_rebuild() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path().join("library");
    let host = TroveHost::initialize(config(&root)).await?;
    let mutations = vec![
        ItemMutation::Create {
            temp_id: "root".into(),
            kind: ItemContentKind::Metadata,
            types: vec![weft_core::items::DIRECTORY_TYPE.into()],
            title: "root".into(),
            properties: BTreeMap::new(),
            file: None,
        },
        ItemMutation::Create {
            temp_id: "doc".into(),
            kind: ItemContentKind::Text,
            types: vec!["trove:document".into()],
            title: "doc".into(),
            properties: BTreeMap::new(),
            file: None,
        },
        ItemMutation::Create {
            temp_id: "file".into(),
            kind: ItemContentKind::File,
            types: Vec::new(),
            title: "file".into(),
            properties: BTreeMap::new(),
            file: Some(ItemFile {
                hash: blake3::hash(b"descriptor only").to_hex().to_string(),
                size: 15,
                media_type: "application/octet-stream".into(),
            }),
        },
        ItemMutation::Link {
            relation: weft_core::items::DIRECTORY_RELATION.into(),
            types: Vec::new(),
            temp_id: "a".into(),
            parent: ItemRef::Temp("root".into()),
            child: ItemRef::Temp("doc".into()),
            name: "same-name".into(),
            properties: BTreeMap::new(),
            order: ItemOrderTarget::End,
        },
        ItemMutation::Link {
            relation: weft_core::items::DIRECTORY_RELATION.into(),
            types: Vec::new(),
            temp_id: "b".into(),
            parent: ItemRef::Temp("root".into()),
            child: ItemRef::Temp("doc".into()),
            name: "same-name".into(),
            properties: BTreeMap::new(),
            order: ItemOrderTarget::End,
        },
        ItemMutation::Link {
            relation: weft_core::items::DIRECTORY_RELATION.into(),
            types: Vec::new(),
            temp_id: "self".into(),
            parent: ItemRef::Temp("root".into()),
            child: ItemRef::Temp("root".into()),
            name: "cycle".into(),
            properties: BTreeMap::new(),
            order: ItemOrderTarget::End,
        },
    ];
    let create: Result<_> = async {
        let library = Library::local(host.files().owner(), "p21-direct-contract");
        let result = library
            .apply("create".into(), None, mutations.clone())
            .await?;
        observe::receipt(&result, false)?;
        check(
            result.state.key.app_id == "trove"
                && result.state.item_count == 3
                && result.state.edge_count == 3,
            "direct product namespace/counts",
        )?;
        Ok(result)
    }
    .await;
    let close = host.close().await;
    let repeated = host.close().await;
    let original = create?;
    close?;
    repeated?;
    drop(host);

    let host = TroveHost::open(config(&root)).await?;
    let operation: Result<()> = async {
        let owner = host.files().owner();
        let library = Library::local(owner.clone(), "p21-direct-contract");
        check(
            observe::cache(&owner).await?.imports == 0 && library.state().await? == original.state,
            "strict reopen identity/cold cache",
        )?;
        let duplicate = library.apply("create".into(), None, mutations).await?;
        observe::receipt(&duplicate, true)?;
        check(
            duplicate.receipt.batch_id == original.receipt.batch_id
                && duplicate.created_items == original.created_items
                && duplicate.created_edges == original.created_edges,
            "persistent receipt mapping",
        )?;
        let root_id = &original.created_items["root"];
        let first = library
            .children(Some(root_id.clone()), String::new(), 1)
            .await?;
        check(
            first.has_more
                && first.entries[0]
                    .edge
                    .as_ref()
                    .is_some_and(|edge| edge.id == original.created_edges["a"]),
            "first live keyset",
        )?;
        let second = library
            .children(Some(root_id.clone()), first.through, 1)
            .await?;
        check(
            second.has_more
                && second.entries[0].edge.as_ref().is_some_and(|edge| {
                    edge.id == original.created_edges["b"] && edge.name == "same-name"
                }),
            "same-name second Entry identity",
        )?;
        let key = library.space();
        let file_id = original.created_items["file"].clone();
        let facts = owner
            .storage(move |store| {
                Box::pin(async move { Ok(store.item_local_file(&key, &file_id).await) })
            })
            .await??;
        check(facts.is_none(), "descriptor was falsely marked available")?;
        let key = ItemBodyKey {
            space: library.space(),
            item_id: original.created_items["doc"].clone(),
        };
        let body = owner
            .storage(move |store| Box::pin(async move { Ok(store.item_body_state(&key).await) }))
            .await??;
        check(
            body.availability == ItemBodyAvailability::Ready && body.head == 1 && !body.selected,
            "empty document header is independent of body selection",
        )?;
        check(
            observe::cache(&owner).await?.imports == 0,
            "SQL queries unexpectedly import CRDTs",
        )?;
        let key = library.space();
        let rebuilt = owner
            .storage_write(move |store| Box::pin(async move { Ok(store.item_rebuild(&key).await) }))
            .await??;
        check(
            rebuilt == original.state,
            "actual raw reconstruction changed state",
        )?;
        let parents = library
            .parents(original.created_items["doc"].clone(), String::new(), 128)
            .await?;
        check(
            parents.entries.len() == 2 && !parents.has_more,
            "parallel edges after rebuild",
        )?;
        observe::budget(&observe::cache(&owner).await?)?;
        Ok(())
    }
    .await;
    let close = host.close().await;
    let repeated = host.close().await;
    operation?;
    close?;
    repeated?;
    let missing = directory.path().join("missing-library");
    check(
        TroveHost::open(config(&missing)).await.is_err() && !missing.exists(),
        "strict missing root must not initialize",
    )?;
    Ok(())
}
