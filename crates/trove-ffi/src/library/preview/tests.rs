use super::*;
use trove_core::library::{ItemContentKind, ItemMutation, Library};
use weft_core::{files::FileStore, service::Owner};

#[tokio::test]
async fn real_source_metadata_requires_the_entire_expected_item_file() {
    let temporary = tempfile::tempdir().unwrap();
    let store = FileStore::open(temporary.path().join("cas")).unwrap();
    let owner = Owner::open(&format!(
        "sqlite://{}?mode=rwc",
        temporary.path().join("items.db").display()
    ))
    .await
    .unwrap();
    owner.attach_files(store).unwrap();
    let input = temporary.path().join("source.bin");
    std::fs::write(&input, b"fixed-preview-source-metadata").unwrap();
    let manifest = owner.files().unwrap().import_file(input).await.unwrap();
    let expected = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    };
    let client = Client::direct(owner.clone());
    let library = Library::new(client.clone(), "m13-source-metadata");
    let receipt = library
        .apply(
            "m13-source".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "source".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "Original".into(),
                properties: Default::default(),
                file: Some(expected.clone()),
            }],
        )
        .await
        .unwrap();
    let request = ThumbnailRequest {
        workspace_id: library.space().workspace_id,
        source_item_id: receipt.created_items["source"].clone(),
        expected,
    };
    assert_eq!(
        check_source_metadata(&client, &library.space(), &request).await,
        Ok(())
    );
    let mut changed = request.clone();
    changed.expected.media_type = "image/png".into();
    assert_eq!(
        check_source_metadata(&client, &library.space(), &changed).await,
        Err(LibraryError::VersionChanged)
    );
    let mut changed = request.clone();
    changed.expected.size += 1;
    assert_eq!(
        check_source_metadata(&client, &library.space(), &changed).await,
        Err(LibraryError::VersionChanged)
    );
    let mut changed = request.clone();
    changed.expected.hash = "0".repeat(64);
    assert_eq!(
        check_source_metadata(&client, &library.space(), &changed).await,
        Err(LibraryError::VersionChanged)
    );
    assert_eq!(
        client
            .item_get_file_meta(GetItem {
                space: library.space(),
                item_id: request.source_item_id,
            })
            .await
            .unwrap(),
        request.expected
    );
    assert!(client.close().await);
    owner.close().await.unwrap();
}
