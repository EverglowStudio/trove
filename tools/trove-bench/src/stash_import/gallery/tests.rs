//! Synthetic source/ZIP contracts; the actual provider lane is explicitly opt-in.
use super::*;
use crate::tests::{Fixture, close_source, connect, imported, insert};

use weft_archive::PageId;

#[path = "fixtures.rs"]
mod fixtures;
use fixtures::*;

fn decode(value: &str) -> Vec<u8> {
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|bytes| u8::from_str_radix(std::str::from_utf8(bytes).unwrap(), 16).unwrap())
        .collect()
}

fn member(path: &str, size: u64) -> GalleryMember {
    let archive = FileOrigin {
        file_id: 30,
        path: "/data/direct.zip".into(),
        size: decode(ZIP_HEX).len() as u64,
        primary: false,
        zip_file_id: None,
        folder_zip_file_id: None,
        duration: None,
        format: None,
        md5: Some(ZIP_MD5.into()),
        oshash: None,
    };
    GalleryMember {
        gallery_id: 2,
        image_id: 10,
        archive,
        declared_member_path: path.into(),
        file: FileOrigin {
            file_id: 31,
            path: format!("/data/direct.zip/{path}"),
            size,
            primary: true,
            zip_file_id: Some(30),
            folder_zip_file_id: Some(30),
            duration: None,
            format: Some("png".into()),
            md5: Some(RED_MD5.into()),
            oshash: None,
        },
    }
}

fn page(name: &str, entry: u32, size: u64) -> PageInfo {
    PageInfo {
        id: PageId {
            archive_key: "synthetic".into(),
            entry,
        },
        name: name.into(),
        encoded_size: size,
        archive_compressed_size: Some(size),
        crc32: None,
        availability: PageAvailability::Readable,
    }
}

#[test]
fn exact_selection_never_uses_basename_and_ignores_unselected_oversized_images() {
    let mut large = page("extra/large.png", 2, MAX_PAGE_BYTES + 1);
    large.availability = PageAvailability::TooLarge;
    let pages = vec![
        page("book/page2.png", 0, 69),
        page("other/page2.png", 1, 69),
        large,
    ];
    assert_eq!(
        exact_page(&pages, &member("book/page2.png", 69))
            .unwrap()
            .unwrap()
            .id
            .entry,
        0
    );
    assert!(
        exact_page(&pages, &member("page2.png", 69))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        exact_page(&pages, &member("book/page2.png", 70)).err(),
        Some(Failure("gallery_member_size"))
    );
    assert_eq!(
        exact_page(&pages, &member("extra/large.png", MAX_PAGE_BYTES + 1)).err(),
        Some(Failure("gallery_member_unavailable"))
    );
    let mut duplicates = pages.clone();
    duplicates.push(page("book/page2.png", 9, 69));
    assert_eq!(
        exact_page(&duplicates, &member("book/page2.png", 69)).err(),
        Some(Failure("gallery_member_ambiguous"))
    );
    assert!(!image_name("__MACOSX/page.png"));
    assert!(!image_name("book/._page.png"));
    assert!(!image_name("book/readme.txt"));
    assert_eq!(
        display_name("book/chapter/page2.PNG", Some("book"), 2, 4).unwrap(),
        "chapter_0002_page2.png"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zip_runtime_reads_only_selected_encoded_pages_and_closes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("synthetic.zip");
    let encoded = decode(ZIP_HEX);
    fs::write(&path, &encoded).unwrap();
    let archive = archive::open(path.clone()).await.unwrap();
    assert_eq!(
        archive
            .pages()
            .iter()
            .map(|page| page.name.as_str())
            .collect::<Vec<_>>(),
        ["book/page2.png", "book/page10.png", "extra/other.png"]
    );
    let page = archive.pages()[0].clone();
    assert_eq!(archive.read(&page).await.unwrap(), decode(RED_HEX));
    archive.close().await.unwrap();
    assert_eq!(fs::read(&path).unwrap(), encoded);
    let invalid = directory.path().join("invalid.zip");
    fs::write(&invalid, b"synthetic non-ZIP").unwrap();
    assert!(archive::open(invalid).await.is_err());
}

async fn fixture() -> Fixture {
    let fixture = Fixture::new(2).await;
    let connection = connect(&fixture.snapshot).await;
    let zip = decode(ZIP_HEX);
    for (id, name) in [(30, "direct.zip"), (40, "additional.zip")] {
        insert(
            &connection,
            "files",
            &[
                ("id", id.into()),
                ("basename", name.into()),
                ("parent_folder_id", 1_i64.into()),
                ("size", (zip.len() as i64).into()),
                ("zip_file_id", weft_storage::sea_orm::Value::BigInt(None)),
            ],
        )
        .await;
        insert(
            &connection,
            "files_fingerprints",
            &[
                ("file_id", id.into()),
                ("type", "md5".into()),
                ("fingerprint", ZIP_MD5.into()),
            ],
        )
        .await;
    }
    insert(
        &connection,
        "galleries_files",
        &[
            ("gallery_id", 2_i64.into()),
            ("file_id", 30_i64.into()),
            ("primary", true.into()),
        ],
    )
    .await;
    for (folder, zip, path) in [
        (31_i64, 30_i64, "/data/direct.zip/book"),
        (41, 40, "/data/additional.zip/extra"),
    ] {
        insert(
            &connection,
            "folders",
            &[
                ("id", folder.into()),
                ("path", path.into()),
                ("zip_file_id", zip.into()),
            ],
        )
        .await;
    }
    for image in [10_i64, 11] {
        insert(
            &connection,
            "images",
            &[
                ("id", image.into()),
                ("title", "Synthetic source image".into()),
                ("rating", weft_storage::sea_orm::Value::BigInt(None)),
            ],
        )
        .await;
        insert(
            &connection,
            "galleries_images",
            &[("gallery_id", 2_i64.into()), ("image_id", image.into())],
        )
        .await;
    }
    for (id, image, folder, zip, name, encoded, md5, primary) in [
        (
            31_i64,
            10_i64,
            31_i64,
            30_i64,
            "renamed.png",
            RED_HEX,
            RED_MD5,
            true,
        ),
        (32, 10, 31, 30, "page10.png", BLUE_HEX, BLUE_MD5, false),
        (41, 11, 41, 40, "other.png", GREEN_HEX, GREEN_MD5, true),
    ] {
        insert(
            &connection,
            "files",
            &[
                ("id", id.into()),
                ("basename", name.into()),
                ("parent_folder_id", folder.into()),
                ("size", (decode(encoded).len() as i64).into()),
                ("zip_file_id", zip.into()),
            ],
        )
        .await;
        insert(
            &connection,
            "image_files",
            &[("file_id", id.into()), ("format", "png".into())],
        )
        .await;
        insert(
            &connection,
            "images_files",
            &[
                ("image_id", image.into()),
                ("file_id", id.into()),
                ("primary", primary.into()),
            ],
        )
        .await;
        insert(
            &connection,
            "files_fingerprints",
            &[
                ("file_id", id.into()),
                ("type", "md5".into()),
                ("fingerprint", md5.into()),
            ],
        )
        .await;
    }
    connection.close().await.unwrap();
    fixture
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gallery_source_preserves_additional_archives_and_multiple_file_representations() {
    let fixture = fixture().await;
    let source = fixture.source().await;
    let mut rows = Vec::new();
    let (mut image, mut file) = (0, 0);
    loop {
        let page = source
            .gallery_members_page(2, image, file, 1)
            .await
            .unwrap();
        if page.is_empty() {
            break;
        }
        assert_eq!(page.len(), 1);
        image = page[0].image_id;
        file = page[0].file.file_id;
        rows.extend(page);
    }
    assert_eq!(
        rows.iter()
            .map(|row| (
                row.image_id,
                row.file.file_id,
                row.archive.file_id,
                row.file.primary
            ))
            .collect::<Vec<_>>(),
        [(10, 31, 30, true), (10, 32, 30, false), (11, 41, 40, true)]
    );
    assert_eq!(rows[0].declared_member_path, "book/renamed.png");
    assert_eq!(rows[2].declared_member_path, "extra/other.png");
    assert_eq!(rows[0].file.md5.as_deref(), Some(RED_MD5));
    let gallery = source.page(Entity::Gallery, 0, 64).await.unwrap();
    assert_eq!(gallery[0].files.len(), 1);
    assert_eq!(gallery[0].files[0].file_id, 30);
    close_source(source).await;
}

#[test]
fn staging_reuses_complete_files_without_overwriting_conflicting_content() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("stage");
    let path = stage(&root, "synthetic", "png", b"abc").unwrap();
    use std::os::unix::fs::MetadataExt;
    let identity = fs::metadata(&path).unwrap().ino();
    assert_eq!(stage(&root, "synthetic", "png", b"abc").unwrap(), path);
    assert_eq!(fs::metadata(&path).unwrap().ino(), identity);
    assert_eq!(
        stage(&root, "synthetic", "png", b"xyz").err(),
        Some(Failure("gallery_staging_identity"))
    );
    assert_eq!(fs::read(path).unwrap(), b"abc");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the centrally built matching local-import provider; no nested build"]
async fn gallery_provider_imports_zip_and_selected_pages_and_reopens_without_retransmission() {
    let fixture = fixture().await;
    let source = fixture.source().await;
    let media = fixture.directory.path().join("archives");
    fs::create_dir(&media).unwrap();
    fs::write(media.join("direct.zip"), decode(ZIP_HEX)).unwrap();
    fs::write(media.join("additional.zip"), decode(ZIP_HEX)).unwrap();
    let options = Options {
        gallery_id: vec![2],
        mappings: vec![format!("/data={}", media.display()).parse().unwrap()],
        local_import_executable: std::env::var_os("WEFT_LOCAL_IMPORT_EXECUTABLE")
            .expect("central provider executable")
            .into(),
        local_import_artifact: std::env::var("WEFT_LOCAL_IMPORT_ARTIFACT")
            .expect("central provider artifact"),
        max_file_bytes: 1024,
        md5_program: std::env::var_os("STASH_MD5_PROGRAM")
            .map(PathBuf::from)
            .unwrap_or_else(|| "/usr/bin/openssl".into()),
    };
    let (host, library) = imported(&fixture, &source).await;
    let before = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    let first = run(&source, &host, &library, &options).await.unwrap();
    assert!(first.complete);
    assert_eq!(
        (
            first.selected_archives,
            first.selected_associations,
            first.selected_file_ids,
            first.selected_image_ids
        ),
        (2, 3, 3, 2)
    );
    assert_eq!(
        (
            first.completed_archives,
            first.completed_associations,
            first.md5_reconciled_associations
        ),
        (2, 3, 1)
    );
    assert_eq!(
        first.members.iter().filter(|entry| entry.primary).count(),
        2
    );
    assert!(
        first
            .archives
            .iter()
            .all(|entry| entry.source_md5_verified && !entry.reused_job)
    );
    assert!(first.members.iter().all(|entry| !entry.reused_job));
    assert_eq!(
        fs::read_dir(host.files().root().join("stash-gallery-staging"))
            .unwrap()
            .count(),
        0
    );
    let record = source.page(Entity::Gallery, 0, 64).await.unwrap().remove(0);
    let works = library
        .catalog()
        .lookup(
            Some(WORK_TYPE.into()),
            metadata::external(&source, &record),
            String::new(),
            2,
        )
        .await
        .unwrap();
    let work_id = works.entries[0].item.id.clone();
    let legacy = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work_id.clone(),
                    relation: catalog::WORK_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert!(legacy.entries.is_empty());
    let artifacts = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work_id,
                    relation: WORK_ARTIFACT_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert_eq!(artifacts.entries.len(), 3); // No original ZIP masquerades as a page.
    let mut origins = BTreeMap::new();
    for artifact in artifacts.entries {
        let reps = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: artifact.item.id,
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                128,
            )
            .await
            .unwrap();
        assert_eq!(reps.entries.len(), 1);
        assert!(
            reps.entries[0]
                .item
                .types
                .iter()
                .any(|ty| ty == catalog::FILE_TYPE)
        );
        let edge = reps.entries[0].edge.clone().unwrap();
        let origin = edge.properties[EXT_PROPERTY][MEMBER_ORIGIN].clone();
        origins.insert(origin["file_id"].as_i64().unwrap(), origin);
    }
    assert_eq!(
        origins[&31]["declared_member_path"],
        json!("book/renamed.png")
    );
    assert_eq!(origins[&31]["actual_member_path"], json!("book/page2.png"));
    assert_eq!(origins[&31]["gallery_page_ordinal"], json!(1));
    assert_eq!(origins[&32]["gallery_page_ordinal"], json!(2));
    assert_eq!(
        origins[&41]["archive_rel_path"],
        json!("data/additional.zip")
    );
    assert_eq!(
        origins[&41]["declared_rel_path"],
        json!("data/additional.zip/extra/other.png")
    );
    assert!(origins[&41].get("archive_source_path").is_none());
    assert!(origins[&41].get("declared_source_path").is_none());
    assert!(
        before.report
            == metadata::audit(&source, &library, &host.files().owner())
                .await
                .unwrap()
                .report
    );
    let state = library.state().await.unwrap();
    drop(library);
    host.close().await.unwrap();
    drop(host);
    let (host, marker) = metadata::open_target(&fixture.root, &source, false)
        .await
        .unwrap();
    let library = Library::local(host.files().owner(), marker.workspace);
    let repeat = run(&source, &host, &library, &options).await.unwrap();
    assert!(repeat.complete);
    assert!(
        repeat
            .members
            .iter()
            .all(|entry| entry.reused_job && entry.reused_link)
    );
    assert!(repeat.archives.iter().all(|entry| entry.reused_job));
    assert_eq!(state, library.state().await.unwrap());
    drop(library);
    host.close().await.unwrap();
    drop(host);
    let ambiguous = fixture.directory.path().join("ambiguous.zip");
    fs::write(&ambiguous, decode(AMBIGUOUS_ZIP_HEX)).unwrap();
    let archive = archive::open(ambiguous).await.unwrap();
    let expected = member("book/renamed.png", decode(RED_HEX).len() as u64);
    assert_eq!(
        resolve(
            &archive,
            &expected,
            &options.md5_program,
            &mut BTreeMap::new()
        )
        .await
        .err(),
        Some(Failure("gallery_member_digest_ambiguous"))
    );
    archive.close().await.unwrap();
    close_source(source).await;
    assert_eq!(fs::read(media.join("direct.zip")).unwrap(), decode(ZIP_HEX));
}

#[test]
fn gallery_provenance_logical_relative_coordinates_reject_host_paths_and_urls() {
    assert_eq!(
        logical_relative_coordinate("/data/direct.zip", "archive_rel_path").unwrap(),
        "data/direct.zip"
    );
    assert_eq!(
        logical_relative_coordinate("data/direct.zip/book/page.png", "declared_rel_path").unwrap(),
        "data/direct.zip/book/page.png"
    );
    for bad in [
        "",
        "//server/share/direct.zip",
        "C:\\data\\direct.zip",
        "C:/data/direct.zip",
        "/data/../secret.zip",
        "file:///data/direct.zip",
        "https://example.invalid/direct.zip?token=abc",
    ] {
        assert_eq!(
            logical_relative_coordinate(bad, "archive_rel_path").err(),
            Some(Failure("gallery_member_path_invalid")),
            "expected rejection for {bad:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gallery_member_link_uses_schema_v4_canonical_identity_relative_coords_and_recently_deleted()
 {
    use trove_core::library::{
        catalog::{EXTERNAL_ID_PROPERTY, FILE_TYPE},
        views::{DirectoryKey, presets::DATE_TYPE_VIEW},
    };
    use trove_management::{
        ManagementStore,
        api::{
            PublicationFile, RestoreMemberRequest, TrashMember, TrashMemberRequest, TrashOrigin,
        },
        recently_deleted::TrashScope,
    };

    let fixture = fixture().await;
    let source = fixture.source().await;
    let (host, library) = imported(&fixture, &source).await;
    let before = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    let record = source.page(Entity::Gallery, 0, 64).await.unwrap().remove(0);
    let work_id = library
        .catalog()
        .lookup(
            Some(WORK_TYPE.into()),
            metadata::external(&source, &record),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let members = source.gallery_members_page(2, 0, 0, 16).await.unwrap();
    assert_eq!(members.len(), 3);
    let page_hash = "22".repeat(32);
    let created = library
        .apply(
            "synthetic-gallery-files".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "untyped-file".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "untyped.png".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: "11".repeat(32),
                        size: 1,
                        media_type: "image/png".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "typed-file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "page.png".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: page_hash.clone(),
                        size: 1,
                        media_type: "image/png".into(),
                    }),
                },
            ],
        )
        .await
        .unwrap();
    let untyped_id = created.created_items["untyped-file"].clone();
    let typed_id = created.created_items["typed-file"].clone();
    // Missing FILE_TYPE or missing canonical trove:member-file claim must be rejected.
    for target in [&untyped_id, &typed_id] {
        assert_eq!(
            link_member_file(
                &library,
                MemberLink {
                    snapshot: source.snapshot(),
                    member: &members[0],
                    work: &work_id,
                    file_item_id: target,
                    archive_item_id: &typed_id,
                    archive_cas_blake3: &"33".repeat(32),
                    actual_member_path: "book/page2.png",
                    archive_entry: 1,
                    archive_ordinal: 1,
                    gallery_ordinal: 1,
                    reconciled: true,
                    name: "0001_page2.png",
                },
            )
            .await
            .err(),
            Some(Failure("gallery_work_link"))
        );
    }

    let member_ext = stash_gallery_member_external_id(&members[0]).unwrap();
    let file_ext = bytes::stash_member_file_external_id(&member_ext, "primary").unwrap();
    let typed_item = library.get(typed_id.clone()).await.unwrap();
    bytes::ensure_file_claim(&library, typed_item, &file_ext, "synthetic-gallery-binding")
        .await
        .unwrap();

    // Unsafe archive/source path traversal must be rejected before writing to graph.
    let mut bad_member = members[0].clone();
    bad_member.archive.path = "//unc-host/share/direct.zip".into();
    assert_eq!(
        link_member_file(
            &library,
            MemberLink {
                snapshot: source.snapshot(),
                member: &bad_member,
                work: &work_id,
                file_item_id: &typed_id,
                archive_item_id: &typed_id,
                archive_cas_blake3: &"33".repeat(32),
                actual_member_path: "book/page2.png",
                archive_entry: 1,
                archive_ordinal: 1,
                gallery_ordinal: 1,
                reconciled: true,
                name: "0001_page2.png",
            },
        )
        .await
        .err(),
        Some(Failure("gallery_member_path_invalid"))
    );

    assert!(
        !link_member_file(
            &library,
            MemberLink {
                snapshot: source.snapshot(),
                member: &members[0],
                work: &work_id,
                file_item_id: &typed_id,
                archive_item_id: &typed_id,
                archive_cas_blake3: &"33".repeat(32),
                actual_member_path: "book/page2.png",
                archive_entry: 1,
                archive_ordinal: 1,
                gallery_ordinal: 1,
                reconciled: true,
                name: "0001_page2.png",
            },
        )
        .await
        .unwrap()
    );
    let state = library.state().await.unwrap();
    assert!(
        link_member_file(
            &library,
            MemberLink {
                snapshot: source.snapshot(),
                member: &members[0],
                work: &work_id,
                file_item_id: &typed_id,
                archive_item_id: &typed_id,
                archive_cas_blake3: &"33".repeat(32),
                actual_member_path: "book/page2.png",
                archive_entry: 1,
                archive_ordinal: 1,
                gallery_ordinal: 1,
                reconciled: true,
                name: "0001_page2.png",
            },
        )
        .await
        .unwrap()
    );
    assert_eq!(state, library.state().await.unwrap());
    let artifacts = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work_id.clone(),
                    relation: WORK_ARTIFACT_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    assert_eq!(artifacts.entries.len(), 1);
    let artifact_id = artifacts.entries[0].item.id.clone();
    let artifact_item = library.get(artifact_id.clone()).await.unwrap();
    let expected_member_key = member_ext.key().unwrap();
    assert_eq!(
        artifact_item.properties.get(EXTERNAL_ID_PROPERTY),
        Some(&json!(expected_member_key))
    );
    assert_eq!(
        artifact_item.properties.get(PUBLICATION_PROVIDER),
        Some(&json!(bytes::STASH_PUBLICATION_PROVIDER))
    );
    let reps = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: artifact_id.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    assert_eq!(reps.entries.len(), 1);
    assert_eq!(reps.entries[0].item.id, typed_id);
    let edge = reps.entries[0].edge.as_ref().unwrap();
    let origin = &edge.properties[EXT_PROPERTY][MEMBER_ORIGIN];
    assert_eq!(origin["version"], json!(2));
    assert_eq!(origin["archive_rel_path"], json!("data/direct.zip"));
    assert_eq!(
        origin["declared_rel_path"],
        json!("data/direct.zip/book/renamed.png")
    );
    assert!(origin.get("archive_source_path").is_none());
    assert!(origin.get("declared_source_path").is_none());
    assert_eq!(origin["actual_member_path"], json!("book/page2.png"));
    assert_eq!(origin["gallery_page_ordinal"], json!(1));
    let legacy = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work_id.clone(),
                    relation: catalog::WORK_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    assert!(legacy.entries.is_empty());

    // Trashing this gallery page must persist the canonical trove:publication-member
    // key readable by `recently_deleted` and restore cleanly.
    let space = library.space();
    let scope = TrashScope::library_owner(&space.workspace_id).unwrap();
    let trash_receipt = host
        .management()
        .delete_member(
            &scope,
            TrashMemberRequest {
                workspace_id: space.workspace_id.clone(),
                command_id: uuid::Uuid::now_v7().to_string(),
                member: Some(TrashMember {
                    work_id: work_id.clone(),
                    artifact_id: artifact_id.clone(),
                    binding_id: edge.id.clone(),
                    file_id: typed_id.clone(),
                    file: Some(PublicationFile {
                        hash: page_hash,
                        size: 1,
                        media_type: "image/png".into(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                origin: Some(TrashOrigin {
                    view_version: 1,
                    name: "0001_page2.png".into(),
                    parent_json: serde_json::to_vec(&DirectoryKey {
                        library: space.clone(),
                        view: DATE_TYPE_VIEW.into(),
                        node: "test".into(),
                        groups: Vec::new(),
                    })
                    .unwrap(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let (pub_excluded, var_excluded) = {
        let ws = space.workspace_id.clone();
        let key = expected_member_key.clone();
        host.files()
            .owner()
            .storage(move |store| {
                Box::pin(async move {
                    let pub_ex =
                        ManagementStore::recently_deleted_excludes_publication_in_transaction(
                            store.connection(),
                            &ws,
                            &key,
                        )
                        .await
                        .unwrap();
                    let var_ex = ManagementStore::recently_deleted_excludes_variant_in_transaction(
                        store.connection(),
                        &ws,
                        &key,
                        "primary",
                    )
                    .await
                    .unwrap();
                    Ok((pub_ex, var_ex))
                })
            })
            .await
            .unwrap()
    };
    assert!(pub_excluded);
    assert!(var_excluded);
    host.management()
        .restore_member(
            &scope,
            RestoreMemberRequest {
                key: trash_receipt.key.clone(),
                command_id: uuid::Uuid::now_v7().to_string(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let still_excluded = {
        let ws = space.workspace_id.clone();
        let key = expected_member_key.clone();
        host.files()
            .owner()
            .storage(move |store| {
                Box::pin(async move {
                    Ok(
                        ManagementStore::recently_deleted_excludes_publication_in_transaction(
                            store.connection(),
                            &ws,
                            &key,
                        )
                        .await
                        .unwrap(),
                    )
                })
            })
            .await
            .unwrap()
    };
    assert!(!still_excluded);

    assert!(
        before.report
            == metadata::audit(&source, &library, &host.files().owner())
                .await
                .unwrap()
                .report
    );
    drop(library);
    host.close().await.unwrap();
    close_source(source).await;
}
