//! End-to-end F01 + UDS daemon contract test covering:
//! 1. Unified `trove:view` published mounts and independent Save-As app display views
//!    surviving edits and host restart without altering sibling views or Finder mounts.
//! 2. `CatalogSearch/Search` + `CatalogSearch/Readiness` over `platform.sock` (zero second
//!    `TroveHost` or SQLite open).
//! 3. Authorized local UDS `FileHttp` / `FileService` + `weft_file_cache::FileCache::open_remote`
//!    fixed-version Range reads of image and multi-chunk video blobs, unauthorized/unlinked CAS
//!    blob rejection, `x-weft-pair`/`x-weft-remote` proxy-header rejection, immediate ticket
//!    revocation on deletion/revocation, and clean shutdown with zero leaked reader pins.
#![cfg(unix)]

use bytes::Bytes;
use connectrpc::client::ClientTransport;
use http::{HeaderName, HeaderValue, Request, StatusCode, Uri};
use http_body_util::{BodyExt, Empty};
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemFilter, ItemMutation, ItemOrderTarget, ItemPredicate,
    ItemProperties, ItemQueryOrder, ItemQueryScope, ItemRef, ItemSortDirection, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, FILE_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{self, Facts, MediaFacts, MediaKind, MediaRole, PresentationFacts, TimeField},
        search::{ResolvedSearchHit, SearchKind, SearchRequest},
    },
    views::{
        CREATED_VIEW, DatePolicy, DateSourceReduce, DateSourceSelector, DateTimeZone,
        DateUnitSelector, FieldFormat, MemberOpen, Node, Operation, QueryRef, QueryRegistry,
        QuerySpec, RepresentationPolicy, ResultUnit, ScopedOrder, ViewDefinition, ViewFieldDisplay,
        ViewLayout, ViewPageRequest, ViewRef, ViewSource, ViewSpec, ViewTarget,
        names::{NameTemplate, NameToken},
        presets,
    },
};
use trove_host::{Config, FILE_GRANT_HEADER, TroveHost, WORKSPACE_HEADER, file_grant_headers};
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    file_http::MAX_HTTP_READERS,
    files::{CHUNK_SIZE, FileClient, FileError, Manifest, fixed_file_remote},
    items::{DIRECTORY_TYPE, ItemQueryDepth, ItemRelationDirection},
};
use weft_file_cache::{CacheError, CacheLimits, FileCache, Priority};
use weft_mount_catalog::DerivedNamespace;

const CONTAINS_RELATION: &str = "contains";

const DEADLINE: Duration = Duration::from_secs(15);
const WORKSPACE: &str = "p0-f01-workspace";
const OTHER_WORKSPACE: &str = "p0-f01-workspace-b";

fn host_config(data_root: PathBuf) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root,
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(60),
                max_staging_bytes: 64 * 1024 * 1024,
            },
            log_filter: "error".into(),
        },
        routes: None,
    }
}

fn deterministic_bytes(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| ((i.wrapping_mul(31) ^ (i >> 7)) as u8).wrapping_add(seed))
        .collect()
}

fn binding_properties(
    work_id: &str,
    kind: MediaKind,
    original_name: &str,
    ordinal: i64,
) -> ItemProperties {
    facts::fact_properties(&Facts {
        media: Some(MediaFacts {
            kind,
            mime: None,
            role: MediaRole::Primary,
            display_unit_ref: Some(work_id.into()),
            page_ordinal: Some(ordinal),
        }),
        presentation: Some(PresentationFacts {
            original_name: Some(original_name.into()),
            work_ref: Some(work_id.into()),
            ..Default::default()
        }),
        ..Default::default()
    })
    .expect("valid representation facts")
}

fn work_mount_program() -> (ViewDefinition, trove_core::library::views::CompiledQuery) {
    let query = QueryRef {
        id: "trove:p0_f01_works".into(),
        version: 1,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: Vec::new(),
        })
        .into(),
        result_unit: ResultUnit::Work,
    }])
    .expect("valid work query registry");
    let matching = registry.compile(&query).expect("compiled work query");
    let definition = ViewDefinition {
        identity: ViewRef {
            id: "trove:p0_f01_mount".into(),
            version: 1,
        },
        query,
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![presets::field(
                TimeField::Published,
                DateSourceSelector::Unit,
            )],
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Named { name: "UTC".into() },
        },
        minimum_date: None,
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        providers: Vec::new(),
        tree: Node {
            id: "works:root".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::Title],
                    separator: " ".into(),
                },
                open: MemberOpen::Directory {
                    next: Box::new(Node {
                        id: "works:files".into(),
                        operation: Operation::ExpandWork {
                            policy: RepresentationPolicy {
                                artifacts: WORK_ARTIFACT_RELATION.into(),
                                files: ARTIFACT_FILE_RELATION.into(),
                                roles: vec![MediaRole::Primary],
                                order: vec![ItemQueryOrder::Time {
                                    path: vec![facts::PAGE_ORDINAL.into()],
                                    direction: ItemSortDirection::Asc,
                                }],
                                artifact_predicate: None,
                            },
                            name: NameTemplate {
                                tokens: vec![NameToken::OriginalName],
                                separator: " ".into(),
                            },
                        },
                    }),
                },
            },
        },
    };
    (definition, matching)
}

async fn collect_mount_tree(library: &Library, view_item_id: &str) -> Vec<(String, String)> {
    let views = library.view_store();
    let plan = views
        .open_mount(view_item_id.to_owned())
        .await
        .expect("open_mount");
    let mut out = Vec::new();
    let mut stack = vec![(String::new(), plan.root.clone())];
    while let Some((prefix, dir)) = stack.pop() {
        let mut after = String::new();
        let mut children = Vec::new();
        loop {
            let page = views
                .page_mount(
                    view_item_id.to_owned(),
                    ViewPageRequest {
                        view: plan.definition.identity.clone(),
                        directory: dir.clone(),
                        generation: Some(plan.generation.clone()),
                        after: after.clone(),
                        limit: 64,
                    },
                )
                .await
                .expect("page_mount");
            children.extend(page.entries);
            if !page.has_more {
                break;
            }
            after = page.through;
        }
        let mut subdirs = Vec::new();
        for entry in children {
            let path = if prefix.is_empty() {
                entry.name.clone()
            } else {
                format!("{prefix}/{}", entry.name)
            };
            match entry.target {
                ViewTarget::Directory { key } => {
                    out.push((path.clone(), "dir".into()));
                    subdirs.push((path, key));
                }
                ViewTarget::File { item } => {
                    let hash = item
                        .file
                        .as_ref()
                        .map(|f| f.hash.clone())
                        .expect("file entry hash");
                    out.push((path, hash));
                }
            }
        }
        for sub in subdirs.into_iter().rev() {
            stack.push(sub);
        }
    }
    out
}

async fn uds_http_get(
    client: &Client,
    path: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, Bytes) {
    let (transport, config) = client.connection().expect("UDS client connection");
    let base = config.base_uri();
    let uri = Uri::builder()
        .scheme(base.scheme().cloned().expect("scheme"))
        .authority(base.authority().cloned().expect("authority"))
        .path_and_query(path)
        .build()
        .expect("ticket uri");
    let mut request = Request::get(uri)
        .body(
            Empty::<Bytes>::new()
                .map_err(|never| match never {})
                .boxed(),
        )
        .expect("GET request");
    *request.headers_mut() = config.default_headers().clone();
    for (name, value) in headers {
        request.headers_mut().insert(
            HeaderName::from_bytes(name.as_bytes()).expect("header name"),
            HeaderValue::from_str(value).expect("header value"),
        );
    }
    let response = tokio::time::timeout(DEADLINE, transport.send(request))
        .await
        .expect("HTTP GET timeout")
        .expect("HTTP GET transport");
    let status = response.status();
    let body = tokio::time::timeout(DEADLINE, response.into_body().collect())
        .await
        .expect("HTTP body timeout")
        .expect("HTTP body collect")
        .to_bytes();
    (status, body)
}

async fn uds_file_client_with_headers(client: &Client, headers: &[(&str, &str)]) -> FileClient {
    let (transport, mut config) = client.connection().expect("UDS client connection");
    for (name, value) in headers {
        config = config.with_default_header(
            HeaderName::from_bytes(name.as_bytes()).expect("header name"),
            HeaderValue::from_str(value).expect("header value"),
        );
    }
    FileClient::new(transport, config)
}

async fn import_blob(host: &TroveHost, staging_dir: &Path, name: &str, bytes: &[u8]) -> Manifest {
    let file_path = staging_dir.join(name);
    std::fs::write(&file_path, bytes).expect("write fixture blob");
    host.files()
        .owner()
        .files()
        .expect("host file store")
        .import_file(file_path)
        .await
        .expect("import blob into CAS")
}

#[cfg(target_os = "macos")]
async fn compile_and_snapshot_macos_catalog(
    host: &TroveHost,
    catalog_path: &Path,
    plan: &trove_core::library::views::ViewPlan,
    mount_view_record: &trove_core::library::views::ViewRecord,
    boundary_id: &str,
    root_item_id: &str,
) -> (String, Vec<(String, String)>) {
    use trove_host::mount::derived::{Namespace, mount_plan, publishable_mount};
    use weft_core::items::ItemSpaceKey;
    use weft_mount_catalog::{
        CatalogStore, DerivedMount, EntryKind, GenerationExecution, GenerationStep,
        GenerationSwitch, MountConfig, OccurrenceId, PublicationCallback,
    };

    let mount_spec = publishable_mount(mount_view_record).expect("mount view must be publishable");
    let digest = mount_spec.mount_plan_digest().expect("mount_plan_digest");
    let encoded = mount_plan(plan, &plan.root).expect("encoded mount_plan");
    let _ = catalog_path;
    let owner = host.files().owner();
    let namespace = Arc::new(Namespace::new(owner.clone()));
    let catalog = owner
        .storage(|store| Box::pin(async { Ok(CatalogStore::initialize(store).await.unwrap()) }))
        .await
        .expect("initialize catalog")
        .with_derived_namespace(Some(namespace.clone()));
    let mount_id = uuid::Uuid::now_v7().to_string();
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: WORKSPACE.into(),
    };
    catalog
        .create_mount(&MountConfig {
            mount_id: mount_id.clone(),
            space: space.clone(),
            root_item_id: root_item_id.to_owned(),
            max_realized_entries: 4096,
        })
        .await
        .expect("create_mount");
    let req = DerivedMount {
        boundary_id: boundary_id.to_owned(),
        parent: OccurrenceId::ROOT,
        name: "works".into(),
        plan: encoded.clone(),
    };
    let snap = namespace
        .pin(&req.plan, &space)
        .await
        .expect("pin derived snapshot");
    let cand = catalog
        .begin_derived_using(&mount_id, &req, snap.as_ref())
        .await
        .expect("begin_derived_using");
    let prepared = match snap.as_ref() {
        Some(pinned) => pinned
            .reader
            .prepare(&req.plan, &pinned.input)
            .await
            .expect("prepare"),
        None => namespace
            .prepare(&req.plan, &cand.binding.input)
            .await
            .expect("prepare"),
    };
    let ready = catalog
        .complete_derived_using(&mount_id, &cand.binding, &prepared, None, snap.as_ref())
        .await
        .expect("complete_derived_using");
    let operation = uuid::Uuid::now_v7().to_string();
    let _publication = catalog
        .prepare_generation_switch(&GenerationSwitch {
            operation_id: operation.clone(),
            next: ready.clone(),
            expected: None,
        })
        .await
        .expect("prepare_generation_switch");
    let stage = catalog
        .staging(&mount_id, &operation)
        .await
        .expect("staging")
        .expect("staging entry");
    let temp = &stage.temporary;
    catalog
        .publication_callback(
            &mount_id,
            &operation,
            &PublicationCallback::Create {
                parent: temp.parent,
                name: temp.name.clone(),
                kind: EntryKind::Directory,
                link_target: None,
            },
        )
        .await
        .expect("create callback");
    let rename = PublicationCallback::Rename {
        file_id: temp.file_id,
        native_incarnation: temp.native_incarnation,
        source_parent: temp.parent,
        source_name: temp.name.clone(),
        destination_parent: ready.parent,
        destination_name: ready.name.clone(),
        over_file_id: None,
        over_native_incarnation: None,
    };
    let session = uuid::Uuid::now_v7().to_string();
    catalog
        .generation_issued(
            &mount_id,
            &operation,
            &GenerationStep {
                session_id: session.clone(),
                step: 2,
                callback: rename.clone(),
            },
        )
        .await
        .expect("generation_issued");
    catalog
        .publication_callback(&mount_id, &operation, &rename)
        .await
        .expect("rename callback");
    catalog
        .generation_executed(
            &mount_id,
            &operation,
            &GenerationExecution {
                session_id: session.clone(),
                step: 2,
                syscall_started_ns: 1,
                syscall_returned_ns: 3,
                callbacks_drained_ns: 4,
            },
        )
        .await
        .expect("generation_executed");
    catalog
        .settle_generation(&mount_id, &operation, &session, 2)
        .await
        .expect("settle_generation");
    let root_entry = catalog
        .lookup(&mount_id, ready.parent, &ready.name)
        .await
        .expect("lookup root");

    let mut out = Vec::new();
    let mut stack = vec![(String::new(), root_entry.occurrence_id)];
    while let Some((prefix, occ)) = stack.pop() {
        let mut after = String::new();
        let mut entries = Vec::new();
        loop {
            let page = catalog
                .page(&mount_id, occ, &after, 64)
                .await
                .expect("catalog page");
            entries.extend(page.entries);
            if !page.has_more {
                break;
            }
            after = page.through;
        }
        let mut subdirs = Vec::new();
        for entry in entries {
            let path = if prefix.is_empty() {
                entry.name.clone()
            } else {
                format!("{prefix}/{}", entry.name)
            };
            match entry.kind {
                EntryKind::Directory => {
                    out.push((path.clone(), "dir".into()));
                    subdirs.push((path, entry.occurrence_id));
                }
                _ => {
                    let hash = entry
                        .file
                        .as_ref()
                        .map(|f| f.hash.clone())
                        .expect("catalog file hash");
                    out.push((path, hash));
                }
            }
        }
        for sub in subdirs.into_iter().rev() {
            stack.push(sub);
        }
    }
    drop(catalog);
    (format!("{digest}:{}", encoded.digest), out)
}

#[tokio::test]
async fn f01_views_isolation_cross_dir_search_and_authorized_uds_file_http() {
    let dir = tempfile::Builder::new()
        .prefix("p0-")
        .tempdir()
        .expect("tempdir");
    let host_root = dir.path().join("h");
    let staging_dir = dir.path().join("s");
    let cache_dir = dir.path().join("c");
    std::fs::create_dir_all(&staging_dir).expect("create staging dir");

    let image_bytes = deterministic_bytes(24 * 1024 + 19, 0x11);
    let video_bytes = deterministic_bytes(CHUNK_SIZE * 2 + 137, 0x5A);
    let orphan_bytes = deterministic_bytes(4 * 1024 + 7, 0xCC);
    let ws_b_bytes = deterministic_bytes(8 * 1024 + 31, 0x77);
    let replaceable_v1_bytes = deterministic_bytes(6 * 1024 + 13, 0x33);
    let replaceable_v2_bytes = deterministic_bytes(6 * 1024 + 29, 0x44);

    // 1. Initialize host, import image + multi-chunk video into two distinct catalog directories,
    //    plus an unlinked orphan CAS blob, a separate workspace's Ready blob, and a replaceable blob.
    let host = TroveHost::initialize(host_config(host_root.clone()))
        .await
        .expect("initialize host");
    let image_manifest = import_blob(&host, &staging_dir, "sunset.jpg", &image_bytes).await;
    let video_manifest = import_blob(&host, &staging_dir, "ocean.mp4", &video_bytes).await;
    let orphan_manifest = import_blob(&host, &staging_dir, "orphan.bin", &orphan_bytes).await;
    let ws_b_manifest = import_blob(&host, &staging_dir, "ws-b-secret.bin", &ws_b_bytes).await;
    let replaceable_v1_manifest = import_blob(
        &host,
        &staging_dir,
        "replaceable-v1.bin",
        &replaceable_v1_bytes,
    )
    .await;
    let replaceable_v2_manifest = import_blob(
        &host,
        &staging_dir,
        "replaceable-v2.bin",
        &replaceable_v2_bytes,
    )
    .await;

    let library = Library::local(host.files().owner(), WORKSPACE);
    library
        .catalog()
        .initialize()
        .await
        .expect("catalog initialize");
    library
        .view_store()
        .initialize()
        .await
        .expect("view_store initialize");

    let items = library
        .apply(
            "p0:seed-items".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "root".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "Library".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "photos_dir".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "photos".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "videos_dir".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "videos".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "image_work".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Nebula Sunset Photo".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "image_artifact".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "sunset artifact".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "image_file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "sunset.jpg".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: image_manifest.hash.clone(),
                        size: image_manifest.size,
                        media_type: "image/jpeg".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "video_work".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![WORK_TYPE.into()],
                    title: "Nebula Ocean Video".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "video_artifact".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![ARTIFACT_TYPE.into()],
                    title: "ocean artifact".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "video_file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "ocean.mp4".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: video_manifest.hash.clone(),
                        size: video_manifest.size,
                        media_type: "video/mp4".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "replaceable_file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "replaceable.bin".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: replaceable_v1_manifest.hash.clone(),
                        size: replaceable_v1_manifest.size,
                        media_type: "application/octet-stream".into(),
                    }),
                },
            ],
        )
        .await
        .expect("seed items")
        .created_items;

    #[cfg(target_os = "macos")]
    let root_item_id = items["root"].clone();
    let image_file_id = items["image_file"].clone();
    let video_file_id = items["video_file"].clone();
    let replaceable_file_id = items["replaceable_file"].clone();
    let image_work_id = items["image_work"].clone();
    let video_work_id = items["video_work"].clone();
    let photos_dir_id = items["photos_dir"].clone();
    let videos_dir_id = items["videos_dir"].clone();

    library
        .apply(
            "p0:seed-links".into(),
            None,
            vec![
                ItemMutation::Link {
                    temp_id: "root_photos".into(),
                    parent: ItemRef::Id(items["root"].clone()),
                    child: ItemRef::Id(photos_dir_id.clone()),
                    relation: CONTAINS_RELATION.into(),
                    types: Vec::new(),
                    name: "photos".into(),
                    order: ItemOrderTarget::End,
                    properties: ItemProperties::new(),
                },
                ItemMutation::Link {
                    temp_id: "root_videos".into(),
                    parent: ItemRef::Id(items["root"].clone()),
                    child: ItemRef::Id(videos_dir_id.clone()),
                    relation: CONTAINS_RELATION.into(),
                    types: Vec::new(),
                    name: "videos".into(),
                    order: ItemOrderTarget::End,
                    properties: ItemProperties::new(),
                },
                ItemMutation::Link {
                    temp_id: "photos_work".into(),
                    parent: ItemRef::Id(photos_dir_id.clone()),
                    child: ItemRef::Id(image_work_id.clone()),
                    relation: CONTAINS_RELATION.into(),
                    types: Vec::new(),
                    name: "Nebula Sunset Photo".into(),
                    order: ItemOrderTarget::End,
                    properties: ItemProperties::new(),
                },
                ItemMutation::Link {
                    temp_id: "videos_work".into(),
                    parent: ItemRef::Id(videos_dir_id.clone()),
                    child: ItemRef::Id(video_work_id.clone()),
                    relation: CONTAINS_RELATION.into(),
                    types: Vec::new(),
                    name: "Nebula Ocean Video".into(),
                    order: ItemOrderTarget::End,
                    properties: ItemProperties::new(),
                },
                ItemMutation::Link {
                    temp_id: "image_work_art".into(),
                    parent: ItemRef::Id(image_work_id.clone()),
                    child: ItemRef::Id(items["image_artifact"].clone()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    order: ItemOrderTarget::End,
                    properties: ItemProperties::new(),
                },
                ItemMutation::Link {
                    temp_id: "image_art_file".into(),
                    parent: ItemRef::Id(items["image_artifact"].clone()),
                    child: ItemRef::Id(image_file_id.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    order: ItemOrderTarget::End,
                    properties: binding_properties(
                        &image_work_id,
                        MediaKind::Image,
                        "sunset.jpg",
                        1,
                    ),
                },
                ItemMutation::Link {
                    temp_id: "video_work_art".into(),
                    parent: ItemRef::Id(video_work_id.clone()),
                    child: ItemRef::Id(items["video_artifact"].clone()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    order: ItemOrderTarget::End,
                    properties: ItemProperties::new(),
                },
                ItemMutation::Link {
                    temp_id: "video_art_file".into(),
                    parent: ItemRef::Id(items["video_artifact"].clone()),
                    child: ItemRef::Id(video_file_id.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    order: ItemOrderTarget::End,
                    properties: binding_properties(
                        &video_work_id,
                        MediaKind::Video,
                        "ocean.mp4",
                        1,
                    ),
                },
            ],
        )
        .await
        .expect("seed links");

    let space = library.space();
    host.files()
        .owner()
        .item_mark_local_ready(space.clone(), image_file_id.clone())
        .await
        .expect("mark image ready");
    host.files()
        .owner()
        .item_mark_local_ready(space.clone(), video_file_id.clone())
        .await
        .expect("mark video ready");
    host.files()
        .owner()
        .item_mark_local_ready(space.clone(), replaceable_file_id.clone())
        .await
        .expect("mark replaceable v1 ready");

    // Seed an independent second workspace with its own Ready blob to prove strict cross-workspace isolation.
    let other_library = Library::local(host.files().owner(), OTHER_WORKSPACE);
    other_library
        .catalog()
        .initialize()
        .await
        .expect("other workspace catalog initialize");
    let other_items = other_library
        .apply(
            "p0:seed-ws-b".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "ws_b_file".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: "ws-b-secret.bin".into(),
                properties: ItemProperties::new(),
                file: Some(ItemFile {
                    hash: ws_b_manifest.hash.clone(),
                    size: ws_b_manifest.size,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        )
        .await
        .expect("seed ws-b file")
        .created_items;
    let ws_b_file_id = other_items["ws_b_file"].clone();
    host.files()
        .owner()
        .item_mark_local_ready(other_library.space(), ws_b_file_id)
        .await
        .expect("mark ws-b blob ready");
    drop(other_library);

    // 2. Create published mount `trove:view`, Save-As two independent app display views,
    //    edit View A (layout, columns, random seed) and app-only metadata on the mount view,
    //    then restart TroveHost.
    let (mount_def, mount_match) = work_mount_program();
    let mount_spec = ViewSpec::for_mount("Works Mount", mount_def, mount_match, Vec::new(), true);
    let views = library.view_store();
    let mount_view_id = views
        .create("p0:mount-view".into(), None, mount_spec, true)
        .await
        .expect("create published mount view")
        .created_items[CREATED_VIEW]
        .clone();

    let baseline_mount_record = views
        .get(mount_view_id.clone())
        .await
        .expect("get mount view");
    let baseline_mount_digest = baseline_mount_record
        .spec
        .mount_plan_digest()
        .expect("mount_plan_digest")
        .expect("mount digest present");
    let baseline_mount_tree = collect_mount_tree(&library, &mount_view_id).await;
    assert_eq!(
        baseline_mount_tree,
        vec![
            ("Nebula Ocean Video".into(), "dir".into()),
            ("Nebula Sunset Photo".into(), "dir".into()),
            (
                "Nebula Ocean Video/ocean.mp4".into(),
                video_manifest.hash.clone()
            ),
            (
                "Nebula Sunset Photo/sunset.jpg".into(),
                image_manifest.hash.clone()
            ),
        ]
    );

    #[cfg(target_os = "macos")]
    let (baseline_catalog_digest, baseline_catalog_tree, boundary_id) = {
        let plan = views
            .open_mount(mount_view_id.clone())
            .await
            .expect("open baseline mount plan");
        let boundary_id = uuid::Uuid::now_v7().to_string();
        let (digest, tree) = compile_and_snapshot_macos_catalog(
            &host,
            &dir.path().join("cat-before.sqlite"),
            &plan,
            &baseline_mount_record,
            &boundary_id,
            &root_item_id,
        )
        .await;
        assert_eq!(tree, baseline_mount_tree);
        (digest, tree, boundary_id)
    };

    let saved_a = views
        .save_as(mount_view_id.clone(), "Display View A".into(), None, true)
        .await
        .expect("save_as View A");
    let saved_b = views
        .save_as(mount_view_id.clone(), "Display View B".into(), None, true)
        .await
        .expect("save_as View B");
    assert_ne!(saved_a.item_id, mount_view_id);
    assert_ne!(saved_b.item_id, mount_view_id);
    assert_ne!(saved_a.item_id, saved_b.item_id);
    assert!(saved_a.record.spec.mount.is_none());
    assert!(saved_b.record.spec.mount.is_none());
    assert_eq!(
        saved_a.record.spec.source,
        ViewSource::Directory {
            view_id: Some(mount_view_id.clone()),
            subroot: Vec::new(),
        }
    );
    assert_eq!(saved_b.record.spec.source, saved_a.record.spec.source);

    #[cfg(target_os = "macos")]
    {
        use trove_host::mount::derived::{is_publishable_mount, publishable_mount};
        assert!(is_publishable_mount(&baseline_mount_record));
        assert!(!is_publishable_mount(&saved_a.record));
        assert!(publishable_mount(&saved_a.record).is_err());
        assert!(!is_publishable_mount(&saved_b.record));
        let mut unpub = baseline_mount_record.clone();
        unpub.spec.mount.as_mut().unwrap().publish = false;
        assert!(!is_publishable_mount(&unpub));
        assert!(publishable_mount(&unpub).is_err());
        let mut disabled = baseline_mount_record.clone();
        disabled.enabled = false;
        assert!(!is_publishable_mount(&disabled));
        assert!(publishable_mount(&disabled).is_err());
    }

    // Edit Display View A: layout, visible columns, and deterministic random seed.
    let mut edited_a = saved_a.record.clone();
    edited_a.spec.presentation.layout = ViewLayout::Gallery;
    edited_a.spec.presentation.fields = vec![
        ViewFieldDisplay::new("dir.name", FieldFormat::Text),
        ViewFieldDisplay::new("dir.workTitle", FieldFormat::Text),
        ViewFieldDisplay::new("dir.rating100", FieldFormat::Rating),
    ];
    edited_a.spec.query.orders = vec![ScopedOrder::random(Vec::<String>::new(), "f01-seed-4242")];
    views
        .replace("p0:edit-view-a".into(), None, edited_a.clone())
        .await
        .expect("replace Display View A");

    // Edit app-only display fields on the mount view itself and confirm mount_plan_digest stays identical.
    let mut app_edited_mount = baseline_mount_record.clone();
    app_edited_mount.spec.name = "Works Mount (Renamed in App)".into();
    app_edited_mount.spec.presentation.layout = ViewLayout::List;
    app_edited_mount.spec.query.orders = vec![ScopedOrder::random(
        Vec::<String>::new(),
        "mount-app-seed-99",
    )];
    let diff = views
        .preview_mount_diff(mount_view_id.clone(), &app_edited_mount.spec, None)
        .await
        .expect("preview_mount_diff");
    assert!(!diff.mount_changed);
    assert!(!diff.requires_confirmation);
    views
        .replace("p0:edit-mount-app-only".into(), None, app_edited_mount)
        .await
        .expect("replace mount view app fields");

    // Populate search index deterministically before restart.
    library
        .catalog()
        .rebuild_search()
        .await
        .expect("rebuild_search");
    drop(library);

    // Restart TroveHost cleanly.
    host.close().await.expect("close host before restart");
    let host = TroveHost::open(host_config(host_root.clone()))
        .await
        .expect("reopen host");
    let endpoints = host.listen().expect("listen on UDS");

    // 3. Connect strictly over `platform.sock` via `Client::unix` (ZERO second TroveHost / SQLite open).
    let client = Client::unix(endpoints.platform.to_str().expect("utf8 socket path"))
        .expect("connect Client::unix");
    let remote_lib = Library::new(client.clone(), WORKSPACE);
    let remote_views = remote_lib.view_store();

    // Verify F01 persistence & isolation after restart over UDS.
    let persisted_a = remote_views
        .get(saved_a.item_id.clone())
        .await
        .expect("get View A over UDS");
    assert_eq!(persisted_a.spec.presentation.layout, ViewLayout::Gallery);
    assert_eq!(
        persisted_a.spec.presentation.fields,
        edited_a.spec.presentation.fields
    );
    assert_eq!(
        persisted_a.spec.query.orders,
        vec![ScopedOrder::random(Vec::<String>::new(), "f01-seed-4242")]
    );
    assert!(persisted_a.spec.mount.is_none());

    let persisted_b = remote_views
        .get(saved_b.item_id.clone())
        .await
        .expect("get View B over UDS");
    assert_eq!(
        persisted_b.spec, saved_b.record.spec,
        "sibling Display View B must remain completely unaffected by View A edits and restart"
    );

    let persisted_mount = remote_views
        .get(mount_view_id.clone())
        .await
        .expect("get mount view over UDS");
    let after_mount_digest = persisted_mount
        .spec
        .mount_plan_digest()
        .expect("mount_plan_digest")
        .expect("mount digest present");
    assert_eq!(
        after_mount_digest, baseline_mount_digest,
        "editing Display View A or mount app-level fields must not change mount_plan_digest"
    );
    let after_mount_tree = collect_mount_tree(&remote_lib, &mount_view_id).await;
    assert_eq!(
        after_mount_tree, baseline_mount_tree,
        "Finder mount members, paths, and order must remain identical after restart"
    );

    #[cfg(target_os = "macos")]
    {
        let plan = remote_views
            .open_mount(mount_view_id.clone())
            .await
            .expect("open mount plan over UDS");
        let (after_catalog_digest, after_catalog_tree) = compile_and_snapshot_macos_catalog(
            &host,
            &dir.path().join("cat-after.sqlite"),
            &plan,
            &persisted_mount,
            &boundary_id,
            &root_item_id,
        )
        .await;
        assert_eq!(after_catalog_digest, baseline_catalog_digest);
        assert_eq!(after_catalog_tree, baseline_catalog_tree);
    }

    // 4. Verify CatalogSearch/Readiness + cross-directory CatalogSearch/Search over UDS.
    let readiness = remote_lib
        .catalog()
        .search_readiness()
        .await
        .expect("CatalogSearch/Readiness over UDS");
    assert_eq!(readiness.space.workspace_id, WORKSPACE);
    assert!(
        readiness.index_caught_up,
        "expected caught-up search index: {readiness:?}"
    );
    assert!(readiness.is_fully_ready());

    let cross_dir = remote_lib
        .catalog()
        .search(SearchRequest {
            text: "Nebula".into(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::default(),
            after: String::new(),
            limit: 32,
        })
        .await
        .expect("cross-directory CatalogSearch/Search over UDS");
    let hit_ids: BTreeSet<String> = cross_dir
        .hits
        .iter()
        .filter(|h| h.kind == SearchKind::Work)
        .map(|h| h.item_id.clone())
        .collect();
    assert!(
        hit_ids.contains(&image_work_id) && hit_ids.contains(&video_work_id),
        "cross-directory search must return both works, got: {:?}",
        cross_dir.hits
    );
    for hit in cross_dir.hits.iter().filter(|h| h.kind == SearchKind::Work) {
        let resolved = remote_lib
            .catalog()
            .resolve_search_hit(hit, Some(&cross_dir.version))
            .await
            .expect("resolve_search_hit over UDS");
        let ResolvedSearchHit::Work {
            work_id, members, ..
        } = resolved
        else {
            panic!("expected resolved Work hit");
        };
        assert_eq!(members.len(), 1);
        if work_id == image_work_id {
            assert_eq!(members[0].file.hash, image_manifest.hash);
            assert_eq!(members[0].file.size, image_manifest.size);
        } else if work_id == video_work_id {
            assert_eq!(members[0].file.hash, video_manifest.hash);
            assert_eq!(members[0].file.size, video_manifest.size);
        }
    }

    // Verify scoped search isolates each directory.
    let photos_only = remote_lib
        .catalog()
        .search(SearchRequest {
            text: "Nebula".into(),
            scope: ItemQueryScope::Reachable {
                root: photos_dir_id.clone(),
                relation: CONTAINS_RELATION.into(),
                direction: ItemRelationDirection::Outgoing,
                depth: ItemQueryDepth::UpTo { hops: 1 },
                include_self: false,
            },
            predicate: ItemPredicate::default(),
            after: String::new(),
            limit: 16,
        })
        .await
        .expect("photos scoped search");
    assert_eq!(photos_only.hits.len(), 1);
    assert_eq!(photos_only.hits[0].item_id, image_work_id);

    // 5. Verify fixed-version Range reads of BOTH image and video blobs over UDS via
    //    `Client::unix_with_headers` + `file_grant_headers` + `FileCache::open_remote`,
    //    and strict fail-closed workspace-grant authorization (P0-02).
    let socket_path = endpoints.platform.to_str().expect("utf8 socket path");
    let ws_a_grant = host
        .grant_file_workspace(WORKSPACE)
        .expect("mint ws-a file grant");
    let ws_b_grant_1 = host
        .grant_file_workspace(OTHER_WORKSPACE)
        .expect("mint ws-b file grant 1");
    let ws_b_grant_2 = host
        .grant_file_workspace(OTHER_WORKSPACE)
        .expect("mint ws-b file grant 2");

    let file_client_a = Client::unix_with_headers(
        socket_path,
        file_grant_headers(WORKSPACE, &ws_a_grant).expect("ws-a file grant headers"),
    )
    .expect("connect granted Client::unix_with_headers for ws-a");
    let file_client_b1 = Client::unix_with_headers(
        socket_path,
        file_grant_headers(OTHER_WORKSPACE, &ws_b_grant_1).expect("ws-b grant 1 headers"),
    )
    .expect("connect granted Client::unix_with_headers for ws-b #1");
    let file_client_b2 = Client::unix_with_headers(
        socket_path,
        file_grant_headers(OTHER_WORKSPACE, &ws_b_grant_2).expect("ws-b grant 2 headers"),
    )
    .expect("connect granted Client::unix_with_headers for ws-b #2");

    let cache = FileCache::open(&cache_dir, CacheLimits::default()).expect("open FileCache");

    let img_reader = cache
        .open_remote(image_manifest.clone(), file_client_a.clone(), 60)
        .expect("open_remote image with ws-a grant");
    let (img_slice, img_obs) = tokio::time::timeout(
        DEADLINE,
        img_reader
            .read_at(
                17,
                image_bytes.len() as u64 - 13,
                Priority::Foreground,
                CancellationToken::new(),
            )
            .expect("image read_at")
            .wait_observed(),
    )
    .await
    .expect("image read timeout");
    assert_eq!(
        img_slice.expect("image bytes").as_slice(),
        &image_bytes[17..image_bytes.len() - 13]
    );
    assert_eq!(img_obs.block.source, Some("remote"));
    assert_eq!(img_obs.block.status, Some(206));

    let vid_reader = cache
        .open_remote(video_manifest.clone(), file_client_a.clone(), 60)
        .expect("open_remote video with ws-a grant");
    let cross_start = (CHUNK_SIZE - 29) as u64;
    let cross_end = (CHUNK_SIZE + 83) as u64;
    let mut vid_cross_bytes = Vec::new();
    let mut pos = cross_start;
    let mut first_obs = None;
    while pos < cross_end {
        let (buf, obs) = tokio::time::timeout(
            DEADLINE,
            vid_reader
                .read_at(
                    pos,
                    cross_end,
                    Priority::Foreground,
                    CancellationToken::new(),
                )
                .expect("video cross-chunk read_at")
                .wait_observed(),
        )
        .await
        .expect("video read timeout");
        let chunk = buf.expect("video cross-chunk bytes");
        assert!(!chunk.as_slice().is_empty());
        vid_cross_bytes.extend_from_slice(chunk.as_slice());
        pos += chunk.as_slice().len() as u64;
        if first_obs.is_none() {
            first_obs = Some(obs);
        }
    }
    let vid_obs = first_obs.expect("first observation");
    assert_eq!(
        vid_cross_bytes.as_slice(),
        &video_bytes[cross_start as usize..cross_end as usize]
    );
    assert_eq!(vid_obs.block.source, Some("remote"));
    assert_eq!(vid_obs.block.status, Some(206));

    let tail_start = (CHUNK_SIZE * 2) as u64;
    let tail_end = video_bytes.len() as u64;
    let (vid_tail, _) = tokio::time::timeout(
        DEADLINE,
        vid_reader
            .read_at(
                tail_start,
                tail_end,
                Priority::Foreground,
                CancellationToken::new(),
            )
            .expect("video tail read_at")
            .wait_observed(),
    )
    .await
    .expect("video tail read timeout");
    assert_eq!(
        vid_tail.expect("video tail bytes").as_slice(),
        &video_bytes[tail_start as usize..tail_end as usize]
    );

    // 6. P0-02 authorization checks:
    //    (a) Missing grant/workspace header MUST fail closed with PermissionDenied (never fail open!).
    //    (b) Unverified `x-trove-workspace` alone without a grant MUST fail closed with PermissionDenied.
    //    (c) Unknown grant token MUST fail closed with PermissionDenied.
    //    (d) Valid grant for `ws-a` CANNOT read a Ready blob belonging only to `ws-b` (and vice versa).
    //    (e) Mismatched or empty `x-trove-workspace` header against a valid grant MUST fail closed.
    //    (f) Valid grant alone (without `x-trove-workspace`) derives workspace strictly from grant.
    //    (g) Unlinked CAS blob and proxy headers (`x-weft-pair` / `x-weft-remote`) are rejected.
    let unauth_file_client = uds_file_client_with_headers(&client, &[]).await;
    for (label, hdrs) in [
        ("missing grant and workspace", Vec::new()),
        (
            "unverified workspace header without grant",
            vec![(WORKSPACE_HEADER, WORKSPACE)],
        ),
        (
            "forged unknown grant token",
            vec![
                (
                    FILE_GRANT_HEADER,
                    "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
                ),
                (WORKSPACE_HEADER, WORKSPACE),
            ],
        ),
        (
            "valid grant with mismatched x-trove-workspace",
            vec![
                (FILE_GRANT_HEADER, ws_a_grant.as_str()),
                (WORKSPACE_HEADER, OTHER_WORKSPACE),
            ],
        ),
        (
            "valid grant with empty x-trove-workspace",
            vec![
                (FILE_GRANT_HEADER, ws_a_grant.as_str()),
                (WORKSPACE_HEADER, ""),
            ],
        ),
    ] {
        let fc = uds_file_client_with_headers(&client, &hdrs).await;
        let err = fc
            .open_read(&video_manifest.hash, 60)
            .await
            .err()
            .unwrap_or_else(|| panic!("{label} must be denied on open_read"));
        assert!(
            matches!(err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
            "expected PermissionDenied for {label}, got: {err:?}"
        );
    }

    // Missing headers on FileCache::open_remote must also fail closed without caching bytes.
    let unauth_cache = FileCache::open(
        cache_dir.parent().unwrap().join("unauth-media-cache"),
        CacheLimits::default(),
    )
    .expect("open unauth FileCache");
    let unauth_reader = unauth_cache
        .open_remote(video_manifest.clone(), client.clone(), 60)
        .expect("open_remote unauth reader");
    let unauth_read_err = tokio::time::timeout(
        DEADLINE,
        unauth_reader
            .read_at(0, 64, Priority::Foreground, CancellationToken::new())
            .expect("unauth read_at")
            .wait_observed(),
    )
    .await
    .expect("unauth read timeout")
    .0
    .err()
    .expect("missing file grant must fail FileCache read");
    assert!(matches!(unauth_read_err, CacheError::Source(_)));
    assert_eq!(
        unauth_cache
            .coverage(&video_manifest)
            .unwrap()
            .cached_blocks,
        0
    );
    let _ = tokio::time::timeout(DEADLINE, unauth_reader.close())
        .await
        .expect("unauth reader close");
    let _ = tokio::time::timeout(DEADLINE, unauth_cache.close())
        .await
        .expect("unauth cache close");

    // Cross-workspace isolation: ws-a grant CANNOT read ws-b's Ready blob, and ws-b grant CANNOT read ws-a's blob!
    let ws_a_rpc = uds_file_client_with_headers(
        &client,
        &[
            (FILE_GRANT_HEADER, ws_a_grant.as_str()),
            (WORKSPACE_HEADER, WORKSPACE),
        ],
    )
    .await;
    let ws_a_grant_only_rpc =
        uds_file_client_with_headers(&client, &[(FILE_GRANT_HEADER, ws_a_grant.as_str())]).await;
    let ws_b1_rpc = uds_file_client_with_headers(
        &client,
        &[
            (FILE_GRANT_HEADER, ws_b_grant_1.as_str()),
            (WORKSPACE_HEADER, OTHER_WORKSPACE),
        ],
    )
    .await;
    let ws_b2_rpc = uds_file_client_with_headers(
        &client,
        &[
            (FILE_GRANT_HEADER, ws_b_grant_2.as_str()),
            (WORKSPACE_HEADER, OTHER_WORKSPACE),
        ],
    )
    .await;

    let cross_ws_a_to_b = ws_a_rpc
        .open_read(&ws_b_manifest.hash, 60)
        .await
        .err()
        .expect("ws-a grant must NOT read ws-b Ready blob");
    assert!(
        matches!(cross_ws_a_to_b, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "expected PermissionDenied for cross-workspace ws-a -> ws-b, got: {cross_ws_a_to_b:?}"
    );
    let cross_ws_a_only_to_b = ws_a_grant_only_rpc
        .open_read(&ws_b_manifest.hash, 60)
        .await
        .err()
        .expect("ws-a grant-only must NOT read ws-b Ready blob");
    assert!(
        matches!(cross_ws_a_only_to_b, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
    );
    let cross_ws_b_to_a = ws_b1_rpc
        .open_read(&video_manifest.hash, 60)
        .await
        .err()
        .expect("ws-b grant must NOT read ws-a Ready blob");
    assert!(
        matches!(cross_ws_b_to_a, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "expected PermissionDenied for cross-workspace ws-b -> ws-a, got: {cross_ws_b_to_a:?}"
    );

    // Grant-only header (omitting x-trove-workspace) succeeds strictly for the bound workspace.
    let grant_only_ticket = ws_a_grant_only_rpc
        .open_read(&video_manifest.hash, 60)
        .await
        .expect("grant-only header must authorize bound ws-a blob");
    let (grant_only_status, grant_only_body) = uds_http_get(
        &file_client_a,
        &grant_only_ticket.path,
        &[
            ("range", "bytes=0-15"),
            ("if-match", &grant_only_ticket.etag),
        ],
    )
    .await;
    assert_eq!(grant_only_status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(grant_only_body.as_ref(), &video_bytes[..16]);

    // Verify Range + If-Match semantics directly on FILE_HTTP_PREFIX over UDS.
    let video_ticket = ws_a_rpc
        .open_read(&video_manifest.hash, 60)
        .await
        .expect("open_read with ws-a grant + matching x-trove-workspace");
    let (status, range_body) = uds_http_get(
        &file_client_a,
        &video_ticket.path,
        &[("range", "bytes=10-49"), ("if-match", &video_ticket.etag)],
    )
    .await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(range_body.as_ref(), &video_bytes[10..50]);

    let (mismatch_status, _) = uds_http_get(
        &file_client_a,
        &video_ticket.path,
        &[
            ("range", "bytes=0-15"),
            ("if-match", &format!("\"{}\"", "0".repeat(64))),
        ],
    )
    .await;
    assert_eq!(mismatch_status, StatusCode::PRECONDITION_FAILED);

    // Unlinked CAS blob exists on disk in CAS, yet is NOT bound to any alive File Item in ws-a -> PermissionDenied!
    let orphan_open_err = ws_a_rpc
        .open_read(&orphan_manifest.hash, 60)
        .await
        .err()
        .expect("unlinked CAS blob open_read must be denied even with valid grant");
    assert!(
        matches!(orphan_open_err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "expected PermissionDenied for unlinked CAS blob open_read, got: {orphan_open_err:?}"
    );
    let orphan_remote = fixed_file_remote(file_client_a.clone(), orphan_manifest.clone())
        .expect("fixed_file_remote for orphan");
    let orphan_manifest_err = orphan_remote
        .manifest(&orphan_manifest.hash)
        .await
        .expect_err("unlinked CAS blob manifest must be denied");
    assert!(
        matches!(orphan_manifest_err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "expected PermissionDenied for unlinked CAS blob manifest, got: {orphan_manifest_err:?}"
    );
    let orphan_page_err = orphan_remote
        .manifest_page(&orphan_manifest.hash, 0)
        .await
        .expect_err("unlinked CAS blob manifest_page must be denied");
    assert!(
        matches!(orphan_page_err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "expected PermissionDenied for unlinked CAS blob manifest_page, got: {orphan_page_err:?}"
    );
    let orphan_chunk_err = orphan_remote
        .chunk(&orphan_manifest.hash, 0)
        .await
        .expect_err("unlinked CAS blob chunk must be denied");
    assert!(
        matches!(orphan_chunk_err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "expected PermissionDenied for unlinked CAS blob chunk, got: {orphan_chunk_err:?}"
    );
    let denied_cache = FileCache::open(
        cache_dir.parent().unwrap().join("denied-media-cache"),
        CacheLimits::default(),
    )
    .expect("open denied FileCache");
    let orphan_reader = denied_cache
        .open_remote(orphan_manifest.clone(), file_client_a.clone(), 60)
        .expect("open_remote orphan reader");
    let orphan_read_err = tokio::time::timeout(
        DEADLINE,
        orphan_reader
            .read_at(0, 64, Priority::Foreground, CancellationToken::new())
            .expect("orphan read_at")
            .wait_observed(),
    )
    .await
    .expect("orphan read timeout")
    .0
    .err()
    .expect("reading unlinked CAS blob must fail");
    assert!(
        matches!(orphan_read_err, CacheError::Source(_)),
        "expected CacheError::Source for denied orphan blob, got: {orphan_read_err:?}"
    );
    assert_eq!(
        denied_cache
            .coverage(&orphan_manifest)
            .unwrap()
            .cached_blocks,
        0,
        "denied blob must never populate cache coverage"
    );
    let _ = tokio::time::timeout(DEADLINE, orphan_reader.close())
        .await
        .expect("orphan reader close");
    let _ = tokio::time::timeout(DEADLINE, denied_cache.close())
        .await
        .expect("denied cache close");
    let _ = unauth_file_client;

    // Proxy headers (`x-weft-pair` / `x-weft-remote`) MUST be rejected on UDS FileCache, FileHttp, and FileService.
    let paired = file_client_a
        .via_pair("trove", WORKSPACE, "nas")
        .await
        .unwrap();
    assert!(matches!(
        cache.open_remote(video_manifest.clone(), paired.clone(), 60),
        Err(CacheError::Invalid(_))
    ));
    paired.close().await;

    let proxied = file_client_a.via_remote("http://127.0.0.1:1").unwrap();
    assert!(matches!(
        cache.open_remote(video_manifest.clone(), proxied.clone(), 60),
        Err(CacheError::Invalid(_))
    ));
    proxied.close().await;

    for (hdr, val) in [
        ("x-weft-pair", "pair-1"),
        ("x-weft-remote", "https://remote.invalid"),
    ] {
        let (proxy_http_status, _) = uds_http_get(
            &file_client_a,
            &video_ticket.path,
            &[("range", "bytes=0-15"), (hdr, val)],
        )
        .await;
        assert_eq!(
            proxy_http_status,
            StatusCode::FORBIDDEN,
            "FILE_HTTP_PREFIX must reject {hdr}"
        );

        let proxy_rpc_client = uds_file_client_with_headers(
            &client,
            &[(FILE_GRANT_HEADER, ws_a_grant.as_str()), (hdr, val)],
        )
        .await;
        let proxy_rpc_err = proxy_rpc_client
            .open_read(&video_manifest.hash, 60)
            .await
            .err()
            .expect("FileService must reject proxy header");
        assert!(
            matches!(proxy_rpc_err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
            "expected PermissionDenied for {hdr} on FileService, got: {proxy_rpc_err:?}"
        );
    }

    // 7. P0-03 live ticket revalidation WITHOUT calling `host.revoke_file_hash()`:
    //    (a) Item deletion immediately rejects already-issued HTTP tickets with 403 Forbidden.
    //    (b) Item File hash replacement immediately rejects already-issued HTTP tickets for the old hash.
    //    (c) Grant revocation immediately rejects tickets bound to that grant while preserving sibling grants,
    //        and workspace revocation immediately rejects all remaining tickets for that workspace.
    let image_ticket = ws_a_rpc
        .open_read(&image_manifest.hash, 60)
        .await
        .expect("issue image read ticket before delete");
    let (pre_delete_status, pre_delete_body) = uds_http_get(
        &file_client_a,
        &image_ticket.path,
        &[("range", "bytes=0-31"), ("if-match", &image_ticket.etag)],
    )
    .await;
    assert_eq!(pre_delete_status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(pre_delete_body.as_ref(), &image_bytes[..32]);

    remote_lib
        .apply(
            "p0:delete-image-file".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(image_file_id.clone()),
            }],
        )
        .await
        .expect("delete image File Item");
    // NOTE: intentionally NO `host.revoke_file_hash()` call — TicketAuthorizer must reject live!
    let (revoked_status, _) = uds_http_get(
        &file_client_a,
        &image_ticket.path,
        &[("range", "bytes=0-31"), ("if-match", &image_ticket.etag)],
    )
    .await;
    assert_eq!(
        revoked_status,
        StatusCode::FORBIDDEN,
        "previously issued ticket must return 403 immediately after Item deletion without revoke_file_hash"
    );
    let post_delete_open = ws_a_rpc
        .open_read(&image_manifest.hash, 60)
        .await
        .err()
        .expect("new open_read after delete must fail");
    assert!(
        matches!(post_delete_open, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "expected PermissionDenied for deleted File Item open_read, got: {post_delete_open:?}"
    );
    let deleted_remote = fixed_file_remote(file_client_a.clone(), image_manifest.clone())
        .expect("fixed_file_remote for deleted image");
    let post_delete_manifest = deleted_remote
        .manifest(&image_manifest.hash)
        .await
        .expect_err("new manifest after delete must fail");
    assert!(
        matches!(post_delete_manifest, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied),
        "expected PermissionDenied for deleted File Item manifest, got: {post_delete_manifest:?}"
    );

    // (b) File hash replacement via `ItemMutation::SetFile` invalidates old-hash ticket live.
    let replace_ticket = ws_a_rpc
        .open_read(&replaceable_v1_manifest.hash, 60)
        .await
        .expect("issue read ticket for replaceable v1");
    let (pre_replace_status, pre_replace_body) = uds_http_get(
        &file_client_a,
        &replace_ticket.path,
        &[("range", "bytes=0-31"), ("if-match", &replace_ticket.etag)],
    )
    .await;
    assert_eq!(pre_replace_status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(pre_replace_body.as_ref(), &replaceable_v1_bytes[..32]);

    remote_lib
        .apply(
            "p0:replace-file-hash".into(),
            None,
            vec![ItemMutation::SetFile {
                item: ItemRef::Id(replaceable_file_id.clone()),
                file: ItemFile {
                    hash: replaceable_v2_manifest.hash.clone(),
                    size: replaceable_v2_manifest.size,
                    media_type: "application/octet-stream".into(),
                },
            }],
        )
        .await
        .expect("replace File Item hash to v2");
    // NOTE: intentionally NO `host.revoke_file_hash()` call!
    let (post_replace_status, _) = uds_http_get(
        &file_client_a,
        &replace_ticket.path,
        &[("range", "bytes=0-31"), ("if-match", &replace_ticket.etag)],
    )
    .await;
    assert_eq!(
        post_replace_status,
        StatusCode::FORBIDDEN,
        "previously issued ticket for replaced file hash must return 403 immediately"
    );

    // (c) Single grant revocation invalidates ONLY that grant's tickets; workspace revocation invalidates all.
    let ws_b_ticket_1 = ws_b1_rpc
        .open_read(&ws_b_manifest.hash, 60)
        .await
        .expect("issue ws-b ticket 1");
    let ws_b_ticket_2 = ws_b2_rpc
        .open_read(&ws_b_manifest.hash, 60)
        .await
        .expect("issue ws-b ticket 2");
    let (b1_ok, b1_bytes) = uds_http_get(
        &file_client_b1,
        &ws_b_ticket_1.path,
        &[("range", "bytes=0-15"), ("if-match", &ws_b_ticket_1.etag)],
    )
    .await;
    assert_eq!(b1_ok, StatusCode::PARTIAL_CONTENT);
    assert_eq!(b1_bytes.as_ref(), &ws_b_bytes[..16]);

    assert!(host.revoke_file_grant(&ws_b_grant_1));
    let (b1_revoked, _) = uds_http_get(
        &file_client_b1,
        &ws_b_ticket_1.path,
        &[("range", "bytes=0-15"), ("if-match", &ws_b_ticket_1.etag)],
    )
    .await;
    assert_eq!(
        b1_revoked,
        StatusCode::FORBIDDEN,
        "revoking grant 1 must immediately invalidate tickets bound to grant 1"
    );
    let (b2_still_ok, b2_bytes) = uds_http_get(
        &file_client_b2,
        &ws_b_ticket_2.path,
        &[("range", "bytes=0-15"), ("if-match", &ws_b_ticket_2.etag)],
    )
    .await;
    assert_eq!(
        b2_still_ok,
        StatusCode::PARTIAL_CONTENT,
        "sibling grant 2 for ws-b must survive revoking grant 1"
    );
    assert_eq!(b2_bytes.as_ref(), &ws_b_bytes[..16]);

    assert_eq!(host.revoke_file_workspace(OTHER_WORKSPACE), 1);
    let (b2_revoked, _) = uds_http_get(
        &file_client_b2,
        &ws_b_ticket_2.path,
        &[("range", "bytes=0-15"), ("if-match", &ws_b_ticket_2.etag)],
    )
    .await;
    assert_eq!(
        b2_revoked,
        StatusCode::FORBIDDEN,
        "revoking workspace must immediately invalidate all remaining tickets for that workspace"
    );
    let b2_reopen_err = ws_b2_rpc
        .open_read(&ws_b_manifest.hash, 60)
        .await
        .err()
        .expect("revoked workspace grant must fail new open_read");
    assert!(
        matches!(b2_reopen_err, FileError::Remote(ref e) if e.code == ErrorCode::PermissionDenied)
    );

    // 8. Clean shutdown with zero leaked CAS reader pins and full FileHttp reader capacity restored.
    let cas_store = host.files().files().store();
    let file_http = host.file_http().expect("listening FileHttp handle");

    // Exercise a full streaming read right before shutdown and ensure clean drain.
    let (full_status, full_video_body) = uds_http_get(
        &file_client_a,
        &video_ticket.path,
        &[("if-match", &video_ticket.etag)],
    )
    .await;
    assert_eq!(full_status, StatusCode::OK);
    assert_eq!(full_video_body.as_ref(), video_bytes.as_slice());

    tokio::time::timeout(DEADLINE, img_reader.close())
        .await
        .expect("close img_reader")
        .expect("img_reader clean close");
    tokio::time::timeout(DEADLINE, vid_reader.close())
        .await
        .expect("close vid_reader")
        .expect("vid_reader clean close");
    tokio::time::timeout(DEADLINE, cache.close())
        .await
        .expect("close cache")
        .expect("cache clean close");
    drop(remote_lib);
    file_client_a.close().await;
    file_client_b1.close().await;
    file_client_b2.close().await;
    client.close().await;

    let close_host: Arc<TroveHost> = host;
    tokio::time::timeout(DEADLINE, close_host.close())
        .await
        .expect("host close timeout")
        .expect("host clean close");

    for (label, hash) in [
        ("image", &image_manifest.hash),
        ("video", &video_manifest.hash),
        ("orphan", &orphan_manifest.hash),
        ("ws-b", &ws_b_manifest.hash),
        ("replaceable-v1", &replaceable_v1_manifest.hash),
        ("replaceable-v2", &replaceable_v2_manifest.hash),
    ] {
        assert_eq!(
            cas_store.pin_count(hash).unwrap(),
            0,
            "{label} CAS blob leaked a pin"
        );
    }
    assert_eq!(
        file_http.available_readers(),
        MAX_HTTP_READERS,
        "FileHttp leaked reader semaphore permits on shutdown"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_daemon_control_issues_grants_and_resolves_pairings_exclusively_over_management_uds()
{
    let dir = tempfile::tempdir_in("/tmp").expect("tempdir");
    let root = dir.path().canonicalize().expect("canonicalize");
    let host = TroveHost::initialize(host_config(root.join("daemon")))
        .await
        .expect("init host");
    let endpoints = host.listen().expect("listen");

    // 1. Acquire a workspace-scoped file grant strictly over management.sock and verify
    //    it authorizes real FileService reads on platform.sock for a ready File Item.
    let grant_token = trove_host::issue_local_file_grant(&endpoints.management, WORKSPACE)
        .await
        .expect("issue_local_file_grant over management.sock");
    assert_eq!(grant_token.len(), 64);

    let owner = host.files().owner();
    let staging = root.join("staging");
    std::fs::create_dir_all(&staging).expect("staging dir");
    let payload = deterministic_bytes(2048, 0x33);
    let manifest = import_blob(&host, &staging, "granted.bin", &payload).await;
    let direct_lib = Library::local(owner.clone(), WORKSPACE);
    direct_lib
        .catalog()
        .initialize()
        .await
        .expect("catalog initialize");
    let created = direct_lib
        .apply(
            "cmd-local-ctrl-file".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "granted".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: "granted.bin".into(),
                properties: ItemProperties::new(),
                file: Some(ItemFile {
                    hash: manifest.hash.clone(),
                    size: manifest.size,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        )
        .await
        .expect("create file item")
        .created_items;
    let file_id = created["granted"].clone();
    owner
        .item_mark_local_ready(direct_lib.space(), file_id)
        .await
        .expect("item_mark_local_ready");

    let headers = file_grant_headers(WORKSPACE, &grant_token).expect("file_grant_headers");
    let scoped_client =
        Client::unix_with_headers(endpoints.platform.to_str().expect("utf8 socket"), headers)
            .expect("unix_with_headers");
    let file_rpc = uds_file_client_with_headers(&scoped_client, &[]).await;
    use weft_core::files::FileRemote;
    let live_manifest = file_rpc
        .manifest(&manifest.hash)
        .await
        .expect("manifest authorized via management-issued grant");
    assert_eq!(live_manifest, manifest);

    // 1b. Scoped UDS grant client on platform.sock can access WORKSPACE ItemService and
    //     ViewQueryService, while cross-workspace ItemService access to OTHER_WORKSPACE is denied.
    let scoped_ws_a = Library::new(scoped_client.clone(), WORKSPACE);
    assert!(scoped_ws_a.state().await.is_ok());
    let scoped_ws_b = Library::new(scoped_client.clone(), OTHER_WORKSPACE);
    assert_eq!(
        scoped_ws_b
            .state()
            .await
            .expect_err("ws-a grant client must be denied ItemService on ws-b")
            .code,
        ErrorCode::PermissionDenied
    );
    let view_query =
        trove_core::library::views::ViewQueryClient::new(scoped_client.clone(), WORKSPACE);
    let default_spec = trove_core::library::views::presets::app_builtin_views()
        .into_iter()
        .find(|view| {
            matches!(
                view.spec.source,
                trove_core::library::views::ViewSource::Works
            )
        })
        .expect("builtin Works view")
        .spec;
    let view_page = view_query
        .query_view_page(
            &default_spec,
            trove_core::library::views::ViewQueryRequest::default(),
            &[],
        )
        .await
        .expect("ViewQueryService must be registered on local platform.sock");
    assert!(view_page.rows.is_empty());

    // 2. Register an enabled SshLoopback pairing and a disabled pairing on Owner, then
    //    verify resolve_local_paired_endpoint over management.sock returns the enabled one
    //    with redacted Debug and rejects disabled/missing pairings.
    let secret_token = "a".repeat(64);
    owner
        .item_pair(weft_core::proto::weft::items::v1::PairRequest {
            scope: Some(weft_core::proto::weft::items::v1::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: WORKSPACE.into(),
                ..Default::default()
            })
            .into(),
            pairing_id: "loopback-peer".into(),
            base_url: "http://127.0.0.1:49152/".into(),
            trusted_cert_pem: String::new(),
            bearer_token: secret_token.clone(),
            enabled: true,
            ssh_loopback: true,
            ..Default::default()
        })
        .await
        .expect("save enabled loopback pairing");
    owner
        .item_pair(weft_core::proto::weft::items::v1::PairRequest {
            scope: Some(weft_core::proto::weft::items::v1::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: WORKSPACE.into(),
                ..Default::default()
            })
            .into(),
            pairing_id: "disabled-peer".into(),
            base_url: "http://127.0.0.1:49153/".into(),
            trusted_cert_pem: String::new(),
            bearer_token: "b".repeat(64),
            enabled: false,
            ssh_loopback: true,
            ..Default::default()
        })
        .await
        .expect("save disabled loopback pairing");

    let resolved = trove_host::resolve_local_paired_endpoint(
        &endpoints.management,
        WORKSPACE,
        "loopback-peer",
    )
    .await
    .expect("resolve enabled pairing");
    assert_eq!(resolved.route, trove_host::PairingRoute::SshLoopback);
    assert_eq!(resolved.base_url, "http://127.0.0.1:49152/");
    assert_eq!(resolved.bearer_token, secret_token);
    let debug_text = format!("{resolved:?}");
    assert!(
        !debug_text.contains(&secret_token),
        "ResolvedPairedEndpoint Debug must redact bearer_token: {debug_text}"
    );
    let paired_client = resolved
        .connect_client()
        .expect("construct authenticated loopback Client");
    paired_client.close().await;

    // 2b. Live pairing revocation: disabling an active pairing on Owner must IMMEDIATELY
    //     cause resolve_local_paired_endpoint to reject it, and re-enabling with a rotated
    //     token must immediately return the new token without daemon restart.
    owner
        .item_pair(weft_core::proto::weft::items::v1::PairRequest {
            scope: Some(weft_core::proto::weft::items::v1::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: WORKSPACE.into(),
                ..Default::default()
            })
            .into(),
            pairing_id: "loopback-peer".into(),
            base_url: "http://127.0.0.1:49152/".into(),
            trusted_cert_pem: String::new(),
            bearer_token: secret_token.clone(),
            enabled: false,
            ssh_loopback: true,
            ..Default::default()
        })
        .await
        .expect("disable active loopback pairing live");
    let live_revoked_err = trove_host::resolve_local_paired_endpoint(
        &endpoints.management,
        WORKSPACE,
        "loopback-peer",
    )
    .await
    .expect_err("live disabled pairing must be rejected immediately");
    assert_eq!(live_revoked_err.code, ErrorCode::FailedPrecondition);

    let rotated_token = "c".repeat(64);
    owner
        .item_pair(weft_core::proto::weft::items::v1::PairRequest {
            scope: Some(weft_core::proto::weft::items::v1::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: WORKSPACE.into(),
                ..Default::default()
            })
            .into(),
            pairing_id: "loopback-peer".into(),
            base_url: "http://127.0.0.1:49152/".into(),
            trusted_cert_pem: String::new(),
            bearer_token: rotated_token.clone(),
            enabled: true,
            ssh_loopback: true,
            ..Default::default()
        })
        .await
        .expect("re-enable loopback pairing with rotated token");
    let rotated = trove_host::resolve_local_paired_endpoint(
        &endpoints.management,
        WORKSPACE,
        "loopback-peer",
    )
    .await
    .expect("resolve rotated pairing");
    assert_eq!(rotated.bearer_token, rotated_token);

    let disabled_err = trove_host::resolve_local_paired_endpoint(
        &endpoints.management,
        WORKSPACE,
        "disabled-peer",
    )
    .await
    .expect_err("disabled pairing must be rejected");
    assert_eq!(disabled_err.code, ErrorCode::FailedPrecondition);

    let missing_err =
        trove_host::resolve_local_paired_endpoint(&endpoints.management, WORKSPACE, "missing-peer")
            .await
            .expect_err("missing pairing must be rejected");
    assert_eq!(missing_err.code, ErrorCode::NotFound);

    // 3. Proxy headers (x-weft-remote / x-weft-pair) MUST be rejected on management.sock,
    //    and neither local control RPC may exist on platform.sock!
    async fn raw_control_call(
        sock: &Path,
        path: &'static str,
        body: serde_json::Value,
        extra_header: Option<(&str, &str)>,
    ) -> Result<(), weft_core::ConnectError> {
        use connectrpc::client::{CallOptions, ClientConfig, Http2Connection, call_unary};
        use trove_management::api::{PrivateAccountInput, PrivateAccountOutputView};
        let uri: Uri = "http://trove.management".parse().unwrap();
        let conn = Http2Connection::connect_unix(sock.to_path_buf(), uri.clone())
            .await?
            .shared(2);
        let cfg = ClientConfig::new(uri);
        let mut opts = CallOptions::default().with_timeout(Duration::from_secs(5));
        if let Some((k, v)) = extra_header {
            opts = opts.try_with_header(k, v)?;
        }
        let _ = call_unary::<_, _, PrivateAccountOutputView<'static>>(
            &conn,
            &cfg,
            connectrpc::Spec::client(path, connectrpc::StreamType::Unary),
            PrivateAccountInput {
                private_json: serde_json::to_vec(&body).unwrap(),
                ..Default::default()
            },
            opts,
        )
        .await?;
        Ok(())
    }

    for hdr in [("x-weft-remote", "1"), ("x-weft-pair", "loopback-peer")] {
        let err = raw_control_call(
            &endpoints.management,
            trove_host::ISSUE_FILE_GRANT_PATH,
            serde_json::json!({ "workspace_id": WORKSPACE }),
            Some(hdr),
        )
        .await
        .expect_err("proxy header on IssueFileGrant must fail");
        assert_eq!(err.code, ErrorCode::PermissionDenied);

        let err = raw_control_call(
            &endpoints.management,
            trove_host::RESOLVE_PAIRED_ENDPOINT_PATH,
            serde_json::json!({ "workspace_id": WORKSPACE, "pairing_id": "loopback-peer" }),
            Some(hdr),
        )
        .await
        .expect_err("proxy header on ResolvePairedEndpoint must fail");
        assert_eq!(err.code, ErrorCode::PermissionDenied);
    }

    for (path, body) in [
        (
            trove_host::ISSUE_FILE_GRANT_PATH,
            serde_json::json!({ "workspace_id": WORKSPACE }),
        ),
        (
            trove_host::RESOLVE_PAIRED_ENDPOINT_PATH,
            serde_json::json!({ "workspace_id": WORKSPACE, "pairing_id": "loopback-peer" }),
        ),
    ] {
        let err = raw_control_call(&endpoints.platform, path, body, None)
            .await
            .expect_err("local daemon control must NOT be mounted on platform.sock");
        assert_eq!(err.code, ErrorCode::Unimplemented);
    }

    scoped_client.close().await;
    tokio::time::timeout(DEADLINE, host.close())
        .await
        .expect("host close timeout")
        .expect("host clean close");
}
