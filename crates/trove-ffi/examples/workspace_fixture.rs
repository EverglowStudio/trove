//! Isolated Mac display workload. Seed before starting trove-daemon --data-root ROOT run.
//! Use the default imported-file tab with an empty column path and workspace macgui22-p5.
//! seed-images creates a separate E03-only root with distinct originals and prints its epoch.
//! Online imports commit catalog entries for the already imported PNG, not ingest jobs.
#[cfg(unix)]
mod native {
    use futures::StreamExt;
    use serde::{Deserialize, Serialize};
    use std::{
        collections::HashSet,
        env, fs,
        os::unix::fs::FileTypeExt,
        path::Path,
        sync::{Arc, OnceLock, atomic::Ordering},
        time::{Duration, Instant},
    };
    use trove_core::library::{
        ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemRef, Library,
        catalog::{
            self,
            facts::{self, TimeField},
        },
        views::{
            CREATED_VIEW, ViewLayout, ViewPageRequest, ViewQueryRequest, ViewRowPayload, ViewSpec,
            ViewTarget, presets,
        },
    };
    use trove_host::{Config, TroveHost};
    use trove_ui::{
        driver::LiveViewSession,
        view_session::{PageRequestDirection, ViewIntent, ViewPhase},
    };
    use uuid::Uuid;
    use weft_core::{client::Client, items::LocalFileStatus};

    type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
    const WORKSPACE: &str = "macgui22-p5";
    const MARKER: &str = "macgui22-p5.json";
    const COUNT: usize = 400;
    const HELP: &str = "workspace_fixture seed NEW_ROOT RGB_PNG | seed-images NEW_ROOT | check ROOT | import ROOT BATCHES INTERVAL_MS (two works per batch)";

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Marker {
        workspace: String,
        epoch: String,
        native_view: String,
        lake_file: String,
        png: ItemFile,
    }

    const FIXTURE_BASE_MS: i64 = 1_735_000_000_000;

    fn millis() -> Result<i64> {
        static START: OnceLock<Instant> = OnceLock::new();
        let elapsed = i64::try_from(START.get_or_init(Instant::now).elapsed().as_millis())?;
        Ok(FIXTURE_BASE_MS.saturating_add(elapsed))
    }

    fn append_work(
        batch: &mut Vec<ItemMutation>,
        index: usize,
        title: String,
        rating: i64,
        time: i64,
        png: &ItemFile,
    ) {
        let name = format!("{title}.png");
        let presentation = serde_json::to_value(facts::PresentationFacts {
            original_name: Some(name.clone()),
            ..Default::default()
        })
        .expect("serializable file name");
        let create = |key: &str, ty: &str, title: &str, properties: ItemProperties| {
            let file = ty == catalog::FILE_TYPE;
            let mut types = vec![ty.into()];
            if matches!(ty, catalog::WORK_TYPE | catalog::ARTIFACT_TYPE) {
                types.push(catalog::CATALOG_TYPE.into());
            }
            ItemMutation::Create {
                temp_id: format!("{key}{index}"),
                kind: if file {
                    ItemContentKind::File
                } else {
                    ItemContentKind::Metadata
                },
                types,
                title: title.into(),
                properties,
                file: file.then(|| png.clone()),
            }
        };
        let link = |parent: &str, child: &str, relation: &str, properties: ItemProperties| {
            ItemMutation::Link {
                temp_id: format!("{parent}{child}{index}"),
                parent: ItemRef::Temp(format!("{parent}{index}")),
                child: ItemRef::Temp(format!("{child}{index}")),
                relation: relation.into(),
                types: vec![],
                name: String::new(),
                properties,
                order: ItemOrderTarget::End,
            }
        };
        let confirmed: ItemProperties = [
            (catalog::SOURCE_PROPERTY.into(), WORKSPACE.into()),
            (catalog::CONFIRMED_PROPERTY.into(), true.into()),
        ]
        .into();
        let mut representation = confirmed.clone();
        representation.extend([
            (facts::MEDIA_ROLE.into(), "primary".into()),
            (facts::VARIANT_KEY.into(), "original".into()),
            (facts::IS_PREFERRED.into(), true.into()),
            (facts::PRESENTATION_FACTS.into(), presentation.clone()),
        ]);
        batch.extend([
            create(
                "w",
                catalog::WORK_TYPE,
                &title,
                [
                    (facts::SOURCE_PROVIDER.into(), "local".into()),
                    (facts::RATING100.into(), rating.into()),
                ]
                .into(),
            ),
            create(
                "a",
                catalog::ARTIFACT_TYPE,
                &name,
                [
                    (facts::SOURCE_PROVIDER.into(), "local".into()),
                    (facts::MEDIA_KIND.into(), "image".into()),
                    (facts::MEDIA_MIME.into(), png.media_type.clone().into()),
                    (facts::MEDIA_ROLE.into(), "primary".into()),
                    (TimeField::LatestImport.property().into(), time.into()),
                    (facts::PRESENTATION_FACTS.into(), presentation),
                ]
                .into(),
            ),
            create("f", catalog::FILE_TYPE, &name, Default::default()),
            create(
                "l",
                catalog::SOURCE_LOCATION_TYPE,
                &name,
                [
                    (facts::SOURCE_PROVIDER.into(), "local".into()),
                    (facts::SOURCE_PARENT_DIR.into(), "imported-files".into()),
                    (
                        facts::SOURCE_REL_PATH.into(),
                        format!("imported-files/{name}").into(),
                    ),
                ]
                .into(),
            ),
            link("w", "a", catalog::WORK_ARTIFACT_RELATION, confirmed),
            link("a", "f", catalog::ARTIFACT_FILE_RELATION, representation),
            link("a", "l", catalog::LOCATED_AT_RELATION, Default::default()),
        ]);
    }

    async fn populate(host: &TroveHost, image: &Path) -> Result<Marker> {
        let owner = host.files().owner();
        let library = Library::local(owner.clone(), WORKSPACE);
        library.catalog().initialize().await?;
        library.view_store().initialize().await?;
        let definition = presets::native();
        let matching = presets::registry()?.compile(&definition.query)?;
        let spec = ViewSpec::for_mount("native", definition, matching, vec![], false);
        let view = library
            .view_store()
            .create("p5-native".into(), None, spec, true)
            .await?;
        let manifest = host.files().files().import_file(image.to_owned()).await?;
        let png = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "image/png".into(),
        };
        let now = millis()?;
        let mut lake_file = String::new();
        for start in (0..COUNT).step_by(100) {
            let end = (start + 100).min(COUNT);
            let mut batch = Vec::new();
            for i in start..end {
                let (title, rating) = if i == 0 {
                    ("Mountain Lake".to_owned(), 32)
                } else {
                    (format!("山湖 Lake {i:04}"), (i % 100 + 1) as i64)
                };
                append_work(&mut batch, i, title, rating, now - i as i64, &png);
            }
            let added = library
                .apply(format!("p5-seed-{start}"), None, batch)
                .await?;
            for i in start..end {
                let id = &added.created_items[&format!("f{i}")];
                let ready = owner
                    .item_mark_local_ready(library.space(), id.clone())
                    .await?;
                if ready.status != LocalFileStatus::Ready
                    || ready.hash != png.hash
                    || ready.verified_bytes != png.size
                {
                    return Err("CAS verification failed".into());
                }
                if i == 0 {
                    lake_file = id.clone();
                }
            }
            println!("ready={end}");
        }
        library.catalog().rebuild_search().await?;
        Ok(Marker {
            epoch: library.state().await?.epoch,
            workspace: WORKSPACE.into(),
            native_view: view.created_items[CREATED_VIEW].clone(),
            lake_file,
            png,
        })
    }

    async fn new_host(root: &Path) -> Result<Arc<TroveHost>> {
        // RootLease uses exclusive directory creation even if a concurrent seed races us.
        Ok(TroveHost::initialize(Config {
            files: weft_file_host::Config {
                data_root: root.into(),
                log_filter: "off".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 256 * 1024 * 1024,
                },
            },
            routes: None,
        })
        .await?)
    }

    async fn populate_images(host: &TroveHost) -> Result<String> {
        let owner = host.files().owner();
        let library = Library::local(owner.clone(), WORKSPACE);
        library.catalog().initialize().await?;
        library.view_store().initialize().await?;
        let now = millis()?;
        let mut hashes = HashSet::new();
        for i in 0..=300usize {
            // Original dimensions identify the ordinal even when the fit pass downsamples.
            let width = 1024 + i;
            let color = [
                (i % 10) as u8 * 24,
                (i / 10 % 10) as u8 * 24,
                (i / 100) as u8 * 64 + 32,
            ];
            let file = tempfile::Builder::new().suffix(".png").tempfile()?;
            let mut encoder = png::Encoder::new(file.as_file(), width as u32, 768);
            encoder.set_color(png::ColorType::Rgb);
            encoder.set_depth(png::BitDepth::Eight);
            let mut writer = encoder.write_header()?;
            writer.write_image_data(&color.repeat(width * 768))?;
            writer.finish()?;
            let manifest = host
                .files()
                .files()
                .import_file(file.path().to_owned())
                .await?;
            let png = ItemFile {
                hash: manifest.hash,
                size: manifest.size,
                media_type: "image/png".into(),
            };
            let mut batch = Vec::new();
            append_work(
                &mut batch,
                i,
                format!("E03 Image {i:03}"),
                50,
                now - i as i64,
                &png,
            );
            let added = library.apply(format!("p5-image-{i}"), None, batch).await?;
            let ready = owner
                .item_mark_local_ready(
                    library.space(),
                    added.created_items[&format!("f{i}")].clone(),
                )
                .await?;
            if ready.status != LocalFileStatus::Ready
                || ready.hash != png.hash
                || ready.verified_bytes != png.size
                || !hashes.insert(png.hash)
            {
                return Err("missing or repeated E03 original".into());
            }
        }
        library.catalog().rebuild_search().await?;
        Ok(library.state().await?.epoch)
    }

    async fn seed_images(root: &Path) -> Result<()> {
        if root.try_exists()? {
            return Err("new root required".into());
        }
        let host = new_host(root).await?;
        let epoch = populate_images(&host).await;
        host.close().await?;
        println!(
            "closed workspace={WORKSPACE} originals=301 epoch={}",
            epoch?
        );
        Ok(())
    }

    async fn seed(root: &Path, image: &Path) -> Result<()> {
        if root.try_exists()? {
            return Err("new root required".into());
        }
        let mut reader =
            png::Decoder::new(std::io::BufReader::new(fs::File::open(image)?)).read_info()?;
        let size = reader
            .output_buffer_size()
            .filter(|n| *n <= 16 * 1024 * 1024)
            .ok_or("oversize PNG")?;
        reader.next_frame(&mut vec![0; size])?;
        let host = new_host(root).await?;
        let marker = populate(&host, image).await;
        host.close().await?;
        let marker = marker?;
        serde_json::to_writer(fs::File::create_new(root.join(MARKER))?, &marker)?;
        println!(
            "closed workspace={WORKSPACE} ready={COUNT} png_bytes={}",
            marker.png.size
        );
        Ok(())
    }

    // Match the Catalyst tab aliases and layout transition without starting UIKit.
    async fn first_pages(library: &Arc<Library>, tab: &str, initial: ViewLayout) -> Result<()> {
        let session = LiveViewSession::start_by_ref(tab, tab, library.clone()).await?;
        let outcome = tokio::time::timeout(Duration::from_secs(30), async {
            let mut updates = session.updates();
            let mut layout = initial;
            session.set_read_only_ceiling(true).await?;
            session
                .dispatch(ViewIntent::RequestPage {
                    direction: PageRequestDirection::Initial,
                })
                .await?;
            while let Some(snapshot) = updates.next().await {
                let snapshot = snapshot?;
                let view = &snapshot.view;
                if let ViewPhase::Error { error } = &view.phase {
                    return Err(error.clone().into());
                }
                if view.phase != ViewPhase::Ready || view.layout != layout {
                    continue;
                }
                let rows = if layout == ViewLayout::Column {
                    view.column_navigator
                        .as_ref()
                        .and_then(|nav| nav.columns.last())
                        .map_or(0, |col| col.rows.len())
                } else {
                    view.rows.len()
                };
                if rows == 0 {
                    return Err("empty first page".into());
                }
                println!("tab={tab} layout={layout:?} first_rows={rows}");
                if layout != ViewLayout::List {
                    return Ok(());
                }
                layout = ViewLayout::Gallery;
                session.dispatch(ViewIntent::SetLayout { layout }).await?;
            }
            Err("view stream closed".into())
        })
        .await;
        session.close().await?;
        outcome?
    }

    async fn check(library: &Arc<Library>, marker: &Marker) -> Result<()> {
        first_pages(library, "recent_imports", ViewLayout::List).await?;
        first_pages(library, "imported-file", ViewLayout::Column).await?;
        let recent = presets::app_builtin_views()
            .into_iter()
            .find(|preset| preset.id == "recent_imports")
            .ok_or("missing recent_imports")?;
        let mut request = ViewQueryRequest {
            limit: 128,
            ..Default::default()
        };
        let mut covers = HashSet::new();
        let mut lake = false;
        loop {
            let page = library
                .view_query_client()
                .query_view_page(&recent.spec, request.clone(), &[])
                .await?;
            for row in page.rows {
                let ViewRowPayload::Work(work) = row.payload else {
                    return Err("expected work".into());
                };
                let cover = work.cover.ok_or("missing cover")?;
                if !work.has_image
                    || cover.file != marker.png
                    || !covers.insert(cover.file_id.clone())
                {
                    return Err("invalid or duplicate cover".into());
                }
                if cover.file_id == marker.lake_file {
                    lake = work.title == "Mountain Lake" && work.rating100 == Some(32);
                }
            }
            if !page.has_more {
                break;
            }
            request.expected_read_version = Some(page.read_version);
            request.cursor = Some(page.next_cursor.ok_or("missing recent cursor")?);
        }
        if !lake || covers.len() < COUNT {
            return Err("incomplete recent_imports".into());
        }
        println!("recent_imports={} Mountain Lake=32", covers.len());
        let store = library.view_store();
        let plan = store.open_mount(marker.native_view.clone()).await?;
        let directory = store
            .resolve_subroot(&plan, &["local".into(), "imported-files".into()])
            .await?;
        let mut after = String::new();
        let mut siblings = HashSet::new();
        loop {
            let page = store
                .page_mount(
                    marker.native_view.clone(),
                    ViewPageRequest {
                        view: plan.definition.identity.clone(),
                        directory: directory.clone(),
                        generation: Some(plan.generation.clone()),
                        after,
                        limit: 128,
                    },
                )
                .await?;
            for entry in page.entries {
                let ViewTarget::File { item } = entry.target else {
                    return Err("expected file".into());
                };
                if item.file.as_ref() != Some(&marker.png) || !siblings.insert(item.id) {
                    return Err("invalid or duplicate sibling".into());
                }
            }
            if !page.has_more {
                break;
            }
            after = page.through;
        }
        if siblings != covers {
            return Err("directory and cover IDs differ".into());
        }
        println!("imported-file={} column_path=[]", siblings.len());
        Ok(())
    }

    async fn online(
        library: &Arc<Library>,
        marker: &Marker,
        load: Option<(u32, Duration)>,
    ) -> Result<()> {
        let file = library.get(marker.lake_file.clone()).await?.summary;
        if !file.alive
            || file.title != "Mountain Lake.png"
            || file.file.as_ref() != Some(&marker.png)
        {
            return Err("wrong fixture file".into());
        }
        let Some((count, interval)) = load else {
            return check(library, marker).await;
        };
        for batch in 1..=count {
            let state = library.state().await?;
            if state.epoch != marker.epoch {
                return Err("wrong fixture epoch".into());
            }
            let id = Uuid::now_v7().to_string();
            let start = millis()?;
            let mut mutations = Vec::new();
            for i in 0..2 {
                append_work(
                    &mut mutations,
                    i,
                    format!("导入 Lake {}-{i}", state.head),
                    80,
                    start,
                    &marker.png,
                );
            }
            library
                .apply(id, Some(state.applied_version), mutations)
                .await?;
            println!(
                "batch={batch} added=2 start_ms={start} committed_ms={}",
                millis()?
            );
            if batch < count {
                tokio::time::sleep(interval).await;
            }
        }
        Ok(())
    }

    async fn connect(root: &Path, load: Option<(u32, Duration)>) -> Result<()> {
        let path = root.join(MARKER);
        if !root.symlink_metadata()?.is_dir() || !path.symlink_metadata().is_ok_and(|m| m.is_file())
        {
            return Err("expected a marked fixture directory".into());
        }
        let marker: Marker = serde_json::from_reader(fs::File::open(path)?)?;
        let socket = root.join("platform.sock");
        if marker.workspace != WORKSPACE || !socket.symlink_metadata()?.file_type().is_socket() {
            return Err("expected macgui22-p5 and a local platform socket".into());
        }
        let client = Client::unix(socket.to_str().ok_or("non-UTF8 socket")?)?;
        let library = Arc::new(Library::new(client.clone(), WORKSPACE));
        let result = online(&library, &marker, load).await;
        drop(library);
        // Unix has no remote cleanup acknowledgement. Inspect the local drain.
        client.close().await;
        if !client.stats.closed.load(Ordering::Relaxed)
            || client.stats.calls.load(Ordering::Relaxed) != 0
            || client.stats.watches.load(Ordering::Relaxed) != 0
            || client.stats.buffered.load(Ordering::Relaxed) != 0
        {
            return Err("client close incomplete".into());
        }
        result
    }

    pub async fn run() -> Result<()> {
        let args: Vec<_> = env::args().skip(1).collect();
        match args.as_slice() {
            [cmd, root, png] if cmd == "seed" => seed(Path::new(root), Path::new(png)).await,
            [cmd, root] if cmd == "seed-images" => seed_images(Path::new(root)).await,
            [cmd, root] if cmd == "check" => connect(Path::new(root), None).await,
            [cmd, root, count, interval] if cmd == "import" => {
                let count = count.parse()?;
                let ms = interval.parse()?;
                if !(1..=3600).contains(&count) || !(100..=60000).contains(&ms) {
                    return Err("expected 1..3600 batches and 100..60000 ms interval".into());
                }
                connect(Path::new(root), Some((count, Duration::from_millis(ms)))).await
            }
            [help] if help == "--help" => {
                println!("{HELP}");
                Ok(())
            }
            _ => Err(HELP.into()),
        }
    }
}

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    native::run().await
}

#[cfg(not(unix))]
fn main() {
    eprintln!("workspace_fixture requires Unix");
    std::process::exit(1);
}
