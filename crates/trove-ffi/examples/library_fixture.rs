//! Creates a fresh, closed Library for the prepared Library media Apple consumer contracts.
//! Input paths and manifest contents are never emitted to stdout or stderr.

#[cfg(unix)]
mod native {
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use std::{
        collections::BTreeSet,
        env, fs,
        io::{Cursor, Write},
        path::{Path, PathBuf},
        process::ExitCode,
        time::Duration,
    };
    use trove_core::library::{
        ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef, Library,
    };
    use trove_host::{Config, TroveHost};
    use weft_core::{client::Client, items::LocalFileStatus};
    use weft_media::images::{MAX_IMAGE_INPUT_BYTES, MAX_IMAGE_PIXELS};

    type Result<T> = std::result::Result<T, &'static str>;
    const WORKSPACE: &str = "m12-library-contract";
    const PREFIX_BYTES: u64 = 256 * 1024;
    const HELP: &str = "用法：library_fixture ROOT MANIFEST IMAGE_PNG COMIC_CBZ VIDEO_MP4 OPAQUE\n\
        ROOT 和 MANIFEST 必须尚不存在，父目录必须已存在。四个输入必须为现有文件。\n\
        IMAGE_PNG：无 EXIF、非动画的 8 位 RGB/RGBA PNG，最多 8 MiB、4×1024×1024 像素。\n\
        COMIC_CBZ：至少两页可解码图像；VIDEO_MP4：Apple 支持且可显示帧的 MP4。\n\
        OPAQUE：至少 256 KiB，不能被现有媒体路由识别为图像、漫画或视频。\n\
        成功时仅将 manifest 写入指定文件；不输出输入路径或 manifest 内容。";

    struct Inputs {
        root: PathBuf,
        manifest: PathBuf,
        image: PathBuf,
        comic: PathBuf,
        video: PathBuf,
        opaque: PathBuf,
    }

    struct MediaItem {
        id: String,
        file: ItemFile,
        source: PathBuf,
    }

    fn text_path(path: &Path) -> Result<&str> {
        path.to_str().ok_or("path_not_utf8")
    }

    fn new_destination(path: &Path) -> Result<PathBuf> {
        let name = path.file_name().ok_or("destination_name")?;
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let parent = fs::canonicalize(parent).map_err(|_| "destination_parent")?;
        if !parent.is_dir() {
            return Err("destination_parent");
        }
        let destination = parent.join(name);
        text_path(&destination)?;
        match fs::symlink_metadata(&destination) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(destination),
            _ => Err("destination_not_new"),
        }
    }

    fn existing_file(path: &Path) -> Result<PathBuf> {
        let path = fs::canonicalize(path).map_err(|_| "input_unavailable")?;
        text_path(&path)?;
        if !fs::metadata(&path).map_err(|_| "input_metadata")?.is_file() {
            return Err("input_not_file");
        }
        Ok(path)
    }

    fn inputs(args: Vec<PathBuf>) -> Result<Inputs> {
        if args.len() != 6 {
            return Err("six_paths_required");
        }
        let root = new_destination(&args[0])?;
        let manifest = new_destination(&args[1])?;
        if root == manifest {
            return Err("destinations_overlap");
        }
        Ok(Inputs {
            root,
            manifest,
            image: existing_file(&args[2])?,
            comic: existing_file(&args[3])?,
            video: existing_file(&args[4])?,
            opaque: existing_file(&args[5])?,
        })
    }

    fn config(root: &Path) -> Config {
        Config {
            files: weft_file_host::Config {
                data_root: root.to_owned(),
                log_filter: "off".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 256 * 1024 * 1024,
                },
            },
            routes: None,
        }
    }

    fn create(
        temp: &str,
        kind: ItemContentKind,
        title: &str,
        file: Option<ItemFile>,
    ) -> ItemMutation {
        ItemMutation::Create {
            temp_id: temp.into(),
            kind,
            types: match kind {
                ItemContentKind::Metadata => vec![weft_core::items::DIRECTORY_TYPE.into()],
                ItemContentKind::Text => vec!["trove:document".into()],
                ItemContentKind::Structured => vec!["trove:message".into()],
                ItemContentKind::File => Vec::new(),
            },
            title: title.into(),
            properties: Default::default(),
            file,
        }
    }

    fn link(temp: &str, parent: &str, name: &str) -> ItemMutation {
        ItemMutation::Link {
            relation: weft_core::items::DIRECTORY_RELATION.into(),
            types: Vec::new(),
            temp_id: format!("edge-{temp}"),
            parent: ItemRef::Id(parent.into()),
            child: ItemRef::Temp(temp.into()),
            name: name.into(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        }
    }

    async fn page_children(library: &Library, folder: &str) -> Result<()> {
        let mut mutations = Vec::with_capacity(130);
        for index in 0..65 {
            let temp = format!("page-{index:02}");
            let title = format!("分页-{index:02}");
            mutations.push(create(&temp, ItemContentKind::Text, &title, None));
            mutations.push(link(&temp, folder, &title));
        }
        let added = library
            .apply("m12-pages".into(), None, mutations)
            .await
            .map_err(|_| "page_create")?;
        let first = library
            .children(Some(folder.into()), String::new(), 64)
            .await
            .map_err(|_| "page_first")?;
        if first.entries.len() != 64 || !first.has_more || first.through.is_empty() {
            return Err("page_first_shape");
        }
        let second = library
            .children(Some(folder.into()), first.through, 64)
            .await
            .map_err(|_| "page_second")?;
        let actual: BTreeSet<_> = first
            .entries
            .iter()
            .chain(&second.entries)
            .map(|entry| &entry.item.id)
            .collect();
        let expected: BTreeSet<_> = added.created_items.values().collect();
        if second.entries.len() != 1 || second.has_more || actual.len() != 65 || actual != expected
        {
            return Err("page_second_shape");
        }
        Ok(())
    }

    async fn import_ready(
        host: &TroveHost,
        library: &Library,
        folder: &str,
        role: &str,
        name: &str,
        path: &Path,
        mime: &str,
    ) -> Result<MediaItem> {
        let manifest = host
            .files()
            .files()
            .import_file(path)
            .await
            .map_err(|_| "cas_import")?;
        let file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: mime.into(),
        };
        let added = library
            .apply(
                format!("m12-media-{role}"),
                None,
                vec![
                    create(role, ItemContentKind::File, name, Some(file.clone())),
                    link(role, folder, name),
                ],
            )
            .await
            .map_err(|_| "media_create")?;
        let id = added.created_items.get(role).ok_or("media_id")?.clone();
        // The Owner verifies the imported CAS and persists the real local file fact.
        let ready = host
            .files()
            .owner()
            .item_mark_local_ready(library.space(), id.clone())
            .await
            .map_err(|_| "media_mark_ready")?;
        if ready.item_id != id
            || ready.status != LocalFileStatus::Ready
            || ready.hash != file.hash
            || ready.verified_bytes != file.size
        {
            return Err("media_ready_identity");
        }
        Ok(MediaItem {
            id,
            file,
            source: path.into(),
        })
    }

    async fn cas_prefix(host: &TroveHost, file: &ItemFile, length: u64) -> Result<Vec<u8>> {
        if length > file.size || length > MAX_IMAGE_INPUT_BYTES {
            return Err("cas_read_bound");
        }
        let mut reader = host
            .files()
            .files()
            .open_reader(&file.hash)
            .await
            .map_err(|_| "cas_reader")?;
        if reader.manifest().hash != file.hash || reader.manifest().size != file.size {
            return Err("cas_reader_identity");
        }
        // read_at takes an exclusive end and can return only one chunk per call.
        tokio::task::spawn_blocking(move || {
            let mut bytes = Vec::with_capacity(length as usize);
            while (bytes.len() as u64) < length {
                let chunk = reader
                    .read_at(bytes.len() as u64, length)
                    .map_err(|_| "cas_read")?;
                if chunk.is_empty() {
                    return Err("cas_read_short");
                }
                bytes.extend_from_slice(&chunk);
            }
            Ok(bytes)
        })
        .await
        .map_err(|_| "cas_reader_join")?
    }

    fn png_dimensions(bytes: Vec<u8>) -> Result<(u32, u32)> {
        let decoder = png::Decoder::new_with_limits(
            Cursor::new(bytes),
            png::Limits {
                bytes: 16 * 1024 * 1024,
            },
        );
        let mut reader = decoder.read_info().map_err(|_| "image_png_header")?;
        let info = reader.info();
        let pixels = u64::from(info.width) * u64::from(info.height);
        if pixels == 0 || pixels > MAX_IMAGE_PIXELS {
            return Err("image_pixel_budget");
        }
        // Also parse trailing metadata: orientation and animation cannot be inferred from IHDR.
        reader.finish().map_err(|_| "image_png_finish")?;
        let info = reader.info();
        if !matches!(info.color_type, png::ColorType::Rgb | png::ColorType::Rgba)
            || info.bit_depth != png::BitDepth::Eight
            || info.animation_control.is_some()
            || info.exif_metadata.is_some()
        {
            return Err("image_requires_static_rgb_png_without_exif");
        }
        Ok((info.width, info.height))
    }

    fn media_manifest(item: &MediaItem) -> Result<Value> {
        Ok(json!({
            "itemId": item.id,
            "hash": item.file.hash,
            "size": item.file.size,
            "mediaType": item.file.media_type,
            "sourcePath": text_path(&item.source)?,
        }))
    }

    async fn populate(host: &TroveHost, library: &Library, inputs: &Inputs) -> Result<Value> {
        let roots = library
            .apply(
                "m12-folders".into(),
                None,
                vec![
                    create("pages", ItemContentKind::Metadata, "分页目录", None),
                    create("media", ItemContentKind::Metadata, "媒体目录", None),
                ],
            )
            .await
            .map_err(|_| "folder_create")?;
        let pages = roots.created_items.get("pages").ok_or("page_folder_id")?;
        let media = roots.created_items.get("media").ok_or("media_folder_id")?;
        page_children(library, pages).await?;
        let image = import_ready(
            host,
            library,
            media,
            "image",
            "图像.png",
            &inputs.image,
            "image/png",
        )
        .await?;
        let comic = import_ready(
            host,
            library,
            media,
            "comic",
            "漫画.cbz",
            &inputs.comic,
            "application/vnd.comicbook+zip",
        )
        .await?;
        let video = import_ready(
            host,
            library,
            media,
            "video",
            "视频.mp4",
            &inputs.video,
            "video/mp4",
        )
        .await?;
        let opaque = import_ready(
            host,
            library,
            media,
            "opaque",
            "字节.bin",
            &inputs.opaque,
            "application/octet-stream",
        )
        .await?;
        let rows = library
            .children(Some(media.clone()), String::new(), 64)
            .await
            .map_err(|_| "media_list")?;
        let actual: BTreeSet<_> = rows.entries.iter().map(|entry| &entry.item.id).collect();
        let expected = BTreeSet::from([&image.id, &comic.id, &video.id, &opaque.id]);
        if rows.has_more || rows.entries.len() != 4 || actual != expected {
            return Err("media_folder_shape");
        }
        let image_bytes = cas_prefix(host, &image.file, image.file.size).await?;
        let (width, height) = tokio::task::spawn_blocking(move || png_dimensions(image_bytes))
            .await
            .map_err(|_| "image_metadata_join")??;
        let prefix = cas_prefix(host, &opaque.file, PREFIX_BYTES).await?;
        Ok(json!({
            "root": text_path(&inputs.root)?,
            "workspaceId": WORKSPACE,
            "pageFolderId": pages,
            "mediaFolderId": media,
            "bytesItemId": opaque.id,
            "imageItemId": image.id,
            "comicItemId": comic.id,
            "videoItemId": video.id,
            "prefixSha256": format!("{:x}", Sha256::digest(&prefix)),
            "imageWidth": width,
            "imageHeight": height,
            "files": {
                "image": media_manifest(&image)?,
                "comic": media_manifest(&comic)?,
                "video": media_manifest(&video)?,
                "opaque": media_manifest(&opaque)?,
            },
        }))
    }

    fn publish(path: &Path, manifest: &Value) -> Result<()> {
        let parent = path.parent().ok_or("manifest_parent")?;
        let mut temporary = tempfile::NamedTempFile::new_in(parent).map_err(|_| "manifest_temp")?;
        serde_json::to_writer_pretty(&mut temporary, manifest).map_err(|_| "manifest_write")?;
        temporary.write_all(b"\n").map_err(|_| "manifest_write")?;
        temporary
            .as_file()
            .sync_all()
            .map_err(|_| "manifest_sync")?;
        // Publish only after both explicit closes; never replace an existing manifest.
        temporary
            .persist_noclobber(path)
            .map_err(|_| "manifest_publish")?;
        fs::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|_| "manifest_parent_sync")?;
        Ok(())
    }

    async fn produce(inputs: Inputs) -> Result<()> {
        let host = TroveHost::initialize(config(&inputs.root))
            .await
            .map_err(|_| "host_initialize")?;
        let client = Client::direct(host.files().owner());
        let library = Library::new(client.clone(), WORKSPACE);
        let populated = populate(&host, &library, &inputs).await;
        drop(library);
        // Observe both drains even when population or the first close fails.
        let client_closed = client.close().await;
        let host_closed = host.close().await.is_ok();
        if !client_closed {
            eprintln!("fixture 关闭失败：client_close");
        }
        if !host_closed {
            eprintln!("fixture 关闭失败：host_close");
        }
        let manifest = populated?;
        if !client_closed || !host_closed {
            return Err("close_incomplete");
        }
        publish(&inputs.manifest, &manifest)
    }

    pub fn run() -> ExitCode {
        let args: Vec<PathBuf> = env::args_os().skip(1).map(PathBuf::from).collect();
        if args.len() == 1 && (args[0] == Path::new("--help") || args[0] == Path::new("-h")) {
            println!("{HELP}");
            return ExitCode::SUCCESS;
        }
        let result = inputs(args).and_then(|inputs| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|_| "runtime_initialize")?;
            runtime.block_on(produce(inputs))
        });
        match result {
            Ok(()) => {
                println!("fixture 已关闭，manifest 已写入。");
                ExitCode::SUCCESS
            }
            Err(stage) => {
                eprintln!("fixture 失败：{stage}；用 --help 查看输入约束。");
                ExitCode::FAILURE
            }
        }
    }
}

fn main() -> std::process::ExitCode {
    #[cfg(unix)]
    {
        native::run()
    }
    #[cfg(not(unix))]
    {
        eprintln!("fixture 失败：需要 Unix 原生宿主。");
        std::process::ExitCode::FAILURE
    }
}
