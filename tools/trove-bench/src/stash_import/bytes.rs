//! Explicit local path mapping -> Management -> local-import -> verified CAS.
//! This module never changes the File properties published by ingest.
use super::{
    Failure, Result, digest, elapsed_ns, hex, metadata,
    source::{Entity, FileOrigin, IMPORT_PAGE, Source, Stamp},
};
use clap::Args;
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{Read, Write},
    path::{Component, Path, PathBuf},
    process::{Command, Stdio},
    str::FromStr,
    sync::Arc,
    time::Instant,
};
use trove_core::library::{
    Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, Assertion, CATALOG_TYPE, EXTERNAL_ID_PROPERTY,
        ExternalId, FILE_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            DEFAULT_VARIANT_KEY, IS_PREFERRED, MEDIA_KIND, MediaKind, MediaRole, SOURCE_KEY,
            SOURCE_PROVIDER, VARIANT_KEY, validate_edge_properties,
        },
        identity::{self, AccountScope, FileIdentity, MemberIdentity},
        projection::PUBLICATION_PROVIDER,
    },
};
use trove_host::TroveHost;
use trove_management::api::{
    Key, MappingPage, ResolveLocal, RouteChoice, Start, Submit, record, route_choice,
};
use weft_core::{
    files::FileReader,
    items::{
        Item, ItemContentKind, ItemFile, ItemMutation, ItemProperties, ItemPropertyMutation,
        ItemPropertyValue, ItemRef, LocalFileStatus,
    },
};
use weft_plugin_host::Registration;

pub(super) const STASH_PROVIDER_SLUG: &str = "stash";
pub(super) const STASH_PUBLICATION_PROVIDER: &str = "trove.stash";

pub(super) fn stash_scene_member_external_id(scene_id: i64, file_id: i64) -> Result<ExternalId> {
    MemberIdentity::platform(
        STASH_PUBLICATION_PROVIDER,
        AccountScope::Shared,
        ExternalId {
            namespace: STASH_PUBLICATION_PROVIDER.into(),
            value: format!("scenes:{scene_id}"),
        },
        ExternalId {
            namespace: STASH_PUBLICATION_PROVIDER.into(),
            value: format!("files:{file_id}"),
        },
    )
    .external_id()
    .map_err(|_| Failure("cas_work_link"))
}

pub(super) fn stash_single_file_external_id(target: &str) -> Result<ExternalId> {
    let member_ext = MemberIdentity::single_file_target(
        STASH_PUBLICATION_PROVIDER,
        AccountScope::Shared,
        target.to_owned(),
    )
    .external_id()
    .map_err(|_| Failure("cas_file_identity"))?;
    FileIdentity::new(member_ext, DEFAULT_VARIANT_KEY)
        .and_then(|identity| identity.external_id())
        .map_err(|_| Failure("cas_file_identity"))
}

pub(super) fn stash_member_file_external_id(
    member_ext: &ExternalId,
    variant_key: &str,
) -> Result<ExternalId> {
    FileIdentity::new(member_ext.clone(), variant_key)
        .and_then(|identity| identity.external_id())
        .map_err(|_| Failure("cas_file_identity"))
}

pub(super) fn has_canonical_file_claim(item: &Item) -> bool {
    item.summary.kind == ItemContentKind::File
        && item.summary.types.iter().any(|ty| ty == FILE_TYPE)
        && item
            .properties
            .get(EXTERNAL_ID_PROPERTY)
            .and_then(serde_json::Value::as_str)
            .is_some_and(|key| {
                serde_json::from_str::<(&str, &str)>(key)
                    .is_ok_and(|(namespace, _)| namespace == identity::FILE_NAMESPACE)
            })
}

#[derive(Args)]
pub struct Options {
    #[arg(long, required = true, value_parser = clap::value_parser!(i64).range(1..), help = "明确选择的 Stash file_id；可重复传入")]
    pub file_id: Vec<i64>,
    #[arg(
        long = "map",
        required = true,
        help = "精确路径前缀=本机绝对目录；可重复，/data 与 data 分别指定"
    )]
    pub mappings: Vec<Mapping>,
    #[arg(long, help = "由中央构建的 weft-local-import 可执行文件绝对路径")]
    pub local_import_executable: PathBuf,
    #[arg(long, help = "与可执行文件一致的 provider artifact")]
    pub local_import_artifact: String,
    #[arg(long, default_value_t = 64 * 1024 * 1024, value_parser = clap::value_parser!(u64).range(1..=68_719_476_736), help = "单个文件字节上限；较大文件须显式增加，最大64GiB")]
    pub max_file_bytes: u64,
    #[arg(
        long,
        default_value = "/usr/bin/openssl",
        help = "提供 dgst -md5 -r 标准输入接口的程序；仅当源有MD5时运行"
    )]
    pub md5_program: PathBuf,
}

#[derive(Clone)]
pub struct Mapping {
    prefix: PathBuf,
    root: PathBuf,
}
impl FromStr for Mapping {
    type Err = &'static str;
    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        let (prefix, root) = value.split_once('=').ok_or("映射必须为源前缀=绝对目录")?;
        let prefix = PathBuf::from(prefix);
        let root = PathBuf::from(root);
        if prefix.as_os_str().is_empty()
            || !root.is_absolute()
            || [&prefix, &root].into_iter().any(|path| {
                path.components()
                    .any(|part| matches!(part, Component::ParentDir | Component::CurDir))
            })
        {
            return Err("映射不能含父级跳转，本机目录必须为绝对路径");
        }
        Ok(Self { prefix, root })
    }
}

struct Selected {
    origin: FileOrigin,
    works: BTreeMap<String, (i64, bool)>,
}
pub(super) struct Pinned {
    pub(super) path: PathBuf,
    file: File,
    stamp: Stamp,
}
impl Pinned {
    pub(super) fn check(&self) -> Result<()> {
        if Stamp::of(
            &super::source::regular(&self.path).map_err(|_| Failure("mapped_source_changed"))?,
        ) != self.stamp
            || Stamp::of(
                &self
                    .file
                    .metadata()
                    .map_err(|_| Failure("mapped_source_changed"))?,
            ) != self.stamp
        {
            return Err(Failure("mapped_source_changed"));
        }
        Ok(())
    }
}

#[derive(Clone, Serialize)]
pub struct FileReport {
    pub source_file_key_sha256: String,
    pub cas_blake3: String,
    pub readback_sha256: String,
    pub bytes: u64,
    pub source_md5_verified: bool,
    pub linked_works: u64,
    pub reused_job: bool,
    pub reused_links: u64,
    pub source_hash_ns: u64,
    pub ingest_wait_ns: u64,
    pub readback_ns: u64,
    pub link_publish_ns: u64,
}
#[derive(Default, Serialize)]
pub struct Report {
    pub requested_files: u64,
    pub completed_files: u64,
    pub verified_bytes: u64,
    pub files: Vec<FileReport>,
    pub source_hash_ns: u64,
    pub ingest_wait_ns: u64,
    pub readback_ns: u64,
    pub link_publish_ns: u64,
    pub elapsed_ns: u64,
}

// A source row may bind several Works. Every existing binding is retained.
async fn select(
    source: &Source,
    library: &Library,
    ids: &BTreeSet<i64>,
) -> Result<BTreeMap<i64, Selected>> {
    let mut chosen: BTreeMap<i64, Selected> = BTreeMap::new();
    let mut after = 0;
    loop {
        let page = source.page(Entity::Scene, after, IMPORT_PAGE).await?;
        if page.is_empty() {
            break;
        }
        for record in &page {
            let files = record
                .files
                .iter()
                .filter(|file| ids.contains(&file.file_id))
                .collect::<Vec<_>>();
            if files.is_empty() {
                continue;
            }
            let matches = library
                .catalog()
                .lookup(
                    Some(WORK_TYPE.into()),
                    metadata::external(source, record),
                    String::new(),
                    2,
                )
                .await
                .map_err(|_| Failure("cas_work_lookup"))?;
            if matches.entries.len() != 1 || matches.has_more {
                return Err(Failure("cas_work_missing_or_ambiguous"));
            }
            let work = matches.entries[0].item.id.clone();
            for file in files {
                let entry = chosen.entry(file.file_id).or_insert_with(|| Selected {
                    origin: file.clone(),
                    works: BTreeMap::new(),
                });
                let mut comparable = file.clone();
                comparable.primary = entry.origin.primary;
                if comparable != entry.origin
                    || entry
                        .works
                        .insert(work.clone(), (record.id, file.primary))
                        .is_some()
                {
                    return Err(Failure("cas_source_conflict"));
                }
            }
        }
        after = page.last().ok_or(Failure("source_page"))?.id;
    }
    if chosen.keys().copied().collect::<BTreeSet<_>>() != *ids {
        return Err(Failure("cas_file_not_in_video_source"));
    }
    Ok(chosen)
}

pub(super) fn mapped(origin: &FileOrigin, mappings: &[Mapping]) -> Result<Pinned> {
    if origin.zip_file_id.is_some() || origin.folder_zip_file_id.is_some() {
        return Err(Failure("cas_archived_source_unsupported"));
    }
    let source = Path::new(&origin.path);
    if source
        .components()
        .any(|part| matches!(part, Component::ParentDir | Component::CurDir))
    {
        return Err(Failure("cas_source_path"));
    }
    let mut candidates = BTreeSet::new();
    let mut wrong_size = false;
    let mut matched = false;
    for mapping in mappings {
        let Ok(relative) = source.strip_prefix(&mapping.prefix) else {
            continue;
        };
        matched = true;
        // No relative/absolute rewriting is inferred. Each backup root is explicit.
        let root =
            fs::canonicalize(&mapping.root).map_err(|_| Failure("mapping_root_unavailable"))?;
        if !root.is_dir() {
            return Err(Failure("mapping_root_not_directory"));
        }
        let candidate = root.join(relative);
        let metadata = match fs::symlink_metadata(&candidate) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return Err(Failure("mapped_source_unreadable")),
        };
        if !metadata.is_file() || metadata.file_type().is_symlink() {
            return Err(Failure("mapped_source_not_regular"));
        }
        let canonical =
            fs::canonicalize(&candidate).map_err(|_| Failure("mapped_source_unreadable"))?;
        if !canonical.starts_with(&root) {
            return Err(Failure("mapped_source_outside_root"));
        }
        if metadata.len() != origin.size {
            wrong_size = true;
            continue;
        }
        candidates.insert(canonical);
    }
    if candidates.len() > 1 {
        return Err(Failure("mapped_source_ambiguous"));
    }
    let Some(path) = candidates.into_iter().next() else {
        return Err(Failure(if !matched {
            "source_mapping_missing"
        } else if wrong_size {
            "mapped_source_size_mismatch"
        } else {
            "mapped_source_missing"
        }));
    };
    let stamp =
        Stamp::of(&super::source::regular(&path).map_err(|_| Failure("mapped_source_unreadable"))?);
    let file = File::open(&path).map_err(|_| Failure("mapped_source_unreadable"))?;
    let pinned = Pinned { path, file, stamp };
    pinned.check()?;
    Ok(pinned)
}

struct Hashes {
    sha256: String,
    blake3: String,
    md5_verified: bool,
}

// OpenSSL is an explicit executable contract, not a private Rust dependency or
// a custom MD5 implementation. Only bytes on stdin and a fixed digest on stdout.
fn hash_source(
    mut pinned: Pinned,
    origin: &FileOrigin,
    program: &Path,
) -> Result<(Pinned, Hashes)> {
    pinned.check()?;
    let mut md5 = if origin.md5.is_some() {
        if !program.is_absolute() {
            return Err(Failure("absolute_md5_program_required"));
        }
        Some(
            Command::new(program)
                .args(["dgst", "-md5", "-r"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .map_err(|_| Failure("md5_program_start"))?,
        )
    } else {
        None
    };
    let mut input = md5.as_mut().and_then(|child| child.stdin.take());
    let mut sha = Sha256::new();
    let mut blake = blake3::Hasher::new();
    let mut bytes = 0_u64;
    let streamed = (|| {
        let mut buffer = vec![0; 256 * 1024];
        loop {
            let n = pinned
                .file
                .read(&mut buffer)
                .map_err(|_| Failure("mapped_source_read"))?;
            if n == 0 {
                break;
            }
            bytes = bytes
                .checked_add(n as u64)
                .ok_or(Failure("mapped_source_size"))?;
            if bytes > origin.size {
                return Err(Failure("mapped_source_changed"));
            }
            sha.update(&buffer[..n]);
            blake.update(&buffer[..n]);
            if let Some(input) = &mut input {
                input
                    .write_all(&buffer[..n])
                    .map_err(|_| Failure("md5_program_input"))?;
            }
        }
        if bytes != origin.size {
            return Err(Failure("mapped_source_size_mismatch"));
        }
        pinned.check()
    })();
    drop(input);
    let md5_checked = if let Some(mut child) = md5 {
        if streamed.is_err() {
            let _ = child.kill();
        }
        // Always reap the process, including read/copy failure paths.
        let output = child
            .wait_with_output()
            .map_err(|_| Failure("md5_program_wait"))?;
        if streamed.is_ok() {
            if !output.status.success() {
                return Err(Failure("md5_program_failed"));
            }
            let output =
                std::str::from_utf8(&output.stdout).map_err(|_| Failure("md5_program_output"))?;
            let value = output
                .split_whitespace()
                .next()
                .ok_or(Failure("md5_program_output"))?;
            if value.len() != 32
                || !value.bytes().all(|byte| byte.is_ascii_hexdigit())
                || Some(value.to_ascii_lowercase()).as_ref() != origin.md5.as_ref()
            {
                return Err(Failure("source_md5_mismatch"));
            }
        }
        true
    } else {
        false
    };
    streamed?;
    Ok((
        pinned,
        Hashes {
            sha256: hex(&sha.finalize()),
            blake3: blake.finalize().to_hex().to_string(),
            md5_verified: md5_checked,
        },
    ))
}

fn command_key(kind: &str, snapshot: &str, file_id: i64) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"stash-cas-command-v2\0");
    hash.update(kind.as_bytes());
    hash.update(b"\0");
    hash.update(snapshot.as_bytes());
    hash.update(file_id.to_be_bytes());
    hash.finalize().into()
}

pub async fn run(
    source: &Source,
    host: &Arc<TroveHost>,
    library: &Library,
    options: &Options,
) -> Result<Report> {
    let started = Instant::now();
    if options.file_id.is_empty()
        || options.file_id.len() > 128
        || options.file_id.iter().any(|id| *id <= 0)
        || options.mappings.is_empty()
        || options.max_file_bytes == 0
        || options.max_file_bytes > 64 * 1024 * 1024 * 1024
        || !options.local_import_executable.is_absolute()
    {
        return Err(Failure("cas_options"));
    }
    let ids = options.file_id.iter().copied().collect::<BTreeSet<_>>();
    if ids.len() != options.file_id.len() {
        return Err(Failure("cas_duplicate_file_id"));
    }
    let selected = select(source, library, &ids).await?;
    // Resolve every selected mapping before publishing the first file.
    let mut inputs = Vec::new();
    for (id, selected) in selected {
        if selected.origin.size > options.max_file_bytes {
            return Err(Failure("cas_file_exceeds_limit"));
        }
        let pinned = mapped(&selected.origin, &options.mappings)?;
        inputs.push((id, selected, pinned));
    }
    let artifact = register(
        host,
        &options.local_import_executable,
        &options.local_import_artifact,
    )
    .await?;
    let mut report = Report {
        requested_files: inputs.len() as u64,
        ..Default::default()
    };
    let binding = digest(&(source.snapshot(), library.space()))?;
    for (id, selected, pinned) in inputs {
        let file_external_id = stash_single_file_external_id(&format!("files:{id}"))?;
        let mut publication = publish(
            source,
            host,
            library,
            &selected.origin,
            pinned,
            PublishOptions {
                binding: &binding,
                file_external_id: &file_external_id,
                max_file_bytes: options.max_file_bytes,
                artifact: &artifact,
                md5_program: &options.md5_program,
            },
        )
        .await?;
        let link_started = Instant::now();
        let mut reused_links = 0;
        let basename = Path::new(&selected.origin.path)
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or(Failure("cas_source_basename"))?;
        for (work, &(scene_id, primary)) in &selected.works {
            let duplicate = link_work_file(
                library,
                source.snapshot(),
                work,
                scene_id,
                id,
                basename,
                primary,
                &publication.item.summary.id,
            )
            .await?;
            super::source_tree::record_file(
                library,
                source.snapshot(),
                work,
                id,
                &selected.origin.path,
                &publication.item.summary.id,
            )
            .await?;
            reused_links += u64::from(duplicate);
        }
        verify_unchanged(library, &publication).await?;
        source.check()?;
        publication.report.link_publish_ns = elapsed_ns(link_started);
        publication.report.linked_works = selected.works.len() as u64;
        publication.report.reused_links = reused_links;
        report.completed_files += 1;
        report.verified_bytes += publication.report.bytes;
        report.source_hash_ns = report
            .source_hash_ns
            .saturating_add(publication.report.source_hash_ns);
        report.ingest_wait_ns = report
            .ingest_wait_ns
            .saturating_add(publication.report.ingest_wait_ns);
        report.readback_ns = report
            .readback_ns
            .saturating_add(publication.report.readback_ns);
        report.link_publish_ns = report
            .link_publish_ns
            .saturating_add(publication.report.link_publish_ns);
        report.files.push(publication.report);
    }
    report.elapsed_ns = elapsed_ns(started);
    Ok(report)
}

pub(super) async fn ensure_file_claim(
    library: &Library,
    item: Item,
    file_external_id: &ExternalId,
    binding: &str,
) -> Result<Item> {
    if item.summary.kind != ItemContentKind::File || item.summary.file.is_none() {
        return Err(Failure("cas_target_not_file"));
    }
    let ext_key = file_external_id
        .key()
        .map_err(|_| Failure("cas_file_identity"))?;
    let existing_ext = item
        .properties
        .get(EXTERNAL_ID_PROPERTY)
        .and_then(serde_json::Value::as_str);
    if let Some(existing) = existing_ext
        && existing != ext_key
    {
        return Err(Failure("cas_file_identity_conflict"));
    }
    let mut mutations = Vec::new();
    if !item.summary.types.iter().any(|ty| ty == CATALOG_TYPE) {
        mutations.push(ItemMutation::AddType {
            item: ItemRef::Id(item.summary.id.clone()),
            type_id: CATALOG_TYPE.into(),
        });
    }
    if !item.summary.types.iter().any(|ty| ty == FILE_TYPE) {
        mutations.push(ItemMutation::AddType {
            item: ItemRef::Id(item.summary.id.clone()),
            type_id: FILE_TYPE.into(),
        });
    }
    if existing_ext != Some(ext_key.as_str()) {
        mutations.push(ItemMutation::EditProperties {
            item: ItemRef::Id(item.summary.id.clone()),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: EXTERNAL_ID_PROPERTY.into(),
                value: ItemPropertyValue::Atomic(json!(ext_key)),
            }],
        });
    }
    if mutations.is_empty() {
        return Ok(item);
    }
    let claimed = library
        .apply(
            format!(
                "stash-cas-file-claim-v2:{}",
                digest(&(binding, &item.summary.id, &ext_key))?
            ),
            None,
            mutations,
        )
        .await
        .map_err(|_| Failure("cas_file_type"))?;
    metadata::check_receipt(&claimed)?;
    let refreshed = library
        .get(item.summary.id.clone())
        .await
        .map_err(|_| Failure("cas_file_metadata"))?;
    let mut expected_props = item.properties.clone();
    expected_props.insert(EXTERNAL_ID_PROPERTY.into(), json!(ext_key));
    if refreshed.properties != expected_props
        || refreshed.summary.title != item.summary.title
        || refreshed.summary.file != item.summary.file
        || !refreshed.summary.types.iter().any(|ty| ty == CATALOG_TYPE)
        || !refreshed.summary.types.iter().any(|ty| ty == FILE_TYPE)
    {
        return Err(Failure("cas_file_metadata_changed"));
    }
    Ok(refreshed)
}

#[allow(clippy::too_many_arguments)]
async fn link_work_file(
    library: &Library,
    snapshot: &str,
    work: &str,
    scene_id: i64,
    file_id: i64,
    basename: &str,
    primary: bool,
    file_item_id: &str,
) -> Result<bool> {
    let file = library
        .get(file_item_id.into())
        .await
        .map_err(|_| Failure("cas_work_link"))?;
    if !has_canonical_file_claim(&file) {
        return Err(Failure("cas_work_link"));
    }
    let variant_key = if primary { "primary" } else { "alternative" };
    let member_ext = stash_scene_member_external_id(scene_id, file_id)?;
    let file_rep_key = FileIdentity::new(member_ext.clone(), variant_key)
        .and_then(|identity| identity.key())
        .map_err(|_| Failure("cas_work_link"))?;
    let artifact = catalog::record_mutation(
        "artifact".into(),
        catalog::Record {
            type_id: ARTIFACT_TYPE.into(),
            title: basename.into(),
            external_id: Some(member_ext),
            properties: [
                (SOURCE_PROVIDER.into(), json!(STASH_PROVIDER_SLUG)),
                (
                    PUBLICATION_PROVIDER.into(),
                    json!(STASH_PUBLICATION_PROVIDER),
                ),
                (SOURCE_KEY.into(), json!(format!("files:{file_id}"))),
                (metadata::SNAPSHOT.into(), json!(snapshot)),
                (MEDIA_KIND.into(), json!("video")),
            ]
            .into(),
        },
    )
    .map_err(|_| Failure("cas_work_link"))?;
    let work_artifact = catalog::assertion_mutation(
        "work-artifact".into(),
        WORK_ARTIFACT_RELATION.into(),
        ItemRef::Id(work.into()),
        ItemRef::Temp("artifact".into()),
        Assertion {
            source: STASH_PUBLICATION_PROVIDER.into(),
            confirmed: true,
            role: None,
            properties: ItemProperties::new(),
        },
    )
    .map_err(|_| Failure("cas_work_link"))?;
    let mut rep_properties = super::views::binding_properties(
        work,
        MediaKind::Video,
        if primary {
            MediaRole::Primary
        } else {
            MediaRole::Attachment
        },
        basename,
        None,
    )?;
    rep_properties.insert(VARIANT_KEY.into(), json!(variant_key));
    rep_properties.insert(IS_PREFERRED.into(), json!(primary));
    rep_properties.insert(SOURCE_KEY.into(), json!(file_rep_key));
    validate_edge_properties(ARTIFACT_FILE_RELATION, &rep_properties)
        .map_err(|_| Failure("cas_work_link"))?;
    let representation = catalog::assertion_mutation(
        "representation".into(),
        ARTIFACT_FILE_RELATION.into(),
        ItemRef::Temp("artifact".into()),
        ItemRef::Id(file_item_id.into()),
        Assertion {
            source: STASH_PUBLICATION_PROVIDER.into(),
            confirmed: true,
            role: None,
            properties: rep_properties,
        },
    )
    .map_err(|_| Failure("cas_work_link"))?;
    let receipt = library
        .apply(
            format!(
                "stash-cas-link-v4:{}",
                digest(&(snapshot, scene_id, file_id, work))?
            ),
            None,
            vec![artifact, work_artifact, representation],
        )
        .await
        .map_err(|_| Failure("cas_work_link"))?;
    metadata::check_receipt(&receipt)?;
    Ok(receipt.receipt.duplicate)
}

/// Retain the source descriptor until assertions have been published and checked.
pub(super) struct Publication {
    pub(super) item: weft_core::items::Item,
    pub(super) report: FileReport,
    pinned: Pinned,
}

pub(super) async fn register(
    host: &Arc<TroveHost>,
    executable: &Path,
    artifact: &str,
) -> Result<String> {
    if !executable.is_absolute() {
        return Err(Failure("absolute_provider_required"));
    }
    let plugin = host
        .files()
        .register_local_import(Registration::executable(
            "weft.local-import",
            artifact,
            executable,
        ))
        .await
        .map_err(|_| Failure("local_import_register"))?;
    host.management()
        .attach_plugin(plugin.clone(), None)
        .await
        .map_err(|_| Failure("local_import_attach"))?;
    Ok(plugin.manifest().artifact.clone())
}

pub(super) fn pin(path: &Path, size: u64) -> Result<Pinned> {
    let metadata = super::source::regular(path).map_err(|_| Failure("mapped_source_unreadable"))?;
    if metadata.len() != size {
        return Err(Failure("mapped_source_size_mismatch"));
    }
    let pinned = Pinned {
        path: path.into(),
        file: File::open(path).map_err(|_| Failure("mapped_source_unreadable"))?,
        stamp: Stamp::of(&metadata),
    };
    pinned.check()?;
    Ok(pinned)
}

/// Full source hashing, stable Management command, actual provider ingestion,
/// and complete CAS readback. The caller adds only its source assertions.
pub(super) struct PublishOptions<'a> {
    pub binding: &'a str,
    pub file_external_id: &'a ExternalId,
    pub max_file_bytes: u64,
    pub artifact: &'a str,
    pub md5_program: &'a Path,
}

pub(super) async fn publish(
    source: &Source,
    host: &Arc<TroveHost>,
    library: &Library,
    origin: &FileOrigin,
    pinned: Pinned,
    options: PublishOptions<'_>,
) -> Result<Publication> {
    let PublishOptions {
        binding,
        file_external_id,
        max_file_bytes,
        artifact,
        md5_program,
    } = options;
    if origin.size > max_file_bytes {
        return Err(Failure("cas_file_exceeds_limit"));
    }
    let id = origin.file_id;
    let files = host.files();
    let management = host.management();
    let hash_started = Instant::now();
    source.check()?;
    let hashing_origin = origin.clone();
    let program = md5_program.to_owned();
    let (pinned, hashes) =
        tokio::task::spawn_blocking(move || hash_source(pinned, &hashing_origin, &program))
            .await
            .map_err(|_| Failure("source_hash_worker"))??;
    let source_hash_ns = elapsed_ns(hash_started);
    let ingest_started = Instant::now();
    let root = pinned
        .path
        .to_str()
        .ok_or(Failure("mapped_source_utf8"))?
        .to_owned();
    let source_id = management
        .store
        .reserve_named_uuid(command_key("source", binding, id))
        .await
        .map_err(|_| Failure("local_source_identity"))?;
    // A completed source keeps the provider identity resolved on its first
    // execution. Reopening with a relocated backup must not resolve it again.
    let source_value = match management
        .store
        .get(Key {
            kind: "source".into(),
            id: source_id.clone(),
            ..Default::default()
        })
        .await
    {
        Ok(record) => record,
        Err(trove_management::Error::NotFound) => management
            .resolve_local_source(ResolveLocal {
                root: root.clone(),
                source_id,
                command_id: management
                    .store
                    .reserve_named_uuid(command_key("resolve", binding, id))
                    .await
                    .map_err(|_| Failure("local_resolve_identity"))?,
                workspace_id: library.space().workspace_id,
                entry_name: "Stash file".into(),
                ..Default::default()
            })
            .await
            .map_err(|_| Failure("local_source_resolve"))?
            .record
            .into_option()
            .ok_or(Failure("local_source_receipt"))?,
        Err(_) => return Err(Failure("local_source_lookup")),
    };
    let source_record = match source_value.value {
        Some(record::Value::Source(value)) => *value,
        _ => return Err(Failure("local_source_receipt")),
    };
    if source_record.workspace_id != library.space().workspace_id
        || source_record.provider != "weft.local-import"
    {
        return Err(Failure("local_source_binding"));
    }
    let command = management
        .store
        .reserve_named_uuid(command_key("submit", binding, id))
        .await
        .map_err(|_| Failure("local_submit_identity"))?;
    let submit = Submit {
        // This caller supplies the pinned file context to the explicit start below.
        start: Some(false),
        command_id: command.clone(),
        source_id: source_record.id.clone(),
        artifact: artifact.into(),
        max_file_bytes,
        ..Default::default()
    };
    let job = management
        .submit(submit.clone())
        .await
        .map_err(|error| match error {
            trove_management::Error::Capacity => Failure("local_import_submit_capacity"),
            trove_management::Error::Conflict => Failure("local_import_submit_conflict"),
            _ => Failure("local_import_submit"),
        })?;
    let reused = job.state == "completed";
    let job = if reused {
        job
    } else {
        let execution = management
            .start(Start {
                command_id: command.clone(),
                anonymous: true,
                route: Some(RouteChoice {
                    selection: Some(route_choice::Selection::Local(true)),
                    ..Default::default()
                })
                .into(),
                context_json: serde_json::to_vec(&serde_json::json!({"root":root}))
                    .map_err(|_| Failure("local_context"))?,
                ..Default::default()
            })
            .await
            .map_err(|_| Failure("local_import_start"))?;
        execution
            .wait()
            .await
            .map_err(|_| Failure("local_import_wait"))?
    };
    if job.state != "completed" || job.published_files != 1 || job.published_bytes != origin.size {
        return Err(Failure("local_import_incomplete"));
    }
    pinned.check()?;
    let mappings = management
        .mappings(MappingPage {
            command_id: command.clone(),
            limit: 2,
            ..Default::default()
        })
        .await
        .map_err(|_| Failure("local_import_mappings"))?;
    if mappings.mappings.len() != 1 || !mappings.next.is_empty() {
        return Err(Failure("local_import_mapping_count"));
    }
    let mapping = &mappings.mappings[0];
    if mapping.directory || mapping.remote_id != source_record.remote_id {
        return Err(Failure("local_import_mapping_identity"));
    }
    let item = library
        .get(mapping.item_id.clone())
        .await
        .map_err(|_| Failure("cas_file_metadata"))?;
    if item.summary.kind != ItemContentKind::File {
        return Err(Failure("cas_target_not_file"));
    }
    let file = item
        .summary
        .file
        .clone()
        .ok_or(Failure("cas_target_not_file"))?;
    if file.size != origin.size || file.hash != hashes.blake3 {
        return Err(Failure("cas_source_hash_mismatch"));
    }
    let ingest_wait_ns = elapsed_ns(ingest_started);
    let readback_started = Instant::now();
    let readback = readback(&files, library, &item, &hashes.sha256).await?;
    pinned.check()?;
    let readback_ns = elapsed_ns(readback_started);
    let item = ensure_file_claim(library, item, file_external_id, binding).await?;
    let duplicate = management
        .submit(submit)
        .await
        .map_err(|_| Failure("local_import_repeat"))?;
    if duplicate.state != "completed"
        || duplicate.published_files != 1
        || duplicate.published_bytes != file.size
    {
        return Err(Failure("local_import_repeat_changed"));
    }
    source.check()?;
    let report = FileReport {
        source_file_key_sha256: digest(&(source.snapshot(), id))?,
        cas_blake3: file.hash.clone(),
        readback_sha256: readback,
        bytes: file.size,
        source_md5_verified: hashes.md5_verified,
        linked_works: 0,
        reused_job: reused,
        reused_links: 0,
        source_hash_ns,
        ingest_wait_ns,
        readback_ns,
        link_publish_ns: 0,
    };
    Ok(Publication {
        item,
        report,
        pinned,
    })
}

async fn readback_ready(
    files: &weft_file_host::FileHost,
    library: &Library,
    item: &Item,
) -> Result<()> {
    if library
        .get(item.summary.id.clone())
        .await
        .map_err(|_| Failure("cas_file_metadata"))?
        != *item
    {
        return Err(Failure("cas_file_metadata_changed"));
    }
    let file = item
        .summary
        .file
        .as_ref()
        .ok_or(Failure("cas_target_not_file"))?;
    // This public snapshot also validates that the current Item is alive and a File.
    let state = files
        .owner()
        .item_file_state(library.space(), item.summary.id.clone())
        .await
        .map_err(|_| Failure("cas_readback"))?;
    if state.status != LocalFileStatus::Ready
        || state.hash != file.hash
        || state.verified_bytes != file.size
    {
        return Err(Failure("cas_readback_not_ready"));
    }
    Ok(())
}

async fn readback(
    files: &weft_file_host::FileHost,
    library: &Library,
    item: &Item,
    source_sha256: &str,
) -> Result<String> {
    readback_ready(files, library, item).await?;
    let file = item
        .summary
        .file
        .clone()
        .ok_or(Failure("cas_target_not_file"))?;
    let mut reader = files
        .files()
        .open_reader(&file.hash)
        .await
        .map_err(|_| Failure("cas_readback"))?;
    let source_sha256 = source_sha256.to_owned();
    // One worker owns the reader/use guard for the entire scan. The importer awaits
    // this join before Resources::close; ManagedFiles::close does not join handed-off readers.
    let (reader, result) = tokio::task::spawn_blocking(move || {
        let result = hash_readback(&mut reader, &file, &source_sha256);
        (reader, result)
    })
    .await
    .map_err(|_| Failure("cas_readback_worker"))?;
    let sha256 = result?;
    // Retain shared CAS use through the final Item/Ready fence as well.
    readback_ready(files, library, item).await?;
    drop(reader);
    Ok(sha256)
}

fn hash_readback(reader: &mut FileReader, file: &ItemFile, source_sha256: &str) -> Result<String> {
    if reader.manifest().hash != file.hash || reader.manifest().size != file.size {
        return Err(Failure("cas_readback_range"));
    }
    let mut sha = Sha256::new();
    let mut blake = blake3::Hasher::new();
    let mut offset = 0;
    while offset < file.size {
        let length = (file.size - offset).min(u64::from(weft_file_host::MAX_READ_BYTES));
        let end = offset + length;
        // FileReader verifies the complete CAS chunk before returning this bounded slice.
        let chunk = reader
            .read_at(offset, end)
            .map_err(|_| Failure("cas_readback"))?;
        if chunk.len() as u64 != length {
            return Err(Failure("cas_readback_range"));
        }
        sha.update(&chunk);
        blake.update(&chunk);
        offset = end;
    }
    // Empty files and exact chunk multiples use the same legal, empty EOF range.
    if !reader
        .read_at(offset, file.size)
        .map_err(|_| Failure("cas_readback_eof"))?
        .is_empty()
    {
        return Err(Failure("cas_readback_eof"));
    }
    let sha256 = hex(&sha.finalize());
    if sha256 != source_sha256 || blake.finalize().to_hex().as_str() != file.hash {
        return Err(Failure("cas_readback_hash"));
    }
    Ok(sha256)
}

pub(super) async fn verify_unchanged(library: &Library, publication: &Publication) -> Result<()> {
    publication.pinned.check()?;
    if library
        .get(publication.item.summary.id.clone())
        .await
        .map_err(|_| Failure("cas_file_metadata"))?
        != publication.item
    {
        return Err(Failure("cas_file_metadata_changed"));
    }
    Ok(())
}

/// Explicit standard-input MD5 adapter, also used for selected ZIP candidates.
pub(super) fn md5_bytes(bytes: &[u8], program: &Path) -> Result<String> {
    if !program.is_absolute() {
        return Err(Failure("absolute_md5_program_required"));
    }
    let mut child = Command::new(program)
        .args(["dgst", "-md5", "-r"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| Failure("md5_program_start"))?;
    let written = match child.stdin.take() {
        Some(mut input) => input
            .write_all(bytes)
            .map_err(|_| Failure("md5_program_input")),
        None => Err(Failure("md5_program_input")),
    };
    if written.is_err() {
        let _ = child.kill();
    }
    let output = child
        .wait_with_output()
        .map_err(|_| Failure("md5_program_wait"))?;
    written?;
    if !output.status.success() {
        return Err(Failure("md5_program_failed"));
    }
    let output = std::str::from_utf8(&output.stdout).map_err(|_| Failure("md5_program_output"))?;
    let value = output
        .split_whitespace()
        .next()
        .ok_or(Failure("md5_program_output"))?;
    if value.len() != 32 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Failure("md5_program_output"));
    }
    Ok(value.to_ascii_lowercase())
}

#[derive(Args)]
pub struct ExistingOptions {
    #[arg(long, required = true, value_parser = clap::value_parser!(i64).range(1..), help = "明确选择已完成导入的 Stash 视频 file_id；仅补录原始树，不读文件字节")]
    pub file_id: Vec<i64>,
}

#[derive(Serialize)]
pub struct ExistingReport {
    pub completed_files: u64,
    pub source_assertions: u64,
    pub bytes_read: u64,
}

/// Connect files imported by an earlier pinned executable to the source tree.
/// This checks existing completed Management identities/mappings and File
/// metadata. It does not claim to repeat an earlier CAS byte verification.
pub async fn record_existing(
    source: &Source,
    host: &Arc<TroveHost>,
    library: &Library,
    options: &ExistingOptions,
) -> Result<ExistingReport> {
    let ids = options.file_id.iter().copied().collect::<BTreeSet<_>>();
    if ids.is_empty()
        || ids.len() > 128
        || ids.len() != options.file_id.len()
        || ids.iter().any(|id| *id <= 0)
    {
        return Err(Failure("source_tree_selection"));
    }
    let selected = select(source, library, &ids).await?;
    let management = host.management();
    let binding = digest(&(source.snapshot(), library.space()))?;
    let mut report = ExistingReport {
        completed_files: 0,
        source_assertions: 0,
        bytes_read: 0,
    };
    for (id, selected) in selected {
        let command = management
            .store
            .lookup_named_uuid(command_key("submit", &binding, id))
            .await
            .map_err(|_| Failure("source_tree_job_missing"))?;
        let source_id = management
            .store
            .lookup_named_uuid(command_key("source", &binding, id))
            .await
            .map_err(|_| Failure("source_tree_source"))?;
        let job = management
            .job(&command)
            .await
            .map_err(|_| Failure("source_tree_job_missing"))?;
        if job.state != "completed"
            || job.source_id != source_id
            || job.published_files != 1
            || job.published_bytes != selected.origin.size
        {
            return Err(Failure("source_tree_job_incomplete"));
        }
        let mappings = management
            .mappings(MappingPage {
                command_id: command,
                limit: 2,
                ..Default::default()
            })
            .await
            .map_err(|_| Failure("source_tree_mappings"))?;
        if mappings.mappings.len() != 1
            || !mappings.next.is_empty()
            || mappings.mappings[0].directory
        {
            return Err(Failure("source_tree_mappings"));
        }
        let source_record = management
            .store
            .get(Key {
                kind: "source".into(),
                id: job.source_id,
                ..Default::default()
            })
            .await
            .map_err(|_| Failure("source_tree_source"))?;
        match source_record.value {
            Some(record::Value::Source(value))
                if value.workspace_id == library.space().workspace_id
                    && value.provider == "weft.local-import"
                    && value.remote_id == mappings.mappings[0].remote_id => {}
            _ => return Err(Failure("source_tree_source")),
        }
        let item_id = &mappings.mappings[0].item_id;
        let item = library
            .get(item_id.clone())
            .await
            .map_err(|_| Failure("source_tree_file"))?;
        if !item.summary.alive
            || item.summary.kind != ItemContentKind::File
            || item
                .summary
                .file
                .as_ref()
                .is_none_or(|file| file.size != selected.origin.size)
        {
            return Err(Failure("source_tree_file"));
        }
        for work in selected.works.keys() {
            super::source_tree::record_file(
                library,
                source.snapshot(),
                work,
                id,
                &selected.origin.path,
                item_id,
            )
            .await?;
            report.source_assertions += 1;
        }
        report.completed_files += 1;
    }
    source.check()?;
    Ok(report)
}

#[cfg(test)]
#[path = "bytes_readback_tests.rs"]
mod readback_tests;

#[cfg(test)]
mod tests {
    use super::*;
    fn origin(path: &str, size: u64) -> FileOrigin {
        FileOrigin {
            file_id: 1,
            path: path.into(),
            size,
            primary: true,
            zip_file_id: None,
            folder_zip_file_id: None,
            duration: Some(1.0),
            format: Some("mp4".into()),
            md5: None,
            oshash: None,
        }
    }
    #[test]
    fn mapping_is_explicit_and_rejects_missing_ambiguous_and_size_mismatch() {
        let temp = tempfile::tempdir().unwrap();
        let a = temp.path().join("a");
        let b = temp.path().join("b");
        fs::create_dir(&a).unwrap();
        fs::create_dir(&b).unwrap();
        fs::write(a.join("file.bin"), b"abc").unwrap();
        fs::write(b.join("file.bin"), b"abc").unwrap();
        let absolute = Mapping {
            prefix: "/data".into(),
            root: a.clone(),
        };
        let relative = Mapping {
            prefix: "data".into(),
            root: a.clone(),
        };
        assert!(
            mapped(
                &origin("/data/file.bin", 3),
                std::slice::from_ref(&absolute)
            )
            .is_ok()
        );
        assert_eq!(
            mapped(&origin("data/file.bin", 3), std::slice::from_ref(&absolute)).err(),
            Some(Failure("source_mapping_missing"))
        );
        assert!(mapped(&origin("data/file.bin", 3), &[relative]).is_ok());
        assert_eq!(
            mapped(
                &origin("/data/missing.bin", 3),
                std::slice::from_ref(&absolute)
            )
            .err(),
            Some(Failure("mapped_source_missing"))
        );
        assert_eq!(
            mapped(
                &origin("/data/file.bin", 4),
                std::slice::from_ref(&absolute)
            )
            .err(),
            Some(Failure("mapped_source_size_mismatch"))
        );
        assert_eq!(
            mapped(
                &origin("/data/file.bin", 3),
                &[
                    absolute,
                    Mapping {
                        prefix: "/data".into(),
                        root: b
                    }
                ]
            )
            .err(),
            Some(Failure("mapped_source_ambiguous"))
        );
    }
    #[test]
    fn natural_keys_bind_kind_snapshot_and_file() {
        let a = command_key("source", "snapshot", 1);
        assert_eq!(
            hex(&a),
            "2593e653f396313e952795b4d91804324550f8e79489240f322bf948f1dbeb3f"
        );
        assert_ne!(a, command_key("submit", "snapshot", 1));
        assert_ne!(a, command_key("source", "changed", 1));
        assert_ne!(a, command_key("source", "snapshot", 2));
    }

    #[test]
    fn hashes_pin_the_selected_bytes_and_do_not_treat_oshash_as_a_strong_digest() {
        let temporary = tempfile::tempdir().unwrap();
        fs::write(temporary.path().join("file.bin"), b"abc").unwrap();
        let mapping = Mapping {
            prefix: "/data".into(),
            root: temporary.path().to_owned(),
        };
        let mut origin = origin("/data/file.bin", 3);
        origin.oshash = Some("0123456789abcdef".into());
        let pinned = mapped(&origin, std::slice::from_ref(&mapping)).unwrap();
        // Missing MD5 never starts an executable or pretends to verify the old fingerprint.
        let (pinned, hashes) =
            hash_source(pinned, &origin, Path::new("/nonexistent/md5-program")).unwrap();
        assert!(!hashes.md5_verified);
        assert_eq!(
            hashes.sha256,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            hashes.blake3,
            "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85"
        );
        assert!(pinned.check().is_ok());
        let changed = mapped(&origin, &[mapping]).unwrap();
        fs::write(temporary.path().join("file.bin"), b"xyz").unwrap();
        assert_eq!(changed.check(), Err(Failure("mapped_source_changed")));
    }

    #[test]
    fn archived_files_and_symlink_leaves_are_not_read_as_plain_files() {
        let temporary = tempfile::tempdir().unwrap();
        fs::write(temporary.path().join("real.bin"), b"abc").unwrap();
        std::os::unix::fs::symlink("real.bin", temporary.path().join("file.bin")).unwrap();
        let mapping = Mapping {
            prefix: "/data".into(),
            root: temporary.path().to_owned(),
        };
        let mut file = origin("/data/file.bin", 3);
        assert_eq!(
            mapped(&file, std::slice::from_ref(&mapping)).err(),
            Some(Failure("mapped_source_not_regular"))
        );
        file.zip_file_id = Some(9);
        assert_eq!(
            mapped(&file, &[mapping]).err(),
            Some(Failure("cas_archived_source_unsupported"))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn work_file_link_uses_schema_v4_canonical_identity_and_recently_deleted_contract() {
        use crate::tests::{Fixture, close_source, imported};
        use trove_core::library::{
            catalog::WORK_FILE_RELATION,
            views::{DirectoryKey, presets::DATE_TYPE_VIEW},
        };
        use trove_management::{
            ManagementStore,
            api::{
                PublicationFile, RestoreMemberRequest, TrashMember, TrashMemberRequest, TrashOrigin,
            },
            recently_deleted::TrashScope,
        };
        use weft_core::items::{ItemPredicate, ItemQuery, ItemQueryScope};

        let fixture = Fixture::new(2).await;
        let source = fixture.source().await;
        let (host, library) = imported(&fixture, &source).await;
        let scene = source
            .page(Entity::Scene, 0, 64)
            .await
            .unwrap()
            .into_iter()
            .find(|record| record.id == 4)
            .unwrap();
        let work_id = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                metadata::external(&source, &scene),
                String::new(),
                2,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let file_hash = "ab".repeat(32);
        let created = library
            .apply(
                "raw-file".into(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "shared.bin".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: file_hash.clone(),
                        size: 3,
                        media_type: "video/mp4".into(),
                    }),
                }],
            )
            .await
            .unwrap();
        let raw_file_id = created.created_items["file"].clone();
        // Representation targets without trove:file and canonical trove:member-file claim must be rejected.
        assert_eq!(
            link_work_file(
                &library,
                source.snapshot(),
                &work_id,
                4,
                1,
                "shared.bin",
                true,
                &raw_file_id,
            )
            .await
            .err(),
            Some(Failure("cas_work_link"))
        );
        let file_ext = stash_single_file_external_id("files:1").unwrap();
        let raw_item = library.get(raw_file_id.clone()).await.unwrap();
        let claimed = ensure_file_claim(&library, raw_item, &file_ext, "synthetic-binding")
            .await
            .unwrap();
        assert!(claimed.summary.types.iter().any(|ty| ty == FILE_TYPE));
        assert!(claimed.summary.types.iter().any(|ty| ty == CATALOG_TYPE));
        assert_eq!(
            claimed.properties.get(EXTERNAL_ID_PROPERTY),
            Some(&json!(file_ext.key().unwrap()))
        );
        let state_after_claim = library.state().await.unwrap();
        let claimed_repeat = ensure_file_claim(&library, claimed, &file_ext, "synthetic-binding")
            .await
            .unwrap();
        assert_eq!(state_after_claim, library.state().await.unwrap());
        // Conflicting File identity claim must fail closed.
        let other_file_ext = stash_single_file_external_id("files:999").unwrap();
        assert_eq!(
            ensure_file_claim(
                &library,
                claimed_repeat.clone(),
                &other_file_ext,
                "synthetic-binding"
            )
            .await
            .err(),
            Some(Failure("cas_file_identity_conflict"))
        );

        assert!(
            !link_work_file(
                &library,
                source.snapshot(),
                &work_id,
                4,
                1,
                "shared.bin",
                true,
                &claimed_repeat.summary.id,
            )
            .await
            .unwrap()
        );
        let state_after_link = library.state().await.unwrap();
        assert!(
            link_work_file(
                &library,
                source.snapshot(),
                &work_id,
                4,
                1,
                "shared.bin",
                true,
                &claimed_repeat.summary.id,
            )
            .await
            .unwrap()
        );
        assert_eq!(state_after_link, library.state().await.unwrap());
        let artifacts = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: ItemPredicate::default(),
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
        let expected_member_key = stash_scene_member_external_id(4, 1).unwrap().key().unwrap();
        assert_eq!(
            artifact_item.properties.get(EXTERNAL_ID_PROPERTY),
            Some(&json!(expected_member_key))
        );
        assert_eq!(
            artifact_item.properties.get(PUBLICATION_PROVIDER),
            Some(&json!(STASH_PUBLICATION_PROVIDER))
        );
        let reps = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: artifact_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: ItemPredicate::default(),
                    order: Vec::new(),
                },
                String::new(),
                16,
            )
            .await
            .unwrap();
        assert_eq!(reps.entries.len(), 1);
        assert_eq!(reps.entries[0].item.id, raw_file_id);
        let binding_edge = reps.entries[0].edge.as_ref().unwrap();
        let expected_rep_key =
            FileIdentity::new(stash_scene_member_external_id(4, 1).unwrap(), "primary")
                .unwrap()
                .key()
                .unwrap();
        assert_eq!(
            binding_edge.properties.get(SOURCE_KEY),
            Some(&json!(expected_rep_key))
        );
        let legacy = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.clone(),
                        relation: WORK_FILE_RELATION.into(),
                    },
                    predicate: ItemPredicate::default(),
                    order: Vec::new(),
                },
                String::new(),
                16,
            )
            .await
            .unwrap();
        assert!(legacy.entries.is_empty());

        // Trashing this Stash scene file must persist the canonical trove:publication-member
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
                        binding_id: binding_edge.id.clone(),
                        file_id: raw_file_id.clone(),
                        file: Some(PublicationFile {
                            hash: file_hash,
                            size: 3,
                            media_type: "video/mp4".into(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "shared.bin".into(),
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
                        let var_ex =
                            ManagementStore::recently_deleted_excludes_variant_in_transaction(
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

        metadata::audit(&source, &library, &host.files().owner())
            .await
            .unwrap();
        drop(library);
        host.close().await.unwrap();
        close_source(source).await;
    }
}
