//! Explicit local path mapping -> Management -> local-import -> verified CAS.
//! This module never changes the File properties published by ingest.
use super::{
    Failure, Result, digest, elapsed_ns, hex, metadata,
    source::{Entity, FileOrigin, IMPORT_PAGE, Source, Stamp},
};
use clap::Args;
use serde::Serialize;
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
    catalog::{Assertion, WORK_FILE_RELATION, WORK_TYPE},
};
use trove_host::TroveHost;
use trove_management::api::{
    MappingPage, ResolveLocal, RouteChoice, Start, Submit, record, route_choice,
};
use weft_core::items::ItemContentKind;
use weft_plugin_host::Registration;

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
    works: BTreeMap<String, bool>,
}
struct Pinned {
    path: PathBuf,
    file: File,
    stamp: Stamp,
}
impl Pinned {
    fn check(&self) -> Result<()> {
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

#[derive(Serialize)]
pub struct FileReport {
    pub source_file_key_sha256: String,
    pub cas_blake3: String,
    pub readback_sha256: String,
    pub bytes: u64,
    pub source_md5_verified: bool,
    pub linked_works: u64,
    pub reused_job: bool,
    pub reused_links: u64,
}
#[derive(Default, Serialize)]
pub struct Report {
    pub requested_files: u64,
    pub completed_files: u64,
    pub verified_bytes: u64,
    pub files: Vec<FileReport>,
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
                    || entry.works.insert(work.clone(), file.primary).is_some()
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

fn mapped(origin: &FileOrigin, mappings: &[Mapping]) -> Result<Pinned> {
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

fn command_id(kind: &str, snapshot: &str, file_id: i64) -> String {
    let mut hash = Sha256::new();
    hash.update(b"stash-cas-command-v1\0");
    hash.update(kind.as_bytes());
    hash.update(b"\0");
    hash.update(snapshot.as_bytes());
    hash.update(file_id.to_be_bytes());
    let hashed = hash.finalize();
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&hashed[..16]);
    // UUIDv8 reserves application-defined, stable digest identities.
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes).to_string()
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
    let files = host.files();
    let management = host.management();
    let plugin = files
        .register_local_import(Registration::executable(
            "weft.local-import",
            &options.local_import_artifact,
            &options.local_import_executable,
        ))
        .await
        .map_err(|_| Failure("local_import_register"))?;
    management
        .attach_plugin(plugin.clone(), None)
        .await
        .map_err(|_| Failure("local_import_attach"))?;
    let mut report = Report {
        requested_files: inputs.len() as u64,
        ..Default::default()
    };
    for (id, selected, pinned) in inputs {
        source.check()?;
        let origin = selected.origin.clone();
        let program = options.md5_program.clone();
        let (pinned, hashes) =
            tokio::task::spawn_blocking(move || hash_source(pinned, &origin, &program))
                .await
                .map_err(|_| Failure("source_hash_worker"))??;
        let root = pinned
            .path
            .to_str()
            .ok_or(Failure("mapped_source_utf8"))?
            .to_owned();
        let receipt = management
            .resolve_local_source(ResolveLocal {
                root: root.clone(),
                source_id: command_id("source", source.snapshot(), id),
                command_id: command_id("resolve", source.snapshot(), id),
                workspace_id: library.space().workspace_id,
                entry_name: "Stash file".into(),
                ..Default::default()
            })
            .await
            .map_err(|_| Failure("local_source_resolve"))?;
        let source_record = match receipt.record.into_option().and_then(|record| record.value) {
            Some(record::Value::Source(value)) => *value,
            _ => return Err(Failure("local_source_receipt")),
        };
        let command = command_id("submit", source.snapshot(), id);
        let submit = Submit {
            command_id: command.clone(),
            source_id: source_record.id.clone(),
            artifact: plugin.manifest().artifact.clone(),
            max_file_bytes: options.max_file_bytes,
            ..Default::default()
        };
        let job = management
            .submit(submit.clone())
            .await
            .map_err(|_| Failure("local_import_submit"))?;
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
        if job.state != "completed"
            || job.published_files != 1
            || job.published_bytes != selected.origin.size
        {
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
            .as_ref()
            .ok_or(Failure("cas_target_not_file"))?;
        if file.size != selected.origin.size || file.hash != hashes.blake3 {
            return Err(Failure("cas_source_hash_mismatch"));
        }
        let mut sha = Sha256::new();
        let mut blake = blake3::Hasher::new();
        let mut offset = 0;
        loop {
            let length = (file.size - offset).min(u64::from(weft_file_host::MAX_READ_BYTES)) as u32;
            let chunk = files
                .read_item(library.space(), mapping.item_id.clone(), offset, length)
                .await
                .map_err(|_| Failure("cas_readback"))?;
            if chunk.hash != file.hash
                || chunk.offset != offset
                || chunk.bytes.len() != length as usize
            {
                return Err(Failure("cas_readback_range"));
            }
            sha.update(&chunk.bytes);
            blake.update(&chunk.bytes);
            offset += u64::from(length);
            if chunk.eof {
                if offset != file.size {
                    return Err(Failure("cas_readback_eof"));
                }
                break;
            }
            if length == 0 {
                return Err(Failure("cas_readback_stalled"));
            }
        }
        let readback = hex(&sha.finalize());
        if readback != hashes.sha256 || blake.finalize().to_hex().as_str() != file.hash {
            return Err(Failure("cas_readback_hash"));
        }
        pinned.check()?;
        let mut reused_links = 0;
        for (work, primary) in &selected.works {
            let receipt = library
                .catalog()
                .link(
                    format!(
                        "stash-cas-link-v1:{}",
                        digest(&(source.snapshot(), id, work))?
                    ),
                    WORK_FILE_RELATION.into(),
                    work.clone(),
                    mapping.item_id.clone(),
                    Assertion {
                        source: format!("stash:{}", source.snapshot()),
                        confirmed: true,
                        role: Some(if *primary { "primary" } else { "alternative" }.into()),
                        properties: Default::default(),
                    },
                )
                .await
                .map_err(|_| Failure("cas_work_link"))?;
            metadata::check_receipt(&receipt)?;
            reused_links += u64::from(receipt.receipt.duplicate);
        }
        // Work assertions must not rewrite the provider's File title or properties.
        if library
            .get(mapping.item_id.clone())
            .await
            .map_err(|_| Failure("cas_file_metadata"))?
            != item
        {
            return Err(Failure("cas_file_metadata_changed"));
        }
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
        report.completed_files += 1;
        report.verified_bytes += file.size;
        report.files.push(FileReport {
            source_file_key_sha256: digest(&(source.snapshot(), id))?,
            cas_blake3: file.hash.clone(),
            readback_sha256: readback,
            bytes: file.size,
            source_md5_verified: hashes.md5_verified,
            linked_works: selected.works.len() as u64,
            reused_job: reused,
            reused_links,
        });
    }
    report.elapsed_ns = elapsed_ns(started);
    Ok(report)
}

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
            duration: 1.0,
            format: "mp4".into(),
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
        assert!(mapped(&origin("/data/file.bin", 3), &[absolute.clone()]).is_ok());
        assert_eq!(
            mapped(&origin("data/file.bin", 3), &[absolute.clone()]).err(),
            Some(Failure("source_mapping_missing"))
        );
        assert!(mapped(&origin("data/file.bin", 3), &[relative]).is_ok());
        assert_eq!(
            mapped(&origin("/data/missing.bin", 3), &[absolute.clone()]).err(),
            Some(Failure("mapped_source_missing"))
        );
        assert_eq!(
            mapped(&origin("/data/file.bin", 4), &[absolute.clone()]).err(),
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
    fn stable_ids_bind_kind_snapshot_and_file() {
        let a = command_id("source", "snapshot", 1);
        assert_eq!(a, command_id("source", "snapshot", 1));
        assert_ne!(a, command_id("submit", "snapshot", 1));
        assert_ne!(a, command_id("source", "changed", 1));
        assert_ne!(a, command_id("source", "snapshot", 2));
        assert!(uuid::Uuid::parse_str(&a).is_ok());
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
        let pinned = mapped(&origin, &[mapping.clone()]).unwrap();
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
            mapped(&file, &[mapping.clone()]).err(),
            Some(Failure("mapped_source_not_regular"))
        );
        file.zip_file_id = Some(9);
        assert_eq!(
            mapped(&file, &[mapping]).err(),
            Some(Failure("cas_archived_source_unsupported"))
        );
    }
}
