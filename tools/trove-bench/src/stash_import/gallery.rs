//! Selected Stash Gallery representations, verified ZIP pages and real ingest.
#[path = "gallery/archive.rs"]
mod archive;

use super::{
    Failure, Result, bytes, digest, elapsed_ns, metadata,
    source::{Entity, FileOrigin, GalleryMember, IMPORT_PAGE, Source},
    source_tree, views,
};
use clap::Args;
use serde::Serialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, DirBuilder, File},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};
use trove_core::library::{
    Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, Assertion, ExternalId, WORK_ARTIFACT_RELATION,
        WORK_TYPE,
        facts::{
            EXT_PROPERTY, IS_PREFERRED, MEDIA_KIND, MediaKind, MediaRole, PAGE_ORDINAL, SOURCE_KEY,
            SOURCE_PROVIDER, VARIANT_KEY, validate_edge_properties, validate_public_relative_path,
        },
        identity::{AccountScope, FileIdentity, MemberIdentity},
        projection::PUBLICATION_PROVIDER,
    },
};
use trove_host::TroveHost;
use weft_archive::{MAX_PAGE_BYTES, PageAvailability, PageInfo};
use weft_core::items::*;

pub const MEMBER_ORIGIN: &str = "stash:gallery_member";
const MAX_MEMBERS: usize = 32_768;

fn logical_relative_coordinate(raw: &str, field: &str) -> Result<String> {
    // Strip at most a single leading '/' so rooted Stash declarations become
    // logical relative coordinates, while rejecting '//' (UNC), Windows drives,
    // '..' traversal segments, URLs, and embedded credentials.
    let relative = raw.strip_prefix('/').unwrap_or(raw);
    validate_public_relative_path(relative, false, field)
        .map_err(|_| Failure("gallery_member_path_invalid"))?;
    Ok(relative.to_owned())
}

fn stash_gallery_member_external_id(member: &GalleryMember) -> Result<ExternalId> {
    MemberIdentity::platform(
        bytes::STASH_PUBLICATION_PROVIDER,
        AccountScope::Shared,
        ExternalId {
            namespace: bytes::STASH_PUBLICATION_PROVIDER.into(),
            value: format!("galleries:{}", member.gallery_id),
        },
        ExternalId {
            namespace: bytes::STASH_PUBLICATION_PROVIDER.into(),
            value: format!(
                "images:{}:files:{}:archive:{}",
                member.image_id, member.file.file_id, member.archive.file_id
            ),
        },
    )
    .external_id()
    .map_err(|_| Failure("gallery_work_link"))
}

#[derive(Args)]
pub struct Options {
    #[arg(long, required = true, value_parser = clap::value_parser!(i64).range(1..), help = "明确选择的有评分 Stash gallery_id；可重复")]
    pub gallery_id: Vec<i64>,
    #[arg(
        long = "map",
        required = true,
        help = "原 ZIP 路径前缀=本机绝对目录；可重复"
    )]
    pub mappings: Vec<bytes::Mapping>,
    #[arg(long, help = "中央构建的 weft-local-import 可执行文件绝对路径")]
    pub local_import_executable: PathBuf,
    #[arg(long, help = "与可执行文件相同的 provider artifact")]
    pub local_import_artifact: String,
    #[arg(long, default_value_t = 1024 * 1024 * 1024, value_parser = clap::value_parser!(u64).range(1..=68_719_476_736), help = "单个原 ZIP 的字节上限；图片页始终受8MiB限制")]
    pub max_file_bytes: u64,
    #[arg(
        long,
        default_value = "/usr/bin/openssl",
        help = "提供 dgst -md5 -r stdin 接口的程序"
    )]
    pub md5_program: PathBuf,
}

#[derive(Serialize)]
pub struct MemberReport {
    pub source_key_sha256: String,
    pub status: &'static str,
    pub error: Option<&'static str>,
    pub cas_blake3: Option<String>,
    pub bytes: u64,
    pub primary: bool,
    pub archive_page_ordinal: Option<u64>,
    pub gallery_page_ordinal: Option<u64>,
    pub md5_reconciled: bool,
    pub reused_job: bool,
    pub reused_link: bool,
}

#[derive(Default, Serialize)]
pub struct Report {
    pub complete: bool,
    pub selected_galleries: u64,
    pub selected_archives: u64,
    pub selected_associations: u64,
    pub selected_file_ids: u64,
    pub selected_image_ids: u64,
    pub completed_archives: u64,
    pub failed_archives: u64,
    pub completed_associations: u64,
    pub failed_associations: u64,
    pub exact_path_associations: u64,
    pub md5_reconciled_associations: u64,
    pub verified_member_bytes: u64,
    pub archives: Vec<bytes::FileReport>,
    pub members: Vec<MemberReport>,
    pub archive_errors: Vec<&'static str>,
    pub elapsed_ns: u64,
}

struct Group {
    origin: FileOrigin,
    members: Vec<GalleryMember>,
}
struct Selection {
    works: BTreeMap<i64, String>,
    groups: BTreeMap<i64, Group>,
}
struct Resolved {
    member: GalleryMember,
    page: PageInfo,
    archive_ordinal: u64,
    reconciled: bool,
}

fn add_archive(groups: &mut BTreeMap<i64, Group>, mut origin: FileOrigin) -> Result<()> {
    // This flag describes a Gallery association, not an archive File identity.
    origin.primary = false;
    if let Some(group) = groups.get(&origin.file_id) {
        if group.origin != origin {
            return Err(Failure("gallery_archive_source_conflict"));
        }
    } else {
        groups.insert(
            origin.file_id,
            Group {
                origin,
                members: Vec::new(),
            },
        );
    }
    Ok(())
}

async fn select(source: &Source, library: &Library, ids: &BTreeSet<i64>) -> Result<Selection> {
    let mut works = BTreeMap::new();
    let mut groups = BTreeMap::new();
    let mut total = 0;
    let mut after = 0;
    loop {
        let page = source.page(Entity::Gallery, after, IMPORT_PAGE).await?;
        if page.is_empty() {
            break;
        }
        for record in page.iter().filter(|record| ids.contains(&record.id)) {
            let found = library
                .catalog()
                .lookup(
                    Some(WORK_TYPE.into()),
                    metadata::external(source, record),
                    String::new(),
                    2,
                )
                .await
                .map_err(|_| Failure("gallery_work_lookup"))?;
            if found.entries.len() != 1 || found.has_more {
                return Err(Failure("gallery_work_missing_or_ambiguous"));
            }
            works.insert(record.id, found.entries[0].item.id.clone());
            for origin in &record.files {
                add_archive(&mut groups, origin.clone())?;
            }
            let (mut image, mut file) = (0, 0);
            loop {
                let members = source
                    .gallery_members_page(record.id, image, file, 128)
                    .await?;
                if members.is_empty() {
                    break;
                }
                for member in members {
                    image = member.image_id;
                    file = member.file.file_id;
                    total += 1;
                    if total > MAX_MEMBERS {
                        return Err(Failure("gallery_selection_capacity"));
                    }
                    add_archive(&mut groups, member.archive.clone())?;
                    groups
                        .get_mut(&member.archive.file_id)
                        .ok_or(Failure("gallery_archive_group"))?
                        .members
                        .push(member);
                }
            }
        }
        after = page.last().ok_or(Failure("source_page"))?.id;
    }
    if works.keys().copied().collect::<BTreeSet<_>>() != *ids {
        return Err(Failure("gallery_not_in_rated_source"));
    }
    Ok(Selection { works, groups })
}

fn image_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('/')
        && !name.contains('\\')
        && !name.chars().any(char::is_control)
        && !name.split('/').any(|part| {
            part.is_empty()
                || part == "."
                || part == ".."
                || part == "__MACOSX"
                || part.starts_with("._")
        })
        && name.rsplit_once('.').is_some_and(|(_, ext)| {
            ["jpg", "jpeg", "png", "gif", "webp", "bmp", "avif"]
                .iter()
                .any(|allowed| ext.eq_ignore_ascii_case(allowed))
        })
}

fn exact_page<'a>(pages: &'a [PageInfo], member: &GalleryMember) -> Result<Option<&'a PageInfo>> {
    let mut matches = pages
        .iter()
        .filter(|page| page.name == member.declared_member_path);
    let first = matches.next();
    if matches.next().is_some() {
        return Err(Failure("gallery_member_ambiguous"));
    }
    if let Some(page) = first {
        admit_page(page, member.file.size)?;
    }
    Ok(first)
}

fn admit_page(page: &PageInfo, size: u64) -> Result<()> {
    if !image_name(&page.name) {
        return Err(Failure("gallery_member_type"));
    }
    if page.encoded_size != size {
        return Err(Failure("gallery_member_size"));
    }
    if size > MAX_PAGE_BYTES
        || page
            .archive_compressed_size
            .is_some_and(|bytes| bytes > MAX_PAGE_BYTES)
        || page.availability != PageAvailability::Readable
    {
        return Err(Failure("gallery_member_unavailable"));
    }
    Ok(())
}

async fn resolve(
    archive: &archive::Archive,
    member: &GalleryMember,
    program: &Path,
    hashes: &mut BTreeMap<u32, String>,
) -> Result<(PageInfo, bool)> {
    if let Some(page) = exact_page(archive.pages(), member)? {
        return Ok((page.clone(), false));
    }
    let expected = member
        .file
        .md5
        .as_ref()
        .ok_or(Failure("gallery_member_missing"))?;
    let mut matched = None;
    // The archive foreign key is already fixed. Every same-size eligible image
    // is checked before accepting a unique full source MD5 match.
    for page in archive
        .pages()
        .iter()
        .filter(|page| page.encoded_size == member.file.size && image_name(&page.name))
    {
        admit_page(page, member.file.size)?;
        let hash = if let Some(hash) = hashes.get(&page.id.entry) {
            hash.clone()
        } else {
            let input = archive.read(page).await?;
            let program = program.to_owned();
            let hash = tokio::task::spawn_blocking(move || bytes::md5_bytes(&input, &program))
                .await
                .map_err(|_| Failure("gallery_md5_worker"))??;
            hashes.insert(page.id.entry, hash.clone());
            hash
        };
        if &hash == expected {
            if matched.is_some() {
                return Err(Failure("gallery_member_digest_ambiguous"));
            }
            matched = Some(page.clone());
        }
    }
    matched
        .map(|page| (page, true))
        .ok_or(Failure("gallery_member_missing"))
}

fn member_key(source: &Source, member: &GalleryMember) -> Result<String> {
    digest(&(
        source.snapshot(),
        member.gallery_id,
        member.image_id,
        member.file.file_id,
        member.archive.file_id,
        &member.declared_member_path,
    ))
}

fn failed(source: &Source, member: &GalleryMember, error: Failure) -> Result<MemberReport> {
    Ok(MemberReport {
        source_key_sha256: member_key(source, member)?,
        status: "failed",
        error: Some(error.0),
        cas_blake3: None,
        bytes: 0,
        primary: member.file.primary,
        archive_page_ordinal: None,
        gallery_page_ordinal: None,
        md5_reconciled: false,
        reused_job: false,
        reused_link: false,
    })
}

fn private_directory(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata)
            if metadata.is_dir()
                && !metadata.file_type().is_symlink()
                && metadata.permissions().mode() & 0o077 == 0 =>
        {
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => DirBuilder::new()
            .mode(0o700)
            .create(path)
            .map_err(|_| Failure("gallery_staging_create")),
        _ => Err(Failure("gallery_staging_directory")),
    }
}

fn stage(root: &Path, key: &str, extension: &str, input: &[u8]) -> Result<PathBuf> {
    if input.len() as u64 > MAX_PAGE_BYTES {
        return Err(Failure("gallery_member_unavailable"));
    }
    private_directory(root)?;
    let path = root.join(format!("{key}.{extension}"));
    let reuse = |path: &Path| -> Result<()> {
        let metadata =
            super::source::regular(path).map_err(|_| Failure("gallery_staging_identity"))?;
        if metadata.len() != input.len() as u64 {
            return Err(Failure("gallery_staging_identity"));
        }
        let mut previous = Vec::new();
        File::open(path)
            .and_then(|file| file.take(MAX_PAGE_BYTES + 1).read_to_end(&mut previous))
            .map_err(|_| Failure("gallery_staging_read"))?;
        if previous != input {
            return Err(Failure("gallery_staging_identity"));
        }
        Ok(())
    };
    match fs::symlink_metadata(&path) {
        Ok(_) => reuse(&path)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let mut temporary = tempfile::NamedTempFile::new_in(root)
                .map_err(|_| Failure("gallery_staging_create"))?;
            temporary
                .write_all(input)
                .and_then(|()| temporary.as_file().sync_all())
                .map_err(|_| Failure("gallery_staging_write"))?;
            match temporary.persist_noclobber(&path) {
                Ok(file) => drop(file),
                Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
                    reuse(&path)?
                }
                Err(_) => return Err(Failure("gallery_staging_create")),
            }
            File::open(root)
                .and_then(|file| file.sync_all())
                .map_err(|_| Failure("gallery_staging_sync"))?;
        }
        Err(_) => return Err(Failure("gallery_staging_identity")),
    }
    Ok(path)
}

fn common_top(pages: &[PageInfo]) -> Option<&str> {
    let mut selected = pages.iter().filter(|page| image_name(&page.name));
    let first = selected.next()?.name.split_once('/')?.0;
    selected
        .all(|page| {
            page.name
                .split_once('/')
                .is_some_and(|(top, _)| top == first)
        })
        .then_some(first)
}

fn display_name(name: &str, top: Option<&str>, ordinal: u64, width: usize) -> Result<String> {
    let name = top
        .and_then(|top| {
            name.strip_prefix(top)
                .and_then(|name| name.strip_prefix('/'))
        })
        .unwrap_or(name);
    let (stem, extension) = name
        .rsplit_once('.')
        .ok_or(Failure("gallery_member_type"))?;
    let (section, leaf) = stem.rsplit_once('/').unwrap_or(("", stem));
    let number = format!("{ordinal:0width$}");
    let leaf = if section.is_empty() {
        format!("{number}_{leaf}.{}", extension.to_ascii_lowercase())
    } else {
        format!(
            "{}_{number}_{leaf}.{}",
            section.replace('/', "_"),
            extension.to_ascii_lowercase()
        )
    };
    if leaf.len() > MAX_ITEM_TITLE_BYTES {
        return Err(Failure("gallery_member_title_capacity"));
    }
    Ok(leaf)
}

struct ImportContext<'a> {
    source: &'a Source,
    host: &'a Arc<TroveHost>,
    library: &'a Library,
    options: &'a Options,
    artifact: &'a str,
}

struct MemberLink<'a> {
    snapshot: &'a str,
    member: &'a GalleryMember,
    work: &'a str,
    file_item_id: &'a str,
    archive_item_id: &'a str,
    archive_cas_blake3: &'a str,
    actual_member_path: &'a str,
    archive_entry: u32,
    archive_ordinal: u64,
    gallery_ordinal: u64,
    reconciled: bool,
    name: &'a str,
}

async fn link_member_file(library: &Library, link: MemberLink<'_>) -> Result<bool> {
    let file = library
        .get(link.file_item_id.into())
        .await
        .map_err(|_| Failure("gallery_work_link"))?;
    if !bytes::has_canonical_file_claim(&file) {
        return Err(Failure("gallery_work_link"));
    }
    let member = link.member;
    let variant_key = if member.file.primary {
        "primary"
    } else {
        "alternative"
    };
    let archive_rel_path = logical_relative_coordinate(&member.archive.path, "archive_rel_path")?;
    let declared_rel_path = logical_relative_coordinate(&member.file.path, "declared_rel_path")?;
    validate_public_relative_path(&member.declared_member_path, false, "declared_member_path")
        .map_err(|_| Failure("gallery_member_path_invalid"))?;
    validate_public_relative_path(link.actual_member_path, false, "actual_member_path")
        .map_err(|_| Failure("gallery_member_path_invalid"))?;
    let member_ext = stash_gallery_member_external_id(member)?;
    let file_rep_key = FileIdentity::new(member_ext.clone(), variant_key)
        .and_then(|identity| identity.key())
        .map_err(|_| Failure("gallery_work_link"))?;
    let member_digest = digest(&(
        link.snapshot,
        member.gallery_id,
        member.image_id,
        member.file.file_id,
        member.archive.file_id,
        &member.declared_member_path,
    ))?;
    let artifact = catalog::record_mutation(
        "artifact".into(),
        catalog::Record {
            type_id: ARTIFACT_TYPE.into(),
            title: link.name.into(),
            external_id: Some(member_ext),
            properties: [
                (SOURCE_PROVIDER.into(), json!(bytes::STASH_PROVIDER_SLUG)),
                (
                    PUBLICATION_PROVIDER.into(),
                    json!(bytes::STASH_PUBLICATION_PROVIDER),
                ),
                (
                    SOURCE_KEY.into(),
                    json!(format!(
                        "images:{}:files:{}",
                        member.image_id, member.file.file_id
                    )),
                ),
                (metadata::SNAPSHOT.into(), json!(link.snapshot)),
                (MEDIA_KIND.into(), json!("image")),
                (PAGE_ORDINAL.into(), json!(link.gallery_ordinal as i64)),
            ]
            .into(),
        },
    )
    .map_err(|_| Failure("gallery_work_link"))?;
    let work_artifact = catalog::assertion_mutation(
        "work-artifact".into(),
        WORK_ARTIFACT_RELATION.into(),
        ItemRef::Id(link.work.into()),
        ItemRef::Temp("artifact".into()),
        Assertion {
            source: bytes::STASH_PUBLICATION_PROVIDER.into(),
            confirmed: true,
            role: None,
            properties: [(PAGE_ORDINAL.into(), json!(link.gallery_ordinal as i64))].into(),
        },
    )
    .map_err(|_| Failure("gallery_work_link"))?;
    let mut properties = views::binding_properties(
        link.work,
        MediaKind::Image,
        if member.file.primary {
            MediaRole::Primary
        } else {
            MediaRole::Attachment
        },
        link.name,
        Some(link.gallery_ordinal as i64),
    )?;
    properties.insert(VARIANT_KEY.into(), json!(variant_key));
    properties.insert(IS_PREFERRED.into(), json!(member.file.primary));
    properties.insert(SOURCE_KEY.into(), json!(file_rep_key));
    properties.insert(
        EXT_PROPERTY.into(),
        json!({
            MEMBER_ORIGIN: {
                "version": 2,
                "snapshot": link.snapshot,
                "gallery_id": member.gallery_id,
                "image_id": member.image_id,
                "file_id": member.file.file_id,
                "primary": member.file.primary,
                "archive_file_id": member.archive.file_id,
                "archive_rel_path": archive_rel_path,
                "archive_item_id": link.archive_item_id,
                "archive_cas_blake3": link.archive_cas_blake3,
                "declared_member_path": member.declared_member_path,
                "actual_member_path": link.actual_member_path,
                "declared_rel_path": declared_rel_path,
                "archive_entry": link.archive_entry,
                "archive_page_ordinal": link.archive_ordinal,
                "gallery_page_ordinal": link.gallery_ordinal,
                "match": if link.reconciled { "size_md5" } else { "exact_path" },
                "source_md5": member.file.md5,
            }
        }),
    );
    validate_edge_properties(ARTIFACT_FILE_RELATION, &properties)
        .map_err(|_| Failure("gallery_work_link"))?;
    let representation = catalog::assertion_mutation(
        "representation".into(),
        ARTIFACT_FILE_RELATION.into(),
        ItemRef::Temp("artifact".into()),
        ItemRef::Id(link.file_item_id.into()),
        Assertion {
            source: bytes::STASH_PUBLICATION_PROVIDER.into(),
            confirmed: true,
            role: None,
            properties,
        },
    )
    .map_err(|_| Failure("gallery_work_link"))?;
    let linked = library
        .apply(
            format!("stash-gallery-link-v3:{member_digest}"),
            None,
            vec![artifact, work_artifact, representation],
        )
        .await
        .map_err(|_| Failure("gallery_work_link"))?;
    metadata::check_receipt(&linked)?;
    Ok(linked.receipt.duplicate)
}

async fn import_member(
    context: &ImportContext<'_>,
    archive: &archive::Archive,
    archive_file: &bytes::Publication,
    entry: &Resolved,
    work: &str,
    ordinal: u64,
    name: String,
) -> Result<MemberReport> {
    let ImportContext {
        source,
        host,
        library,
        options,
        artifact,
    } = context;
    let member = &entry.member;
    let input = archive.read(&entry.page).await?;
    let expected_hash = blake3::hash(&input).to_hex().to_string();
    let binding = digest(&(
        "stash-gallery-member-v1",
        source.snapshot(),
        library.space(),
        member.file.file_id,
        member.archive.file_id,
        &member.declared_member_path,
    ))?;
    let extension = entry
        .page
        .name
        .rsplit_once('.')
        .ok_or(Failure("gallery_member_type"))?
        .1
        .to_ascii_lowercase();
    let stage_root = host.files().root().join("stash-gallery-staging");
    let path = stage(&stage_root, &binding, &extension, &input)?;
    drop(input);
    let pinned = bytes::pin(&path, member.file.size)?;
    let variant_key = if member.file.primary {
        "primary"
    } else {
        "alternative"
    };
    let member_ext = stash_gallery_member_external_id(member)?;
    let file_external_id = bytes::stash_member_file_external_id(&member_ext, variant_key)?;
    let publication = bytes::publish(
        source,
        host,
        library,
        &member.file,
        pinned,
        bytes::PublishOptions {
            binding: &binding,
            file_external_id: &file_external_id,
            max_file_bytes: MAX_PAGE_BYTES,
            artifact,
            md5_program: &options.md5_program,
        },
    )
    .await?;
    if publication.report.cas_blake3 != expected_hash {
        return Err(Failure("gallery_extracted_hash_mismatch"));
    }
    let reused_link = link_member_file(
        library,
        MemberLink {
            snapshot: source.snapshot(),
            member,
            work,
            file_item_id: &publication.item.summary.id,
            archive_item_id: &archive_file.item.summary.id,
            archive_cas_blake3: &archive_file.report.cas_blake3,
            actual_member_path: &entry.page.name,
            archive_entry: entry.page.id.entry,
            archive_ordinal: entry.archive_ordinal,
            gallery_ordinal: ordinal,
            reconciled: entry.reconciled,
            name: &name,
        },
    )
    .await?;
    source_tree::record_file(
        library,
        source.snapshot(),
        work,
        member.archive.file_id,
        &member.file.path,
        &publication.item.summary.id,
    )
    .await?;
    bytes::verify_unchanged(library, &publication).await?;
    let result = MemberReport {
        source_key_sha256: member_key(source, member)?,
        status: "verified",
        error: None,
        cas_blake3: Some(publication.report.cas_blake3.clone()),
        bytes: member.file.size,
        primary: member.file.primary,
        archive_page_ordinal: Some(entry.archive_ordinal),
        gallery_page_ordinal: Some(ordinal),
        md5_reconciled: entry.reconciled,
        reused_job: publication.report.reused_job,
        reused_link,
    };
    drop(publication);
    fs::remove_file(&path).map_err(|_| Failure("gallery_staging_cleanup"))?;
    source.check()?;
    Ok(result)
}

async fn process_archive(
    context: &ImportContext<'_>,
    group: &Group,
    works: &BTreeMap<i64, String>,
    offsets: &BTreeMap<(i64, i64), u64>,
    widths: &BTreeMap<i64, usize>,
    report: &mut Report,
) -> Result<()> {
    let ImportContext {
        source,
        host,
        library,
        options,
        artifact,
    } = context;
    let pinned = bytes::mapped(&group.origin, &options.mappings)?;
    let archive_path = pinned.path.clone();
    let binding = digest(&(
        "stash-gallery-archive-v1",
        source.snapshot(),
        library.space(),
        group.origin.file_id,
    ))?;
    let archive_file_ext =
        bytes::stash_single_file_external_id(&format!("archives:{}", group.origin.file_id))?;
    let publication = bytes::publish(
        source,
        host,
        library,
        &group.origin,
        pinned,
        bytes::PublishOptions {
            binding: &binding,
            file_external_id: &archive_file_ext,
            max_file_bytes: options.max_file_bytes,
            artifact,
            md5_program: &options.md5_program,
        },
    )
    .await?;
    // Original ZIPs remain CAS Files, never Gallery page assertions or source-tree leaves.
    report.completed_archives += 1;
    report.archives.push(publication.report.clone());
    let archive = archive::open(archive_path).await?;
    let result = async {
        let mut hashes = BTreeMap::new();
        let mut resolved = Vec::new();
        let mut incomplete_galleries = BTreeSet::new();
        for member in &group.members {
            match resolve(&archive, member, &options.md5_program, &mut hashes).await {
                Ok((page, reconciled)) => {
                    let archive_ordinal = archive
                        .pages()
                        .iter()
                        .position(|entry| entry.id == page.id)
                        .ok_or(Failure("gallery_archive_page_identity"))?
                        as u64
                        + 1;
                    resolved.push(Resolved {
                        member: member.clone(),
                        page,
                        archive_ordinal,
                        reconciled,
                    });
                }
                Err(error) => {
                    incomplete_galleries.insert(member.gallery_id);
                    report.members.push(failed(source, member, error)?);
                }
            }
        }
        resolved.sort_by_key(|entry| {
            (
                entry.archive_ordinal,
                entry.member.file.file_id,
                entry.member.image_id,
                entry.member.gallery_id,
            )
        });
        let top = common_top(archive.pages());
        let mut local_ordinals = BTreeMap::<i64, u64>::new();
        for entry in &resolved {
            // Do not persist a guessed order for an incompletely matched archive
            // representation. Other Gallery/archive groups can finish independently.
            if incomplete_galleries.contains(&entry.member.gallery_id) {
                report.members.push(failed(
                    source,
                    &entry.member,
                    Failure("gallery_member_plan_incomplete"),
                )?);
                continue;
            }
            let local = local_ordinals.entry(entry.member.gallery_id).or_default();
            *local += 1;
            let ordinal = offsets
                .get(&(entry.member.gallery_id, group.origin.file_id))
                .ok_or(Failure("gallery_source_order"))?
                + *local;
            let width = *widths
                .get(&entry.member.gallery_id)
                .ok_or(Failure("gallery_source_order"))?;
            let work = works
                .get(&entry.member.gallery_id)
                .ok_or(Failure("gallery_work_lookup"))?;
            let outcome = match display_name(&entry.page.name, top, ordinal, width) {
                Ok(name) => {
                    import_member(context, &archive, &publication, entry, work, ordinal, name).await
                }
                Err(error) => Err(error),
            };
            report.members.push(match outcome {
                Ok(value) => value,
                Err(error) => failed(source, &entry.member, error)?,
            });
        }
        bytes::verify_unchanged(library, &publication).await
    }
    .await;
    let closed = archive.close().await;
    match (result, closed) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Err(_), Err(_)) => Err(Failure("gallery_archive_operation_and_close")),
    }
}

pub async fn run(
    source: &Source,
    host: &Arc<TroveHost>,
    library: &Library,
    options: &Options,
) -> Result<Report> {
    let started = Instant::now();
    let ids = options.gallery_id.iter().copied().collect::<BTreeSet<_>>();
    if ids.is_empty()
        || ids.len() > 128
        || ids.len() != options.gallery_id.len()
        || ids.iter().any(|id| *id <= 0)
        || options.mappings.is_empty()
        || !options.local_import_executable.is_absolute()
        || options.max_file_bytes == 0
        || options.max_file_bytes > 64 * 1024 * 1024 * 1024
    {
        return Err(Failure("gallery_options"));
    }
    let selected = select(source, library, &ids).await?;
    let members = selected
        .groups
        .values()
        .flat_map(|group| &group.members)
        .collect::<Vec<_>>();
    let mut report = Report {
        selected_galleries: ids.len() as u64,
        selected_archives: selected.groups.len() as u64,
        selected_associations: members.len() as u64,
        selected_file_ids: members
            .iter()
            .map(|member| member.file.file_id)
            .collect::<BTreeSet<_>>()
            .len() as u64,
        selected_image_ids: members
            .iter()
            .map(|member| member.image_id)
            .collect::<BTreeSet<_>>()
            .len() as u64,
        ..Default::default()
    };
    let definition = serde_json::to_value(ItemPropertyDefinition {
        name: MEMBER_ORIGIN.into(),
        value_type: ItemSchemaValueType::Object,
        cardinality: ItemSchemaCardinality::One,
        ref_types: Vec::new(),
        value_index: false,
    })
    .map_err(|_| Failure("schema_encode"))?;
    let schema = library
        .apply(
            "stash-gallery-properties-v1".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: MEMBER_ORIGIN.into(),
                kind: ItemContentKind::Metadata,
                types: vec![PROPERTY_SCHEMA_TYPE.into()],
                title: MEMBER_ORIGIN.into(),
                properties: [(SCHEMA_DEFINITION_PROPERTY.into(), definition)].into(),
                file: None,
            }],
        )
        .await
        .map_err(|_| Failure("gallery_schema"))?;
    metadata::check_receipt(&schema)?;
    let artifact = bytes::register(
        host,
        &options.local_import_executable,
        &options.local_import_artifact,
    )
    .await?;
    let context = ImportContext {
        source,
        host,
        library,
        options,
        artifact: &artifact,
    };
    let mut offsets = BTreeMap::new();
    let mut counts = BTreeMap::<i64, u64>::new();
    for (archive_id, group) in &selected.groups {
        let mut group_counts = BTreeMap::<i64, u64>::new();
        for member in &group.members {
            *group_counts.entry(member.gallery_id).or_default() += 1;
        }
        for (gallery, count) in group_counts {
            let offset = counts.entry(gallery).or_default();
            offsets.insert((gallery, *archive_id), *offset);
            *offset += count;
        }
    }
    let widths = counts
        .iter()
        .map(|(gallery, count)| (*gallery, count.to_string().len().max(4)))
        .collect();
    for group in selected.groups.values() {
        let before = report.members.len();
        if let Err(error) = process_archive(
            &context,
            group,
            &selected.works,
            &offsets,
            &widths,
            &mut report,
        )
        .await
        {
            report.failed_archives += 1;
            report.archive_errors.push(error.0);
            let completed = report.members[before..]
                .iter()
                .map(|entry| entry.source_key_sha256.clone())
                .collect::<BTreeSet<_>>();
            for member in &group.members {
                if !completed.contains(&member_key(source, member)?) {
                    report.members.push(failed(source, member, error)?);
                }
            }
        }
    }
    for member in &report.members {
        if member.status == "verified" {
            report.completed_associations += 1;
            report.verified_member_bytes += member.bytes;
            if member.md5_reconciled {
                report.md5_reconciled_associations += 1;
            } else {
                report.exact_path_associations += 1;
            }
        } else {
            report.failed_associations += 1;
        }
    }
    report.complete = report.failed_archives == 0
        && report.failed_associations == 0
        && report.completed_associations == report.selected_associations
        && report.completed_archives == report.selected_archives;
    report.elapsed_ns = elapsed_ns(started);
    source.check()?;
    Ok(report)
}

#[cfg(test)]
#[path = "gallery/tests.rs"]
mod tests;
