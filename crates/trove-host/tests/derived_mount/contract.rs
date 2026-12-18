//! Real built-in plans, immutable materialized members, native cutovers and failure signals.
use super::{
    Result, check,
    fixture::{self, Fixture, Selection, Unit},
    harness::{Native, Reopen, WAIT},
    id, record, syscalls,
};
use serde_json::json;
use std::{
    collections::BTreeSet,
    fs::File,
    io::{Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::Duration,
};
use trove_core::library::{
    ItemMutation, ItemRef,
    views::{
        BindingPolicy, NativeViewLayout, Node, Operation, ProviderViewSpec, ResultUnit, ViewEntry,
        ViewTarget, Views,
        names::{NameTemplate, NameToken},
        presets,
    },
};
use trove_host::mount::derived::{self, Publication};
use weft_mount_bridge::{self as wire, MountService};
use weft_mount_catalog::{
    CatalogError, DerivedGeneration, DirectorySource, EntryKind, GenerationPublicationPhase,
    GenerationRootRef, OccurrenceId,
};

pub struct Prepared {
    units: Vec<Unit>,
    date: Selection,
    native: Selection,
}

async fn prepare_count(fixture: &Fixture, count: usize) -> Result<Prepared> {
    let units = fixture::units(fixture, 0, count).await?;
    let date = date_selection(fixture).await?;
    let native = native_selection(fixture).await?;
    Ok(Prepared {
        units,
        date,
        native,
    })
}

pub async fn prepare(fixture: &Fixture) -> Result<Prepared> {
    prepare_count(fixture, 799).await
}
pub async fn prepare_failure(fixture: &Fixture) -> Result<Prepared> {
    prepare_count(fixture, 1).await
}

async fn date_selection(fixture: &Fixture) -> Result<Selection> {
    let providers = date_providers();
    fixture::select_with_providers(
        &fixture.library,
        presets::date_type().identity,
        &providers,
        &[fixture::DAY, "other"],
    )
    .await
}

fn date_providers() -> [ProviderViewSpec; 1] {
    [ProviderViewSpec {
        id: fixture::PROVIDER.into(),
        label: fixture::PROVIDER.into(),
        short_code: None,
        layout: NativeViewLayout::FlatWorks,
        creator_role: None,
        group_as_work_in_date_type: true,
        date_keep_videos_flat: false,
        date_creator_split_at: None,
        date_source_label: None,
    }]
}

async fn failure_selection(fixture: &Fixture) -> Result<Selection> {
    let mut definition = presets::date_type_with_providers(&date_providers());
    definition.identity.id = "fixture:required-date-index".into();
    // The two-member failure fixture explicitly exercises the supported custom
    // count operation. Its selected child requires the LatestImport SQL index
    // during prepare, independently of the built-in list layout.
    definition.tree = Node {
        id: "failure:required-index".into(),
        operation: Operation::Adaptive {
            threshold: 2,
            count_unit: ResultUnit::Artifact,
            flat: Box::new(definition.tree),
            split: Box::new(Node {
                id: "failure:overflow-files".into(),
                operation: Operation::Representations {
                    policy: BindingPolicy::Roles {
                        relation: presets::FILE_RELATION.into(),
                        roles: presets::representations().roles,
                        order: Vec::new(),
                    },
                    name: NameTemplate {
                        tokens: vec![NameToken::WorkLeaf],
                        separator: " ".into(),
                    },
                },
            }),
        },
    };
    let views = Views::new(
        &fixture.library,
        presets::registry()?,
        vec![definition.clone()],
    )?;
    let plan = views.open(&definition.identity).await?;
    let mut selection = Selection {
        directory: plan.root.clone(),
        plan,
    };
    for name in [fixture::DAY, "other"] {
        selection = fixture::child(&fixture.library, &selection, name).await?;
    }
    Ok(selection)
}

async fn native_selection(fixture: &Fixture) -> Result<Selection> {
    fixture::select(
        &fixture.library,
        presets::native().identity,
        &[fixture::PROVIDER],
    )
    .await
}

pub async fn publish(
    native: &Native,
    selection: &Selection,
    name: &str,
    run: &Path,
) -> Result<DerivedGeneration> {
    let publication = derived::publish(
        &native.mount,
        Publication {
            operation_id: id(),
            boundary_id: id(),
            parent: OccurrenceId::ROOT,
            name: name.into(),
            plan: selection.plan.clone(),
            directory: selection.directory.clone(),
            expected: None,
            view_item_id: None,
            subroot: Vec::new(),
            selection_path: Vec::new(),
        },
    )
    .await?;
    check(
        publication.phase == GenerationPublicationPhase::Settled
            && publication.receipt.is_some()
            && !publication.recovered
            && publication.request.next.nodes > 0,
        "product publication was not a settled materialized generation",
    )?;
    let timing = publication
        .execution
        .as_ref()
        .ok_or("real publication execution missing")?;
    let callback = publication
        .callback_transaction_ns
        .ok_or("publication callback time missing")?;
    let settled = publication
        .settled_ns
        .ok_or("publication settlement missing")?;
    check(
        timing.syscall_started_ns <= callback
            && callback <= timing.syscall_returned_ns
            && timing.syscall_returned_ns <= timing.callbacks_drained_ns
            && timing.callbacks_drained_ns <= settled,
        "product publication execution order invalid",
    )?;
    let current = native.current(name).await?;
    let expected_digest = derived::compute_view_plan_digest(&selection.plan, &selection.directory)?;
    check(
        current.binding.generation_id == publication.request.next.generation_id
            && current.binding.plan.digest == expected_digest,
        "published plan is not the exact product plan",
    )?;
    record(
        run,
        "product-publication",
        json!({"name":name,"generation":current.binding.generation_id,"input":current.binding.input,"plan_digest":current.binding.plan.digest,"materialized_entries":publication.request.next.nodes,"execution":publication.execution}),
    )?;
    Ok(current)
}

#[derive(Clone)]
struct Layout {
    root: BTreeSet<String>,
    selection: Selection,
    works: Vec<ViewEntry>,
}

async fn layout(fixture: &Fixture, count: usize) -> Result<Layout> {
    let selection = date_selection(fixture).await?;
    let roots = fixture::entries(&fixture.library, &selection).await?;
    let root: BTreeSet<_> = roots.iter().map(|entry| entry.name.clone()).collect();
    check(
        root.len() == count
            && roots
                .iter()
                .all(|entry| matches!(entry.target, ViewTarget::Directory { .. })),
        "direct product member count differs",
    )?;
    Ok(Layout {
        root,
        selection,
        works: roots,
    })
}

async fn verify_layout(native: &Native, layout: &Layout, count: usize, run: &Path) -> Result<()> {
    let path = native.path.join("stable-list");
    let generation = native.current("stable-list").await?;
    let public = native
        .catalog()
        .await?
        .lookup(
            &native.options.catalog.mount_id,
            generation.parent,
            "stable-list",
        )
        .await?;
    check(
        public.kind == weft_mount_catalog::EntryKind::Directory
            && public.canonical_item_id == generation.binding.generation_id,
        "public directory did not select the current generation",
    )?;
    let expected = layout.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        let metadata = std::fs::symlink_metadata(&path)?;
        check(
            metadata.is_dir() && metadata.ino() == public.native_incarnation,
            "live product boundary is not the selected public directory",
        )?;
        let directory = File::open(path)?;
        check(
            syscalls::listing_fd(&directory)? == expected.root,
            "OS root mixed product generations",
        )?;
        Ok(())
    })
    .await??;
    record(
        run,
        "stable-list-layout",
        json!({"members":count,"direct_members":true,"actual_os_enumeration":true}),
    )
}

async fn settle(
    native: &Native,
    names: &[&str],
    selection: &Selection,
) -> Result<Vec<DerivedGeneration>> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        native.mount.refresh_derived().await?;
        let mut found = Vec::new();
        for name in names {
            let current = native.current(name).await?;
            if current.binding.input.version.epoch == selection.plan.generation.epoch
                && current.binding.input.version.change_head
                    == selection.plan.generation.change_head
            {
                found.push(current);
            }
        }
        if found.len() == names.len() {
            return Ok(found);
        }
        check(
            tokio::time::Instant::now() < deadline,
            "product refresh did not reach the actual input head",
        )?;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn typed_stale<T>(result: &std::result::Result<T, wire::MountError>) -> bool {
    matches!(
        result,
        Err(wire::MountError::Failure {
            code: wire::FailureCode::InvalidDirectoryCookie,
            ..
        })
    )
}

struct Enumeration {
    generation: DerivedGeneration,
    root: GenerationRootRef,
    lease: String,
    first: wire::DirectoryPage,
    os: File,
    os_prefix: Vec<String>,
    allowed: BTreeSet<String>,
}

async fn enumeration(native: &Native, layout: &Layout) -> Result<Enumeration> {
    let generation = native.current("stable-list").await?;
    let root = native.root(&generation).await?;
    let lease = native.begin(&root).await?;
    let first = native
        .mount
        .page(wire::PageRequest {
            target: native.target(&root)?,
            through: String::new(),
            limit: 1,
            lease_id: Some(lease.clone()),
            include_dots: false,
        })
        .await?;
    let path = native.path.join("stable-list");
    let (os, os_prefix) = tokio::task::spawn_blocking(move || -> Result<_> {
        let os = File::open(path)?;
        let prefix = syscalls::chunk(&os)?.ok_or("OS directory unexpectedly empty")?;
        Ok((os, prefix))
    })
    .await??;
    Ok(Enumeration {
        generation,
        root,
        lease,
        first,
        os,
        os_prefix,
        allowed: layout.root.clone(),
    })
}

async fn finish_enumeration(native: &Native, old: Enumeration, run: &Path) -> Result<()> {
    let next = native.current("stable-list").await?;
    check(
        next.binding.generation_id != old.generation.binding.generation_id,
        "cutover did not change generation",
    )?;
    let mut seen: BTreeSet<_> = old
        .first
        .entries
        .iter()
        .map(|row| row.entry.name.clone())
        .collect();
    check(
        seen.len() == old.first.entries.len() && seen.is_subset(&old.allowed),
        "leased enumeration prefix was not from the original generation",
    )?;
    let mut cursor = old.first.through.clone();
    let mut more = old.first.has_more;
    for _ in 0..1024 {
        if !more {
            break;
        }
        let page = native
            .mount
            .page(wire::PageRequest {
                target: native.target(&old.root)?,
                through: cursor.clone(),
                limit: 7,
                lease_id: Some(old.lease.clone()),
                include_dots: false,
            })
            .await?;
        for row in page.entries {
            check(
                old.allowed.contains(&row.entry.name) && seen.insert(row.entry.name),
                "leased product page crossed generations",
            )?;
        }
        more = page.has_more;
        check(
            !more || (!page.through.is_empty() && page.through != cursor),
            "leased page did not advance",
        )?;
        cursor = page.through;
    }
    check(
        !more && seen == old.allowed,
        "leased enumeration was incomplete",
    )?;
    if old.first.has_more {
        let root = native.root(&next).await?;
        let crossed = native
            .mount
            .page(wire::PageRequest {
                target: native.target(&root)?,
                through: old.first.through,
                limit: 1,
                lease_id: None,
                include_dots: false,
            })
            .await;
        check(
            typed_stale(&crossed),
            "cross-generation cursor did not fail with InvalidDirectoryCookie",
        )?;
    }
    let allowed = old.allowed;
    let os_result =
        tokio::task::spawn_blocking(move || syscalls::finish_old(&old.os, old.os_prefix, &allowed))
            .await?;
    let ended = native.end(old.lease).await;
    record(
        run,
        "old-enumeration",
        json!({"wire_complete_original_membership":true,"os_complete_original_membership":os_result.is_ok(),"lease_ended":ended.is_ok()}),
    )?;
    os_result?;
    ended
}

async fn absent(path: PathBuf) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        check(
            std::fs::metadata(path)
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound),
            "expected exact negative OS lookup",
        )
    })
    .await?
}

async fn read_exact(path: PathBuf, expected: &'static [u8]) -> Result<()> {
    tokio::task::spawn_blocking(move || {
        check(
            std::fs::read(path)? == expected,
            "mounted bytes differ from imported CAS bytes",
        )
    })
    .await?
}

async fn check_fd(mut file: File, inode: u64) -> Result<File> {
    tokio::task::spawn_blocking(move || {
        file.seek(SeekFrom::Start(0))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        check(
            bytes == fixture::OLD && file.metadata()?.ino() == inode,
            "old opened File FD changed bytes or identity",
        )?;
        Ok(file)
    })
    .await?
}

async fn one_owner(native: &Native, current: &DerivedGeneration, work_name: &str) -> Result<()> {
    let catalog = native.catalog().await?;
    let root = native.root(current).await?;
    let child = catalog
        .lookup(
            &native.options.catalog.mount_id,
            root.root.occurrence_id,
            work_name,
        )
        .await?;
    match catalog
        .directory_source(&native.options.catalog.mount_id, child.occurrence_id)
        .await?
    {
        DirectorySource::Derived { generation_id } => check(
            generation_id == current.binding.generation_id,
            "materialized descendant belongs to another generation",
        ),
        DirectorySource::Current => Err("expected a materialized descendant".into()),
    }
}

pub async fn exercise(
    native: &Native,
    fixture: &Fixture,
    prepared: Prepared,
    run: &Path,
) -> Result<Reopen> {
    let old_date = publish(native, &prepared.date, "stable-list", run).await?;
    let old_native = publish(native, &prepared.native, "native", run).await?;
    let old_layout = layout(fixture, 799).await?;
    verify_layout(native, &old_layout, 799, run).await?;
    let old_native_entries = fixture::entries(&fixture.library, &prepared.native).await?;
    let renamed = fixture::work_entry(&old_native_entries, &prepared.units[797])?.clone();
    let deleted = fixture::work_entry(&old_native_entries, &prepared.units[798])?.clone();
    let old_native_root = native.root(&old_native).await?;
    let native_lease = native.begin(&old_native_root).await?;
    let first_work = fixture::work_entry(&old_layout.works, &prepared.units[0])?.clone();
    let first_file =
        fixture::file_entry(&fixture.library, &old_layout.selection, &first_work).await?;
    let first_relative = PathBuf::from("stable-list")
        .join(&first_work.name)
        .join(&first_file.name);
    let opened_path = native.path.join(&first_relative);
    let mut old_file = tokio::task::spawn_blocking(move || File::open(opened_path)).await??;
    let inode = old_file.metadata()?.ino();
    old_file = check_fd(old_file, inode).await?;
    one_owner(native, &old_date, &first_work.name).await?;
    let held_enumeration = enumeration(native, &old_layout).await?;
    // One real metadata transaction changes unvisited facts, canonical file
    // content and membership from 799 to 800. All bytes already exist in CAS.
    let mut mutations = Vec::from(prepared.units[798].delete_mutations());
    mutations.extend([
        ItemMutation::SetTitle {
            item: ItemRef::Id(prepared.units[797].work.clone()),
            title: "renamed-unvisited".into(),
        },
        ItemMutation::SetFile {
            item: ItemRef::Id(fixture.old_file.id.clone()),
            file: fixture
                .new_file
                .file
                .clone()
                .ok_or("replacement file metadata missing")?,
        },
    ]);
    fixture::change_units(fixture, 799, 801, mutations).await?;
    let list800 = layout(fixture, 800).await?;
    let new_native = native_selection(fixture).await?;
    let new_native_entries = fixture::entries(&fixture.library, &new_native).await?;
    let changed = fixture::work_entry(&new_native_entries, &prepared.units[797])?;
    settle(native, &["stable-list", "native"], &list800.selection).await?;
    let catalog = native.catalog().await?;
    let mount_id = &native.options.catalog.mount_id;
    let parent = old_native_root.root.occurrence_id;
    let activation = parent.0.to_string();
    for entry in [&renamed, &deleted] {
        let found = catalog
            .lookup_with_generation(mount_id, parent, &entry.name, Some(&activation))
            .await?;
        check(
            found.kind == EntryKind::Directory,
            "old member is not a directory",
        )?;
        let leaves = catalog
            .page_with_generation(mount_id, found.occurrence_id, "", 2, Some(&activation))
            .await?;
        check(
            leaves.entries.len() == 1 && !leaves.has_more,
            "old unvisited descendant lost its binding",
        )?;
        check(
            leaves.entries[0].file.as_ref() == fixture.old_file.file.as_ref(),
            "old file metadata changed after refresh",
        )?;
    }
    check(
        matches!(
            catalog
                .lookup_with_generation(mount_id, parent, &changed.name, Some(&activation))
                .await,
            Err(CatalogError::NotFound)
        ),
        "old negative lookup consulted current title",
    )?;
    let new_member = new_native_entries
        .iter()
        .find(|entry| {
            !old_native_entries
                .iter()
                .any(|old| old.identity == entry.identity)
        })
        .ok_or("new fixture member missing")?;
    check(
        matches!(
            catalog
                .lookup_with_generation(mount_id, parent, &new_member.name, Some(&activation))
                .await,
            Err(CatalogError::NotFound)
        ),
        "old negative lookup admitted a new live member",
    )?;
    record(
        run,
        "unvisited-materialized",
        json!({"updated_old_member":true,"deleted_old_member":true,"new_title_negative":true,"new_member_negative":true,"original_file_metadata":true,"old_generation":old_native.binding.generation_id}),
    )?;
    native.end(native_lease).await?;
    finish_enumeration(native, held_enumeration, run).await?;
    verify_layout(native, &list800, 800, run).await?;
    for entry in [&renamed, &deleted] {
        absent(native.path.join("native").join(&entry.name)).await?;
    }
    for entry in [changed, new_member] {
        let leaf = fixture::file_entry(&fixture.library, &new_native, entry).await?;
        read_exact(
            native
                .path
                .join("native")
                .join(&entry.name)
                .join(&leaf.name),
            fixture::NEW,
        )
        .await?;
    }
    read_exact(native.path.join(&first_relative), fixture::NEW).await?;
    old_file = check_fd(old_file, inode).await?;
    let held_enumeration = enumeration(native, &list800).await?;
    let added = fixture::units(fixture, 801, 802).await?;
    let list801 = layout(fixture, 801).await?;
    settle(native, &["stable-list", "native"], &list801.selection).await?;
    finish_enumeration(native, held_enumeration, run).await?;
    verify_layout(native, &list801, 801, run).await?;
    read_exact(native.path.join(&first_relative), fixture::NEW).await?;
    let added_work = fixture::work_entry(&list801.works, &added[0])?;
    let added_file = fixture::file_entry(&fixture.library, &list801.selection, added_work).await?;
    let added_relative = PathBuf::from("stable-list")
        .join(&added_work.name)
        .join(&added_file.name);
    read_exact(native.path.join(&added_relative), fixture::NEW).await?;
    old_file = check_fd(old_file, inode).await?;
    let held_enumeration = enumeration(native, &list801).await?;
    fixture
        .library
        .apply(id(), None, Vec::from(added[0].delete_mutations()))
        .await?;
    let final_layout = layout(fixture, 800).await?;
    let generations = settle(native, &["stable-list", "native"], &final_layout.selection).await?;
    finish_enumeration(native, held_enumeration, run).await?;
    verify_layout(native, &final_layout, 800, run).await?;
    absent(native.path.join(&added_relative)).await?;
    absent(native.path.join("stable-list").join(&added_work.name)).await?;
    read_exact(native.path.join(&first_relative), fixture::NEW).await?;
    old_file = check_fd(old_file, inode).await?;
    drop(old_file);
    record(
        run,
        "old-file-close",
        json!({"original_bytes_and_inode_preserved":true,"new_path_read_replacement_bytes":true}),
    )?;
    let native_current = generations
        .iter()
        .find(|row| row.name == "native")
        .ok_or("native current absent")?;
    let live_native = native_selection(fixture).await?;
    let works = fixture::entries(&fixture.library, &live_native).await?;
    let work = fixture::work_entry(&works, &prepared.units[0])?;
    let leaf = fixture::file_entry(&fixture.library, &live_native, work).await?;
    let native_file = PathBuf::from("native").join(&work.name).join(leaf.name);
    read_exact(native.path.join(&native_file), fixture::NEW).await?;
    one_owner(native, native_current, &work.name).await?;
    Ok(Reopen {
        options: native.options.clone(),
        generations,
        files: vec![
            (first_relative, fixture::NEW.to_vec()),
            (native_file, fixture::NEW.to_vec()),
        ],
        listings: vec![(PathBuf::from("stable-list"), final_layout.root)],
        session: native.session()?.session_id,
    })
}

pub async fn exercise_failure(
    native: &Native,
    fixture: &Fixture,
    prepared: Prepared,
    run: &Path,
) -> Result<Reopen> {
    let (versioned, versioned_listing) =
        first_conflict_and_version(native, fixture, &prepared.native, run).await?;
    let date = failure_selection(fixture).await?;
    let works = fixture::entries(&fixture.library, &date).await?;
    let work = fixture::work_entry(&works, &prepared.units[0])?;
    let leaf = fixture::file_entry(&fixture.library, &date, work).await?;
    // Only this explicit fixture plan requires a selection count during prepare.
    // The built-in stable-list plan does not depend on a count probe.
    let selection = Selection {
        plan: date.plan,
        directory: fixture::directory(work)?,
    };
    let current = publish(native, &selection, "failure", run).await?;
    let relative = PathBuf::from("failure").join(&leaf.name);
    read_exact(native.path.join(&relative), fixture::OLD).await?;
    let mut failure = native.mount.derived_failure();
    check(
        failure.borrow_and_update().is_none(),
        "unexpected preexisting derived failure",
    )?;
    fixture
        .library
        .apply(
            id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(fixture.latest_import_schema.clone()),
            }],
        )
        .await?;
    // Observe the real scheduler's typed failure. Explicit prepare failures alone
    // are not equivalent to the derived_failure watch contract.
    let observed = tokio::time::timeout(WAIT, async {
        loop {
            let value = failure.borrow_and_update().clone();
            if let Some(error) = value {
                return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(error);
            }
            failure.changed().await?;
        }
    })
    .await??;
    check(
        matches!(
            observed,
            weft_file_host::Error::Catalog(CatalogError::Item(
                weft_storage::items::ItemError::PropertyNotIndexed { .. }
            ))
        ),
        "candidate failure lost its PropertyNotIndexed type",
    )?;
    check(
        native.current("failure").await?.binding == current.binding,
        "failed candidate replaced current generation",
    )?;
    let root = native.root(&current).await?;
    let page = native
        .catalog()
        .await?
        .page(
            &native.options.catalog.mount_id,
            root.root.occurrence_id,
            "",
            2,
        )
        .await?;
    check(
        page.entries.len() == 1 && !page.has_more && page.entries[0].name == leaf.name,
        "failed candidate changed current materialized entries",
    )?;
    read_exact(native.path.join(&relative), fixture::OLD).await?;
    let listing = native.path.join("failure");
    let expected = BTreeSet::from([leaf.name.clone()]);
    let copied = expected.clone();
    tokio::task::spawn_blocking(move || {
        check(
            syscalls::listing(&listing)? == copied,
            "failed candidate made current enumeration unreadable",
        )
    })
    .await??;
    record(
        run,
        "failed-candidate",
        json!({"typed":"ItemError::PropertyNotIndexed","same_current_binding":true,"current_os_file_readable":true,"current_os_listing_readable":true}),
    )?;
    fixture
        .library
        .apply(
            id(),
            None,
            vec![ItemMutation::Restore {
                item: ItemRef::Id(fixture.latest_import_schema.clone()),
            }],
        )
        .await?;
    let latest = failure_selection(fixture).await?;
    let generations = settle(native, &["failure", "versioned"], &latest).await?;
    check(
        failure.borrow().is_none(),
        "successful refresh did not clear typed failure",
    )?;
    check(
        generations[0].binding.plan.digest == current.binding.plan.digest
            && generations[0].binding.plan.root == current.binding.plan.root
            && generations[0].binding.input != current.binding.input,
        "recovered candidate changed the definition or reused old input",
    )?;
    read_exact(native.path.join(&relative), fixture::OLD).await?;
    let latest_version = &generations[1];
    check(
        latest_version.binding.plan.digest == versioned.binding.plan.digest,
        "ordinary refresh lost the explicitly published v2 plan",
    )?;
    Ok(Reopen {
        options: native.options.clone(),
        generations,
        files: vec![(relative, fixture::OLD.to_vec())],
        listings: vec![
            (PathBuf::from("failure"), expected),
            (PathBuf::from("versioned"), versioned_listing),
        ],
        session: native.session()?.session_id,
    })
}

async fn materialized_entries(native: &Native) -> Result<i64> {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    let store = native.host.files().platform();
    let row = store
        .connection()
        .query_one(
            &Query::select()
                .expr_as(
                    Expr::col(Alias::new("child_inode")).count(),
                    Alias::new("n"),
                )
                .from(Alias::new("weft_mount_vfs_entry"))
                .and_where(Expr::col(Alias::new("mount_id")).eq(&native.options.catalog.mount_id))
                .to_owned(),
        )
        .await?
        .ok_or("mount entry count absent")?;
    Ok(row.try_get("", "n")?)
}

async fn first_conflict_and_version(
    native: &Native,
    fixture: &Fixture,
    selection: &Selection,
    run: &Path,
) -> Result<(DerivedGeneration, BTreeSet<String>)> {
    use trove_core::library::views::ViewPlan;
    // Two real Work members make a continuation meaningful. This remains the
    // small failure fixture; the independent 799/800/801 gate is unchanged.
    fixture::units(fixture, 1, 2).await?;
    let boundary = id();
    let request = |plan| Publication {
        operation_id: id(),
        boundary_id: boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "versioned".into(),
        plan,
        directory: selection.directory.clone(),
        expected: None,
        view_item_id: None,
        subroot: Vec::new(),
        selection_path: Vec::new(),
    };
    let collision = native.path.join("versioned");
    tokio::task::spawn_blocking(move || std::fs::create_dir(collision)).await??;
    let entries = materialized_entries(native).await?;
    let failed = derived::publish(&native.mount, request(selection.plan.clone())).await;
    check(
        matches!(
            failed,
            Err(weft_file_host::Error::Catalog(CatalogError::Conflict))
        ),
        "first name conflict was not a retryable product rejection",
    )?;
    check(
        materialized_entries(native).await? == entries,
        "failed first publish left materialized entries",
    )?;
    let catalog = native.catalog().await?;
    check(
        catalog
            .derived_generations(&native.options.catalog.mount_id)
            .await?
            .is_empty(),
        "failed first publish left a Ready/released candidate blocking retry",
    )?;
    check(
        catalog
            .pending_generations(&native.options.catalog.mount_id)
            .await?
            .is_empty(),
        "name conflict unexpectedly created a publication intent",
    )?;
    record(
        run,
        "first-publication-conflict",
        json!({
            "typed_conflict":true,"entries_pruned":true,"candidate_absent":true,"intent_absent":true
        }),
    )?;
    let collision = native.path.join("versioned");
    tokio::task::spawn_blocking(move || std::fs::remove_dir(collision)).await??;
    record(
        run,
        "first-publication-conflict-removed",
        json!({"normal_rmdir":true}),
    )?;
    let published = derived::publish(&native.mount, request(selection.plan.clone())).await?;
    check(
        published.phase == GenerationPublicationPhase::Settled,
        "same-boundary retry did not settle",
    )?;
    record(run, "first-publication-retry", json!({"settled":true}))?;
    let current = native.current("versioned").await?;
    let old_root = native.root(&current).await?;
    let lease = native.begin(&old_root).await?;
    let first = native
        .mount
        .page(wire::PageRequest {
            target: native.target(&old_root)?,
            through: String::new(),
            limit: 1,
            lease_id: Some(lease.clone()),
            include_dots: false,
        })
        .await?;
    check(
        first.has_more && !first.through.is_empty(),
        "v1 needs a held continuation",
    )?;
    let mount_id = &native.options.catalog.mount_id;
    let old_parent = old_root.root.occurrence_id;
    let activation = old_parent.0.to_string();
    let old_page = catalog
        .page_with_generation(mount_id, old_parent, "", 128, Some(&activation))
        .await?;
    check(
        old_page.entries.len() == 2 && !old_page.has_more,
        "v1 native Work membership differs",
    )?;
    let names: BTreeSet<_> = old_page
        .entries
        .iter()
        .map(|entry| entry.name.clone())
        .collect();
    let old_name = &old_page.entries[0].name;
    check(
        catalog.lookup(mount_id, old_parent, old_name).await? == old_page.entries[0],
        "v1 lookup differs before v2",
    )?;
    let mut definition = selection.plan.definition.clone();
    definition.identity.version += 1;
    let plan2 = ViewPlan::new(
        definition,
        &presets::registry()?,
        &fixture.library.state().await?,
    )?;
    check(
        plan2.root == selection.plan.root
            && plan2.generation.plan != selection.plan.generation.plan,
        "v2 did not retain the stable key with a new digest",
    )?;
    let expected = catalog
        .applied_lookup(
            &native.options.catalog.mount_id,
            OccurrenceId::ROOT,
            "versioned",
        )
        .await?
        .ok_or("v1 boundary absent")?
        .stamp();
    let mut next = request(plan2.clone());
    next.expected = Some(expected);
    let published2 = derived::publish(&native.mount, next).await?;
    check(
        published2.phase == GenerationPublicationPhase::Settled,
        "v2 did not settle",
    )?;
    let current2 = native.current("versioned").await?;
    let new_root = native.root(&current2).await?;
    let expected_digest2 = derived::compute_view_plan_digest(&plan2, &plan2.root)?;
    check(
        current2.boundary_id == boundary
            && current2.binding.plan.digest == expected_digest2
            && new_root.root.file_id == old_root.root.file_id
            && new_root.root.native_incarnation != old_root.root.native_incarnation,
        "v2 replaced the stable boundary identity or kept the wrong plan",
    )?;
    let DirectorySource::Derived { generation_id } = catalog
        .directory_source(
            &native.options.catalog.mount_id,
            new_root.root.occurrence_id,
        )
        .await?
    else {
        return Err("v2 is not a derived source".into());
    };
    check(
        generation_id == current2.binding.generation_id,
        "new calls are not bound to v2",
    )?;
    check(
        catalog
            .page_with_generation(mount_id, old_parent, "", 128, Some(&activation))
            .await?
            == old_page,
        "admitted v1 reader rebound to v2",
    )?;
    check(
        catalog
            .lookup_with_generation(mount_id, old_parent, old_name, Some(&activation))
            .await?
            == old_page.entries[0],
        "admitted v1 lookup lost its materialized member",
    )?;
    let stale = native
        .mount
        .page(wire::PageRequest {
            target: native.target(&new_root)?,
            through: first.through.clone(),
            limit: 1,
            lease_id: None,
            include_dots: false,
        })
        .await;
    check(
        typed_stale(&stale),
        "v1 cursor was accepted by a new v2 call",
    )?;
    let rest = native
        .mount
        .page(wire::PageRequest {
            target: native.target(&old_root)?,
            through: first.through,
            limit: 128,
            lease_id: Some(lease.clone()),
            include_dots: false,
        })
        .await?;
    check(
        rest.entries.len() == 1 && !rest.has_more,
        "admitted v1 enumeration did not finish",
    )?;
    native.end(lease).await?;
    let path = native.path.join("versioned");
    let expected_names = names.clone();
    tokio::task::spawn_blocking(move || {
        check(
            syscalls::listing(&path)? == expected_names,
            "actual OS v2 listing differs",
        )
    })
    .await??;
    record(
        run,
        "first-conflict-and-version",
        json!({"same_boundary_retry":true,
        "failed_entries_pruned":true,"v2_plan":current2.binding.plan.digest,
        "stable_file_id":new_root.root.file_id.0,"old_cursor_stale":true,"old_lease_drained":true}),
    )?;
    Ok((current2, names))
}
