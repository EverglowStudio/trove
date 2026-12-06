//! Native SourceTree uses `LocationTree` over `trove:source_location` items
//! with indexed parent directory paths and exact lookup.
use super::{
    Result, check, contract,
    fixture::{self, Fixture, Selection},
    harness::{Native, Reopen},
    id, record, syscalls,
};
use serde_json::json;
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
};
use trove_core::library::{
    ItemProperties, ItemRef,
    catalog::{
        ARTIFACT_TYPE, LOCATED_AT_RELATION, SOURCE_LOCATION_TYPE, WORK_TYPE,
        facts::{
            Facts, MediaFacts, MediaKind, MediaRole, PresentationFacts, SOURCE_PARENT_DIR,
            SOURCE_REL_PATH, SOURCE_ROOT_ID, SourceFacts, fact_properties,
        },
    },
    views::{NativeViewLayout, ProviderViewSpec, presets},
};
use weft_mount_catalog::DirectorySource;

pub struct Prepared {
    selection: Selection,
    raw_component: String,
}

pub async fn prepare(fixture: &Fixture) -> Result<Prepared> {
    // Long decomposed text exercises normalization and truncation.
    let raw_component = "Cafe\u{301}🦋".repeat(60);
    let mut mutations = vec![
        fixture::item(
            "work",
            "source work",
            vec![WORK_TYPE.into()],
            fixture::facts("alpha", "source-work", false)?,
        ),
        fixture::item(
            "artifact",
            "source artifact",
            vec![ARTIFACT_TYPE.into()],
            fixture::facts("alpha", "source-artifact", true)?,
        ),
        fixture::link(
            "work-artifact",
            ItemRef::Temp("work".into()),
            ItemRef::Temp("artifact".into()),
            presets::ARTIFACT_RELATION,
            Default::default(),
        ),
        fixture::link(
            "artifact-file",
            ItemRef::Temp("artifact".into()),
            ItemRef::Id(fixture.old_file.id.clone()),
            presets::FILE_RELATION,
            fact_properties(&Facts {
                source: Some(SourceFacts {
                    provider: Some("alpha".into()),
                    key: "source-binding".into(),
                }),
                media: Some(MediaFacts {
                    kind: MediaKind::Document,
                    mime: Some("application/octet-stream".into()),
                    role: MediaRole::Primary,
                    display_unit_ref: None,
                    page_ordinal: Some(1),
                }),
                presentation: Some(PresentationFacts {
                    original_name: Some("leaf.bin".into()),
                    ..Default::default()
                }),
                ..Default::default()
            })?,
        ),
    ];
    for (loc, root_id, root_dir) in [
        ("loc-1", "root-one", "imported-one"),
        ("loc-2", "root-one", "imported-one"),
        ("loc-3", "root-two", "imported-two"),
    ] {
        let parent_dir = format!("{root_dir}/original/{raw_component}");
        let rel_path = format!("{parent_dir}/leaf.bin");
        let properties: ItemProperties = [
            (SOURCE_ROOT_ID.into(), json!(root_id)),
            (SOURCE_PARENT_DIR.into(), json!(parent_dir)),
            (SOURCE_REL_PATH.into(), json!(rel_path)),
        ]
        .into();
        check(
            serde_json::to_vec(&properties)?.len() <= 16 * 1024,
            "source fixture exceeds the product's compact property budget",
        )?;
        mutations.push(fixture::item(
            loc,
            loc,
            vec![SOURCE_LOCATION_TYPE.into()],
            properties,
        ));
        mutations.push(fixture::link(
            &format!("artifact-{loc}"),
            ItemRef::Temp("artifact".into()),
            ItemRef::Temp(loc.into()),
            LOCATED_AT_RELATION,
            Default::default(),
        ));
    }
    fixture.library.apply(id(), None, mutations).await?;
    let providers = [ProviderViewSpec {
        id: "alpha".into(),
        label: "alpha".into(),
        short_code: None,
        layout: NativeViewLayout::SourceTree,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_creator_split_at: None,
        date_source_label: None,
    }];
    let selection = fixture::select_with_providers(
        &fixture.library,
        presets::native().identity,
        &providers,
        &["alpha"],
    )
    .await?;
    Ok(Prepared {
        selection,
        raw_component,
    })
}

pub async fn exercise(
    native: &Native,
    fixture: &Fixture,
    prepared: Prepared,
    run: &Path,
) -> Result<Reopen> {
    let current = contract::publish(native, &prepared.selection, "sources", run).await?;
    let root = native.root(&current).await?;
    let roots = fixture::entries(&fixture.library, &prepared.selection).await?;
    check(
        roots.len() == 2 && roots[0].name != roots[1].name,
        "distinct source root directories were merged",
    )?;
    let mut files = Vec::new();
    let mut listings = Vec::new();
    let mut source_files = 0;
    for root_dir in &roots {
        let selected = Selection {
            plan: prepared.selection.plan.clone(),
            directory: fixture::directory(root_dir)?,
        };
        let parents = fixture::entries(&fixture.library, &selected).await?;
        check(
            parents.len() == 1,
            "source root must have exactly one raw parent",
        )?;
        let parent = &parents[0];
        let selected = Selection {
            plan: selected.plan,
            directory: fixture::directory(parent)?,
        };
        let nested = fixture::entries(&fixture.library, &selected).await?;
        check(
            nested.len() == 1 && nested[0].name.len() <= 255,
            "source component did not produce a bounded safe name",
        )?;
        let nested = &nested[0];
        let selected = Selection {
            plan: selected.plan,
            directory: fixture::directory(nested)?,
        };
        let leaves = fixture::entries(&fixture.library, &selected).await?;
        check(
            (1..=2).contains(&leaves.len()),
            "source identity cardinality changed",
        )?;
        source_files += leaves.len();
        let base = PathBuf::from("sources").join(&root_dir.name);
        let parent_path = base.join(&parent.name);
        let leaf_parent = parent_path.join(&nested.name);
        let correct: Vec<_> = leaves
            .iter()
            .map(|leaf| leaf_parent.join(&leaf.name))
            .collect();
        let wrong_prefix = native.path.join(&parent_path).join("wrong-component");
        let wrong_parent = native.path.join(&base).join(&nested.name);
        let compiled = native
            .catalog()
            .await?
            .lookup(
                &native.options.catalog.mount_id,
                root.root.occurrence_id,
                &root_dir.name,
            )
            .await?;
        check(
            compiled.kind == weft_mount_catalog::EntryKind::Directory
                && compiled.name == root_dir.name,
            "materialized source root is missing before its first FSKit lookup",
        )?;
        let mount = native.path.clone();
        let copied = correct.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            // The first mounted lookups use the exact compiled names before readdir.
            for path in [wrong_prefix, wrong_parent] {
                check(
                    std::fs::metadata(path)
                        .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound),
                    "lookup accepted the wrong prefix or parent",
                )?;
            }
            for path in copied {
                check(
                    std::fs::read(mount.join(path))? == fixture::OLD,
                    "native source lookup did not read imported CAS bytes",
                )?;
            }
            Ok(())
        })
        .await??;
        let catalog = native.catalog().await?;
        let mut occurrence = root.root.occurrence_id;
        for name in [&root_dir.name, &parent.name, &nested.name] {
            let child = catalog
                .lookup(&native.options.catalog.mount_id, occurrence, name)
                .await?;
            match catalog
                .directory_source(&native.options.catalog.mount_id, child.occurrence_id)
                .await?
            {
                DirectorySource::Derived { generation_id } => check(
                    generation_id == current.binding.generation_id,
                    "source descendant belongs to another generation",
                )?,
                DirectorySource::Current => {
                    return Err("source descendant fell back to current input".into());
                }
            }
            occurrence = child.occurrence_id;
        }
        let expected: BTreeSet<_> = leaves.iter().map(|leaf| leaf.name.clone()).collect();
        let path = native.path.join(&leaf_parent);
        let copy = expected.clone();
        tokio::task::spawn_blocking(move || {
            check(
                syscalls::listing(&path)? == copy,
                "source page/lookup membership differs",
            )
        })
        .await??;
        listings.push((leaf_parent, expected));
        files.extend(
            correct
                .into_iter()
                .map(|path| (path, fixture::OLD.to_vec())),
        );
    }
    check(
        source_files == 3,
        "duplicate SourceLocation rows lost their occurrence identities",
    )?;
    let rows = native
        .catalog()
        .await?
        .derived_generations(&native.options.catalog.mount_id)
        .await?;
    check(
        rows.len() == 1 && rows[0].binding == current.binding,
        "reading descendants created extra generation owners",
    )?;
    record(
        run,
        "native-source-location-tree",
        json!({"roots":2,"source_occurrences":3,"parent_dir_property":SOURCE_PARENT_DIR,"raw_component_bytes":prepared.raw_component.len(),"cold_os_exact_lookup":true,"wrong_prefix_rejected":true,"wrong_parent_rejected":true,"one_generation":true}),
    )?;
    Ok(Reopen {
        options: native.options.clone(),
        generations: vec![current],
        files,
        listings,
        session: native.session()?.session_id,
    })
}
