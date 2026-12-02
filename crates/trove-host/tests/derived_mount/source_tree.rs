//! Native SourceTree uses the product's indexed raw components and exact lookup.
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
    ItemProperties, ItemRef, ItemScalar,
    catalog::{
        WORK_TYPE,
        facts::{SOURCE_DIR_COMPONENTS, SOURCE_REL_PATH},
        normalize::source_directory_components,
    },
    views::{NativeViewLayout, ProviderViewSpec, names::scalar_identity, presets},
};
use weft_mount_catalog::DirectorySource;

pub struct Prepared {
    selection: Selection,
    raw_component: String,
}

pub async fn prepare(fixture: &Fixture) -> Result<Prepared> {
    fixture::relations(
        &fixture.library,
        &[
            "file-store:source_artifact",
            "file-store:source_view",
            "file-store:source_path",
            "file-store:path_blob",
        ],
    )
    .await?;
    // Long decomposed text exercises normalization and truncation; the digest
    // always comes from the complete original UTF-8 component.
    let raw_component = "Cafe\u{301}🦋".repeat(60);
    let path = format!("original/{raw_component}/leaf.bin");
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
            Vec::new(),
            fixture::facts("alpha", "source-artifact", true)?,
        ),
        fixture::item("view-one", "imported-files", Vec::new(), Default::default()),
        fixture::item("view-two", "imported-files", Vec::new(), Default::default()),
        fixture::item("path", "source path", Vec::new(), Default::default()),
        fixture::link(
            "work-artifact",
            ItemRef::Temp("work".into()),
            ItemRef::Temp("artifact".into()),
            presets::ARTIFACT_RELATION,
            Default::default(),
        ),
        fixture::link(
            "path-file",
            ItemRef::Temp("path".into()),
            ItemRef::Id(fixture.old_file.id.clone()),
            "file-store:path_blob",
            Default::default(),
        ),
    ];
    for (source, view) in [("s1", "view-one"), ("s2", "view-one"), ("s3", "view-two")] {
        let properties: ItemProperties = [
            (SOURCE_REL_PATH.into(), json!(path)),
            (
                SOURCE_DIR_COMPONENTS.into(),
                json!(source_directory_components(&path)),
            ),
        ]
        .into();
        check(
            serde_json::to_vec(&properties)?.len() <= 16 * 1024,
            "source fixture exceeds the product's compact property budget",
        )?;
        mutations.push(fixture::item(source, source, Vec::new(), properties));
        for (suffix, target, relation) in [
            ("a", "artifact", "file-store:source_artifact"),
            ("v", view, "file-store:source_view"),
            ("p", "path", "file-store:source_path"),
        ] {
            mutations.push(fixture::link(
                &format!("{source}-{suffix}"),
                ItemRef::Temp(source.into()),
                ItemRef::Temp(target.into()),
                relation,
                Default::default(),
            ));
        }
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
        date_work_folder_hash_suffix: false,
        date_creator_split_at: None,
        date_fold_historical_video: false,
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
    let namespaces = fixture::entries(&fixture.library, &prepared.selection).await?;
    check(
        namespaces.len() == 2 && namespaces[0].name != namespaces[1].name,
        "same-label source namespaces were merged",
    )?;
    let (_, digest) = scalar_identity(&ItemScalar::String(prepared.raw_component.clone()))?;
    let mut files = Vec::new();
    let mut listings = Vec::new();
    let mut source_files = 0;
    for namespace in &namespaces {
        let selected = Selection {
            plan: prepared.selection.plan.clone(),
            directory: fixture::directory(namespace)?,
        };
        let parents = fixture::entries(&fixture.library, &selected).await?;
        check(
            parents.len() == 1,
            "source namespace must have exactly one raw parent",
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
        let base = PathBuf::from("sources").join(&namespace.name);
        let parent_path = base.join(&parent.name);
        let leaf_parent = parent_path.join(&nested.name);
        let correct: Vec<_> = leaves
            .iter()
            .map(|leaf| leaf_parent.join(&leaf.name))
            .collect();
        let wrong_prefix = native
            .path
            .join(&parent_path)
            .join(format!("wrong~string-{digest}"));
        let wrong_parent = native.path.join(&base).join(&nested.name);
        let compiled = native
            .catalog()
            .await?
            .lookup(
                &native.options.catalog.mount_id,
                root.root.occurrence_id,
                &namespace.name,
            )
            .await?;
        check(
            compiled.kind == weft_mount_catalog::EntryKind::Directory
                && compiled.name == namespace.name,
            "materialized source namespace is missing before its first FSKit lookup",
        )?;
        let mount = native.path.clone();
        let copied = correct.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            // The first mounted lookups use the exact compiled names before readdir.
            for path in [wrong_prefix, wrong_parent] {
                check(
                    std::fs::metadata(path)
                        .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound),
                    "hash lookup accepted the wrong safe prefix or raw parent",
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
        for name in [&namespace.name, &parent.name, &nested.name] {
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
        "duplicate Source rows lost their occurrence identities",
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
        "native-source-directory-hash",
        json!({"namespaces":2,"source_occurrences":3,"source_component_property":SOURCE_DIR_COMPONENTS,"raw_component_bytes":prepared.raw_component.len(),"cold_os_exact_lookup":true,"wrong_safe_prefix_rejected":true,"wrong_parent_rejected":true,"one_generation":true}),
    )?;
    Ok(Reopen {
        options: native.options.clone(),
        generations: vec![current],
        files,
        listings,
        session: native.session()?.session_id,
    })
}
