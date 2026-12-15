//! Drive the catalog publication callbacks without a signed OS volume.
pub(super) async fn install_generation(
    catalog: &weft_mount_catalog::CatalogStore,
    next: weft_mount_catalog::GenerationRootRef,
    expected: Option<weft_mount_catalog::EntryStamp>,
) -> weft_mount_catalog::Entry {
    let request = weft_mount_catalog::GenerationSwitch {
        operation_id: uuid::Uuid::now_v7().to_string(),
        next,
        expected,
    };
    settle_switch(catalog, &request).await;
    catalog
        .lookup(
            &request.next.mount_id,
            request.next.parent,
            &request.next.name,
        )
        .await
        .unwrap()
}

pub(super) async fn settle_switch(
    catalog: &weft_mount_catalog::CatalogStore,
    request: &weft_mount_catalog::GenerationSwitch,
) -> weft_mount_catalog::GenerationPublication {
    use weft_mount_catalog::{EntryKind, GenerationExecution, GenerationStep, PublicationCallback};
    let next = &request.next;
    let mount = &next.mount_id;
    let operation = &request.operation_id;
    let publication = catalog.prepare_generation_switch(request).await.unwrap();
    let stage = catalog.staging(mount, operation).await.unwrap().unwrap();
    let temp = &stage.temporary;
    let (source, destination_parent, destination_name) =
        if let Some(previous) = &publication.previous {
            (previous, temp.parent, temp.name.clone())
        } else {
            catalog
                .publication_callback(
                    mount,
                    operation,
                    &PublicationCallback::Create {
                        parent: temp.parent,
                        name: temp.name.clone(),
                        kind: EntryKind::Directory,
                        link_target: None,
                    },
                )
                .await
                .unwrap();
            (temp, next.parent, next.name.clone())
        };
    let rename = PublicationCallback::Rename {
        file_id: source.file_id,
        native_incarnation: source.native_incarnation,
        source_parent: source.parent,
        source_name: source.name.clone(),
        destination_parent,
        destination_name,
        over_file_id: None,
        over_native_incarnation: None,
    };
    let session = uuid::Uuid::now_v7().to_string();
    catalog
        .generation_issued(
            mount,
            operation,
            &GenerationStep {
                session_id: session.clone(),
                step: 2,
                callback: rename.clone(),
            },
        )
        .await
        .unwrap();
    catalog
        .publication_callback(mount, operation, &rename)
        .await
        .unwrap();
    catalog
        .generation_executed(
            mount,
            operation,
            &GenerationExecution {
                session_id: session.clone(),
                step: 2,
                syscall_started_ns: 1,
                syscall_returned_ns: 3,
                callbacks_drained_ns: 4,
            },
        )
        .await
        .unwrap();
    let step = if let Some(previous) = publication.previous {
        catalog
            .publication_callback(
                mount,
                operation,
                &PublicationCallback::Remove {
                    file_id: previous.file_id,
                    native_incarnation: previous.native_incarnation,
                    parent: temp.parent,
                    name: temp.name.clone(),
                },
            )
            .await
            .unwrap();
        3
    } else {
        2
    };
    catalog
        .settle_generation(mount, operation, &session, step)
        .await
        .unwrap()
}
