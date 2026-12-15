use super::*;
use trove_core::library::{
    Item, ItemContentKind, ItemEdge, ItemMutation, ItemRef,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, ChangeSummaryBatchPacker, EXTERNAL_ID_PROPERTY,
        WORK_ARTIFACT_RELATION, WORK_TYPE, facts::MEDIA_ROLE, identity,
    },
};
use weft_ingest::jobs::JobStore;
use weft_storage::{
    Store,
    items::{
        MAX_ITEM_MUTATIONS,
        publication::{
            publication_edge, publication_edges_from, publication_edges_to, publication_item,
            publication_state,
        },
    },
};

impl ManagementStore {
    pub(crate) async fn delete_member(
        &self,
        platform: &Store,
        scope: &TrashScope,
        request: TrashMemberRequest,
        clock: impl FnOnce() -> Result<i64>,
    ) -> Result<MemberTrashReceipt> {
        store::known_fields(&request)?;
        scope.require(&request.workspace_id)?;
        store::uuid(&request.command_id)?;
        let digest = digest("delete-member", &request)?;
        let member = request
            .member
            .into_option()
            .ok_or(Error::Invalid("member required"))?;
        let origin = request
            .origin
            .into_option()
            .ok_or(Error::Invalid("original location required"))?;
        let version = file(&member)?;
        validate_origin(scope, &origin)?;
        let tx = self.begin().await?;
        let result = async {
            if let Some(old) = replay(&tx, scope, &request.command_id, &digest).await? {
                return Ok(old);
            }
            let space = scope.space();
            let graph = Graph::lock(&tx, &space).await?;
            let (artifact, binding) = graph.require_member(&member, &version, true).await?;
            let source_member_key = publication_member_key(&artifact);
            let deleted_variant_key =
                source_member_key.map(|_| ownership::edge_variant_key(&binding).to_owned());
            let source_work_key = graph
                .item(&member.work_id)
                .await?
                .properties
                .get(EXTERNAL_ID_PROPERTY)
                .and_then(|value| value.as_str())
                .map(str::to_owned);
            let trash_id = uuid::Uuid::now_v7().to_string();
            let (mut mutations, has_live_sibling_binding) =
                graph.hide_empty_parents(&member).await?;
            let source_variant_key = if has_live_sibling_binding {
                deleted_variant_key.clone()
            } else {
                None
            };
            if let Some(key) = source_member_key {
                mutations.extend(
                    graph
                        .source_mutations(
                            &member,
                            &version,
                            key,
                            deleted_variant_key.as_deref(),
                            true,
                        )
                        .await?,
                );
            }
            // The mount follows the final command. Keep the visible binding in
            // that batch even if every source alias is already hidden.
            mutations.push(hide_edge(&member.binding_id, &trash_id, true));
            let change_head = graph
                .apply(platform, &trash_id, "delete", mutations)
                .await?;
            let trashed_at_ms = clock()?;
            // Reclaim names whose restoration period ended while the host was idle.
            expire(&tx, Some(&scope.workspace), trashed_at_ms).await?;
            let display_name = directory::claim_name(&tx, scope, &origin.name).await?;
            let expires_at_ms = trashed_at_ms
                .checked_add(RETENTION_MS)
                .ok_or(Error::Capacity)?;
            let receipt = MemberTrashReceipt {
                key: Some(RecentlyDeletedKey {
                    workspace_id: scope.workspace.clone(),
                    trash_id: trash_id.clone(),
                    deletion_revision: change_head,
                    ..Default::default()
                })
                .into(),
                command_id: request.command_id.clone(),
                trashed_at_ms,
                expires_at_ms,
                change_head,
                ..Default::default()
            };
            let entry = RecentlyDeletedEntry {
                deletion: Some(receipt.clone()).into(),
                member: Some(member).into(),
                ..Default::default()
            };
            let durable = entry::ActiveModel {
                trash_id: Set(trash_id),
                workspace: Set(scope.workspace.clone()),
                operator: Set(scope.operator.clone()),
                deletion_revision: Set(i64::try_from(change_head).map_err(|_| Error::Capacity)?),
                expires_at_ms: Set(expires_at_ms),
                state: Set(RECOVERABLE),
                file_hash: Set(version.hash),
                source_member_key: Set(source_member_key.map(str::to_owned)),
                source_variant_key: Set(source_variant_key),
                deleted_variant_key: Set(deleted_variant_key),
                source_work_key: Set(source_work_key),
                entry: Set(encode(&entry)?),
                origin: Set(Some(encode(&origin)?)),
                display_name: Set(Some(display_name)),
            };
            entry::Entity::insert(durable)
                .exec_without_returning(&tx)
                .await?;
            record_command(&tx, scope, &receipt, digest).await?;
            directory::changed(&tx, &scope.workspace, &scope.operator).await?;
            Ok(receipt)
        }
        .await;
        let receipt = store::finish(tx, result).await?;
        // A lost notification or response is repaired by the original command.
        self.notify_storage_changed().await?;
        Ok(receipt)
    }

    pub(super) async fn restore_member(
        &self,
        platform: &Store,
        scope: &TrashScope,
        request: RestoreMemberRequest,
        clock: impl FnOnce() -> Result<i64>,
    ) -> Result<MemberTrashReceipt> {
        store::known_fields(&request)?;
        store::uuid(&request.command_id)?;
        let key = request
            .key
            .as_option()
            .ok_or(Error::Invalid("deletion key required"))?;
        validate_key(scope, key)?;
        let digest = digest("restore-member", &request)?;
        let tx = self.begin().await?;
        let result = async {
            if let Some(old) = replay(&tx, scope, &request.command_id, &digest).await? {
                return Ok(Some(old));
            }
            let row = find(&tx, scope, key).await?;
            if row.state == EXPIRED {
                return Ok(None);
            }
            if row.state != RECOVERABLE {
                return Err(Error::Conflict);
            }
            let now = clock()?;
            if now >= row.expires_at_ms {
                set_state(&tx, &row, EXPIRED).await?;
                return Ok(None);
            }
            let entry = decode_entry(&row)?;
            let member = entry.member.into_option().ok_or(Error::Schema)?;
            let version = file(&member)?;
            let space = scope.space();
            let graph = Graph::lock(&tx, &space).await?;
            let (_, binding) = graph.require_member(&member, &version, false).await?;
            let mut mutations = graph.show_member(&member, &row.trash_id).await?;
            if let Some(key) = row.source_member_key.as_deref() {
                let variant = row
                    .deleted_variant_key
                    .as_deref()
                    .or_else(|| Some(ownership::edge_variant_key(&binding)));
                mutations.extend(
                    graph
                        .source_mutations(&member, &version, key, variant, false)
                        .await?,
                );
            }
            let change_head = graph
                .apply(platform, &row.trash_id, "restore", mutations)
                .await?;
            set_state(&tx, &row, RESTORED).await?;
            let mut receipt = entry.deletion.into_option().ok_or(Error::Schema)?;
            receipt.command_id = request.command_id;
            receipt.change_head = change_head;
            record_command(&tx, scope, &receipt, digest).await?;
            Ok(Some(receipt))
        }
        .await;
        let receipt = store::finish(tx, result)
            .await?
            .ok_or(Error::TrashExpired)?;
        self.notify_storage_changed().await?;
        Ok(receipt)
    }
}

struct Graph<'a> {
    tx: &'a DatabaseTransaction,
    space: &'a ItemSpaceKey,
    state: weft_storage::items::ItemSpaceState,
}

impl<'a> Graph<'a> {
    async fn lock(tx: &'a DatabaseTransaction, space: &'a ItemSpaceKey) -> Result<Self> {
        let state = publication_state(tx, space).await.map_err(item_error)?;
        Ok(Self { tx, space, state })
    }

    async fn item(&self, id: &str) -> Result<Item> {
        publication_item(self.tx, self.space, id)
            .await
            .map_err(item_error)?
            .ok_or(Error::NotFound)
    }

    async fn edges(&self, parent: &str, relation: &str) -> Result<Vec<ItemEdge>> {
        let mut edges: Vec<ItemEdge> = Vec::new();
        loop {
            let after = edges.last().map(|edge| edge.id.as_str());
            let mut page = publication_edges_from(
                self.tx,
                self.space,
                parent,
                relation,
                after,
                store::MAX_PAGE,
            )
            .await
            .map_err(item_error)?;
            let full = page.len() == store::MAX_PAGE as usize;
            edges.append(&mut page);
            if !full {
                return Ok(edges);
            }
        }
    }

    async fn require_member(
        &self,
        member: &TrashMember,
        version: &ItemFile,
        visible: bool,
    ) -> Result<(Item, ItemEdge)> {
        let work = self.item(&member.work_id).await?;
        let artifact = self.item(&member.artifact_id).await?;
        let file = self.item(&member.file_id).await?;
        let binding = publication_edge(self.tx, self.space, &member.binding_id)
            .await
            .map_err(item_error)?
            .ok_or(Error::NotFound)?;
        if !work.summary.types.iter().any(|ty| ty == WORK_TYPE)
            || !artifact.summary.types.iter().any(|ty| ty == ARTIFACT_TYPE)
            || !file.summary.alive
            || file.summary.kind != ItemContentKind::File
            || file.summary.file.as_ref() != Some(version)
            || binding.relation != ARTIFACT_FILE_RELATION
            || binding.parent != member.artifact_id
            || binding.child != member.file_id
            || (visible && !binding.visible)
            || (!visible && binding.alive)
            || !counts_as_member(&artifact, &binding)
        {
            return Err(Error::Conflict);
        }
        let owns = self
            .edges(&member.work_id, WORK_ARTIFACT_RELATION)
            .await?
            .iter()
            .any(|edge| {
                edge.alive && edge.child == member.artifact_id && (!visible || edge.visible)
            });
        if !owns {
            return Err(Error::Conflict);
        }
        Ok((artifact, binding))
    }

    async fn hide_empty_parents(&self, member: &TrashMember) -> Result<(Vec<ItemMutation>, bool)> {
        let mut mutations = Vec::new();
        let mut siblings = Siblings::default();
        for edge in self.edges(&member.work_id, WORK_ARTIFACT_RELATION).await? {
            if !edge.visible {
                continue;
            }
            let artifact = self.item(&edge.child).await?;
            for binding in self.edges(&edge.child, ARTIFACT_FILE_RELATION).await? {
                if !binding.visible || binding.id == member.binding_id {
                    continue;
                }
                if counts_as_member(&artifact, &binding) {
                    siblings.work = true;
                    siblings.artifact |= edge.child == member.artifact_id;
                }
            }
        }
        if !siblings.artifact {
            mutations.push(hide_empty_item(&member.artifact_id, true));
        }
        if !siblings.work {
            mutations.push(hide_empty_item(&member.work_id, true));
        }
        Ok((mutations, siblings.artifact))
    }

    async fn show_member(&self, member: &TrashMember, trash_id: &str) -> Result<Vec<ItemMutation>> {
        Ok(vec![
            hide_empty_item(&member.work_id, false),
            hide_empty_item(&member.artifact_id, false),
            hide_edge(&member.binding_id, trash_id, false),
        ])
    }

    async fn source_mutations(
        &self,
        member: &TrashMember,
        file: &ItemFile,
        key: &str,
        variant_key: Option<&str>,
        hidden: bool,
    ) -> Result<Vec<ItemMutation>> {
        let mut identities = ManagementStore::source_identities_for_member_in_transaction(
            self.tx,
            &self.space.workspace_id,
            key,
            variant_key,
        )
        .await?;
        for transferred in promotion::transferred_bindings_for_target_in_transaction(
            self.tx,
            &self.space.workspace_id,
            &member.artifact_id,
            &member.file_id,
            file,
        )
        .await?
        {
            if let Some(old_key) = transferred.old_source_member_key.as_deref() {
                let source_variant = transferred
                    .source_variant_key
                    .as_deref()
                    .unwrap_or(transferred.variant_key.as_str());
                identities.extend(
                    ManagementStore::source_identities_for_member_in_transaction(
                        self.tx,
                        &self.space.workspace_id,
                        old_key,
                        Some(source_variant),
                    )
                    .await?,
                );
            }
        }
        let mut aliases = std::collections::BTreeSet::new();
        for identity in identities {
            for edge in JobStore::managed_source_edges_in_transaction(
                self.tx,
                self.space,
                &member.file_id,
                file,
                &identity,
                MAX_ITEM_MUTATIONS as u32,
            )
            .await?
            {
                aliases.insert(edge.id);
            }
        }
        if hidden
            && !aliases.is_empty()
            && self.other_source_binding(member, key, variant_key).await?
        {
            return Ok(Vec::new());
        }
        Ok(aliases
            .into_iter()
            .map(|id| hide_edge(&id, &id, hidden))
            .collect())
    }

    async fn other_source_binding(
        &self,
        member: &TrashMember,
        key: &str,
        variant_key: Option<&str>,
    ) -> Result<bool> {
        let mut after = None;
        loop {
            let page = publication_edges_to(
                self.tx,
                self.space,
                &member.file_id,
                ARTIFACT_FILE_RELATION,
                after.as_deref(),
                store::MAX_PAGE,
            )
            .await
            .map_err(item_error)?;
            for edge in &page {
                if edge.visible
                    && edge.id != member.binding_id
                    && publication_member_key(&self.item(&edge.parent).await?) == Some(key)
                    && variant_key
                        .is_none_or(|variant| ownership::edge_variant_key(edge) == variant)
                {
                    return Ok(true);
                }
            }
            if page.len() < store::MAX_PAGE as usize {
                return Ok(false);
            }
            after = page.into_iter().next_back().map(|edge| edge.id);
        }
    }

    async fn apply(
        &self,
        platform: &Store,
        trash_id: &str,
        action: &str,
        mutations: Vec<ItemMutation>,
    ) -> Result<u64> {
        // Only managed visibility tags are written here. The member, its source
        // aliases and the trash receipt still commit or roll back together.
        let mut packer = ChangeSummaryBatchPacker::with_defaults();
        for mutation in mutations {
            packer
                .push((), vec![mutation])
                .map_err(|_| Error::Capacity)?;
        }
        let mut version = self.state.applied_version.clone();
        let mut head = self.state.change_head;
        let batches = packer.finish();
        let count = batches.len();
        for (index, batch) in batches.into_iter().enumerate() {
            let mut command = format!("trove:trash:{trash_id}:{action}");
            if index + 1 < count {
                command.push_str(&format!(":{index}"));
            }
            let applied = platform
                .item_mutate_in_transaction(
                    self.tx,
                    self.space,
                    &command,
                    Some(&version),
                    &batch.flattened_mutations(),
                )
                .await
                .map_err(item_error)?;
            if !applied.receipt.applied
                || !applied.receipt.durable
                || applied.state.change_head < head
            {
                return Err(Error::Schema);
            }
            version = applied.state.applied_version;
            head = applied.state.change_head;
        }
        // A sibling binding can keep every alias in a restore batch visible.
        // The member operation as a whole must still change the graph.
        if head == self.state.change_head {
            return Err(Error::Schema);
        }
        Ok(head)
    }
}

#[derive(Default)]
struct Siblings {
    artifact: bool,
    work: bool,
}

pub(crate) fn counts_as_member(artifact: &Item, binding: &ItemEdge) -> bool {
    matches!(
        binding
            .properties
            .get(MEDIA_ROLE)
            .or_else(|| artifact.properties.get(MEDIA_ROLE))
            .and_then(serde_json::Value::as_str),
        Some("primary" | "cover" | "attachment" | "ugoira")
    )
}

/// Extract the canonical three-class logical member key (`Platform`,
/// `SingleFileTarget`, or `Local`) recognized by `trove_core::library::catalog::identity`.
fn publication_member_key(artifact: &Item) -> Option<&str> {
    artifact
        .properties
        .get(EXTERNAL_ID_PROPERTY)
        .and_then(|value| value.as_str())
        .filter(|key| identity::is_member_external_id_key(key))
}

fn hide_empty_item(id: &str, hidden: bool) -> ItemMutation {
    ItemMutation::SetManagedItemHidden {
        item: ItemRef::Id(id.into()),
        tag: id.into(),
        hidden,
    }
}

fn hide_edge(edge_id: &str, tag: &str, hidden: bool) -> ItemMutation {
    ItemMutation::SetManagedEdgeHidden {
        edge_id: edge_id.into(),
        tag: tag.into(),
        hidden,
    }
}

#[cfg(test)]
#[tokio::test]
async fn managed_alias_visibility_keeps_one_transaction_and_a_summary_per_batch() {
    use trove_core::library::ItemOrderTarget;
    use weft_storage::items::{ItemReadVersion, item_applied_command_read_version};

    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let space = TrashScope::library_owner("alias-budget").unwrap().space();
    let mut edges = Vec::new();
    for group in 0..7 {
        let mut mutations = Vec::new();
        for n in 0..16 {
            for temp in [format!("p{n}"), format!("c{n}")] {
                mutations.push(ItemMutation::Create {
                    temp_id: temp.clone(),
                    title: temp,
                    kind: ItemContentKind::Metadata,
                    types: Vec::new(),
                    properties: Default::default(),
                    file: None,
                });
            }
            mutations.push(ItemMutation::Link {
                temp_id: format!("e{n}"),
                parent: ItemRef::Temp(format!("p{n}")),
                child: ItemRef::Temp(format!("c{n}")),
                relation: "fixture:alias".into(),
                properties: Default::default(),
                types: Vec::new(),
                name: String::new(),
                order: ItemOrderTarget::End,
            });
        }
        let result = platform
            .item_mutate(&space, &format!("seed-{group}"), None, &mutations)
            .await
            .unwrap();
        edges.extend(result.created_edges.into_values());
    }
    let trash = uuid::Uuid::now_v7().to_string();
    for (action, hidden) in [("delete", true), ("restore", false)] {
        let tx = store.begin().await.unwrap();
        let graph = Graph::lock(&tx, &space).await.unwrap();
        let mut from = ItemReadVersion::from(&graph.state);
        let mutations = edges
            .iter()
            .map(|edge| hide_edge(edge, edge, hidden))
            .collect();
        let head = graph
            .apply(&platform, &trash, action, mutations)
            .await
            .unwrap();
        assert!(head > from.change_head + 1);
        let end = ItemReadVersion::from(&publication_state(&tx, &space).await.unwrap());
        assert_eq!(head, end.change_head);
        for id in &edges {
            assert_eq!(
                publication_edge(&tx, &space, id)
                    .await
                    .unwrap()
                    .unwrap()
                    .alive,
                !hidden
            );
        }
        tx.commit().await.unwrap();
        let tx = store.begin().await.unwrap();
        assert_eq!(
            item_applied_command_read_version(
                &tx,
                &space,
                &format!("trove:trash:{trash}:{action}")
            )
            .await
            .unwrap(),
            Some(end.clone())
        );
        tx.commit().await.unwrap();
        let mut endpoints = std::collections::BTreeSet::new();
        while from.change_head < end.change_head {
            let next = from.change_head + 1;
            let page = platform
                .item_change_summary_page_through(&space, &from, &end, next)
                .await
                .unwrap()
                .expect("managed visibility summary");
            assert_eq!(page.through.change_head, next);
            assert!(page.summary.existing_edges_changed);
            endpoints.extend(page.summary.edge_endpoint_ids);
            from = page.through;
        }
        assert_eq!(endpoints.len(), edges.len() * 2);
    }
}

#[cfg(test)]
#[tokio::test]
async fn only_the_binding_needs_restoring_when_a_sibling_keeps_aliases_visible() {
    use trove_core::library::ItemOrderTarget;
    use weft_storage::items::item_applied_command_read_version;

    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let scope = TrashScope::library_owner("shared-aliases").unwrap();
    let space = scope.space();
    let (request, source_key) = super::tests::seed_page(&platform, &scope).await;
    let member = request.member.as_option().unwrap().clone();
    let link = |name: String, parent, relation: &str| ItemMutation::Link {
        temp_id: name,
        parent,
        child: ItemRef::Id(member.file_id.clone()),
        relation: relation.into(),
        properties: Default::default(),
        types: Vec::new(),
        name: String::new(),
        order: ItemOrderTarget::End,
    };
    let mut aliases = Vec::new();
    for group in 0..7 {
        let mut mutations = Vec::new();
        for n in 0..16 {
            let parent = format!("folder-{n}");
            mutations.push(ItemMutation::Create {
                temp_id: parent.clone(),
                title: parent.clone(),
                kind: ItemContentKind::Metadata,
                types: Vec::new(),
                properties: Default::default(),
                file: None,
            });
            mutations.push(link(
                format!("alias-{n}"),
                ItemRef::Temp(parent),
                "fixture:alias",
            ));
        }
        let result = platform
            .item_mutate(&space, &format!("seed-{group}"), None, &mutations)
            .await
            .unwrap();
        aliases.extend(result.created_edges.into_values());
    }
    let sibling = link(
        "sibling".into(),
        ItemRef::Id(member.artifact_id.clone()),
        ARTIFACT_FILE_RELATION,
    );
    let sibling = platform
        .item_mutate(&space, "sibling", None, &[sibling])
        .await
        .unwrap()
        .created_edges["sibling"]
        .clone();
    let deletion = store
        .delete_member(&platform, &scope, request, || Ok(1))
        .await
        .unwrap();
    let trash = &deletion.key.as_option().unwrap().trash_id;
    let tx = store.begin().await.unwrap();
    assert_eq!(
        item_applied_command_read_version(&tx, &space, &format!("trove:trash:{trash}:delete"))
            .await
            .unwrap()
            .unwrap()
            .change_head,
        deletion.change_head
    );
    let graph = Graph::lock(&tx, &space).await.unwrap();
    let variant = trove_core::library::catalog::facts::DEFAULT_VARIANT_KEY;
    assert!(
        graph
            .other_source_binding(&member, &source_key, Some(variant))
            .await
            .unwrap()
    );

    // Exercise the exact managed visibility mutations without a provider job.
    let mut restore = graph.show_member(&member, trash).await.unwrap();
    restore.extend(aliases.iter().map(|id| hide_edge(id, id, false)));
    let restored = graph
        .apply(&platform, trash, "restore", restore)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let tx = store.begin().await.unwrap();
    assert_eq!(restored, deletion.change_head + 1);
    assert_eq!(
        publication_state(&tx, &space).await.unwrap().change_head,
        restored
    );
    for id in aliases.iter().chain([&member.binding_id, &sibling]) {
        assert!(
            publication_edge(&tx, &space, id)
                .await
                .unwrap()
                .unwrap()
                .visible
        );
    }
    let graph = Graph::lock(&tx, &space).await.unwrap();
    let noop = graph.show_member(&member, trash).await.unwrap();
    assert!(matches!(
        graph.apply(&platform, "noop", "restore", noop).await,
        Err(Error::Schema)
    ));
    tx.rollback().await.unwrap();
}
