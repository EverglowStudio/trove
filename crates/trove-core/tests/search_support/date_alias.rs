use super::*;
use trove_core::library::{
    catalog::facts::{MEDIA_ROLE, MediaRole},
    views::date_layout::historical_flat_alias,
};
use weft_storage::sea_orm::TransactionTrait;

const SPACE: &str = "catalog-search-date-alias";
const PRIMARY: &str = "springnote.json";
const ALIAS: &str = "Vintage (Café) 100%.log";
const SIBLING: &str = "shared-aurora.mp4";

pub(super) struct Fixture {
    file: String,
    member: String,
    binding: String,
    scope_root: String,
    scope_edge: String,
}

impl Fixture {
    pub(super) async fn create(owner: &std::sync::Arc<Owner>) -> Self {
        let library = Library::local(owner.clone(), SPACE);
        library.catalog().initialize().await.unwrap();
        let (dates, mut names) =
            historical_flat_alias("2026-09-23", "other", PRIMARY, ALIAS).unwrap();
        names.insert(MEDIA_ROLE.into(), json!(MediaRole::Primary));
        let result = library
            .apply(
                "seed-date-alias".into(),
                None,
                vec![
                    directory("scope", "Authorized directory"),
                    file("file", "Shared bytes"),
                    record(
                        "work",
                        WORK_TYPE,
                        "Two distinct members",
                        None,
                        Default::default(),
                    ),
                    record("member", ARTIFACT_TYPE, "Original member", None, dates),
                    record(
                        "sibling",
                        ARTIFACT_TYPE,
                        "Separate member",
                        None,
                        Default::default(),
                    ),
                    edge(
                        "work-member",
                        WORK_ARTIFACT_RELATION,
                        "work",
                        "member",
                        "",
                        Default::default(),
                    ),
                    edge(
                        "work-sibling",
                        WORK_ARTIFACT_RELATION,
                        "work",
                        "sibling",
                        "",
                        Default::default(),
                    ),
                    edge(
                        "binding",
                        ARTIFACT_FILE_RELATION,
                        "member",
                        "file",
                        "source.json",
                        names,
                    ),
                    edge(
                        "sibling-binding",
                        ARTIFACT_FILE_RELATION,
                        "sibling",
                        "file",
                        SIBLING,
                        [(MEDIA_ROLE.into(), json!(MediaRole::Primary))].into(),
                    ),
                    edge(
                        "scope-file",
                        DIRECTORY_RELATION,
                        "scope",
                        "file",
                        "visible.dat",
                        Default::default(),
                    ),
                    edge(
                        "scope-work",
                        DIRECTORY_RELATION,
                        "scope",
                        "work",
                        "work",
                        Default::default(),
                    ),
                    edge(
                        "scope-member",
                        DIRECTORY_RELATION,
                        "scope",
                        "member",
                        "member",
                        Default::default(),
                    ),
                ],
            )
            .await
            .unwrap();
        Self {
            file: result.created_items["file"].clone(),
            member: result.created_items["member"].clone(),
            binding: result.created_edges["binding"].clone(),
            scope_root: result.created_items["scope"].clone(),
            scope_edge: result.created_edges["scope-member"].clone(),
        }
    }

    fn scope(&self) -> ItemQueryScope {
        ItemQueryScope::Reachable {
            root: self.scope_root.clone(),
            relation: DIRECTORY_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        }
    }

    async fn hit(&self, library: &Library, text: &str, scope: ItemQueryScope, name: &str) {
        let page = library
            .catalog()
            .search(SearchRequest {
                scope,
                limit: 1,
                ..request(text)
            })
            .await
            .unwrap();
        assert_eq!(page.total, 1, "{text}: {:?}", page.hits);
        assert_eq!(page.hits.len(), 1);
        assert_eq!(page.next, None);
        assert_eq!(page.hits[0].kind, SearchKind::File);
        assert_eq!(page.hits[0].field, SearchField::FileName);
        assert_eq!(page.hits[0].item_id, self.file);
        assert_eq!(page.hits[0].snippet, name);
    }

    async fn no_hit(&self, library: &Library, text: &str, scope: ItemQueryScope) {
        let page = library
            .catalog()
            .search(SearchRequest {
                scope,
                ..request(text)
            })
            .await
            .unwrap();
        assert_eq!(page.total, 0, "{text}: {:?}", page.hits);
        assert!(page.hits.is_empty());
        assert_eq!(page.next, None);
    }

    async fn visible_names(&self, library: &Library) {
        self.hit(library, "springnote", ItemQueryScope::All, PRIMARY)
            .await;
        self.hit(library, "vintage", ItemQueryScope::All, ALIAS)
            .await;
        self.hit(library, ALIAS, self.scope(), ALIAS).await;
    }

    async fn hidden_names(&self, library: &Library) {
        self.no_hit(library, "springnote", ItemQueryScope::All)
            .await;
        self.no_hit(library, "vintage", ItemQueryScope::All).await;
        self.hit(library, "shared aurora", ItemQueryScope::All, SIBLING)
            .await;
    }

    // Apply the same owner-only visibility tags as a managed delete or restore
    // of a member with another live binding to the shared File.
    async fn set_hidden(&self, owner: &Owner, library: &Library, hidden: bool) {
        let space = library.space();
        let binding = self.binding.clone();
        let member = self.member.clone();
        owner
            .storage(move |store| {
                Box::pin(async move {
                    let tx = store.connection().begin().await.unwrap();
                    let receipt = store
                        .item_mutate_in_transaction(
                            &tx,
                            &space,
                            if hidden {
                                "trash-date-member"
                            } else {
                                "restore-date-member"
                            },
                            None,
                            &[
                                ItemMutation::SetManagedEdgeHidden {
                                    edge_id: binding.clone(),
                                    tag: binding,
                                    hidden,
                                },
                                ItemMutation::SetManagedItemHidden {
                                    item: ItemRef::Id(member.clone()),
                                    tag: member,
                                    hidden,
                                },
                            ],
                        )
                        .await
                        .unwrap()
                        .receipt;
                    assert!(receipt.applied && receipt.durable);
                    tx.commit().await.unwrap();
                    Ok(())
                })
            })
            .await
            .unwrap();
        owner.notify_storage_changed().await.unwrap();
    }

    pub(super) async fn hide_and_verify(&self, owner: &std::sync::Arc<Owner>) {
        let library = Library::local(owner.clone(), SPACE);
        self.visible_names(&library).await;
        self.no_hit(&library, "shared aurora", self.scope()).await;
        library
            .apply(
                "revoke-member".into(),
                None,
                vec![ItemMutation::Unlink {
                    edge_id: self.scope_edge.clone(),
                }],
            )
            .await
            .unwrap();
        self.no_hit(&library, ALIAS, self.scope()).await;
        self.hit(&library, "vintage", ItemQueryScope::All, ALIAS)
            .await;
        library
            .apply(
                "grant-member".into(),
                None,
                vec![ItemMutation::RestoreEdge {
                    edge_id: self.scope_edge.clone(),
                }],
            )
            .await
            .unwrap();
        self.set_hidden(owner, &library, true).await;
        self.hidden_names(&library).await;
        library.catalog().rebuild_search().await.unwrap();
        self.hidden_names(&library).await;
    }

    pub(super) async fn restore_and_verify(&self, owner: &std::sync::Arc<Owner>) {
        let library = Library::local(owner.clone(), SPACE);
        self.hidden_names(&library).await;
        self.set_hidden(owner, &library, false).await;
        self.visible_names(&library).await;
        library.catalog().rebuild_search().await.unwrap();
        self.visible_names(&library).await;
    }
}
