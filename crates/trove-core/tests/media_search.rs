#![cfg(not(target_arch = "wasm32"))]

use trove_core::library::{
    Library,
    catalog::{
        projection::WorkMetadataPatch,
        search::{SearchField, SearchKind, SearchMatch},
    },
    media::MediaSource,
};
use weft_core::{ErrorCode, service::Owner};

#[tokio::test]
async fn public_search_terms_preserve_the_work_and_honor_locks() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "media-search");
    let media = library.media();
    media.initialize().await.unwrap();
    let src = MediaSource {
        instance: "demo.library".into(),
        work: "public-7788".into(),
        season: "s1".into(),
        episode: "1".into(),
        cut: "main".into(),
        source: "movie".into(),
        revision: "v1".into(),
    };
    let binding = media.register(&src, "潮汐档案").await.unwrap();
    let id = &binding.work_id;
    assert!(
        media
            .search("ark041", String::new())
            .await
            .unwrap()
            .hits
            .is_empty()
    );
    media
        .add_search_terms(id, &["月光记录".into()], &["ARK-041".into()])
        .await
        .unwrap();
    media
        .add_search_terms(id, &["月光记录".into()], &["ARK-041".into()])
        .await
        .unwrap();
    for (query, field) in [
        ("潮汐", SearchField::Title),
        ("月光", SearchField::Alias),
        ("ａｒｋ＿０４１", SearchField::Alias),
        ("public7788", SearchField::PublicIdentifier),
    ] {
        let page = media.search(query, String::new()).await.unwrap();
        assert_eq!(page.total, 1, "{query}");
        assert_eq!(page.hits[0].item_id, *id);
        assert_eq!(page.hits[0].kind, SearchKind::Work);
        assert_eq!(page.hits[0].field, field);
        if query.starts_with('ａ') {
            assert_eq!(page.hits[0].matched_as, SearchMatch::Identifier);
        }
    }
    assert_eq!(media.register(&src, "Other").await.unwrap(), binding);
    assert!(
        media
            .add_search_terms(id, &[], &["https://media.example/link".into()])
            .await
            .is_err()
    );
    library
        .catalog()
        .patch_work_metadata(
            id,
            &WorkMetadataPatch {
                lock_fields: vec!["aliases".into()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    let report = media
        .add_search_terms(id, &["suppressed".into()], &["ZZZ-962".into()])
        .await
        .unwrap();
    assert!(report.skipped_locked_fields.contains(&"aliases".into()));
    assert_eq!(
        media.search("ZZZ962", String::new()).await.unwrap().total,
        0
    );
    assert_eq!(
        media.search("ARK041", String::new()).await.unwrap().total,
        1
    );
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn work_cursor_is_bound_to_search_and_graph_revision() {
    use trove_core::library::catalog::{PERSON_TYPE, Record, WORK_TYPE, record_mutation};
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "search-page");
    let media = library.media();
    media.initialize().await.unwrap();
    let seed = (0..43)
        .map(|n| {
            record_mutation(
                n.to_string(),
                Record {
                    type_id: if n == 42 { PERSON_TYPE } else { WORK_TYPE }.into(),
                    title: format!("Harbormoon {n}"),
                    external_id: None,
                    properties: Default::default(),
                },
            )
            .unwrap()
        })
        .collect();
    library.apply("seed".into(), None, seed).await.unwrap();
    let page = media.search("harbormoon", String::new()).await.unwrap();
    assert_eq!(page.total, 42);
    assert_eq!(page.hits.len(), 40);
    let cursor = page.next.unwrap();
    let tail = media.search("harbormoon", cursor.clone()).await.unwrap();
    assert_eq!(tail.hits.len(), 2);
    assert!(tail.next.is_none());
    assert!(
        tail.hits
            .iter()
            .all(|hit| !page.hits.iter().any(|first| first.item_id == hit.item_id))
    );
    assert!(media.search("another", cursor.clone()).await.is_err());
    media
        .add_search_terms(&page.hits[0].item_id, &["another".into()], &[])
        .await
        .unwrap();
    assert_eq!(
        media.search("harbormoon", cursor).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    drop(library);
    owner.close().await.unwrap();
}
