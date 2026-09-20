use weft_core::{
    client::Client,
    items::{
        GetItemFragment, ItemSpaceKey, MAX_ITEM_FRAGMENT_CHUNK_BYTES, PageItems,
        ReceiveItemFragment, ReceiveItemManifest, RecoverItems,
    },
};

pub async fn sync_organization(source: &Client, target: &Client, space: &ItemSpaceKey) {
    let mut after = 0;
    let mut epoch = None;
    loop {
        let page = source
            .item_page(PageItems {
                space: space.clone(),
                epoch: epoch.clone(),
                after,
                limit: 64,
            })
            .await
            .unwrap();
        epoch = Some(page.state.epoch.clone());
        if page.entries.is_empty() {
            assert_eq!(after, page.state.head);
            assert!(!page.has_more);
            break;
        }
        assert!(page.through > after);
        let mut receipts = Vec::with_capacity(page.entries.len());
        for batch in &page.entries {
            assert_eq!(batch.sequence, after + 1);
            let accepted = target
                .item_receive_manifest(ReceiveItemManifest {
                    space: space.clone(),
                    manifest: batch.manifest.clone(),
                })
                .await
                .unwrap();
            assert_eq!(accepted.receipts.len(), 1);
            assert_eq!(accepted.receipts[0].batch_id, batch.batch_id);
            let mut receipt = accepted.receipts[0].clone();
            for part in &batch.manifest.parts {
                for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
                    let chunk = source
                        .item_fragment(GetItemFragment {
                            space: space.clone(),
                            batch_id: batch.batch_id.clone(),
                            doc_id: part.doc_id.clone(),
                            offset,
                        })
                        .await
                        .unwrap()
                        .expect("source fragment must be persisted");
                    assert_eq!(chunk.hash, part.hash);
                    assert_eq!(chunk.total_bytes, part.bytes);
                    let ack = target
                        .item_receive_fragment(ReceiveItemFragment {
                            space: space.clone(),
                            chunk,
                        })
                        .await
                        .unwrap();
                    assert!(ack.durable);
                    assert_eq!(ack.batch_id, batch.batch_id);
                    assert_eq!(ack.doc_id, part.doc_id);
                    assert_eq!(ack.offset, offset);
                    receipt = ack.operation.expect("the manifest is persisted");
                }
            }
            assert!(receipt.durable);
            assert_eq!(receipt.batch_id, batch.batch_id);
            receipts.push(receipt);
            after = batch.sequence;
        }
        assert_eq!(receipts.len(), page.entries.len());
        assert!(receipts.iter().all(|receipt| receipt.durable));
        assert_eq!(after, page.through);
        if !page.has_more {
            assert_eq!(after, page.state.head);
            break;
        }
    }
    target
        .item_recover(RecoverItems {
            space: space.clone(),
            limit: 128,
        })
        .await
        .unwrap();
}
