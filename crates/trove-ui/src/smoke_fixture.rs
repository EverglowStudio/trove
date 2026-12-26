//! Synthetic catalog metadata only. No real files, accounts, or remote services.
use std::collections::BTreeMap;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CONFIRMED_PROPERTY, FILE_TYPE,
        WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{IS_PREFERRED, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, SOURCE_PROVIDER, TimeField},
    },
};

pub async fn seed(library: &Library) -> Result<String, String> {
    let mut works = BTreeMap::new();
    for (i, title) in ["Sunset 01", "Sunset 02", "Sunset 03", "Forest 01"]
        .into_iter()
        .enumerate()
    {
        let mut muts = vec![ItemMutation::Create {
            temp_id: "w".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
            title: title.to_owned(),
            properties: [(SOURCE_PROVIDER.into(), "fixture".into())].into(),
            file: None,
        }];
        let fname = format!("sol-{i:03}.jpg");
        let hash = blake3::hash(fname.as_bytes()).to_hex().to_string();
        muts.push(ItemMutation::Create {
            temp_id: "a".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: fname.clone(),
            properties: [
                (MEDIA_KIND.into(), "image".into()),
                (MEDIA_MIME.into(), "image/jpeg".into()),
                (MEDIA_ROLE.into(), "primary".into()),
                (
                    TimeField::LatestImport.property().into(),
                    (1_760_000_000_000i64 + i as i64).into(),
                ),
            ]
            .into(),
            file: None,
        });
        muts.push(ItemMutation::Create {
            temp_id: "f".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: fname,
            properties: Default::default(),
            file: Some(ItemFile {
                hash,
                size: 2048,
                media_type: "image/jpeg".into(),
            }),
        });
        muts.push(ItemMutation::Link {
            temp_id: "wa".into(),
            parent: ItemRef::Temp("w".into()),
            child: ItemRef::Temp("a".into()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
            order: ItemOrderTarget::End,
        });
        muts.push(ItemMutation::Link {
            temp_id: "af".into(),
            parent: ItemRef::Temp("a".into()),
            child: ItemRef::Temp("f".into()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (CONFIRMED_PROPERTY.into(), true.into()),
                (IS_PREFERRED.into(), true.into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
        let res = library
            .apply(uuid::Uuid::now_v7().to_string(), None, muts)
            .await
            .map_err(|e| e.to_string())?;
        if !res.receipt.applied || !res.receipt.durable {
            return Err("fixture write was not durable".into());
        }
        works.insert(
            title,
            res.created_items
                .get("w")
                .ok_or("missing fixture id")?
                .clone(),
        );
    }
    library
        .catalog()
        .warm_search()
        .await
        .map_err(|e| e.to_string())?;
    Ok(serde_json::json!({"works": works}).to_string())
}
