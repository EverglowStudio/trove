//! Deterministic workload shared by the native/PG and OPFS search probes.
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef, Library,
    catalog::{ExternalId, PERSON_TYPE, Record, TAG_TYPE, WORK_TYPE, record_mutation},
};
use weft_core::{
    ConnectError,
    items::{DIRECTORY_RELATION, DIRECTORY_TYPE},
};

pub const CORPUS_VERSION: u32 = 2;
pub const TARGET_ITEMS: u32 = 1_000_000;
const BATCH: u32 = 768;
const FOLDERS: usize = 32;
pub const FIXED_ITEMS: u32 = FOLDERS as u32 + 3;
const TITLES: [&str; 8] = [
    "城市纪录",
    "音乐雨景",
    "森林留影",
    "铁路沿线",
    "Field archive",
    "Studio recording",
    "城市 documentary",
    "Alpine 远足",
];

fn record(
    temp: &str,
    kind: &str,
    title: String,
    number: Option<String>,
) -> Result<ItemMutation, ConnectError> {
    record_mutation(
        temp.into(),
        Record {
            type_id: kind.into(),
            title,
            external_id: number.map(|value| ExternalId {
                namespace: "search-benchmark.public".into(),
                value,
            }),
            properties: Default::default(),
        },
    )
}

fn item(
    temp: &str,
    kind: ItemContentKind,
    types: Vec<String>,
    title: String,
    file: Option<ItemFile>,
) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind,
        types,
        title,
        properties: Default::default(),
        file,
    }
}

fn link(temp: &str, parent: ItemRef, child: &str, name: String) -> ItemMutation {
    ItemMutation::Link {
        temp_id: temp.into(),
        parent,
        child: ItemRef::Temp(child.into()),
        relation: DIRECTORY_RELATION.into(),
        types: Vec::new(),
        name,
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}

/// IDs are assigned once by the graph API. The command identity pins the
/// corpus and preserves already committed batches after an interrupted seed.
pub async fn seed(library: &Library, rows: u32) -> Result<(), ConnectError> {
    if !(TITLES.len() as u32..=TARGET_ITEMS).contains(&rows) {
        return Err(ConnectError::invalid_argument(
            "invalid benchmark corpus size",
        ));
    }
    library.catalog().initialize().await?;
    let mut root_links = Vec::with_capacity(FOLDERS);
    let mut roots = vec![
        item(
            "root",
            ItemContentKind::Metadata,
            vec![DIRECTORY_TYPE.into()],
            format!("媒体样本 ({rows})"),
            None,
        ),
        record(
            "anchor",
            WORK_TYPE,
            "重庆夜景".into(),
            Some("AB-012".into()),
        )?,
        record("mass", WORK_TYPE, "重量测量".into(), Some("AB-120".into()))?,
    ];
    for index in 0..FOLDERS {
        let id = format!("folder-{index}");
        let title = format!("租借资料 {index:02}");
        roots.push(item(
            &id,
            ItemContentKind::Metadata,
            vec![DIRECTORY_TYPE.into()],
            title.clone(),
            None,
        ));
        root_links.push(link(
            &format!("entry-{index}"),
            ItemRef::Temp("root".into()),
            &id,
            title,
        ));
    }
    roots.extend(root_links);
    let roots = library
        .apply(
            format!("catalog-search:v{CORPUS_VERSION}:root"),
            None,
            roots,
        )
        .await?;
    let parents: Vec<_> = (0..FOLDERS)
        .map(|index| roots.created_items[&format!("folder-{index}")].clone())
        .collect();
    for start in (0..rows).step_by(BATCH as usize) {
        let mut batch = Vec::new();
        let mut links = Vec::new();
        for row in start..(start + BATCH).min(rows) {
            let id = format!("row-{row}");
            let number = format!("QS{row:07}");
            let title = format!("{} {number}", TITLES[row as usize % TITLES.len()]);
            let parent = || ItemRef::Id(parents[(row as usize / TITLES.len()) % FOLDERS].clone());
            match row % 20 {
                0 => {
                    batch.push(item(
                        &id,
                        ItemContentKind::Metadata,
                        vec![DIRECTORY_TYPE.into()],
                        title.clone(),
                        None,
                    ));
                    links.push(link(&format!("edge-{row}"), parent(), &id, title));
                }
                1..=3 => {
                    let name = format!("{title}.mp4");
                    let file = ItemFile {
                        hash: blake3::hash(id.as_bytes()).to_hex().to_string(),
                        size: 1024,
                        media_type: "video/mp4".into(),
                    };
                    batch.push(item(
                        &id,
                        ItemContentKind::File,
                        Vec::new(),
                        name.clone(),
                        Some(file),
                    ));
                    links.push(link(&format!("edge-{row}"), parent(), &id, name));
                }
                4 => batch.push(record(&id, PERSON_TYPE, title, Some(number))?),
                5 => batch.push(record(&id, TAG_TYPE, title, Some(number))?),
                _ => batch.push(record(&id, WORK_TYPE, title, Some(number))?),
            }
        }
        // A full batch fits the graph command limit with all of its entries.
        // Contiguous creates and appends use the graph's bulk projection path.
        batch.extend(links);
        let result = library
            .apply(
                format!("catalog-search:v{CORPUS_VERSION}:rows:{rows}:{start}"),
                None,
                batch,
            )
            .await?;
        if !result.receipt.applied || !result.receipt.durable {
            return Err(ConnectError::internal(
                "benchmark source batch was not committed",
            ));
        }
    }
    Ok(())
}
