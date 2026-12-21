use super::{Result, WORKSPACE};
use std::{fs::File, path::Path, process::Command};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef, Library, catalog::FILE_TYPE,
};
use trove_host::TroveHost;
use weft_core::{
    client::Client,
    items::{DIRECTORY_RELATION, DIRECTORY_TYPE},
};

pub const COLORS: [[u8; 4]; 4] = [
    [255, 0, 0, 255],
    [0, 255, 0, 255],
    [0, 0, 255, 255],
    [255, 255, 0, 255],
];

pub struct Items {
    pub folder: String,
    pub aliases: String,
    pub image: String,
    pub video: String,
}

fn quadrants(path: &Path) -> Result<()> {
    let (w, h) = (2048, 1536);
    let mut encoder = png::Encoder::new(File::create(path)?, w, h);
    encoder.set_color(png::ColorType::Rgba);
    encoder.set_depth(png::BitDepth::Eight);
    let mut writer = encoder.write_header()?;
    let pixels: Vec<_> = (0..w * h)
        .flat_map(|i| COLORS[(2 * (i / w >= h / 2) as usize) + (i % w >= w / 2) as usize])
        .collect();
    writer.write_image_data(&pixels)?;
    writer.finish()?;
    Ok(())
}

fn tracks(path: &Path, ffmpeg: &Path) -> Result<()> {
    // At 16 kHz the 13 AAC tracks and video stay below the worker's 16,384 packet limit.
    let mut cmd = Command::new(ffmpeg);
    cmd.args([
        "-nostdin",
        "-loglevel",
        "error",
        "-f",
        "lavfi",
        "-i",
        "testsrc2=size=640x360:rate=24",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440:sample_rate=16000",
        "-map",
        "0:v",
    ]);
    for _ in 0..13 {
        cmd.args(["-map", "1:a"]);
    }
    if !cmd
        .args([
            "-t",
            "26",
            "-c:v",
            "libx264",
            "-threads:v",
            "2",
            "-preset",
            "veryfast",
            "-g",
            "24",
            "-c:a",
            "aac",
            "-b:a",
            "48k",
        ])
        .arg(path)
        .status()?
        .success()
    {
        return Err("failed to generate fourteen-track MKV".into());
    }
    Ok(())
}

pub async fn seed(host: &TroveHost, root: &Path, ffmpeg: &Path) -> Result<Items> {
    quadrants(&root.join("image.png"))?;
    tracks(&root.join("video.mkv"), ffmpeg)?;
    let owner = host.files().owner();
    let client = Client::direct(owner.clone());
    let library = Library::new(client.clone(), WORKSPACE);
    let mut changes = Vec::new();
    for folder in ["Pictures", "Aliases"] {
        changes.push(ItemMutation::Create {
            temp_id: folder.into(),
            kind: ItemContentKind::Metadata,
            types: vec![DIRECTORY_TYPE.into()],
            title: folder.into(),
            properties: Default::default(),
            file: None,
        });
    }
    for (id, name, mime) in [
        ("image", "image.png", "image/png"),
        ("video", "video.mkv", "video/x-matroska"),
    ] {
        let blob = owner.files()?.import_file(root.join(name)).await?;
        changes.push(ItemMutation::Create {
            temp_id: id.into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: name.into(),
            properties: Default::default(),
            file: Some(ItemFile {
                hash: blob.hash,
                size: blob.size,
                media_type: mime.into(),
            }),
        });
    }
    // Item-only opens require a unique match. Keep the four aliases on a separate page.
    for index in 0..=4 {
        changes.push(ItemMutation::Link {
            relation: DIRECTORY_RELATION.into(),
            types: vec![],
            temp_id: format!("edge-{index}"),
            parent: ItemRef::Temp(if index == 0 { "Pictures" } else { "Aliases" }.into()),
            child: ItemRef::Temp("image".into()),
            name: format!("image-{index}.png"),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }
    let ids = library
        .apply("m13-seed".into(), None, changes)
        .await?
        .created_items;
    for id in ["image", "video"] {
        owner
            .item_mark_local_ready(library.space(), ids[id].clone())
            .await?;
    }
    client.close().await;
    Ok(Items {
        folder: ids["Pictures"].clone(),
        aliases: ids["Aliases"].clone(),
        image: ids["image"].clone(),
        video: ids["video"].clone(),
    })
}
