//! Opt-in fixture creation. After provisioning, the normal Library owns all commands and streams.
use super::{LIBRARY_PAGE_SIZE, LibraryError, TroveLibrary};
#[cfg(unix)]
use std::sync::Arc;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef, Library,
};
use weft_core::{
    client::Client,
    items::{DIRECTORY_RELATION, DIRECTORY_TYPE},
};

#[cfg(target_arch = "wasm32")]
mod opfs;
#[cfg(target_arch = "wasm32")]
pub(super) use opfs::{open, source};

const WORKSPACE: &str = "library-example";
const IMAGE: &str = "Palette.png";
type Result<T> = std::result::Result<T, LibraryError>;

fn png() -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut encoder = png::Encoder::new(&mut bytes, 2, 2);
    encoder.set_color(png::ColorType::Rgb);
    let mut writer = encoder.write_header().map_err(|_| LibraryError::Media)?;
    writer
        .write_image_data(&[255, 0, 0, 0, 255, 0, 0, 0, 255, 255, 255, 0])
        .map_err(|_| LibraryError::Media)?;
    writer.finish().map_err(|_| LibraryError::Media)?;
    Ok(bytes)
}

async fn seed(library: &Library, file: ItemFile) -> Result<String> {
    let mut items = Vec::new();
    for name in ["Pages", "Pictures"] {
        items.push(ItemMutation::Create {
            temp_id: name.into(),
            kind: ItemContentKind::Metadata,
            types: vec![DIRECTORY_TYPE.into()],
            title: name.into(),
            properties: Default::default(),
            file: None,
        });
    }
    let mut child = |parent: &str, name: String, kind, file| {
        items.push(ItemMutation::Create {
            temp_id: name.clone(),
            kind,
            types: Vec::new(),
            title: name.clone(),
            properties: Default::default(),
            file,
        });
        items.push(ItemMutation::Link {
            temp_id: format!("link-{name}"),
            parent: ItemRef::Temp(parent.into()),
            child: ItemRef::Temp(name.clone()),
            relation: DIRECTORY_RELATION.into(),
            types: Vec::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
            name,
        });
    };
    for index in 1..=LIBRARY_PAGE_SIZE + 1 {
        child(
            "Pages",
            format!("Page-{index:02}"),
            ItemContentKind::Text,
            None,
        );
    }
    child("Pictures", IMAGE.into(), ItemContentKind::File, Some(file));
    let result = library.apply("seed-library".into(), None, items).await?;
    if !result.receipt.durable || !result.receipt.applied {
        return Err(LibraryError::Storage);
    }
    result
        .created_items
        .get(IMAGE)
        .cloned()
        .ok_or(LibraryError::Integrity)
}

#[cfg(unix)]
pub(super) async fn open(root: String, create: bool) -> Result<Arc<TroveLibrary>> {
    use super::{LibraryLocation, native};
    use std::{io::Write, path::Path};
    use trove_host::TroveHost;
    use weft_core::items::LocalFileStatus;

    if !Path::new(&root).is_absolute() {
        return Err(LibraryError::InvalidInput);
    }
    if !create {
        return TroveLibrary::open_existing(root, WORKSPACE.into(), LibraryLocation::Local).await;
    }
    let host = TroveHost::initialize(native::config(root))
        .await
        .map_err(|_| LibraryError::Host)?;
    let owner = host.files().owner();
    let client = Client::direct(owner.clone());
    let result = async {
        let directory = host.files().root().to_owned();
        let source = tokio::task::spawn_blocking(move || {
            let mut file =
                tempfile::NamedTempFile::new_in(directory).map_err(|_| LibraryError::Storage)?;
            file.write_all(&png()?).map_err(|_| LibraryError::Storage)?;
            Ok::<_, LibraryError>(file)
        })
        .await
        .map_err(|_| LibraryError::Worker)??;
        let manifest = host
            .files()
            .files()
            .import_file(source.path())
            .await
            .map_err(|_| LibraryError::Storage)?;
        let library = Library::new(client.clone(), WORKSPACE);
        let file = ItemFile {
            hash: manifest.hash.clone(),
            size: manifest.size,
            media_type: "image/png".into(),
        };
        let item = seed(&library, file).await?;
        let ready = owner
            .item_mark_local_ready(library.space(), item.clone())
            .await?;
        if ready.item_id != item
            || ready.status != LocalFileStatus::Ready
            || ready.hash != manifest.hash
            || ready.verified_bytes != manifest.size
        {
            return Err(LibraryError::Integrity);
        }
        Ok(())
    }
    .await;
    if !client.close().await || result.is_err() {
        host.close().await.map_err(|_| LibraryError::Host)?;
        return Err(result.err().unwrap_or(LibraryError::Worker));
    }
    native::assemble(
        native::Host::Owned(host),
        WORKSPACE.into(),
        LibraryLocation::Local,
    )
    .await
}
