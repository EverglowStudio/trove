//! Explicit Work edits and approved NFO bytes. No paths or plugin grants cross this API.
use super::{LibraryError, TroveMediaBrowser, TroveOnlinePlayback};
use trove_core::library::{
    catalog::facts,
    media::{MediaCredits, MediaMetadata, MetadataField, MetadataOrigin, MetadataPriority},
};

#[derive(Clone, Copy)]
#[cfg_attr(feature = "native-file-bindings", derive(uniffi::Enum))]
pub enum MediaMetadataField {
    Title,
    Summary,
}

impl From<MediaMetadataField> for MetadataField {
    fn from(field: MediaMetadataField) -> Self {
        match field {
            MediaMetadataField::Title => Self::Title,
            MediaMetadataField::Summary => Self::Summary,
        }
    }
}

#[derive(Clone)]
#[cfg_attr(feature = "native-file-bindings", derive(uniffi::Record))]
pub struct MediaMetadataValue {
    pub value: Option<String>,
    pub provider: Option<String>,
    pub revision: Option<String>,
    pub command_id: Option<String>,
    pub locked: bool,
}

impl MediaMetadataValue {
    fn new(value: Option<String>, origin: Option<MetadataOrigin>, locked: bool) -> Self {
        Self {
            value,
            provider: origin.as_ref().map(|o| o.provider.clone()),
            revision: origin.as_ref().map(|o| o.revision.clone()),
            command_id: origin.map(|o| o.command_id),
            locked,
        }
    }
}

#[derive(Clone)]
#[cfg_attr(feature = "native-file-bindings", derive(uniffi::Record))]
pub struct MediaMetadataState {
    pub title: MediaMetadataValue,
    pub summary: MediaMetadataValue,
}

#[derive(Clone)]
#[cfg_attr(feature = "native-file-bindings", derive(uniffi::Record))]
pub struct MediaNfoPreview {
    pub title: Option<String>,
    pub summary: Option<String>,
    pub revision: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "native-file-bindings", derive(uniffi::Record))]
pub struct MediaMetadataPriority {
    pub title: Vec<String>,
    pub summary: Vec<String>,
}

#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveMediaBrowser {
    pub async fn metadata_priority(&self) -> Result<MediaMetadataPriority, LibraryError> {
        let owner = self.clone();
        super::catalog_task(move || async move {
            let _admission = owner.authority.enter().await?;
            let library = owner.library.core_library().0;
            let media = library.media();
            media.initialize().await?;
            let MetadataPriority { title, summary } = media.metadata_priority().await?;
            Ok(MediaMetadataPriority { title, summary })
        })
        .await
    }

    pub async fn set_metadata_priority(
        &self,
        priority: MediaMetadataPriority,
    ) -> Result<(), LibraryError> {
        let owner = self.clone();
        super::catalog_task(move || async move {
            let _admission = owner.authority.enter().await?;
            let library = owner.library.core_library().0;
            let media = library.media();
            media.initialize().await?;
            media
                .set_metadata_priority(&MetadataPriority {
                    title: priority.title,
                    summary: priority.summary,
                })
                .await?;
            Ok(())
        })
        .await
    }
}

impl TroveOnlinePlayback {
    fn metadata_work(&self) -> Result<&str, LibraryError> {
        self.work.as_deref().ok_or(LibraryError::Unsupported)
    }
}

#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveOnlinePlayback {
    pub async fn metadata_state(&self) -> Result<MediaMetadataState, LibraryError> {
        let owner = self.clone();
        super::catalog_task(move || async move {
            let _admission = owner.authority.enter().await?;
            let library = owner.library.core_library().0;
            let item = library.catalog().get(owner.metadata_work()?.into()).await?;
            let credits = MediaCredits::from_work(&item)?;
            let locks = facts::read_locked_fields(&item);
            let summary = item
                .properties
                .get(facts::SUMMARY_PROPERTY)
                .and_then(|v| v.as_str())
                .map(str::to_owned);
            Ok(MediaMetadataState {
                title: MediaMetadataValue::new(
                    Some(item.summary.title),
                    credits.title,
                    facts::is_field_locked(&locks, "title"),
                ),
                summary: MediaMetadataValue::new(
                    summary,
                    credits.summary,
                    facts::is_field_locked(&locks, "summary"),
                ),
            })
        })
        .await
    }

    /// A missing value updates only the lock. A supplied value is an explicit manual edit.
    pub async fn edit_metadata(
        &self,
        field: MediaMetadataField,
        value: Option<String>,
        locked: bool,
    ) -> Result<(), LibraryError> {
        let owner = self.clone();
        super::catalog_task(move || async move {
            let _admission = owner.authority.enter().await?;
            let library = owner.library.core_library().0;
            library
                .media()
                .edit_metadata_field(owner.metadata_work()?, field.into(), value, locked)
                .await?;
            Ok(())
        })
        .await
    }

    pub fn preview_nfo(&self, bytes: Vec<u8>) -> Result<MediaNfoPreview, LibraryError> {
        self.metadata_work()?;
        let candidate = MediaMetadata::from_nfo(&bytes)?;
        Ok(MediaNfoPreview {
            title: candidate.title,
            summary: candidate.summary,
            revision: candidate.revision,
        })
    }

    /// Reparse the approved bytes. Never trust caller-provided preview fields.
    pub async fn apply_nfo(&self, bytes: Vec<u8>) -> Result<bool, LibraryError> {
        let owner = self.clone();
        super::catalog_task(move || async move {
            let _admission = owner.authority.enter().await?;
            let work = owner.metadata_work()?;
            let candidate = MediaMetadata::from_nfo(&bytes)?;
            let library = owner.library.core_library().0;
            Ok(library
                .media()
                .apply_library_metadata(work, &[candidate])
                .await?
                .changed)
        })
        .await
    }

    pub async fn undo_metadata(
        &self,
        field: MediaMetadataField,
        command_id: String,
    ) -> Result<bool, LibraryError> {
        let owner = self.clone();
        super::catalog_task(move || async move {
            let _admission = owner.authority.enter().await?;
            let library = owner.library.core_library().0;
            Ok(library
                .media()
                .undo_metadata_field(owner.metadata_work()?, &command_id, field.into())
                .await?)
        })
        .await
    }
}
