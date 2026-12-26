//! An explicit search discloses only the selected key to the selected instance.
use super::{
    LibraryError, MediaAuthority, TroveMediaBrowser, TroveOnlinePlayback, host, title_key,
};
use futures::{StreamExt, TryStreamExt, stream};
use std::{collections::BTreeSet, sync::Arc};
use trove_core::library::media::MediaMetadata;

#[derive(Clone)]
#[cfg_attr(feature = "native-file-bindings", derive(uniffi::Enum))]
pub enum MediaMetadataQuery {
    Title { text: String },
    PublicPage { address: String },
    External { provider: String, key: String },
    Release { code: String },
    Fingerprint { algorithm: String, digest: String },
}

impl From<&str> for MediaMetadataQuery {
    fn from(text: &str) -> Self {
        Self::Title { text: text.into() }
    }
}

impl MediaMetadataQuery {
    fn checked(self) -> Result<host::MetadataLookupKey, LibraryError> {
        fn identifier(value: &str) -> bool {
            !value.is_empty()
                && value.len() <= 192
                && value
                    .chars()
                    .all(|c| c.is_alphanumeric() || ".-_:".contains(c))
        }
        use host::MetadataLookupKey as Key;
        match self {
            Self::Title { text } => title_key(text),
            Self::PublicPage { address } => Ok(Key::Url { url: address }),
            Self::External { provider, key } if identifier(&provider) && identifier(&key) => {
                Ok(Key::CanonicalExternalId { provider, key })
            }
            Self::Release { code } if identifier(&code) => {
                Ok(Key::ReleaseCode { code, hints: None })
            }
            Self::Fingerprint { algorithm, digest }
                if identifier(&algorithm)
                    && (16..=128).contains(&digest.len())
                    && digest.len().is_multiple_of(2)
                    && digest.bytes().all(|b| b.is_ascii_hexdigit()) =>
            {
                Ok(Key::ContentHash { algorithm, digest })
            }
            _ => Err(LibraryError::InvalidInput),
        }
    }
}

#[cfg_attr(feature = "native-file-bindings", derive(uniffi::Object))]
pub struct TroveMediaCandidate {
    authority: Arc<MediaAuthority>,
    provider: Arc<host::Source>,
    version: String,
    candidate: host::Candidate,
}

#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveMediaCandidate {
    pub fn provider_id(&self) -> String {
        self.provider.id().to_owned()
    }
    pub fn title(&self) -> String {
        self.candidate.title.clone()
    }
    pub fn summary(&self) -> Option<String> {
        self.candidate.summary.clone()
    }
    pub fn external_id(&self) -> String {
        self.candidate.id.clone()
    }
    pub fn year(&self) -> Option<u16> {
        self.candidate.year
    }
}

#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveMediaBrowser {
    pub async fn lookup(
        &self,
        id: String,
        query: MediaMetadataQuery,
    ) -> Result<Vec<Arc<TroveMediaCandidate>>, LibraryError> {
        let (source, version) = {
            let b = self.lock();
            if b.closed {
                return Err(LibraryError::Closed);
            }
            let plugin = b.installed.get(&id).ok_or(LibraryError::NotFound)?;
            (plugin.source.clone(), plugin.info.digest.clone())
        };
        let rows = source.lookup(query.checked()?).await?;
        Ok(rows
            .into_iter()
            .map(|candidate| {
                Arc::new(TroveMediaCandidate {
                    authority: self.authority.clone(),
                    provider: source.clone(),
                    version: version.clone(),
                    candidate,
                })
            })
            .collect())
    }

    /// Called after the user selects the exact instances that may receive this title.
    /// Any ambiguity requires a separate manual search. No Item is written here.
    pub async fn lookup_group(
        &self,
        instances: Vec<String>,
        title: String,
    ) -> Result<Vec<Arc<TroveMediaCandidate>>, LibraryError> {
        if instances.is_empty() || instances.len() > 8 {
            return Err(LibraryError::InvalidInput);
        }
        {
            let b = self.lock();
            let mut seen = BTreeSet::new();
            for key in &instances {
                let p = b.installed.get(key).ok_or(LibraryError::NotFound)?;
                if !seen.insert(&p.info.id)
                    || !p.info.capabilities.iter().any(|c| c == "lookupMetadata")
                {
                    return Err(LibraryError::InvalidInput);
                }
            }
        }
        let results: Vec<_> = stream::iter(instances)
            .map(|key| self.lookup(key, title.as_str().into()))
            .buffered(3)
            .try_collect()
            .await?;
        if results.iter().any(|rows| rows.len() > 1) {
            return Err(LibraryError::InvalidInput);
        }
        Ok(results.into_iter().flatten().collect())
    }
}

#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveOnlinePlayback {
    /// Apply only the confirmed candidates under the library's current field
    /// priorities and locks. A candidate from another library or browser is invalid.
    pub async fn accept(
        &self,
        candidates: Vec<Arc<TroveMediaCandidate>>,
    ) -> Result<bool, LibraryError> {
        let owner = self.clone();
        super::catalog_task(move || async move {
            let _admission = owner.authority.enter().await?;
            if candidates.is_empty() || candidates.len() > 8 {
                return Err(LibraryError::InvalidInput);
            }
            let mut patches = Vec::with_capacity(candidates.len());
            for row in candidates {
                if !Arc::ptr_eq(&row.authority, &owner.authority) || !row.provider.is_active() {
                    return Err(LibraryError::Cancelled);
                }
                patches.push(MediaMetadata {
                    provider: row.provider_id(),
                    revision: row.version.clone(),
                    title: Some(row.title()),
                    summary: row.summary(),
                });
            }
            let work = owner.work.as_deref().ok_or(LibraryError::Unsupported)?;
            let library = owner.library.core_library().0;
            Ok(library
                .media()
                .apply_library_metadata(work, &patches)
                .await?
                .changed)
        })
        .await
    }
}
