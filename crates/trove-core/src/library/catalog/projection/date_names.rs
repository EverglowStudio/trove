use super::*;
use crate::library::views::{
    date_layout::{self, ASSIGNED_LEAF, DateLeaf, NAME_CLAIM, NAME_REQUEST},
    names::NameFacts,
};
use jiff::{Timestamp, tz::TimeZoneDatabase};

impl Catalog<'_> {
    /// A name is reserved by the same optimistic Item transaction that first
    /// makes its member visible. The applied version covers the occupancy read.
    pub(super) async fn publication_name(
        &self,
        publication: PublishedFile<'_>,
        public: &PublicMetadata,
        existing: Option<&Item>,
        latest_import: Option<i64>,
        member_key: &str,
        facts: &Facts,
    ) -> Result<(ItemProperties, ItemProperties), ConnectError> {
        let Some(latest_import) = latest_import else {
            return Ok(Default::default());
        };
        let date = Timestamp::from_millisecond(latest_import)
            .map_err(|_| ConnectError::invalid_argument("invalid publication import time"))?;
        let zone = TimeZoneDatabase::bundled()
            .get(date_layout::GROUP_TZ)
            .map_err(|_| ConnectError::internal("date view time zone missing"))?;
        let day = date.to_zoned(zone).date();
        let Some(media) = &facts.media else {
            return Ok(Default::default());
        };
        if !matches!(
            media.role,
            MediaRole::Primary | MediaRole::Ugoira | MediaRole::Attachment
        ) {
            return Ok(Default::default());
        }
        let video = media.kind == MediaKind::Video;
        let work = publication.view.is_some_and(|spec| {
            spec.group_as_work_in_date_type && !(video && spec.date_keep_videos_flat)
        });
        let scope = if work {
            format!("{day}/other/work/{}", public.work.external_id.key()?)
        } else {
            format!("{day}/{}", if video { "video" } else { "other" })
        };
        let name = date_layout::desired_name(
            if work {
                DateLeaf::WorkFile
            } else {
                DateLeaf::FlatFile
            },
            &NameFacts {
                provider: facts
                    .source
                    .as_ref()
                    .and_then(|source| source.provider.clone()),
                presentation: facts.presentation.clone().unwrap_or_default(),
                role: Some(media.role),
                page_ordinal: media.page_ordinal,
                mime: media.mime.clone(),
                ..NameFacts::default()
            },
            publication.view,
        )?;
        let request = date_layout::name_claim(&scope, &name);
        if let Some(previous) = existing
            && previous
                .properties
                .get(NAME_REQUEST)
                .and_then(Value::as_str)
                == Some(&request)
            && let Some(leaf) = previous
                .properties
                .get(ASSIGNED_LEAF)
                .and_then(Value::as_str)
        {
            return Ok((
                ItemProperties::new(),
                date_layout::assigned_leaf(leaf.into()),
            ));
        }
        for attempt in 0..=100 {
            let leaf = date_layout::ordinary_candidate(&name, member_key, attempt)?;
            let claim = date_layout::name_claim(&scope, &leaf);
            let occupied = self
                .library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: ItemFilter {
                            types: Vec::new(),
                            properties: vec![equal(NAME_CLAIM, ItemScalar::String(claim.clone()))],
                        }
                        .into(),
                        order: Vec::new(),
                    },
                    String::new(),
                    2,
                )
                .await?;
            if occupied
                .entries
                .iter()
                .all(|entry| existing.is_some_and(|previous| previous.summary.id == entry.item.id))
            {
                let mut artifact = date_layout::assigned_leaf(leaf.clone());
                artifact.extend([
                    (NAME_REQUEST.into(), request.into()),
                    (NAME_CLAIM.into(), claim.into()),
                ]);
                return Ok((artifact, date_layout::assigned_leaf(leaf)));
            }
        }
        Err(ConnectError::resource_exhausted(
            "date directory has no unoccupied file name",
        ))
    }
}
