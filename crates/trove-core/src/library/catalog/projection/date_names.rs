use super::*;
use crate::library::views::{
    date_layout::{
        self, ASSIGNED_LEAF, DateLeaf, FOLDER_CLAIM, NAME_CLAIM, NAME_REQUEST, WORK_FOLDER,
        WORK_OWNER,
    },
    names::{NameFacts, directory_component},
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
        let grouped = publication.view.filter(|spec| {
            spec.group_as_work_in_date_type && !(video && spec.date_keep_videos_flat)
        });
        let day = day.to_string();
        let mut artifact = ItemProperties::new();
        let scope = if let Some(spec) = grouped {
            let folder = self.publication_work_folder(&day, spec, public).await?;
            let scope = date_layout::work_scope(
                &day,
                folder[WORK_FOLDER]
                    .as_str()
                    .ok_or_else(|| ConnectError::internal("missing date work folder"))?,
            )?;
            artifact = folder;
            scope
        } else {
            format!("{day}/{}", if video { "video" } else { "other" })
        };
        let media_facts = NameFacts {
            provider: facts
                .source
                .as_ref()
                .and_then(|source| source.provider.clone()),
            presentation: facts.presentation.clone().unwrap_or_default(),
            role: Some(media.role),
            page_ordinal: media.page_ordinal,
            mime: media.mime.clone(),
            ..NameFacts::default()
        };
        let name = date_layout::desired_name(
            if grouped.is_some() {
                DateLeaf::WorkFile
            } else {
                DateLeaf::FlatFile
            },
            &media_facts,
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
            return Ok((artifact, date_layout::assigned_leaf(leaf.into())));
        }
        let attachment = grouped.is_some() && media.role == MediaRole::Attachment;
        for attempt in 0_u32..=100 {
            let leaf = if attachment && attempt == 1 {
                date_layout::attachment_candidate(&name, &public.media.external_id.value)?
            } else {
                let attempt = attempt.saturating_sub(u32::from(attachment && attempt > 1));
                date_layout::ordinary_candidate(&name, member_key, attempt)?
            };
            let claim = date_layout::name_claim(&scope, &leaf);
            if self.date_name_available(&claim, existing).await? {
                artifact.extend(date_layout::assigned_leaf(leaf.clone()));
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

    async fn publication_work_folder(
        &self,
        day: &str,
        spec: &ProviderViewSpec,
        public: &PublicMetadata,
    ) -> Result<ItemProperties, ConnectError> {
        let key = &public.work.external_id.value;
        let owner = date_layout::work_owner(day, &spec.id, key);
        let owners = self
            .library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: date_property(WORK_OWNER, &owner),
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await?;
        let mut folder = None;
        for entry in owners.entries {
            let claimant = self.library.get(entry.item.id).await?;
            let assigned = claimant
                .properties
                .get(WORK_FOLDER)
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ConnectError::failed_precondition("date work owner has no assigned folder")
                })?;
            if folder
                .replace(assigned.to_owned())
                .is_some_and(|current| current != assigned)
            {
                return Err(ConnectError::failed_precondition(
                    "date work owner has conflicting folders",
                ));
            }
        }
        if let Some(folder) = folder {
            return date_layout::folder_assignment(day, owner, folder);
        }
        let desired = date_layout::desired_work_folder(
            &NameFacts {
                title: public.work.title.clone(),
                provider: Some(spec.id.clone()),
                creator: public
                    .author
                    .as_ref()
                    .and_then(|author| author.title.clone()),
                publication: public.work.published_fact(&public.work.external_id.key()?),
                ..NameFacts::default()
            },
            spec,
        )?;
        let parent = format!("{day}/other");
        for attempt in 0..=100 {
            let folder = date_layout::work_folder_candidate(
                &desired,
                key,
                spec.date_work_folder_hash_suffix,
                attempt,
            )?;
            let claim = date_layout::name_claim(&parent, &directory_component(&folder)?);
            if self.date_name_available(&claim, None).await? {
                return date_layout::folder_assignment(day, owner, folder);
            }
        }
        Err(ConnectError::resource_exhausted(
            "date directory has no unoccupied work name",
        ))
    }

    async fn date_name_available(
        &self,
        name: &str,
        existing: Option<&Item>,
    ) -> Result<bool, ConnectError> {
        let occupied = self
            .library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::Or {
                        predicates: vec![
                            date_property(NAME_CLAIM, name),
                            date_property(date_layout::FLAT_ALIAS_CLAIM, name),
                            date_property(FOLDER_CLAIM, name),
                        ],
                    },
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await?;
        Ok(occupied
            .entries
            .iter()
            .all(|entry| existing.is_some_and(|previous| previous.summary.id == entry.item.id)))
    }
}

fn date_property(property: &str, value: &str) -> ItemPredicate {
    ItemFilter {
        types: Vec::new(),
        properties: vec![equal(property, ItemScalar::String(value.into()))],
    }
    .into()
}
