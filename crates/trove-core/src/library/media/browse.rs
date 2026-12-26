use super::*;
use std::collections::BTreeMap;

pub(super) const SEASON: &str = "trove:media_season";
pub(super) const PLAYED: &str = "trove:media_played_ms";
pub(super) const FINISHED: &str = "trove:media_finished";
pub(super) const SESSIONS: &str = "trove:media_sessions";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaClip {
    pub clip_id: String,
    pub instance: String,
    pub work: String,
    pub season: String,
    pub episode: String,
    pub cut: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaPerson {
    pub person_id: String,
    pub name: String,
    pub role: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinueRow {
    pub clip: MediaClip,
    pub sessions: Vec<PlaybackSession>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinuePage {
    pub rows: Vec<ContinueRow>,
    pub next: Option<String>,
}

fn clip(id: String, properties: ItemPropertyEntry) -> Result<MediaClip, ConnectError> {
    let invalid = || ConnectError::failed_precondition("invalid media clip identity");
    let raw = properties
        .values
        .first()
        .and_then(|v| v.value.as_ref())
        .and_then(|v| v.as_str())
        .ok_or_else(invalid)?;
    let key = ExternalId::from_key(raw)?;
    if key.namespace != CLIP {
        return Err(invalid());
    }
    let [instance, work, season, episode, cut]: [String; 5] =
        serde_json::from_str(&key.value).map_err(|_| invalid())?;
    Ok(MediaClip {
        clip_id: id,
        instance,
        work,
        season,
        episode,
        cut,
    })
}

fn equal(property: &str, value: ItemScalar) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: vec![property.into()],
        operator: ItemPropertyOperator::Eq,
        value,
    }
}

fn related(
    relation: &str,
    direction: ItemRelationDirection,
    targets: Vec<String>,
) -> ItemPredicate {
    ItemRelationFilter {
        relation: relation.into(),
        direction,
        targets,
        mode: ItemRelationMatch::Any,
        edge_predicate: Default::default(),
    }
    .into()
}

impl MediaLibrary<'_> {
    pub(super) async fn initialize_browse(&self) -> Result<(), ConnectError> {
        let mut schema = SchemaSet::new("trove:media:browse:v1");
        schema.relation(
            SESSIONS,
            &[ARTIFACT_TYPE],
            &[PROGRESS],
            ItemSchemaCardinality::Many,
        );
        for (key, kind) in [
            (SEASON, ItemSchemaValueType::String),
            (PLAYED, ItemSchemaValueType::Integer),
            (FINISHED, ItemSchemaValueType::Bool),
        ] {
            schema.property(key, kind, ItemSchemaCardinality::One, true);
        }
        self.0
            .client
            .item_apply(schema.command(self.0.space())?)
            .await?;
        Ok(())
    }

    pub async fn bind_person(
        &self,
        work_id: &str,
        instance: &str,
        key: &str,
        name: &str,
        role: &str,
    ) -> Result<String, ConnectError> {
        for id in [instance, key, role] {
            identifier(id)?;
        }
        let state = self.0.state().await?;
        let mut batch = vec![];
        let person = self
            .ensure(
                &mut batch,
                "person",
                PERSON_TYPE,
                name,
                external(instance, key.into()),
            )
            .await?;
        if let ItemRef::Id(id) = &person
            && self
                .edges(id, AUTHORED_RELATION, work_id)
                .await?
                .iter()
                .filter_map(|e| e.edge.as_ref())
                .any(|edge| {
                    edge.properties.get(ROLE_PROPERTY).and_then(|v| v.as_str()) == Some(role)
                        && edge
                            .properties
                            .get(SOURCE_PROPERTY)
                            .and_then(|v| v.as_str())
                            == Some(instance)
                })
        {
            return Ok(id.clone());
        }
        batch.push(assertion_mutation(
            "credit".into(),
            AUTHORED_RELATION.into(),
            person.clone(),
            ItemRef::Id(work_id.into()),
            Assertion {
                source: instance.into(),
                confirmed: true,
                role: Some(role.into()),
                properties: Default::default(),
            },
        )?);
        Ok(resolve(person, &self.write(state, batch).await?))
    }

    pub async fn people(&self, work_id: &str) -> Result<Vec<MediaPerson>, ConnectError> {
        let entries = self
            .entries(
                ItemQueryScope::Parents {
                    child: work_id.into(),
                    relation: AUTHORED_RELATION.into(),
                },
                ItemFilter {
                    types: vec![PERSON_TYPE.into()],
                    properties: vec![],
                }
                .into(),
            )
            .await?;
        let mut people = BTreeMap::new();
        for entry in entries {
            if let Some(edge) = entry.edge
                && let Some(role) = edge.properties.get(ROLE_PROPERTY).and_then(|v| v.as_str())
            {
                people.insert(
                    (entry.item.id.clone(), role.to_owned()),
                    MediaPerson {
                        person_id: entry.item.id,
                        name: entry.item.title,
                        role: role.into(),
                    },
                );
            }
        }
        Ok(people.into_values().collect())
    }

    pub async fn season(
        &self,
        work_id: &str,
        season: &str,
    ) -> Result<Vec<MediaClip>, ConnectError> {
        identifier(season)?;
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::And {
                predicates: vec![
                    ItemFilter {
                        types: vec![ARTIFACT_TYPE.into()],
                        properties: vec![equal(SEASON, ItemScalar::String(season.into()))],
                    }
                    .into(),
                    related(
                        WORK_ARTIFACT_RELATION,
                        ItemRelationDirection::Incoming,
                        vec![work_id.into()],
                    ),
                ],
            },
            order: vec![],
        };
        let mut after = String::new();
        let mut clips = vec![];
        loop {
            let page = self
                .0
                .query_page(ItemQueryPageRequest {
                    query: query.clone(),
                    after,
                    limit: 128,
                    paths: vec![vec![EXTERNAL_ID_PROPERTY.into()]],
                })
                .await?;
            for (entry, properties) in page.page.entries.into_iter().zip(page.properties) {
                clips.push(clip(entry.item.id, properties)?);
            }
            if !page.page.has_more {
                break;
            }
            after = page.page.through;
        }
        clips.sort_by(|a, b| (&a.episode, &a.cut).cmp(&(&b.episode, &b.cut)));
        Ok(clips)
    }

    /// Include unplayed subscription imports and finished cuts. File availability
    /// is determined on the viewing device, outside the replicated catalog.
    pub async fn filed_clips(
        &self,
        after: String,
    ) -> Result<(Vec<MediaClip>, Option<String>), ConnectError> {
        let page = self
            .0
            .query_page(ItemQueryPageRequest {
                query: ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::And {
                        predicates: vec![
                            ItemFilter {
                                types: vec![ARTIFACT_TYPE.into()],
                                properties: vec![ItemPropertyFilter {
                                    path: vec![SEASON.into()],
                                    operator: ItemPropertyOperator::Gt,
                                    value: ItemScalar::String(String::new()),
                                }],
                            }
                            .into(),
                            ItemPredicate::Exists {
                                relation: ARTIFACT_FILE_RELATION.into(),
                                direction: ItemRelationDirection::Outgoing,
                                edge_predicate: Default::default(),
                                target_predicate: Box::new(
                                    ItemFilter {
                                        types: vec![FILE_TYPE.into()],
                                        properties: vec![],
                                    }
                                    .into(),
                                ),
                            },
                        ],
                    },
                    order: vec![],
                },
                after,
                limit: 40,
                paths: vec![vec![EXTERNAL_ID_PROPERTY.into()]],
            })
            .await?;
        let next = page.page.has_more.then_some(page.page.through);
        let clips = page
            .page
            .entries
            .into_iter()
            .zip(page.properties)
            .map(|(entry, properties)| clip(entry.item.id, properties))
            .collect::<Result<_, _>>()?;
        Ok((clips, next))
    }

    /// Page unique cuts by recent activity, then hydrate all current choices
    /// at the same read version. A completed branch is visible in a conflict.
    pub async fn continue_page(&self, after: String) -> Result<ContinuePage, ConnectError> {
        let active = ItemFilter {
            types: vec![PROGRESS.into()],
            properties: vec![
                equal(CURRENT, ItemScalar::Bool(true)),
                equal(FINISHED, ItemScalar::Bool(false)),
            ],
        };
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::And {
                predicates: vec![
                    ItemFilter {
                        types: vec![ARTIFACT_TYPE.into()],
                        properties: vec![ItemPropertyFilter {
                            path: vec![PLAYED.into()],
                            operator: ItemPropertyOperator::Gt,
                            value: ItemScalar::Integer(0),
                        }],
                    }
                    .into(),
                    ItemPredicate::Exists {
                        relation: SESSIONS.into(),
                        direction: ItemRelationDirection::Outgoing,
                        edge_predicate: Default::default(),
                        target_predicate: Box::new(active.into()),
                    },
                ],
            },
            order: vec![ItemQueryOrder::Time {
                path: vec![PLAYED.into()],
                direction: ItemSortDirection::Desc,
            }],
        };
        let page = self
            .0
            .query_page(ItemQueryPageRequest {
                query,
                after,
                limit: 40,
                paths: vec![vec![EXTERNAL_ID_PROPERTY.into()]],
            })
            .await?;
        let mut rows = vec![];
        let mut indices = BTreeMap::new();
        for (entry, properties) in page.page.entries.into_iter().zip(page.properties) {
            indices.insert(entry.item.id.clone(), rows.len());
            rows.push(ContinueRow {
                clip: clip(entry.item.id, properties)?,
                sessions: vec![],
            });
        }
        if !rows.is_empty() {
            let query = ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemPredicate::And {
                    predicates: vec![
                        playback::current_filter(None),
                        related(
                            SESSIONS,
                            ItemRelationDirection::Incoming,
                            indices.keys().cloned().collect(),
                        ),
                    ],
                },
                order: vec![],
            };
            let mut after = String::new();
            loop {
                let sessions = self
                    .0
                    .query_page(ItemQueryPageRequest {
                        query: query.clone(),
                        after,
                        limit: 80,
                        paths: vec![vec![CHECKPOINT.into()]],
                    })
                    .await?;
                if sessions.version != page.version {
                    return Err(ConnectError::aborted(
                        "media changed while reading continue page",
                    ));
                }
                for (entry, props) in sessions.page.entries.into_iter().zip(sessions.properties) {
                    let value = props.values.into_iter().next().and_then(|v| v.value);
                    let session = playback::decode(entry.item.id, value)?;
                    let i = indices.get(&session.clip_id).ok_or_else(|| {
                        ConnectError::failed_precondition("playback clip mismatch")
                    })?;
                    rows[*i].sessions.push(session);
                }
                if !sessions.page.has_more {
                    break;
                }
                after = sessions.page.through;
            }
        }
        for row in &mut rows {
            row.sessions.sort_by(|a, b| a.session_id.cmp(&b.session_id));
        }
        Ok(ContinuePage {
            rows,
            next: page.page.has_more.then_some(page.page.through),
        })
    }
}
