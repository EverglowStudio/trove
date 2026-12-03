//! Exact date-type placements witnessed by the frozen source transaction.
use super::{Failure, Result, source::Row};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    ItemProperties,
    catalog::{
        facts::{
            FactOrigin, MEDIA_KIND, SOURCE_PROVIDER, TimeFact, TimeField, TimeInput, TimeValue,
        },
        normalize::normalize_time,
    },
    views::date_layout::{self, HistoricalVideoPath},
};
use weft_storage::sea_orm::{
    ConnectionTrait, DatabaseTransaction, JoinType, QueryResult,
    sea_query::{Alias, Condition, Expr, ExprTrait, Order, Query},
};

pub(super) const MANAGED_TABLES: &[(&str, &[(&str, &str)])] = &[
    (
        "managed_output_owners",
        &[
            ("output_id", "INTEGER"),
            ("view_name", "TEXT"),
            ("view_rel_path", "TEXT"),
        ],
    ),
    (
        "managed_outputs",
        &[
            ("id", "INTEGER"),
            ("destination_rel_path", "TEXT"),
            ("blob_hash", "BLOB"),
            ("kind", "TEXT"),
            ("state", "TEXT"),
        ],
    ),
];

pub(super) fn effective_artifact_import(source_key: &str, row: &Row) -> TimeFact {
    let normalize = |pointer, input| {
        normalize_time(
            TimeField::LatestImport,
            input,
            FactOrigin {
                source_key: source_key.into(),
                field: format!("metadata_json#{pointer}"),
            },
            None,
        )
    };
    for pointer in [
        "/local_import/imported_at",
        "/local_import/last_imported_at",
        "/external_media/download/imported_at",
        "/download/imported_at",
    ] {
        let Some(raw) = row.metadata(pointer).and_then(Value::as_str) else {
            continue;
        };
        let input = TimeInput::Text(raw.into());
        let fact = normalize(pointer, Some(input.clone()));
        if matches!(
            fact.value,
            TimeValue::Instant { .. } | TimeValue::CivilDate { .. }
        ) {
            return fact;
        }
        // The source date view used a valid civil prefix when the value had no
        // usable UTC offset. Preserve that source date and its original text.
        if let Some(prefix) = raw.trim().get(..10) {
            let mut fact = normalize(pointer, Some(TimeInput::Text(prefix.into())));
            if matches!(fact.value, TimeValue::CivilDate { .. }) {
                fact.raw = Some(input);
                return fact;
            }
        }
    }
    normalize("/local_import/last_imported_at", None)
}

pub(super) async fn attach(tx: &DatabaseTransaction, rows: &mut [Row]) -> Result<()> {
    let Some(first) = rows.first() else {
        return Ok(());
    };
    let (key, artifact_column) = match first.table.name {
        "artifacts" => ("artifact_id", "id"),
        "artifact_blobs" => ("binding_id", "artifact_id"),
        _ => return Ok(()),
    };
    let ids = rows
        .iter()
        .map(|row| row.required_integer(artifact_column))
        .collect::<Result<BTreeSet<_>>>()?;
    let col = |table: &str, field: &str| Expr::col((Alias::new(table), Alias::new(field)));
    let on = |left, right| col(left, "id").eq(col("p", right));
    // File Store expands a node using one preferred binding. Match that same
    // binding and its recorded role. Hash equality alone proves no ownership.
    let preferred = Query::select()
        .expr(col("preferred", "id"))
        .from_as(Alias::new("artifact_blobs"), Alias::new("preferred"))
        .and_where(col("preferred", "artifact_id").eq(col("p", "artifact_id")))
        .order_by_expr(
            Expr::case(col("preferred", "role").eq("content"), 0)
                .case(col("preferred", "role").eq("original"), 1)
                .case(col("preferred", "role").eq("selected"), 2)
                .case(col("preferred", "role").eq("source_archive"), 3)
                .case(col("preferred", "role").eq("thumbnail"), 4)
                .finally(5)
                .into(),
            Order::Asc,
        )
        .order_by_expr(col("preferred", "id"), Order::Desc)
        .limit(1)
        .to_owned();
    let json_text = |key: &str| Expr::cust_with_values("e.metadata_json ->> ?", [key]);
    let limit = rows.len() as u64 * 32;
    let query = Query::select()
        .from_as(Alias::new("view_paths"), Alias::new("p"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("views"),
            Alias::new("v"),
            on("v", "view_id").and(col("v", "name").eq("date-type")),
        )
        .join_as(
            JoinType::InnerJoin,
            Alias::new("view_edges"),
            Alias::new("e"),
            on("e", "edge_id")
                .and(col("e", "view_id").eq(col("p", "view_id")))
                .and(col("e", "child_node_id").eq(col("p", "node_id")))
                .and(col("e", "edge_kind").eq("date_type")),
        )
        .join_as(
            JoinType::InnerJoin,
            Alias::new("view_nodes"),
            Alias::new("n"),
            on("n", "node_id")
                .and(col("n", "view_id").eq(col("p", "view_id")))
                .and(col("n", "target_type").eq("artifact"))
                .and(col("n", "target_id").eq(col("p", "artifact_id"))),
        )
        .join_as(
            JoinType::InnerJoin,
            Alias::new("artifacts"),
            Alias::new("a"),
            on("a", "artifact_id"),
        )
        .join_as(
            JoinType::InnerJoin,
            Alias::new("resources"),
            Alias::new("r"),
            col("r", "id").eq(col("a", "resource_id")),
        )
        .join_as(
            JoinType::InnerJoin,
            Alias::new("artifact_blobs"),
            Alias::new("b"),
            col("b", "artifact_id")
                .eq(col("p", "artifact_id"))
                .and(col("b", "blob_hash").eq(col("p", "blob_hash")))
                .and(col("b", "role").eq(col("p", "materialize_role")))
                .and(col("b", "id").in_subquery(preferred)),
        )
        .join_as(
            JoinType::LeftJoin,
            Alias::new("view_paths"),
            Alias::new("pp"),
            on("pp", "parent_path_id").and(col("pp", "view_id").eq(col("p", "view_id"))),
        )
        .join_as(
            JoinType::LeftJoin,
            Alias::new("view_edges"),
            Alias::new("pe"),
            col("pe", "id")
                .eq(col("pp", "edge_id"))
                .and(col("pe", "view_id").eq(col("p", "view_id")))
                .and(col("pe", "child_node_id").eq(col("e", "parent_node_id")))
                .and(col("pe", "edge_kind").eq("date_type_dir")),
        )
        .join_as(
            JoinType::LeftJoin,
            Alias::new("managed_output_owners"),
            Alias::new("w"),
            col("w", "view_name")
                .eq(col("v", "name"))
                .and(col("w", "view_rel_path").eq(col("p", "rel_path"))),
        )
        .join_as(
            JoinType::LeftJoin,
            Alias::new("managed_outputs"),
            Alias::new("o"),
            col("o", "id")
                .eq(col("w", "output_id"))
                .and(col("o", "state").eq("active"))
                .and(col("o", "kind").eq("file"))
                .and(col("o", "blob_hash").eq(col("p", "blob_hash"))),
        )
        .cond_where(
            Condition::all()
                .add(col("p", "artifact_id").is_in(ids))
                .add(json_text("$.rule").eq("date_type")),
        )
        .expr_as(col("p", "artifact_id"), Alias::new("artifact_id"))
        .expr_as(col("e", "id"), Alias::new("edge_id"))
        .expr_as(col("p", "rel_path"), Alias::new("logical"))
        .expr_as(col("e", "name"), Alias::new("edge_name"))
        .expr_as(col("b", "id"), Alias::new("binding_id"))
        .expr_as(
            col("a", "kind")
                .eq("file")
                .and(col("a", "mime_type").is_null())
                .and(col("b", "variant_id").is_null())
                .and(col("b", "role").eq("content")),
            Alias::new("untyped_content"),
        )
        .expr_as(col("r", "provider_id"), Alias::new("provider"))
        .expr_as(col("pp", "rel_path"), Alias::new("parent_path"))
        .expr_as(
            Expr::cust_with_values("pe.metadata_json ->> ?", ["$.provider_work.provider"]),
            Alias::new("work_provider"),
        )
        .expr_as(
            Expr::cust_with_values("pe.metadata_json ->> ?", ["$.provider_work.item_key"]),
            Alias::new("work_key"),
        )
        .expr_as(col("o", "destination_rel_path"), Alias::new("destination"))
        .expr_as(json_text("$.date"), Alias::new("day"))
        .expr_as(json_text("$.date_source_used"), Alias::new("day_source"))
        .expr_as(json_text("$.type"), Alias::new("type_group"))
        .expr_as(
            json_text("$.adaptive_group_path"),
            Alias::new("creator_group"),
        )
        .expr_as(
            json_text("$.adaptive_layout"),
            Alias::new("adaptive_layout"),
        )
        .distinct()
        .limit(limit + 1)
        .to_owned();
    let records = tx
        .query_all(&query)
        .await
        .map_err(|_| Failure("source_date_query"))?;
    if records.len() as u64 > limit {
        return Err(Failure("source_date_capacity"));
    }
    let mut by_member = BTreeMap::<i64, Vec<Placement>>::new();
    for record in records {
        let row_id = record
            .try_get::<i64>("", key)
            .map_err(|_| Failure("source_date_value"))?;
        let event = Placement::read(&record)?;
        by_member.entry(row_id).or_default().push(event);
    }
    for row in rows {
        let Some(placements) = by_member.remove(&row.required_integer("id")?) else {
            if key == "binding_id" {
                row.date_properties
                    .insert(date_layout::HISTORICAL_DATE_EXCLUDED.into(), true.into());
            }
            continue;
        };
        // Stale or absent managed rows must not displace an active registration
        // of the same logical path.
        let registered: BTreeSet<_> = placements
            .iter()
            .filter(|p| p.destination.is_some())
            .map(|p| p.logical.as_str())
            .collect();
        let mut coordinates = Vec::new();
        for placement in &placements {
            if placement.destination.is_none() && registered.contains(placement.logical.as_str()) {
                continue;
            }
            if let Some(properties) = placement.coordinates()?
                && !coordinates
                    .iter()
                    .any(|(_, previous)| previous == &properties)
            {
                coordinates.push((placement, properties));
            }
        }
        let (mut artifact, mut binding) = match coordinates.as_slice() {
            [] => continue,
            [(_, properties)] => properties.clone(),
            [(first, _), (second, _)] => registered_aliases(first, second)?,
            _ => return Err(Failure("source_date_path_ambiguous")),
        };
        if coordinates
            .iter()
            .all(|(placement, _)| placement.registered_untyped_video())
        {
            // The old date view classified these original MP4s before the
            // generic artifact kind. Keep that evidence on its exact member.
            artifact.insert(MEDIA_KIND.into(), "video".into());
            binding.insert(MEDIA_KIND.into(), "video".into());
        }
        row.date_properties = if key == "artifact_id" {
            if let Some((placement, _)) = coordinates.first()
                && coordinates.iter().all(|(candidate, _)| {
                    candidate.day == placement.day
                        && candidate.day_source.as_deref() == Some("imported_at")
                })
            {
                let date = effective_artifact_import(&row.key, row);
                let origin = FactOrigin {
                    source_key: format!("view_edges/{}", placement.edge_id),
                    field: "metadata_json#/date".into(),
                };
                artifact.extend(
                    date_layout::historical_import_properties(&placement.day, origin, &date.value)
                        .map_err(|_| Failure("source_date_value"))?,
                );
            }
            artifact
        } else {
            binding
        };
    }
    Ok(())
}

fn registered_aliases(
    first: &Placement,
    second: &Placement,
) -> Result<(ItemProperties, ItemProperties)> {
    let ambiguous = Failure("source_date_path_ambiguous");
    if (
        first.day.as_str(),
        first.type_group.as_str(),
        first.provider.as_str(),
    ) != (
        second.day.as_str(),
        second.type_group.as_str(),
        second.provider.as_str(),
    ) {
        return Err(ambiguous);
    }
    let mut names = [
        first.registered_flat_leaf().ok_or(ambiguous)?,
        second.registered_flat_leaf().ok_or(ambiguous)?,
    ];
    names.sort_unstable();
    let (mut artifact, binding) =
        date_layout::historical_flat_alias(&first.day, &first.type_group, names[0], names[1])
            .map_err(|_| ambiguous)?;
    artifact.insert(SOURCE_PROVIDER.into(), first.provider.clone().into());
    Ok((artifact, binding))
}

struct Placement {
    edge_id: i64,
    untyped_content: bool,
    logical: String,
    edge_name: String,
    provider: String,
    day: String,
    day_source: Option<String>,
    type_group: String,
    destination: Option<String>,
    parent_path: Option<String>,
    work_provider: Option<String>,
    work_key: Option<String>,
    creator_group: Option<String>,
    adaptive_layout: Option<String>,
}

impl Placement {
    fn read(row: &QueryResult) -> Result<Self> {
        let text = |name| {
            row.try_get::<Option<String>>("", name)
                .map_err(|_| Failure("source_date_value"))
        };
        let required = |name| text(name)?.ok_or(Failure("source_date_value"));
        Ok(Self {
            edge_id: row
                .try_get("", "edge_id")
                .map_err(|_| Failure("source_date_value"))?,
            untyped_content: row
                .try_get::<Option<bool>>("", "untyped_content")
                .map_err(|_| Failure("source_date_value"))?
                .unwrap_or_default(),
            logical: required("logical")?,
            edge_name: required("edge_name")?,
            provider: required("provider")?,
            day: required("day")?,
            day_source: text("day_source")?,
            type_group: required("type_group")?,
            destination: text("destination")?,
            parent_path: text("parent_path")?,
            work_provider: text("work_provider")?,
            work_key: text("work_key")?,
            creator_group: text("creator_group")?,
            adaptive_layout: text("adaptive_layout")?,
        })
    }

    fn registered_flat_leaf(&self) -> Option<&str> {
        let mut logical = self.logical.split('/');
        logical.next()?;
        logical.next()?;
        logical.next()?;
        if logical.next().is_some() {
            return None;
        }
        let mut destination = self.destination.as_deref()?.split('/');
        if destination.next()? != "date-type"
            || destination.next()? != self.day
            || destination.next()? != self.type_group
        {
            return None;
        }
        let leaf = destination.next()?;
        destination.next().is_none().then_some(leaf)
    }

    fn registered_untyped_video(&self) -> bool {
        let mp4 = |name: &str| {
            name.rsplit_once('.')
                .is_some_and(|(_, extension)| extension.eq_ignore_ascii_case("mp4"))
        };
        self.untyped_content
            && self.type_group == "video"
            && mp4(&self.logical)
            && self.registered_flat_leaf().is_some_and(mp4)
    }

    fn coordinates(&self) -> Result<Option<(ItemProperties, ItemProperties)>> {
        let components: Vec<_> = self.logical.split('/').collect();
        if !components.starts_with(&[&self.day, &self.type_group])
            || components.last() != Some(&self.edge_name.as_str())
        {
            return Ok(None);
        }
        let destination = self.destination.as_deref();
        let placement = if let [day, "other", folder, logical_name] = components.as_slice()
            && self.work_provider.as_deref() == Some(self.provider.as_str())
            && let Some(key) = self.work_key.as_deref().filter(|key| !key.is_empty())
            && self.parent_path.as_deref()
                == self.logical.rsplit_once('/').map(|(parent, _)| parent)
        {
            let (folder, leaf) = destination
                .map(|dest| {
                    let path: Vec<_> = dest.split('/').collect();
                    match path.as_slice() {
                        ["date-type", date, "other", folder, leaf] if date == day => {
                            Ok((*folder, *leaf))
                        }
                        _ => Err(Failure("source_date_path")),
                    }
                })
                .transpose()?
                .unwrap_or((folder, logical_name));
            date_layout::historical_work_name(day, &self.provider, key, folder, leaf).map(Some)
        } else if let [day, kind @ ("video" | "other"), leaf] = components.as_slice() {
            let managed = destination
                .map(|dest| {
                    let path: Vec<_> = dest.split('/').collect();
                    match path.as_slice() {
                        ["date-type", date, ty, final_name] if date == day && ty == kind => {
                            Ok(*final_name)
                        }
                        _ => Err(Failure("source_date_path")),
                    }
                })
                .transpose()?
                .unwrap_or(leaf);
            date_layout::historical_flat_name(day, kind, managed).map(Some)
        } else if let (Some(group), Some(layout)) = (&self.creator_group, &self.adaptive_layout)
            && let Some(placement) = date_layout::historical_creator_coordinates(
                &self.logical,
                group,
                layout,
                destination,
            )
            .map_err(|_| Failure("source_date_path"))?
        {
            Ok(Some(placement))
        } else if self.type_group == "other" {
            date_layout::historical_other_coordinates(
                &self.day,
                &self.provider,
                &self.logical,
                destination,
            )
        } else if self.type_group == "video"
            && components.get(2) == Some(&self.provider.as_str())
            && destination.map_or(components.len() == 5, |path| {
                matches!(path.split('/').count(), 6 | 7)
            })
        {
            date_layout::historical_video_coordinates(HistoricalVideoPath {
                view: "date-type",
                rule: "date_type",
                day: &self.day,
                type_group: &self.type_group,
                source: &self.provider,
                logical: &self.logical,
                registered: destination,
            })
        } else {
            return Ok(None);
        };
        let placement = placement.map_err(|_| Failure("source_date_path"))?;
        Ok(placement.map(|(mut artifact, binding)| {
            artifact.insert(SOURCE_PROVIDER.into(), self.provider.clone().into());
            (artifact, binding)
        }))
    }
}
