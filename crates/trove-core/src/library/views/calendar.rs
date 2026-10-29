//! Flatten calendar levels without fetching or grouping Item rows. At most four
//! already-ordered shared group pages are consumed per product request.
use super::{read::*, *};
use crate::library::ItemSortDirection;
use serde::{Deserialize, Serialize};
use weft_core::ConnectError;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    year: Option<DateGroupKey>,
    year_after: String,
    year_more: bool,
    month: Option<DateGroupKey>,
    month_after: String,
    month_more: bool,
    day_after: String,
}
impl Default for Cursor {
    fn default() -> Self {
        Self {
            year: None,
            year_after: String::new(),
            year_more: true,
            month: None,
            month_after: String::new(),
            month_more: false,
            day_after: String::new(),
        }
    }
}

pub(super) async fn flat_groups<R: ViewRead>(
    reader: &R,
    selection: Selection,
    granularity: DateGranularity,
    direction: ItemSortDirection,
    after: String,
    limit: u32,
) -> Result<GroupPage, ConnectError> {
    plan::page_limit(&after, limit)?;
    let mut cursor: Cursor = if after.is_empty() {
        Cursor::default()
    } else {
        serde_json::from_str(&after).map_err(|_| plan::invalid("invalid flat-calendar cursor"))?
    };
    let mut entries = Vec::new();
    for _ in 0..4 {
        if entries.len() >= limit as usize {
            break;
        }
        if cursor.year.is_none() {
            if !cursor.year_more {
                break;
            }
            let page = reader
                .groups(
                    selection.clone(),
                    Grouping::Calendar {
                        granularity: DateGranularity::Year,
                    },
                    None,
                    direction,
                    cursor.year_after.clone(),
                    1,
                )
                .await?;
            advancing(&cursor.year_after, &page)?;
            cursor.year_after = page.through;
            cursor.year_more = page.has_more;
            if let Some(row) = page.entries.into_iter().next() {
                let GroupValue::Date { key } = row.key else {
                    return Err(plan::invalid("calendar returned a non-date key"));
                };
                if key == DateGroupKey::Unknown {
                    entries.push(row);
                } else {
                    cursor.year = Some(key);
                    cursor.month_after.clear();
                    cursor.month_more = true;
                }
            }
        } else if cursor.month.is_none() {
            if !cursor.month_more {
                cursor.year = None;
                continue;
            }
            let page = reader
                .groups(
                    selection.clone(),
                    Grouping::Calendar {
                        granularity: DateGranularity::Month,
                    },
                    cursor.year,
                    direction,
                    cursor.month_after.clone(),
                    1,
                )
                .await?;
            advancing(&cursor.month_after, &page)?;
            cursor.month_after = page.through;
            cursor.month_more = page.has_more;
            if let Some(row) = page.entries.into_iter().next() {
                let GroupValue::Date { key } = row.key else {
                    return Err(plan::invalid("calendar returned a non-date key"));
                };
                if granularity == DateGranularity::Month {
                    entries.push(row);
                } else {
                    cursor.month = Some(key);
                    cursor.day_after.clear();
                }
            }
        } else {
            let page = reader
                .groups(
                    selection.clone(),
                    Grouping::Calendar {
                        granularity: DateGranularity::Day,
                    },
                    cursor.month,
                    direction,
                    cursor.day_after.clone(),
                    limit - entries.len() as u32,
                )
                .await?;
            advancing(&cursor.day_after, &page)?;
            cursor.day_after = page.through;
            entries.extend(page.entries);
            if !page.has_more {
                cursor.month = None;
                cursor.day_after.clear();
            }
        }
    }
    // Clearing a consumed level is progress even when four SQL windows were
    // sparse. An empty advancing page is deliberately not an end-of-directory.
    if cursor.month.is_none() && !cursor.month_more {
        cursor.year = None;
    }
    let has_more = cursor.year_more || cursor.year.is_some() || cursor.month.is_some();
    let through =
        serde_json::to_string(&cursor).map_err(|_| plan::invalid("calendar cursor encoding"))?;
    if through.len() > 4096 {
        return Err(plan::invalid("calendar cursor budget exceeded"));
    }
    Ok(GroupPage {
        entries,
        through,
        has_more,
    })
}

fn advancing(previous: &str, page: &GroupPage) -> Result<(), ConnectError> {
    if page.has_more && page.through == previous {
        return Err(plan::invalid("nonadvancing calendar cursor"));
    }
    Ok(())
}
