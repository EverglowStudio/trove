//! An opt-in saved Work list. Built-in native/date_type rules are unchanged.
use super::super::*;
use crate::library::{ItemQueryOrder, ItemSortDirection, catalog::facts::TimeField};
use names::{NameTemplate, NameToken};

/// Work-owned browse dates use Published then ContentCreated. Ordering uses
/// the explicit Published instant only, with missing instants last; it does
/// not order by the fallback display date. The final tie is Item UUID ascending.
pub fn definition(identity: ViewRef) -> ViewDefinition {
    ViewDefinition {
        identity,
        query: QueryRef {
            id: "trove:visible_works".into(),
            version: 1,
        },
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![
                presets::field(TimeField::Published, DateSourceSelector::Unit),
                presets::field(TimeField::ContentCreated, DateSourceSelector::Unit),
            ],
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Named {
                name: "Asia/Shanghai".into(),
            },
        },
        minimum_date: None,
        order: vec![
            ItemQueryOrder::Time {
                path: vec![TimeField::Published.property().into()],
                direction: ItemSortDirection::Desc,
            },
            ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            },
        ],
        providers: Vec::new(),
        tree: Node {
            id: "published:works".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::Title],
                    separator: " ".into(),
                },
                open: MemberOpen::Directory {
                    next: Box::new(Node {
                        id: "published:files".into(),
                        operation: Operation::ExpandWork {
                            policy: presets::representations(),
                            name: NameTemplate {
                                tokens: vec![NameToken::WorkLeaf],
                                separator: " ".into(),
                            },
                        },
                    }),
                },
            },
        },
    }
}
