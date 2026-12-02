use super::{Failure, output};
use clap::Args;
use trove_core::library::catalog::{Catalog, search::SearchRequest};
use weft_core::items::{
    DIRECTORY_RELATION, ItemPredicate, ItemQueryDepth, ItemQueryScope, ItemRelationDirection,
};

#[derive(Args)]
#[command(about = "按中文、拼音、首字母或编号搜索公开目录")]
pub(super) struct SearchArgs {
    text: String,
    #[arg(long, help = "限定在此目录 Item 的可见子树")]
    within: Option<String>,
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..=128))]
    limit: u32,
    #[arg(long, default_value = "")]
    after: String,
}

pub(super) async fn run(catalog: &Catalog<'_>, args: SearchArgs) -> Result<(), Failure> {
    let scope = args
        .within
        .map_or(ItemQueryScope::All, |root| ItemQueryScope::Reachable {
            root,
            relation: DIRECTORY_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: true,
        });
    output(
        &catalog
            .search(SearchRequest {
                text: args.text,
                scope,
                predicate: ItemPredicate::default(),
                limit: args.limit,
                after: args.after,
            })
            .await?,
    )
}
