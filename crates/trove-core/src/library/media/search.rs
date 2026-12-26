//! Work-scoped search using the shared Catalog index, ranking and snapshot cursor.
use super::*;
use catalog::{
    projection::{WorkMetadataPatch, WorkMetadataPatchResult},
    search::{SearchPage, SearchRequest},
};
use unicode_normalization::UnicodeNormalization;

impl MediaLibrary<'_> {
    /// Add approved public search terms without replacing the provider's
    /// external ID. Catalog indexes codes inside aliases as identifiers.
    /// The existing aliases lock applies to both kinds of term.
    pub async fn add_search_terms(
        &self,
        work_id: &str,
        aliases: &[String],
        release_codes: &[String],
    ) -> Result<WorkMetadataPatchResult, ConnectError> {
        let mut terms = aliases.to_vec();
        for code in release_codes {
            let folded: String = code.nfkc().collect();
            if folded.len() > 128
                || !folded.bytes().any(|b| b.is_ascii_digit())
                || !folded
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            {
                return Err(ConnectError::invalid_argument(
                    "invalid public release code",
                ));
            }
            terms.push(code.clone());
        }
        if terms.is_empty() {
            return Err(ConnectError::invalid_argument("missing media search terms"));
        }
        for term in &terms {
            facts::validate_replay_public_text(term, "media search term")?;
        }
        let patch = WorkMetadataPatch {
            aliases: Some(terms),
            ..Default::default()
        };
        self.0
            .catalog()
            .patch_work_metadata(work_id, &patch, None, None)
            .await
    }

    /// Includes Catalog's other public Work matches (e.g. authors).
    /// Start with an empty cursor. Restart on Aborted after graph edits.
    pub async fn search(&self, text: &str, after: String) -> Result<SearchPage, ConnectError> {
        self.0
            .catalog()
            .search(SearchRequest {
                text: text.into(),
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![WORK_TYPE.into()],
                    properties: vec![],
                }
                .into(),
                after,
                limit: 40,
            })
            .await
    }
}
