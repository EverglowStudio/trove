use super::*;
use unicode_normalization::{UnicodeNormalization, is_nfc};

pub(super) fn enabled(plan: &ViewPlan) -> bool {
    plan.definition.identity.id == presets::DATE_TYPE_VIEW
}

pub(super) fn needs_literal_lookup(name: &str) -> bool {
    name.len() > readable_names::BASE_BYTES
        || name.contains(['%', '(', ')', '~', readable_names::ELLIPSIS])
        || has_normalization_alias(name)
}

pub(super) fn has_normalization_alias(name: &str) -> bool {
    name.nfd().ne(name.chars())
}

pub(super) fn normalize(value: &mut String) {
    if !is_nfc(value) {
        *value = value.nfc().collect();
    }
}

pub(super) fn wide_key(key: &str) -> bool {
    key.len() > readable_names::BASE_BYTES
        && date_layout::exact_index_name(&literal(key)).as_deref() == Some(key)
}

/// Date coordinates store the reversible naming key used by graph indexes.
/// Expose the filesystem component, including literal punctuation.
pub(super) fn literal(key: &str) -> String {
    if !key.contains('%') && is_nfc(key) {
        return key.into();
    }
    let decoded = readable_names::unescape(key)
        .unwrap_or_else(|_| key.to_owned())
        .nfc()
        .collect::<String>();
    if decoded.is_empty()
        || matches!(decoded.as_str(), "." | "..")
        || decoded.starts_with(".weft-publish-")
        || decoded.contains(['/', '\0'])
    {
        key.into()
    } else {
        decoded
    }
}

/// Allocate duplicate names around the literal names already held by siblings.
/// A real "file (2).jpg" claims its exact spelling before any generated ordinal.
pub(super) fn assign_materialized(entries: &mut [ViewEntry]) -> Result<(), ConnectError> {
    let mut buckets = BTreeMap::<String, Vec<usize>>::new();
    for (slot, entry) in entries.iter_mut().enumerate() {
        entry.name = literal(&entry.name);
        buckets.entry(entry.name.clone()).or_default().push(slot);
    }
    let mut occupied = buckets.keys().cloned().collect::<BTreeSet<_>>();
    for (base, slots) in buckets {
        if slots.len() < 2 {
            continue;
        }
        let mut ordered = BTreeMap::new();
        for slot in slots {
            if ordered
                .insert(identity_key(&entries[slot])?, slot)
                .is_some()
            {
                return Err(plan::invalid("duplicate date directory entry identity"));
            }
        }
        let mut number = 2;
        for slot in ordered.into_values().skip(1) {
            loop {
                let candidate = numbered(&base, number)?;
                number += 1;
                if occupied.insert(candidate.clone()) {
                    entries[slot].name = candidate;
                    break;
                }
            }
        }
    }
    Ok(())
}

impl<R: ViewRead> Views<'_, R> {
    pub(super) async fn date_allocated_bucket(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        base: &str,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let mut entries = Box::pin(self.date_literal_bucket(context, selection, base)).await?;
        let mut number = 2;
        for entry in entries.iter_mut().skip(1) {
            loop {
                if number > readable_names::BUCKET_LIMIT {
                    return Err(name_capacity());
                }
                let candidate = numbered(base, number)?;
                number += 1;
                if Box::pin(self.date_literal_bucket(context, selection, &candidate))
                    .await?
                    .is_empty()
                {
                    entry.name = candidate;
                    break;
                }
            }
        }
        Ok(entries)
    }

    async fn date_literal_bucket(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        name: &str,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = context;
        let mut entries = BTreeMap::new();
        for key in literal_bases(name)? {
            let bucket =
                Box::pin(self.name_bucket(plan, directory, node, selection.clone(), &key)).await?;
            collect_named(&mut entries, bucket, name)?;
        }
        Ok(entries.into_values().collect())
    }
}

pub(super) fn collect_named(
    by_identity: &mut BTreeMap<String, ViewEntry>,
    bucket: Vec<ViewEntry>,
    name: &str,
) -> Result<(), ConnectError> {
    for mut entry in bucket {
        entry.name = name.to_owned();
        by_identity.insert(identity_key(&entry)?, entry);
    }
    Ok(())
}

pub(super) fn literal_bases(name: &str) -> Result<impl Iterator<Item = String>, ConnectError> {
    const ELLIPSIS_KEY: &str = "%E2%80%A6";
    let mut keys = BTreeSet::new();
    if let Some(key) = date_layout::exact_index_name(name) {
        keys.insert(key);
    }
    for spelling in BTreeSet::from([name.to_owned(), name.nfd().collect()]) {
        keys.insert(readable_names::component(&spelling)?);
        if let Ok(file) = file_names::component(&spelling) {
            keys.insert(file);
        }
        if spelling.contains(readable_names::ELLIPSIS) {
            // Long names carry the visible truncation marker inside the key.
            // Literal ellipses use the reversible escape and remain distinct.
            let full = readable_names::encode(
                &spelling,
                usize::MAX,
                spelling.nfc().ne(spelling.chars()),
                spelling.starts_with(".weft-publish-"),
            );
            keys.insert(full.replace(ELLIPSIS_KEY, "…"));
            for (start, _) in full.match_indices(ELLIPSIS_KEY) {
                let mut marker = full.clone();
                marker.replace_range(start..start + ELLIPSIS_KEY.len(), "…");
                keys.insert(marker);
            }
        }
    }
    // Escaped unsafe path delimiters and the reserved publisher prefix stay
    // encoded. A literal percent sign still has its own distinct index key.
    keys.insert(name.to_owned());
    Ok(keys.into_iter().filter(move |key| {
        literal(key) == name
            && (wide_key(key)
                || matches!(readable_names::parse(key), Ok((base, 0)) if base == *key))
    }))
}

fn numbered(base: &str, number: u32) -> Result<String, ConnectError> {
    let (stem, extension) = readable_names::split_extension(base);
    let suffix = format!(" ({number})");
    let budget = 255usize
        .checked_sub(extension.len() + suffix.len())
        .ok_or_else(name_capacity)?;
    Ok(format!(
        "{}{suffix}{extension}",
        &stem[..stem.floor_char_boundary(budget)]
    ))
}

pub(super) fn unnumber(name: &str) -> Option<String> {
    let (prefix, suffix) = name.rsplit_once(" (")?;
    let (digits, extension) = suffix.split_once(')')?;
    if !extension.is_empty() && !extension.starts_with('.') {
        return None;
    }
    let number = digits.parse::<u32>().ok()?;
    if !(2..=readable_names::BUCKET_LIMIT).contains(&number) || digits != number.to_string() {
        return None;
    }
    Some(format!("{prefix}{extension}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reserves_the_real_parenthesized_name_before_numbering_duplicates() {
        let mut entries = [
            ("a", "clip.jpg"),
            ("b", "clip.jpg"),
            ("c", "clip %282%29.jpg"),
            ("d", "clip %25282%2529.jpg"),
        ]
        .map(|(id, key)| {
            let item = crate::library::ItemSummary {
                id: id.into(),
                kind: crate::library::ItemContentKind::File,
                types: Vec::new(),
                title: key.into(),
                file: None,
                alive: true,
            };
            ViewEntry {
                identity: EntryIdentity::Item {
                    unit: ResultUnit::Artifact,
                    id: id.into(),
                },
                name: key.into(),
                target: ViewTarget::File { item },
                field_used: None,
                date_family: None,
            }
        });
        assign_materialized(&mut entries).unwrap();
        assert_eq!(
            entries.map(|entry| entry.name),
            [
                "clip.jpg",
                "clip (3).jpg",
                "clip (2).jpg",
                "clip %282%29.jpg",
            ]
        );
    }
}
