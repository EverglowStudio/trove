//! Exact schema45 Gallery -> Image -> File -> containing ZIP source rows.
//! This child module borrows Source's existing immutable SQLite transaction.
use super::{FileOrigin, Source, get};
use crate::{Failure, Result};
use serde::Serialize;
use std::{collections::BTreeMap, path::Path};
use weft_storage::sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Expr, ExprTrait, JoinType, Order, Query},
};

#[derive(Clone, Serialize)]
pub struct GalleryMember {
    pub gallery_id: i64,
    pub image_id: i64,
    pub file: FileOrigin,
    pub archive: FileOrigin,
    /// The original declaration, never replaced by a reconciled entry name.
    pub declared_member_path: String,
}

/// The Stash ZIP filesystem uses the archive's source path as a virtual root.
/// Do not normalize case, Unicode, dot segments, separators, or basenames here.
pub fn member_path(archive_path: &str, folder: &str, basename: &str) -> Result<String> {
    basename_check(basename)?;
    let virtual_path = if folder.ends_with('/') {
        format!("{folder}{basename}")
    } else {
        format!("{folder}/{basename}")
    };
    let prefix = format!("{archive_path}/");
    let path = virtual_path
        .strip_prefix(&prefix)
        .ok_or(Failure("gallery_member_archive_prefix"))?;
    if path.is_empty()
        || path.starts_with('/')
        || path.contains('\\')
        || path.chars().any(char::is_control)
        || path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err(Failure("gallery_member_path"));
    }
    Ok(path.into())
}

fn basename_check(name: &str) -> Result<()> {
    if name.is_empty() || name.contains(['/', '\\', '\0']) || name == "." || name == ".." {
        return Err(Failure("source_basename"));
    }
    Ok(())
}

impl Source {
    /// Page every actual file representation of the selected rated Gallery's
    /// Images. `zip_file_id` is a File foreign key, never a ZIP entry ordinal.
    pub async fn gallery_members_page(
        &self,
        gallery_id: i64,
        after_image: i64,
        after_file: i64,
        limit: u32,
    ) -> Result<Vec<GalleryMember>> {
        self.check()?;
        if gallery_id <= 0 || after_image < 0 || after_file < 0 || !(1..=128).contains(&limit) {
            return Err(Failure("gallery_source_page"));
        }
        let mut query = Query::select();
        for (table, column, alias) in [
            ("gi", "image_id", "image_id"),
            ("if", "primary", "primary"),
            ("f", "id", "file_id"),
            ("f", "basename", "basename"),
            ("f", "size", "size"),
            ("f", "zip_file_id", "zip_file_id"),
            ("d", "path", "folder"),
            ("d", "zip_file_id", "folder_zip_file_id"),
            ("im", "file_id", "image_file_id"),
            ("im", "format", "format"),
            ("z", "id", "archive_id"),
            ("z", "basename", "archive_basename"),
            ("z", "size", "archive_size"),
            ("z", "zip_file_id", "archive_zip_file_id"),
            ("zd", "path", "archive_folder"),
            ("zd", "zip_file_id", "archive_folder_zip_file_id"),
        ] {
            query.expr_as(
                Expr::col((Alias::new(table), Alias::new(column))),
                Alias::new(alias),
            );
        }
        query.from_as(Alias::new("galleries_images"), Alias::new("gi"));
        for (table, alias, left_table, left_column, right_column) in [
            ("galleries", "g", "gi", "gallery_id", "id"),
            ("images_files", "if", "gi", "image_id", "image_id"),
            ("files", "f", "if", "file_id", "id"),
            ("folders", "d", "f", "parent_folder_id", "id"),
            ("image_files", "im", "f", "id", "file_id"),
            ("files", "z", "f", "zip_file_id", "id"),
            ("folders", "zd", "z", "parent_folder_id", "id"),
        ] {
            query.join_as(
                JoinType::LeftJoin,
                Alias::new(table),
                Alias::new(alias),
                Expr::col((Alias::new(left_table), Alias::new(left_column)))
                    .equals((Alias::new(alias), Alias::new(right_column))),
            );
        }
        query
            .and_where(Expr::col((Alias::new("gi"), Alias::new("gallery_id"))).eq(gallery_id))
            .and_where(Expr::col((Alias::new("g"), Alias::new("rating"))).is_not_null())
            .and_where(
                Expr::col((Alias::new("gi"), Alias::new("image_id")))
                    .gt(after_image)
                    .or(Expr::col((Alias::new("gi"), Alias::new("image_id")))
                        .eq(after_image)
                        .and(Expr::col((Alias::new("f"), Alias::new("id"))).gt(after_file))),
            )
            .order_by((Alias::new("gi"), Alias::new("image_id")), Order::Asc)
            .order_by((Alias::new("f"), Alias::new("id")), Order::Asc)
            .limit(u64::from(limit));
        let rows = self
            .tx()?
            .query_all(&query)
            .await
            .map_err(|_| Failure("gallery_source_page"))?;
        let mut out = Vec::new();
        for row in rows {
            let image_id = get::<i64>(&row, "image_id")?;
            let file_id = get::<i64>(&row, "file_id")?;
            let archive_id = get::<i64>(&row, "archive_id")?;
            let zip_file_id = get::<Option<i64>>(&row, "zip_file_id")?;
            let folder_zip_file_id = get::<Option<i64>>(&row, "folder_zip_file_id")?;
            if image_id <= 0
                || file_id <= 0
                || archive_id <= 0
                || get::<i64>(&row, "image_file_id")? != file_id
                || zip_file_id != Some(archive_id)
                || folder_zip_file_id != zip_file_id
            {
                return Err(Failure("gallery_source_archive_identity"));
            }
            let basename = get::<String>(&row, "basename")?;
            let folder = get::<String>(&row, "folder")?;
            let archive_basename = get::<String>(&row, "archive_basename")?;
            let archive_folder = get::<String>(&row, "archive_folder")?;
            basename_check(&archive_basename)?;
            let archive_path = Path::new(&archive_folder)
                .join(&archive_basename)
                .to_str()
                .ok_or(Failure("source_path"))?
                .to_owned();
            let declared_member_path = member_path(&archive_path, &folder, &basename)?;
            let archive = FileOrigin {
                file_id: archive_id,
                path: archive_path,
                size: u64::try_from(get::<i64>(&row, "archive_size")?)
                    .map_err(|_| Failure("source_size"))?,
                // Association flags belong to galleries_files, not this File row.
                primary: false,
                zip_file_id: get(&row, "archive_zip_file_id")?,
                folder_zip_file_id: get(&row, "archive_folder_zip_file_id")?,
                duration: None,
                format: None,
                md5: None,
                oshash: None,
            };
            if archive.zip_file_id.is_some() || archive.folder_zip_file_id.is_some() {
                return Err(Failure("gallery_nested_archive"));
            }
            out.push(GalleryMember {
                gallery_id,
                image_id,
                archive,
                declared_member_path,
                file: FileOrigin {
                    file_id,
                    path: Path::new(&folder)
                        .join(&basename)
                        .to_str()
                        .ok_or(Failure("source_path"))?
                        .into(),
                    size: u64::try_from(get::<i64>(&row, "size")?)
                        .map_err(|_| Failure("source_size"))?,
                    primary: get(&row, "primary")?,
                    zip_file_id,
                    folder_zip_file_id,
                    duration: None,
                    format: Some(get(&row, "format")?),
                    md5: None,
                    oshash: None,
                },
            });
        }
        let ids = out
            .iter()
            .flat_map(|row| [row.file.file_id, row.archive.file_id])
            .collect::<std::collections::BTreeSet<_>>();
        if !ids.is_empty() {
            let query = Query::select()
                .columns([
                    Alias::new("file_id"),
                    Alias::new("type"),
                    Alias::new("fingerprint"),
                ])
                .from(Alias::new("files_fingerprints"))
                .and_where(Expr::col(Alias::new("file_id")).is_in(ids))
                .and_where(Expr::col(Alias::new("type")).is_in(["md5", "oshash"]))
                .limit(1025)
                .to_owned();
            let rows = self
                .tx()?
                .query_all(&query)
                .await
                .map_err(|_| Failure("source_fingerprints"))?;
            if rows.len() > 1024 {
                return Err(Failure("source_fingerprints_capacity"));
            }
            let mut hashes = BTreeMap::new();
            for row in rows {
                let id = get::<i64>(&row, "file_id")?;
                let kind = get::<String>(&row, "type")?;
                let value = get::<String>(&row, "fingerprint")?.to_ascii_lowercase();
                let length = if kind == "md5" { 32 } else { 16 };
                if value.len() != length
                    || !value.bytes().all(|byte| byte.is_ascii_hexdigit())
                    || hashes.insert((id, kind), value).is_some()
                {
                    return Err(Failure("source_fingerprint_ambiguous"));
                }
            }
            for row in &mut out {
                for file in [&mut row.file, &mut row.archive] {
                    file.md5 = hashes.get(&(file.file_id, "md5".into())).cloned();
                    file.oshash = hashes.get(&(file.file_id, "oshash".into())).cloned();
                }
            }
        }
        self.check()?;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn member_paths_bind_the_full_archive_source_prefix() {
        assert_eq!(
            member_path("/data/a.zip", "/data/a.zip/book", "01.jpg").unwrap(),
            "book/01.jpg"
        );
        assert_eq!(
            member_path("data/a.zip", "data/a.zip", "01.jpg").unwrap(),
            "01.jpg"
        );
        assert_eq!(
            member_path("/data/a.zip", "/data/b.zip/book", "01.jpg"),
            Err(Failure("gallery_member_archive_prefix"))
        );
        assert!(member_path("/data/a.zip", "/data/a.zip/../other", "01.jpg").is_err());
        assert!(member_path("/data/a.zip", "/data/a.zip", "../01.jpg").is_err());
        // Similar basenames and textual prefixes do not establish membership.
        assert!(member_path("/data/a.zip", "/data/a.zip.extra/book", "01.jpg").is_err());
    }
}
