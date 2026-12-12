//! Comprehensive unit tests for pure WASM-safe sidecar & macOS xattr parsers.
//! Zero hardcoded site names or external network/filesystem access.

use serde_json::json;
use std::collections::BTreeMap;
use trove_core::library::catalog::{
    facts::MAX_SUMMARY_BYTES,
    sidecar::{
        MAX_COMIC_INFO_BYTES, MAX_GALLERY_TXT_BYTES, MAX_GENERIC_JSON_BYTES, MAX_INFO_JSON_BYTES,
        MAX_NFO_BYTES, ParsedSidecarAuthor, ParsedSidecarTag, SidecarFieldMap, SidecarFormat,
        parse_comic_info, parse_downloader_info_json, parse_gallery_info_txt, parse_generic_json,
        parse_generic_json_with_map, parse_nfo, parse_quarantine, parse_sidecar, parse_where_froms,
        parse_xattr_clues,
    },
};
use weft_core::ErrorCode;

fn encode_utf16(text: &str, big_endian: bool) -> Vec<u8> {
    let mut out = if big_endian {
        vec![0xFE, 0xFF]
    } else {
        vec![0xFF, 0xFE]
    };
    for unit in text.encode_utf16() {
        out.extend_from_slice(&if big_endian {
            unit.to_be_bytes()
        } else {
            unit.to_le_bytes()
        });
    }
    out
}

fn encode_utf32(text: &str, big_endian: bool) -> Vec<u8> {
    let mut out = if big_endian {
        vec![0x00, 0x00, 0xFE, 0xFF]
    } else {
        vec![0xFF, 0xFE, 0x00, 0x00]
    };
    for ch in text.chars() {
        let code = ch as u32;
        out.extend_from_slice(&if big_endian {
            code.to_be_bytes()
        } else {
            code.to_le_bytes()
        });
    }
    out
}

/// Minimal valid Apple `bplist00` writer for testing `kMDItemWhereFroms` decoding
/// across both ASCII and UTF-16BE string objects.
fn build_bplist00_string_array(strings: &[&str]) -> Vec<u8> {
    let mut buf = Vec::from(&b"bplist00"[..]);
    let mut offsets = Vec::new();

    // Object 0: array referencing objects 1..=strings.len().
    offsets.push(buf.len() as u64);
    let count = strings.len();
    assert!(count < 15);
    buf.push(0xA0 | (count as u8));
    for idx in 1..=count {
        buf.push(idx as u8);
    }

    // Objects 1..=count: ASCII (`0x5n`) or UTF-16BE (`0x6n`) strings.
    for s in strings {
        offsets.push(buf.len() as u64);
        if s.is_ascii() {
            write_bplist_marker_and_len(&mut buf, 0x5, s.len());
            buf.extend_from_slice(s.as_bytes());
        } else {
            let units: Vec<u16> = s.encode_utf16().collect();
            write_bplist_marker_and_len(&mut buf, 0x6, units.len());
            for u in units {
                buf.extend_from_slice(&u.to_be_bytes());
            }
        }
    }

    let offset_table_offset = buf.len() as u64;
    for off in &offsets {
        buf.extend_from_slice(&(*off as u16).to_be_bytes());
    }

    // 32-byte bplist00 trailer.
    let mut trailer = [0u8; 32];
    trailer[6] = 2; // offset_int_size = 2 bytes
    trailer[7] = 1; // object_ref_size = 1 byte
    trailer[8..16].copy_from_slice(&(offsets.len() as u64).to_be_bytes());
    trailer[16..24].copy_from_slice(&0u64.to_be_bytes()); // top_object = 0
    trailer[24..32].copy_from_slice(&offset_table_offset.to_be_bytes());
    buf.extend_from_slice(&trailer);
    buf
}

fn write_bplist_marker_and_len(buf: &mut Vec<u8>, kind: u8, len: usize) {
    if len < 15 {
        buf.push((kind << 4) | (len as u8));
    } else if len <= u8::MAX as usize {
        buf.push((kind << 4) | 0x0F);
        buf.push(0x10);
        buf.push(len as u8);
    } else {
        buf.push((kind << 4) | 0x0F);
        buf.push(0x11);
        buf.extend_from_slice(&(len as u16).to_be_bytes());
    }
}

#[test]
fn nfo_parses_full_metadata_spills_long_plot_and_rejects_xxe_conflicts_and_unsafe_paths() {
    let long_plot = format!("Opening sentence. {}", "Detailed plot prose. ".repeat(150));
    assert!(long_plot.len() > MAX_SUMMARY_BYTES);
    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<movie>
  <title>Autumn Resonance</title>
  <originaltitle>秋の共鳴</originaltitle>
  <outline>Short outline summary.</outline>
  <plot>{long_plot}</plot>
  <premiered>2025-10-14</premiered>
  <uniqueid type="catalog" default="true">CAT-2025-001</uniqueid>
  <uniqueid type="archive">ARC-99</uniqueid>
  <website>https://catalog.example.org/works/cat-2025-001</website>
  <actor><name>Alice Performer</name><role>Lead</role></actor>
  <director>Bob Director</director>
  <studio>Northlight Studio</studio>
  <genre>Drama / Music</genre>
  <tag>theme:acoustic</tag>
  <set><name>Seasonal Trilogy</name></set>
  <thumb aspect="poster">art/poster.jpg</thumb>
  <fanart><thumb>art/backdrop.jpg</thumb></fanart>
</movie>"#
    );

    let parsed = parse_sidecar(SidecarFormat::Nfo, xml.as_bytes()).unwrap();
    assert_eq!(parsed.format, Some(SidecarFormat::Nfo));
    assert_eq!(parsed.title.as_deref(), Some("Autumn Resonance"));
    assert_eq!(parsed.aliases, vec!["秋の共鳴"]);
    assert_eq!(parsed.summary.as_deref(), Some("Short outline summary."));
    assert_eq!(parsed.body_text.as_deref(), Some(long_plot.trim()));
    assert_eq!(parsed.published_at.as_deref(), Some("2025-10-14"));
    assert!(parsed.published_ms.is_some());
    assert_eq!(
        parsed.source_url.as_deref(),
        Some("https://catalog.example.org/works/cat-2025-001")
    );
    assert_eq!(parsed.collection.as_deref(), Some("Seasonal Trilogy"));
    assert!(parsed.authors.contains(&ParsedSidecarAuthor {
        name: "Alice Performer".into(),
        role: "actor".into(),
        external_id: None,
        source_url: None,
        aliases: Vec::new(),
    }));
    assert!(parsed.authors.contains(&ParsedSidecarAuthor {
        name: "Bob Director".into(),
        role: "director".into(),
        external_id: None,
        source_url: None,
        aliases: Vec::new(),
    }));
    assert!(parsed.authors.contains(&ParsedSidecarAuthor {
        name: "Northlight Studio".into(),
        role: "studio".into(),
        external_id: None,
        source_url: None,
        aliases: Vec::new(),
    }));
    assert!(parsed.tags.contains(&ParsedSidecarTag {
        name: "Drama".into(),
        namespace: Some("genre".into()),
    }));
    assert!(parsed.tags.contains(&ParsedSidecarTag {
        name: "acoustic".into(),
        namespace: Some("theme".into()),
    }));
    assert_eq!(parsed.ext["art"]["poster"], json!(["art/poster.jpg"]));
    assert_eq!(parsed.ext["art"]["fanart"], json!(["art/backdrop.jpg"]));

    // XXE & Entity-bomb rejections across UTF-8, UTF-16LE/BE, UTF-32LE/BE BOMs.
    let doctype_xxe = r#"<?xml version="1.0"?><!DOCTYPE movie [<!ENTITY xxe SYSTEM "file:///etc/passwd">]><movie><title>&xxe;</title></movie>"#;
    let entity_only = r#"<movie><!ENTITY boom "aaaa"><title>T</title></movie>"#;
    for payload in [
        doctype_xxe.as_bytes().to_vec(),
        entity_only.as_bytes().to_vec(),
        encode_utf16(doctype_xxe, false),
        encode_utf16(doctype_xxe, true),
        encode_utf32(doctype_xxe, false),
        encode_utf32(doctype_xxe, true),
        b"<movie><title>&custom_entity;</title></movie>".to_vec(),
    ] {
        assert_eq!(
            parse_nfo(&payload).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }

    // Conflicting multi-ID nodes must be rejected.
    let conflicting_same_type = r#"<movie>
        <title>Conflict</title>
        <uniqueid type="catalog">ID-1</uniqueid>
        <uniqueid type="catalog">ID-2</uniqueid>
    </movie>"#;
    assert_eq!(
        parse_nfo(conflicting_same_type.as_bytes())
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    let conflicting_legacy_id = r#"<movie>
        <title>Conflict</title>
        <id>OLD-1</id>
        <uniqueid type="catalog" default="true">NEW-2</uniqueid>
    </movie>"#;
    assert_eq!(
        parse_nfo(conflicting_legacy_id.as_bytes())
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // Path-escape / absolute / signed art references and privacy violations rejected.
    for bad_xml in [
        r#"<movie><title>Bad</title><thumb>../escape.jpg</thumb></movie>"#,
        r#"<movie><title>Bad</title><thumb>/etc/passwd</thumb></movie>"#,
        r#"<movie><title>Bad</title><thumb>file:///Users/alice/poster.jpg</thumb></movie>"#,
        r#"<movie><title>Bad</title><website>https://cdn.example.org/p?Expires=1700000000&amp;Signature=abc</website></movie>"#,
        r#"<movie><title>Authorization: Bearer topsecret123</title></movie>"#,
    ] {
        assert_eq!(
            parse_nfo(bad_xml.as_bytes()).unwrap_err().code,
            ErrorCode::InvalidArgument,
            "expected NFO rejection for {bad_xml}"
        );
    }

    // 1 MiB hard cap.
    let oversized = vec![b' '; MAX_NFO_BYTES + 1];
    assert_eq!(
        parse_nfo(&oversized).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
}

#[test]
fn comic_info_parses_all_eight_roles_validates_bcp47_and_isbn_gtin_and_blocks_dtd() {
    let xml = r#"<?xml version="1.0" encoding="utf-8"?>
<ComicInfo>
  <Title>Skyward Chapter 1</Title>
  <Series>Skyward Chronicles</Series>
  <SeriesGroup>Skyward Universe</SeriesGroup>
  <StoryArc>First Flight</StoryArc>
  <Number>1</Number>
  <Volume>2</Volume>
  <Summary>An introductory adventure above the clouds.</Summary>
  <Year>2024</Year>
  <Month>7</Month>
  <Day>19</Day>
  <Writer>Writer A, Writer B</Writer>
  <Penciller>Penciller C</Penciller>
  <Inker>Inker D</Inker>
  <Colorist>Colorist E</Colorist>
  <Letterer>Letterer F</Letterer>
  <CoverArtist>Cover G</CoverArtist>
  <Editor>Editor H</Editor>
  <Translator>Translator I</Translator>
  <Genre>Fantasy, Adventure</Genre>
  <Tags>sky, format:anthology</Tags>
  <Characters>Aria, Ren</Characters>
  <Teams>Cloud Guild</Teams>
  <Locations>Zephyr Port</Locations>
  <Web>https://comics.example.org/series/skyward/1</Web>
  <LanguageISO>zh-Hant-TW</LanguageISO>
  <GTIN>978-0-306-40615-7</GTIN>
  <ISBN>0-8044-2957-X</ISBN>
  <PageCount>48</PageCount>
  <Manga>YesAndRightToLeft</Manga>
  <AgeRating>Teen</AgeRating>
</ComicInfo>"#;

    let parsed = parse_comic_info(xml.as_bytes()).unwrap();
    assert_eq!(parsed.format, Some(SidecarFormat::ComicInfo));
    assert_eq!(parsed.title.as_deref(), Some("Skyward Chapter 1"));
    assert_eq!(parsed.collection.as_deref(), Some("Skyward Chronicles"));
    assert_eq!(parsed.published_at.as_deref(), Some("2024-07-19"));
    assert_eq!(
        parsed.source_url.as_deref(),
        Some("https://comics.example.org/series/skyward/1")
    );

    // All 8 ComicRack roles must be present.
    let roles: std::collections::BTreeSet<&str> =
        parsed.authors.iter().map(|a| a.role.as_str()).collect();
    for expected in [
        "writer",
        "penciller",
        "inker",
        "colorist",
        "letterer",
        "cover_artist",
        "editor",
        "translator",
    ] {
        assert!(
            roles.contains(expected),
            "missing ComicRack role {expected}"
        );
    }
    assert_eq!(parsed.ext["language_iso"], "zh-Hant-TW");
    assert_eq!(parsed.ext["gtin"], "9780306406157");
    assert_eq!(parsed.ext["isbn"], "080442957X");
    assert_eq!(parsed.ext["page_count"], 48);
    assert_eq!(parsed.ext["manga"], "yes_and_right_to_left");
    assert_eq!(parsed.ext["age_rating"], "Teen");

    // Reject invalid BCP-47, bad ISBN/GTIN checksum, DTD, signed Web URL, and > 1 MiB.
    for bad in [
        r#"<ComicInfo><Title>X</Title><LanguageISO>english</LanguageISO></ComicInfo>"#,
        r#"<ComicInfo><Title>X</Title><LanguageISO>en-</LanguageISO></ComicInfo>"#,
        r#"<ComicInfo><Title>X</Title><GTIN>978-0-306-40615-8</GTIN></ComicInfo>"#,
        r#"<ComicInfo><Title>X</Title><ISBN>0-306-40615-9</ISBN></ComicInfo>"#,
        r#"<ComicInfo><Title>X</Title><Web>https://cdn.example.org/c?token=secret</Web></ComicInfo>"#,
        r#"<!DOCTYPE ComicInfo><ComicInfo><Title>X</Title></ComicInfo>"#,
    ] {
        assert_eq!(
            parse_comic_info(bad.as_bytes()).unwrap_err().code,
            ErrorCode::InvalidArgument,
            "expected ComicInfo rejection for {bad}"
        );
    }
    assert_eq!(
        parse_comic_info(&vec![b' '; MAX_COMIC_INFO_BYTES + 1])
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
}

#[test]
fn gallery_info_txt_supports_sectioned_and_flat_formats_and_enforces_limits() {
    let long_comment = "Gallery notes. ".repeat(220);
    assert!(long_comment.len() > MAX_SUMMARY_BYTES);
    let mut sectioned = vec![0xEF, 0xBB, 0xBF]; // UTF-8 BOM
    sectioned.extend_from_slice(
        format!(
            "Spring Sketchbook\r\n春のスケッチブック\r\nhttps://gallery.example.org/g/12345/abcdef/\r\n\r\nCategory: Artbook\r\nPosted: 2025-04-02 18:30\r\nLanguage: Japanese\r\nTags:\r\n> artist: Hana Studio, Kenji\r\n> group: Palette Circle\r\n> theme: watercolor, botanical\r\n\r\nUploader Comments:\r\n{long_comment}\r\n"
        )
        .as_bytes(),
    );
    let parsed = parse_gallery_info_txt(&sectioned).unwrap();
    assert_eq!(parsed.format, Some(SidecarFormat::GalleryInfoTxt));
    assert_eq!(parsed.title.as_deref(), Some("Spring Sketchbook"));
    assert_eq!(parsed.aliases, vec!["春のスケッチブック"]);
    assert_eq!(
        parsed.source_url.as_deref(),
        Some("https://gallery.example.org/g/12345/abcdef/")
    );
    assert!(parsed.published_ms.is_some());
    assert!(parsed.summary.as_ref().unwrap().len() <= MAX_SUMMARY_BYTES);
    assert_eq!(parsed.body_text.as_deref(), Some(long_comment.trim()));
    assert!(
        parsed
            .authors
            .iter()
            .any(|a| a.name == "Hana Studio" && a.role == "artist")
    );
    assert!(
        parsed
            .authors
            .iter()
            .any(|a| a.name == "Palette Circle" && a.role == "group")
    );
    assert!(parsed.tags.contains(&ParsedSidecarTag {
        name: "watercolor".into(),
        namespace: Some("theme".into()),
    }));

    let flat = b"Title: Flat Gallery\nAlt Title: Flat Alt\nURL: https://gallery.example.org/items/99\nCreator: Studio Nine\nDate: 2026-01-15\nTags: artist:Mika, mood:calm\nSummary: Compact summary\n";
    let parsed_flat = parse_gallery_info_txt(flat).unwrap();
    assert_eq!(parsed_flat.title.as_deref(), Some("Flat Gallery"));
    assert_eq!(parsed_flat.aliases, vec!["Flat Alt"]);
    assert!(
        parsed_flat
            .authors
            .iter()
            .any(|a| a.name == "Studio Nine" && a.role == "creator")
    );
    assert!(
        parsed_flat
            .authors
            .iter()
            .any(|a| a.name == "Mika" && a.role == "artist")
    );
    assert_eq!(parsed_flat.summary.as_deref(), Some("Compact summary"));
    assert!(parsed_flat.body_text.is_none());

    // Cap & privacy gate.
    assert_eq!(
        parse_gallery_info_txt(&vec![b'a'; MAX_GALLERY_TXT_BYTES + 1])
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    let bad_url = b"Title: Bad\nURL: https://cdn.example.org/g?access_token=secret\n";
    assert_eq!(
        parse_gallery_info_txt(bad_url).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
}

#[test]
fn downloader_info_json_handles_yt_dlp_gallery_dl_object_and_array_tags_and_downie4() {
    // 1. Generic yt-dlp schema (raw signed `url` and `http_headers` are ignored safely).
    let ytdlp = json!({
        "id": "vid-9876",
        "extractor_key": "GenericVideoHost",
        "webpage_url": "https://video.example.org/watch?v=vid-9876",
        "url": "https://cdn.example.org/stream.mp4?Expires=1700000000&Signature=deadbeef",
        "http_headers": { "Cookie": "sid=secret123", "Authorization": "Bearer secret" },
        "title": "Mountain Timelapse",
        "uploader": "Alpine Creator",
        "uploader_id": "creator-42",
        "upload_date": "20250610",
        "description": "4K dawn timelapse from the ridge.",
        "tags": ["timelapse", "nature:mountains"],
        "categories": ["Documentary"],
        "duration": 245,
        "width": 3840,
        "height": 2160
    });
    let p1 = parse_downloader_info_json(&serde_json::to_vec(&ytdlp).unwrap()).unwrap();
    assert_eq!(p1.title.as_deref(), Some("Mountain Timelapse"));
    assert_eq!(
        p1.source_url.as_deref(),
        Some("https://video.example.org/watch?v=vid-9876")
    );
    assert_eq!(p1.evidence.download_client.as_deref(), Some("yt-dlp"));
    assert_eq!(
        p1.evidence.origin_host.as_deref(),
        Some("video.example.org")
    );
    assert_eq!(p1.ext["extractor_key"], "GenericVideoHost");
    assert!(
        p1.authors
            .iter()
            .any(|a| a.name == "Alpine Creator" && a.external_id.as_deref() == Some("creator-42"))
    );

    // 2a. gallery-dl with object tags.
    let gdl_obj = json!({
        "category": "generic_gallery",
        "gallery_id": 4242,
        "title": "Botanical Plate",
        "artist": ["Clara"],
        "group": "Flora Press",
        "date": "2024-09-20 12:00:00",
        "source": "https://art.example.org/posts/4242",
        "tags": {
            "subject": ["fern", "moss"],
            "medium": ["ink"]
        }
    });
    let p2 = parse_downloader_info_json(&serde_json::to_vec(&gdl_obj).unwrap()).unwrap();
    assert_eq!(p2.evidence.download_client.as_deref(), Some("gallery-dl"));
    assert!(p2.tags.contains(&ParsedSidecarTag {
        name: "fern".into(),
        namespace: Some("subject".into()),
    }));
    assert!(
        p2.authors
            .iter()
            .any(|a| a.name == "Clara" && a.role == "artist")
    );
    assert!(
        p2.authors
            .iter()
            .any(|a| a.name == "Flora Press" && a.role == "group")
    );

    // 2b. gallery-dl with array tags.
    let gdl_arr = json!({
        "title": "Sketch Sheet",
        "artist": "Sora",
        "source": "https://art.example.org/posts/4243",
        "tags": ["medium:pencil", "monochrome"]
    });
    let p3 = parse_downloader_info_json(&serde_json::to_vec(&gdl_arr).unwrap()).unwrap();
    assert!(p3.tags.contains(&ParsedSidecarTag {
        name: "pencil".into(),
        namespace: Some("medium".into()),
    }));
    assert!(p3.tags.contains(&ParsedSidecarTag {
        name: "monochrome".into(),
        namespace: None,
    }));

    // 3. Downie4 schema.
    let downie = json!({
        "__type": "com.charliemonroe.Downie.4.metadata",
        "title": "Evening Lecture",
        "pageURL": "https://media.example.org/lectures/77",
        "downloadDate": 1735689600,
        "originalFilename": "lecture_77.mp4",
        "description": "Public lecture recording."
    });
    let p4 = parse_downloader_info_json(&serde_json::to_vec(&downie).unwrap()).unwrap();
    assert_eq!(p4.evidence.download_client.as_deref(), Some("downie4"));
    assert_eq!(p4.evidence.original_name.as_deref(), Some("lecture_77.mp4"));
    assert_eq!(p4.downloaded_ms, Some(1_735_689_600_000));

    // Privacy rejection on signed webpage_url and > 2 MiB size cap.
    let signed_page = json!({
        "extractor_key": "Generic",
        "webpage_url": "https://cdn.example.org/watch?X-Amz-Signature=deadbeef&X-Amz-Credential=abc",
        "title": "Leaked"
    });
    assert_eq!(
        parse_downloader_info_json(&serde_json::to_vec(&signed_page).unwrap())
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        parse_downloader_info_json(&vec![b' '; MAX_INFO_JSON_BYTES + 1])
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
}

#[test]
fn generic_json_supports_v1_schema_field_map_and_rejects_deep_nesting_or_oversize() {
    let v1 = json!({
        "schema": "trove.sidecar.v1",
        "title": "Canonical Record",
        "aliases": ["Alt Name"],
        "summary": "A".repeat(MAX_SUMMARY_BYTES + 200),
        "published_at": "2026-03-01T12:00:00Z",
        "source_url": "https://archive.example.org/item/1",
        "authors": [{"name": "Author One", "role": "creator"}],
        "tags": [{"name": "landscape", "namespace": "genre"}],
        "ext": {"catalog_code": "ARC-1"}
    });
    let parsed = parse_generic_json(&serde_json::to_vec(&v1).unwrap()).unwrap();
    assert_eq!(parsed.title.as_deref(), Some("Canonical Record"));
    assert_eq!(parsed.summary.as_ref().unwrap().len(), MAX_SUMMARY_BYTES);
    assert_eq!(
        parsed.body_text.as_ref().unwrap().len(),
        MAX_SUMMARY_BYTES + 200
    );

    // Configurable JSON Pointer mapping.
    let custom = json!({
        "meta": {
            "heading": "Mapped Work",
            "when": "2025-11-05",
            "link": "https://docs.example.org/doc/55",
            "creator": {"name": "Mapped Author", "role": "editor"},
            "labels": ["topic:science", "open"]
        },
        "custom": {"edition": "2nd"}
    });
    let map = SidecarFieldMap {
        title: Some("/meta/heading".into()),
        published: Some("/meta/when".into()),
        source_url: Some("/meta/link".into()),
        authors: Some("/meta/creator".into()),
        tags: Some("/meta/labels".into()),
        ext_fields: BTreeMap::from([("edition".into(), "/custom/edition".into())]),
        ..SidecarFieldMap::default()
    };
    let mapped = parse_generic_json_with_map(&serde_json::to_vec(&custom).unwrap(), &map).unwrap();
    assert_eq!(mapped.title.as_deref(), Some("Mapped Work"));
    assert_eq!(mapped.ext["edition"], "2nd");
    assert_eq!(mapped.authors[0].role, "editor");

    // Nesting depth > 16 rejected before parse!
    let mut deep = String::new();
    for _ in 0..17 {
        deep.push_str("{\"a\":");
    }
    deep.push('1');
    for _ in 0..17 {
        deep.push('}');
    }
    assert_eq!(
        parse_generic_json(deep.as_bytes()).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        parse_generic_json_with_map(deep.as_bytes(), &map)
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // Oversize > 1 MiB and secret ext key rejected.
    assert_eq!(
        parse_generic_json(&vec![b' '; MAX_GENERIC_JSON_BYTES + 1])
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    let secret_ext = json!({
        "schema": "trove.sidecar.v1",
        "title": "Bad",
        "ext": {"cookie": "sid=leak"}
    });
    assert_eq!(
        parse_generic_json(&serde_json::to_vec(&secret_ext).unwrap())
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
}

#[test]
fn macos_xattr_decodes_bplist00_xml_plist_and_quarantine_with_privacy_filtering() {
    // 1. Binary plist `bplist00` with mixed signed CDN URL + clean referrer page URL (including Unicode).
    let bplist = build_bplist00_string_array(&[
        "https://cdn.example.org/dl/file.mp4?Expires=1700000000&Signature=deadbeef",
        "https://archive.example.org/posts/777",
        "file:///Users/alice/Downloads/local.mp4",
        "https://archive.example.org/作品/888",
    ]);
    let wf = parse_where_froms(&bplist).unwrap();
    assert_eq!(wf.filtered_unsafe_count, 2);
    assert_eq!(
        wf.public_urls,
        vec![
            "https://archive.example.org/posts/777",
            "https://archive.example.org/作品/888"
        ]
    );

    // 2. XML plist with standard plist DTD header (using reserved `.invalid` fixture domain).
    let xml_plist = br#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Example//DTD PLIST 1.0//EN" "http://dtd.plist.invalid/PropertyList-1.0.dtd">
<plist version="1.0">
<array>
  <string>https://cdn.example.org/media.jpg?token=secret</string>
  <string>https://gallery.example.org/items/42</string>
</array>
</plist>"#;
    let wf_xml = parse_where_froms(xml_plist).unwrap();
    assert_eq!(wf_xml.filtered_unsafe_count, 1);
    assert_eq!(
        wf_xml.public_urls,
        vec!["https://gallery.example.org/items/42"]
    );

    // XML plist with entity declaration / internal DTD subset MUST fail closed.
    let malicious_plist = br#"<?xml version="1.0"?>
<!DOCTYPE plist [<!ENTITY xxe SYSTEM "file:///etc/passwd">]>
<plist version="1.0"><array><string>&xxe;</string></array></plist>"#;
    assert_eq!(
        parse_where_froms(malicious_plist).unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    // 3. `com.apple.quarantine` parsing + combined `parse_xattr_clues`.
    let quarantine = b"0081;65a1b2c3;Example%20Browser;11111111-2222-3333-4444-555555555555";
    let q = parse_quarantine(quarantine).unwrap();
    assert_eq!(q.flags_hex, "0081");
    assert_eq!(q.downloaded_ms, 0x65a1_b2c3_i64 * 1000);
    assert_eq!(q.download_client, "Example Browser");

    let combined = parse_xattr_clues(Some(&bplist), Some(quarantine)).unwrap();
    assert_eq!(combined.format, Some(SidecarFormat::MacOsXattr));
    assert_eq!(
        combined.source_url.as_deref(),
        Some("https://archive.example.org/posts/777")
    );
    assert_eq!(
        combined.evidence.origin_host.as_deref(),
        Some("archive.example.org")
    );
    assert_eq!(
        combined.evidence.download_client.as_deref(),
        Some("Example Browser")
    );
    assert_eq!(combined.downloaded_ms, Some(0x65a1_b2c3_i64 * 1000));
    assert_eq!(combined.ext["filtered_unsafe_where_froms"], 2);
}

#[test]
fn bplist00_dag_exponential_bomb_is_rejected_fast() {
    // Construct a compact binary plist (< 256 bytes) forming a binary DAG of
    // depth 15 where node `i` is a 2-element array referencing node `i + 1`
    // twice (2^15 = 32,768 logical visits, far exceeding MAX_BPLIST_NODE_VISITS = 4,096).
    let levels: u8 = 15;
    let leaf_idx = levels;
    let num_objects = (levels as usize) + 1;

    let mut buf = Vec::new();
    buf.extend_from_slice(b"bplist00");

    let mut offsets: Vec<u16> = Vec::with_capacity(num_objects);
    for i in 0..levels {
        offsets.push(buf.len() as u16);
        let child = i + 1;
        // Array of 2 refs (`0xA2`) pointing to the same child twice.
        buf.push(0xA2);
        buf.push(child);
        buf.push(child);
    }
    // Leaf ASCII string `"https://example.org/p"` (21 bytes -> extended length `0x5F 0x10 21`).
    offsets.push(buf.len() as u16);
    let leaf = b"https://example.org/p";
    buf.push(0x5F);
    buf.push(0x10);
    buf.push(leaf.len() as u8);
    buf.extend_from_slice(leaf);

    let offset_table_offset = buf.len() as u64;
    for off in &offsets {
        buf.extend_from_slice(&off.to_be_bytes());
    }

    let mut trailer = [0u8; 32];
    trailer[6] = 2; // offset_int_size
    trailer[7] = 1; // object_ref_size
    trailer[8..16].copy_from_slice(&(num_objects as u64).to_be_bytes());
    trailer[16..24].copy_from_slice(&0u64.to_be_bytes()); // top_object = 0
    trailer[24..32].copy_from_slice(&offset_table_offset.to_be_bytes());
    buf.extend_from_slice(&trailer);

    assert!(buf.len() < 256, "DAG bomb fixture should be compact");
    assert_eq!(leaf_idx, 15);
    let err = parse_where_froms(&buf).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArgument);
}

#[test]
fn sidecar_tag_namespace_amplification_dos_fails_closed_across_all_parsers() {
    let huge_ns = "a".repeat(32_768);
    let short_tags: Vec<String> = (0..1_500).map(|i| format!("t{i}")).collect();

    // 1. `info_json` (gallery-dl object tag map): huge shared namespace × 1500 tags.
    let mut info_tag_map = serde_json::Map::new();
    info_tag_map.insert(
        huge_ns.clone(),
        serde_json::Value::Array(
            short_tags
                .iter()
                .cloned()
                .map(serde_json::Value::String)
                .collect(),
        ),
    );
    let info_bomb = serde_json::to_vec(&json!({
        "title": "Info Bomb",
        "tags": info_tag_map,
    }))
    .unwrap();
    assert_eq!(
        parse_downloader_info_json(&info_bomb).unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    // 2. `generic_json` (field-mapped object tag map): huge shared namespace × 1500 tags.
    let field_map = SidecarFieldMap {
        title: Some("/title".into()),
        tags: Some("/tags".into()),
        ..SidecarFieldMap::default()
    };
    assert_eq!(
        parse_generic_json_with_map(&info_bomb, &field_map)
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // 3. `gallery_txt` (`> <huge_ns>: t0, t1, ...`): huge shared namespace × 1500 tags.
    let txt_bomb = format!(
        "Gallery Title\nTags:\n> {huge_ns}: {}\n",
        short_tags.join(", ")
    );
    assert_eq!(
        parse_gallery_info_txt(txt_bomb.as_bytes())
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // 4. Valid short namespace × > MAX_SIDECAR_TAGS (1,200 tags) also fails closed immediately.
    let many_tags: Vec<String> = (0..1_200).map(|i| format!("t{i}")).collect();
    let many_json = serde_json::to_vec(&json!({
        "title": "Too Many Tags",
        "tags": {"genre": many_tags}
    }))
    .unwrap();
    assert_eq!(
        parse_downloader_info_json(&many_json).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        parse_generic_json_with_map(&many_json, &field_map)
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    let many_txt = format!("Title\nTags:\n> genre: {}\n", many_tags.join(", "));
    assert_eq!(
        parse_gallery_info_txt(many_txt.as_bytes())
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
}
