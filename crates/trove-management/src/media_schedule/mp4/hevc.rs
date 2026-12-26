//! mp4parse 0.17 discards HEVC sample descriptions as Unknown. Match the
//! original stsd by the parser's zero-based trak ordinal and entry index.
use super::Budget;

pub(super) fn next_box<'a>(data: &mut &'a [u8], budget: &Budget) -> Option<(&'a [u8], &'a [u8])> {
    budget.check().ok()?;
    let tag = data.get(4..8)?;
    let (size, header) = match u32::from_be_bytes(data[..4].try_into().ok()?) {
        1 => (
            usize::try_from(u64::from_be_bytes(data.get(8..16)?.try_into().ok()?)).ok()?,
            16,
        ),
        n => (n as usize, 8),
    };
    let (item, rest) = data.split_at_checked(size)?;
    *data = rest;
    Some((tag, item.get(header..)?))
}

pub(super) fn child<'a>(mut data: &'a [u8], tag: &[u8; 4], budget: &Budget) -> Option<&'a [u8]> {
    let mut found = None;
    while !data.is_empty() {
        let (kind, body) = next_box(&mut data, budget)?;
        if kind == tag && found.replace(body).is_some() {
            return None;
        }
    }
    found
}

pub(super) fn descriptions(
    metadata: &[u8],
    mut track: usize,
    count: usize,
    budget: &Budget,
) -> Option<Vec<bool>> {
    let mut movie = child(metadata, b"moov", budget)?;
    let mut data = loop {
        let (kind, body) = next_box(&mut movie, budget)?;
        if kind == b"trak" {
            if track == 0 {
                break body;
            }
            track -= 1;
        }
    };
    for tag in [b"mdia", b"minf", b"stbl", b"stsd"] {
        data = child(data, tag, budget)?;
    }
    let (header, mut entries) = data.split_at_checked(8)?;
    if header[..4] != [0; 4] || header[4..] != (count as u32).to_be_bytes() {
        return None;
    }
    let mut supported = Vec::with_capacity(count);
    for _ in 0..count {
        let (kind, entry) = next_box(&mut entries, budget)?;
        let hevc = matches!(kind, b"hvc1" | b"hev1");
        if hevc {
            let (visual, boxes) = entry.split_at_checked(78)?;
            if visual[6..8] != [0, 1] || visual[24..26] == [0, 0] || visual[26..28] == [0, 0] {
                return None;
            }
            configuration(child(boxes, b"hvcC", budget)?, budget)?;
        }
        supported.push(hevc);
    }
    entries.is_empty().then_some(supported)
}

// ISO/IEC 14496-15 HEVCDecoderConfigurationRecord. Require a self-contained
// decoder setup; the offline probe does not scan mdat for parameter sets.
fn configuration(data: &[u8], budget: &Budget) -> Option<()> {
    let (header, mut arrays) = data.split_at_checked(23)?;
    // Version, reserved bits and lengthSizeMinusOne.
    if header[0] != 1
        || header[13] & 0xf0 != 0xf0
        || header[15] & 0xfc != 0xfc
        || header[16] & 0xfc != 0xfc
        || header[17] & 0xf8 != 0xf8
        || header[18] & 0xf8 != 0xf8
        || header[21] & 3 == 2
    {
        return None;
    }
    let mut sets = 0u16;
    for _ in 0..header[22] {
        let (array, rest) = arrays.split_at_checked(3)?;
        arrays = rest;
        let kind = array[0] & 0x3f;
        let count = u16::from_be_bytes([array[1], array[2]]);
        if array[0] & 0x40 != 0 || !matches!(kind, 32..=34 | 39 | 40) || count == 0 {
            return None;
        }
        let bit = 1 << (kind - 32);
        if sets & bit != 0 {
            return None;
        }
        sets |= bit;
        for _ in 0..count {
            budget.check().ok()?;
            let (length, rest) = arrays.split_at_checked(2)?;
            let size = u16::from_be_bytes(length.try_into().ok()?) as usize;
            let (nal, rest) = rest.split_at_checked(size)?;
            if size < 3 || nal[0] >> 1 != kind || nal[1] & 7 == 0 {
                return None;
            }
            arrays = rest;
        }
    }
    (sets & 0b111 == 0b111 && arrays.is_empty()).then_some(())
}

#[tokio::test]
#[ignore = "requires ffmpeg with 10-bit libx265"]
async fn portable_hevc_main10_requires_valid_configuration_and_samples() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("main10.mp4");
    let stop = weft_core::CancellationToken::new();
    for tag in ["hvc1", "hev1"] {
        assert!(
            std::process::Command::new("ffmpeg")
                .args([
                    "-loglevel",
                    "error",
                    "-y",
                    "-f",
                    "lavfi",
                    "-i",
                    "color=blue:s=64x64:r=10,format=yuv420p10le",
                    "-t",
                    "1",
                    "-c:v",
                    "libx265",
                    "-x265-params",
                    "pools=none:frame-threads=1:log-level=error",
                    "-tag:v",
                    tag,
                ])
                .arg(&path)
                .status()
                .unwrap()
                .success()
        );
        let bytes = std::fs::read(&path).unwrap();
        let len = bytes.len() as u64;
        super::validate(&path, len, &stop).await.unwrap();
        for (name, field, size) in [
            (tag.as_bytes(), 0, 4),  // Unknown codec with an intact hvcC.
            (tag.as_bytes(), 28, 2), // Width.
            (b"hvcC", 0, 4),         // Missing box.
            (b"hvcC", 4, 1),         // Configuration version.
            (b"hvcC", 26, 1),        // Array count.
            (b"hvcC", 30, 2),        // First NAL length.
            (b"mdhd", 20, 4),
            (b"stco", 12, 4),
            (b"stts", 16, 4),
        ] {
            let mut corrupt = bytes.clone();
            let start = bytes.windows(4).rposition(|v| v == name).unwrap() + field;
            corrupt[start..start + size].fill(0);
            std::fs::write(&path, corrupt).unwrap();
            assert!(
                super::validate(&path, len, &stop).await.is_err(),
                "{tag} accepted damaged {name:?} at {field}"
            );
        }
    }
}
