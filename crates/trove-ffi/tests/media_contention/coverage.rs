//! A player may seek over zero-filled MP4 padding. Repeated requests must
//! never compensate for missing media bytes, metadata, or box headers.
use std::{
    io::{Read, Seek, SeekFrom},
    ops::Range,
};

fn uncovered(size: u64, requests: &mut [Range<u64>]) -> Vec<Range<u64>> {
    requests.sort_unstable_by_key(|r| r.start);
    let mut next = 0;
    let mut gaps = Vec::new();
    for span in requests {
        assert!(span.start < span.end && span.end <= size);
        if span.start > next {
            gaps.push(next..span.start);
        }
        next = next.max(span.end);
    }
    if next < size {
        gaps.push(next..size);
    }
    gaps
}

fn padding(input: &mut (impl Read + Seek), size: u64) -> Vec<Range<u64>> {
    let mut start = 0;
    let mut zeros = Vec::new();
    while start < size {
        input.seek(SeekFrom::Start(start)).unwrap();
        let mut header = [0; 8];
        input.read_exact(&mut header).unwrap();
        let (len, prefix) = match u32::from_be_bytes(header[..4].try_into().unwrap()) {
            0 => (size - start, 8),
            1 => {
                let mut extended = [0; 8];
                input.read_exact(&mut extended).unwrap();
                (u64::from_be_bytes(extended), 16)
            }
            n => (u64::from(n), 8),
        };
        assert!(prefix <= len && len <= size - start);
        let end = start + len;
        if &header[4..] == b"free" && len > prefix {
            let mut buf = [0; 8192];
            let mut left = len - prefix;
            while left != 0 {
                let n = left.min(buf.len() as u64) as usize;
                input.read_exact(&mut buf[..n]).unwrap();
                if buf[..n].iter().any(|&b| b != 0) {
                    break;
                }
                left -= n as u64;
            }
            if left == 0 {
                zeros.push(start + prefix..end);
            }
        }
        start = end;
    }
    zeros
}

fn accounted(gaps: &[Range<u64>], padding: &[Range<u64>]) -> bool {
    gaps.iter().all(|gap| {
        padding
            .iter()
            .any(|free| free.start <= gap.start && gap.end <= free.end)
    })
}

pub(super) fn verify(
    path: &std::path::Path,
    size: u64,
    sent: &[u64; 4],
    players: &mut [Vec<Range<u64>>; 2],
) {
    let mut file = std::fs::File::open(path).unwrap();
    assert_eq!(file.metadata().unwrap().len(), size);
    let zeros = padding(&mut file, size);
    for (i, requests) in players.iter_mut().enumerate() {
        let gaps = uncovered(size, requests);
        let total = requests.iter().map(|r| r.end - r.start).sum::<u64>();
        println!(
            "player={i} requests={} total={total} size={size} gaps={gaps:?} zero_padding={zeros:?}",
            requests.len()
        );
        assert_eq!(total, sent[i]);
        assert!(accounted(&gaps, &zeros), "missing non-padding bytes");
    }
}

#[test]
fn duplicates_cannot_hide_missing_data_or_a_box_header() {
    let mut input = std::io::Cursor::new(b"\0\0\0\x0cfree\0\0\0\0\0\0\0\x0cmdat\0\0\0\0");
    let free = padding(&mut input, 24);
    assert_eq!(free, vec![8..12]);
    let gaps = |end| uncovered(24, &mut [end..24, 0..8, 0..8]);
    assert!(accounted(&gaps(12), &free));
    assert!(!accounted(&gaps(13), &free));
    assert!(!accounted(&uncovered(24, &mut [0..23, 0..8]), &free));
    assert!(!accounted(&uncovered(24, &mut [1..24, 1..24]), &free));
}

#[test]
fn nonzero_payload_is_not_skippable_padding() {
    let mut input = std::io::Cursor::new(b"\0\0\0\x01free\0\0\0\0\0\0\0\x14\0\0\0\x01");
    assert!(padding(&mut input, 20).is_empty());
}
