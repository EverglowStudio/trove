//! Bounded validation for non-fragmented MP4 on hosts without process spawning.
//! Skip payloads using their declared extents. Only feed ftyp and moov to
//! mp4parse, then check the video sample table against actual mdat boundaries.
mod hevc;

use crate::{Error, Result};
use mp4parse::{SampleEntry, Track, TrackType};
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    path::Path,
    time::{Duration, Instant},
};
use weft_core::CancellationToken;
pub(super) const MAX_BYTES: u64 = 16 * 1024 * 1024 * 1024;
const MAX_METADATA: u64 = 16 * 1024 * 1024;
const BAD: Error = Error::Evidence("invalid or unsupported MP4 video");

struct Budget {
    stop: CancellationToken,
    started: Instant,
}
impl Budget {
    fn check(&self) -> Result<()> {
        if self.stop.is_cancelled() {
            Err(Error::Closed)
        } else if self.started.elapsed() > Duration::from_secs(15) {
            Err(Error::Capacity)
        } else {
            Ok(())
        }
    }
}

pub(super) async fn validate(path: &Path, expected: u64, stop: &CancellationToken) -> Result<()> {
    let budget = Budget {
        stop: stop.clone(),
        started: Instant::now(),
    };
    budget.check()?;
    if !(24..=MAX_BYTES).contains(&expected) {
        return Err(BAD);
    }
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let file = File::open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() != expected {
            return Err(BAD);
        }
        let result = inspect(file, expected, &budget);
        budget.check()?;
        result
    })
    .await?
}

struct Cancellable<'a> {
    data: &'a [u8],
    budget: &'a Budget,
}
impl Read for Cancellable<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.budget.check().is_err() {
            return Err(io::Error::other("MP4 inspection stopped"));
        }
        self.data.read(buf)
    }
}

fn inspect(mut file: File, len: u64, budget: &Budget) -> Result<()> {
    let mut offset = 0;
    let mut metadata = Vec::new();
    let mut payload = None;
    let mut movie = false;
    for _ in 0..4096 {
        budget.check()?;
        if offset == len {
            break;
        }
        file.seek(SeekFrom::Start(offset))?;
        let mut header = [0; 8];
        file.read_exact(&mut header)?;
        let kind = &header[4..];
        if offset == 0 && kind != b"ftyp" {
            return Err(BAD);
        }
        let (size, head) = match u32::from_be_bytes(header[..4].try_into().unwrap()) {
            1 => {
                let mut wide = [0; 8];
                file.read_exact(&mut wide)?;
                (u64::from_be_bytes(wide), 16)
            }
            n => (u64::from(n), 8),
        };
        if size < head || size > len - offset {
            return Err(BAD);
        }
        match kind {
            b"ftyp" if offset != 0 => return Err(BAD),
            b"moov" if movie => return Err(BAD),
            b"moof" => return Err(BAD),
            b"mdat" => {
                if payload.is_some() || size == head {
                    return Err(BAD);
                }
                payload = Some(offset + head..offset + size);
            }
            b"ftyp" | b"moov" => {
                movie |= kind == b"moov";
                if size > MAX_METADATA - metadata.len() as u64 {
                    return Err(Error::Capacity);
                }
                file.seek(SeekFrom::Start(offset))?;
                let old = metadata.len();
                metadata.resize(old + size as usize, 0);
                for buf in metadata[old..].chunks_mut(65536) {
                    budget.check()?;
                    file.read_exact(buf)?;
                }
            }
            _ => {}
        }
        offset += size;
    }
    if offset != len || !movie {
        return Err(BAD);
    }
    let payload = payload.ok_or(BAD)?;
    let context = mp4parse::read_mp4(&mut Cancellable {
        data: &metadata,
        budget,
    })
    .map_err(|_| BAD)?;
    if context.mvex.is_some() || context.tracks.len() > 32 {
        return Err(BAD);
    }
    for track in context.tracks.iter() {
        budget.check()?;
        if matches!(track.track_type, TrackType::Video)
            && valid(track, &metadata, &payload, budget).is_some()
        {
            return Ok(());
        }
    }
    Err(BAD)
}

fn valid(
    track: &Track,
    metadata: &[u8],
    payload: &std::ops::Range<u64>,
    budget: &Budget,
) -> Option<()> {
    let scale = track.timescale.as_ref()?.0;
    let duration = track.duration.as_ref()?.0;
    if track.tkhd.as_ref()?.disabled
        || scale == 0
        || duration == 0
        || duration > scale.checked_mul(12 * 3600)?
    {
        return None;
    }
    let entries = &track.stsd.as_ref()?.descriptions;
    let chunks = &track.stco.as_ref()?.offsets;
    let runs = &track.stsc.as_ref()?.samples;
    let sizes = track.stsz.as_ref()?;
    if chunks.is_empty() || runs.first()?.first_chunk != 1 {
        return None;
    }
    let mut samples = 0u64;
    let mut ticks = 0u64;
    for s in track.stts.as_ref()?.samples.iter() {
        if s.sample_delta == 0 || s.sample_count == 0 {
            return None;
        }
        samples = samples.checked_add(u64::from(s.sample_count))?;
        ticks = ticks.checked_add(u64::from(s.sample_count) * u64::from(s.sample_delta))?;
    }
    if samples == 0
        || samples > 3_000_000
        || ticks != duration
        || (sizes.sample_size == 0 && sizes.sample_sizes.len() as u64 != samples)
    {
        return None;
    }
    let hevc_entries = if entries
        .iter()
        .any(|entry| matches!(entry, SampleEntry::Unknown))
    {
        hevc::descriptions(metadata, track.id, entries.len(), budget)?
    } else {
        Vec::new()
    };
    let mut index = 0;
    let mut end = payload.start;
    for (i, run) in runs.iter().enumerate() {
        let first = run.first_chunk.checked_sub(1)? as usize;
        let next = runs
            .get(i + 1)
            .map_or(chunks.len(), |r| r.first_chunk.saturating_sub(1) as usize);
        if first >= next || run.samples_per_chunk == 0 {
            return None;
        }
        let description = run.sample_description_index.checked_sub(1)? as usize;
        match entries.get(description)? {
            SampleEntry::Video(video)
                if video.width != 0
                    && video.height != 0
                    && !matches!(
                        video.codec_type,
                        mp4parse::CodecType::Unknown | mp4parse::CodecType::EncryptedVideo
                    ) => {}
            SampleEntry::Unknown if *hevc_entries.get(description)? => {}
            _ => return None,
        }
        for &chunk in chunks.get(first..next)? {
            if chunk < end {
                return None;
            }
            end = chunk;
            for _ in 0..run.samples_per_chunk {
                if index % 1024 == 0 {
                    budget.check().ok()?
                }
                if index >= samples {
                    return None;
                }
                let bytes = if sizes.sample_size == 0 {
                    *sizes.sample_sizes.get(index as usize)?
                } else {
                    sizes.sample_size
                };
                end = end.checked_add(u64::from(bytes))?;
                if bytes == 0 || end > payload.end {
                    return None;
                }
                index += 1;
            }
        }
    }
    (index == samples).then_some(())
}
