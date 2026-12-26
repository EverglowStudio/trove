//! Bounded validation of non-fragmented MP4 in native subscriptions.
//! Skip payloads using their declared extents. Only feed ftyp and moov to
//! mp4parse, then check the video sample table against actual mdat boundaries.
mod hevc;
#[cfg(test)]
mod tests;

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

pub(super) enum Probe {
    Verified,
    External,
}

#[cfg(any(target_os = "ios", test))]
pub(super) async fn validate(path: &Path, expected: u64, stop: &CancellationToken) -> Result<()> {
    match probe(path, expected, stop, false).await? {
        Probe::Verified => Ok(()),
        Probe::External => Err(BAD),
    }
}

pub(super) async fn probe(
    path: &Path,
    expected: u64,
    stop: &CancellationToken,
    desktop: bool,
) -> Result<Probe> {
    let budget = Budget {
        stop: stop.clone(),
        started: Instant::now(),
    };
    budget.check()?;
    if expected > MAX_BYTES {
        return Ok(Probe::External);
    }
    if expected < 24 {
        return Err(BAD);
    }
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let file = File::open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() != expected {
            return Err(BAD);
        }
        let result = inspect(file, expected, &budget, desktop);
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

fn inspect(mut file: File, len: u64, budget: &Budget, desktop: bool) -> Result<Probe> {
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
            return Ok(Probe::External);
        }
        let (size, head) = match u32::from_be_bytes(header[..4].try_into().unwrap()) {
            0 => return Ok(Probe::External),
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
            b"moof" => return Ok(Probe::External),
            b"mdat" => {
                if payload.is_some() {
                    return Ok(Probe::External);
                }
                if size == head {
                    return Err(BAD);
                }
                payload = Some(offset + head..offset + size);
            }
            b"ftyp" | b"moov" => {
                movie |= kind == b"moov";
                if size > MAX_METADATA - metadata.len() as u64 {
                    if desktop {
                        return Ok(Probe::External);
                    }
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
    let Ok(context) = mp4parse::read_mp4(&mut Cancellable {
        data: &metadata,
        budget,
    }) else {
        return Ok(Probe::External);
    };
    if context.mvex.is_some() || context.tracks.len() > 32 {
        return Ok(Probe::External);
    }
    if desktop {
        if local_movie(&metadata, &context, budget).is_none() {
            return Ok(Probe::External);
        }
        for track in context.tracks.iter() {
            valid(track, &metadata, &payload, budget).ok_or(BAD)?;
        }
        return Ok(Probe::Verified);
    }
    for track in context.tracks.iter() {
        budget.check()?;
        if matches!(track.track_type, TrackType::Video)
            && valid(track, &metadata, &payload, budget).is_some()
        {
            return Ok(Probe::Verified);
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
    // A non-default AAC track can legitimately have the enabled bit clear.
    // Its complete sample table is still checked below.
    if (track.tkhd.as_ref()?.disabled && matches!(track.track_type, TrackType::Video))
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
            SampleEntry::Audio(audio)
                if matches!(track.track_type, TrackType::Audio)
                    && audio.channelcount > 0
                    && audio.samplerate > 0.0
                    && audio.protection_info.is_empty() => {}
            SampleEntry::Video(video)
                if matches!(track.track_type, TrackType::Video)
                    && video.width != 0
                    && video.height != 0
                    && !matches!(
                        video.codec_type,
                        mp4parse::CodecType::Unknown | mp4parse::CodecType::EncryptedVideo
                    ) => {}
            SampleEntry::Unknown
                if matches!(track.track_type, TrackType::Video)
                    && *hevc_entries.get(description)? => {}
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

// mp4parse keeps the sample data reference private and drops the movie duration.
// Restrict the desktop shortcut to a single local description per track and a
// video covering the movie timeline. Leave other layouts to the host verifier.
fn local_movie(metadata: &[u8], context: &mp4parse::MediaContext, budget: &Budget) -> Option<()> {
    use hevc::{child, next_box};
    let mut movie = child(metadata, b"moov", budget)?;
    let header = child(movie, b"mvhd", budget)?;
    if header.first()? != &0 || context.timescale?.0 == 0 || !context.psshs.is_empty() {
        return None;
    }
    let duration = u32::from_be_bytes(header.get(16..20)?.try_into().ok()?);
    if duration == 0 || duration == u32::MAX {
        return None;
    }
    let mut tracks = context.tracks.iter();
    let mut video = false;
    while !movie.is_empty() {
        let (kind, trak) = next_box(&mut movie, budget)?;
        if kind != b"trak" {
            continue;
        }
        let track = tracks.next()?;
        let media = child(trak, b"mdia", budget)?;
        let info = child(media, b"minf", budget)?;
        let refs = child(child(info, b"dinf", budget)?, b"dref", budget)?;
        // One url entry, self-contained flag set, no external location.
        let (header, mut urls) = refs.split_at_checked(8)?;
        let (kind, flags) = next_box(&mut urls, budget)?;
        if header != 1u64.to_be_bytes()
            || !urls.is_empty()
            || kind != b"url "
            || flags != 1u32.to_be_bytes()
        {
            return None;
        }
        let desc = child(child(info, b"stbl", budget)?, b"stsd", budget)?;
        let (head, mut entries) = desc.split_at_checked(8)?;
        let (codec, entry) = next_box(&mut entries, budget)?;
        if head != 1u64.to_be_bytes() || !entries.is_empty() || entry.get(6..8)? != [0, 1] {
            return None;
        }
        match (&track.track_type, codec) {
            (TrackType::Video, b"hvc1" | b"hev1" | b"avc1" | b"mp4v") if !video => {
                let ticks = track.duration.as_ref()?.0;
                let scale = track.timescale.as_ref()?.0;
                if track.tkhd.as_ref()?.duration != u64::from(duration)
                    || ticks.checked_mul(context.timescale?.0)?
                        != u64::from(duration).checked_mul(scale)?
                {
                    return None;
                }
                video = true;
            }
            (TrackType::Audio, b"mp4a") => {
                let SampleEntry::Audio(audio) = track.stsd.as_ref()?.descriptions.first()? else {
                    return None;
                };
                if !matches!(audio.codec_type, mp4parse::CodecType::AAC) {
                    return None;
                }
            }
            _ => return None,
        }
    }
    (video && tracks.next().is_none()).then_some(())
}
