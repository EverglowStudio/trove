//! In-memory posting lists for the host's append-only JSONL. Index just the
//! complete prefix already visited by job queries. A cursor ahead of that
//! prefix still seeks directly to its own offset, including after a restart.
use super::*;
use std::{
    collections::HashMap,
    os::unix::fs::FileExt,
    sync::{Arc, Mutex},
};

// A non-UUID command's digest and a UUID command are disjoint identities.
// Never hash a UUID to guess a second command to include in the results.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum JobIdentity {
    Command(uuid::Uuid),
    Request(blake3::Hash),
}

impl JobIdentity {
    fn command(id: &str) -> Option<Self> {
        let uuid = uuid::Uuid::parse_str(id).ok()?;
        (!uuid.is_nil()
            && uuid
                .hyphenated()
                .encode_lower(&mut uuid::Uuid::encode_buffer())
                .as_bytes()
                == id.as_bytes())
        .then_some(Self::Command(uuid))
    }

    pub(super) fn parse(id: &str) -> Option<Self> {
        if crate::runtime::valid_target_key(id) {
            blake3::Hash::from_hex(id).ok().map(Self::Request)
        } else {
            Self::command(id)
        }
    }
}

type Segments = HashMap<String, Arc<Mutex<Prefix>>>;

#[derive(Clone, Default)]
pub(crate) struct LogIndex {
    segments: Arc<Mutex<Segments>>,
    rolling_prefix: Option<&'static str>,
}

struct Prefix {
    // Keep the inode alive even on filesystems without a creation timestamp.
    _file: File,
    end: u64,
    jobs: HashMap<JobIdentity, Vec<Posting>>,
}

struct Posting {
    timestamp_ms: i64,
    start: u32,
    len: u32,
}

// Borrow the common wire shape without building every field or formatting
// identifiers for unrelated jobs. Escaped strings and other JSON shapes take
// the exact same projection as an unfiltered query.
#[derive(serde::Deserialize)]
struct Header<'a> {
    timestamp_ms: i64,
    level: &'a str,
    target: &'a str,
    #[serde(borrow)]
    fields: Fields<'a>,
}

#[derive(serde::Deserialize)]
struct Fields<'a> {
    job_id: Option<&'a str>,
    event: Option<&'a str>,
}

fn job_record(line: &[u8]) -> Result<Option<(JobIdentity, i64)>> {
    let (id, ms) = match serde_json::from_slice::<Header>(line) {
        Ok(h) if matches!(h.level, "TRACE" | "DEBUG" | "INFO" | "WARN" | "ERROR") => {
            let id = match (h.target, h.fields.event) {
                ("trove::management", _) => h.fields.job_id.and_then(JobIdentity::command),
                ("weft.ingest", Some("ingest.stage")) => {
                    h.fields.job_id.and_then(JobIdentity::parse)
                }
                _ => None,
            };
            (id, h.timestamp_ms)
        }
        _ => {
            let entry = record::project(line, None)?;
            (
                entry
                    .job_id
                    .as_deref()
                    .or(entry.ingest_request_id.as_deref())
                    .and_then(JobIdentity::parse),
                entry.timestamp_ms,
            )
        }
    };
    Ok(id.map(|id| (id, ms)))
}

impl LogIndex {
    pub(in crate::runtime::operations) fn for_host(&self, paths: &crate::store::HostPaths) -> Self {
        Self {
            segments: self.segments.clone(),
            rolling_prefix: paths.rolling_log_prefix,
        }
    }

    pub(super) fn retained(&self, dir: &Path) -> Result<Vec<Segment>> {
        let segments = retained(dir, self.rolling_prefix)?;
        self.segments
            .lock()
            .expect("log index")
            .retain(|id, _| segments.iter().any(|s| s.id == *id));
        Ok(segments)
    }

    fn prefix(&self, segment: &Segment) -> Result<Arc<Mutex<Prefix>>> {
        let mut cache = self.segments.lock().expect("log index");
        if let Some(existing) = cache.get(&segment.id) {
            return Ok(existing.clone());
        }
        let prefix = Arc::new(Mutex::new(Prefix {
            _file: segment.file.try_clone()?,
            end: 0,
            jobs: HashMap::new(),
        }));
        if cache.len() <= HISTORY_FILES {
            cache.insert(segment.id.clone(), prefix.clone());
        }
        Ok(prefix)
    }

    pub(super) fn scan(
        &self,
        segment: &mut Segment,
        latest: bool,
        position: &mut Cursor,
        query: &Query<'_>,
        mut deliver: impl FnMut(HostLogEntry) -> bool,
    ) -> Result<bool> {
        seek_cursor(segment, position.offset)?;
        let mut line = Vec::new();
        let mut project = |line: &[u8], position: &Cursor| -> Result<bool> {
            let mut entry = record::project(line, Some(query.diagnostics))?;
            if record::matches(query.filter, &entry) {
                entry.cursor = position.encode();
                return Ok(deliver(entry));
            }
            Ok(false)
        };
        let prefix = query.job.map(|_| self.prefix(segment)).transpose()?;
        let mut cached = prefix
            .as_ref()
            .map(|index| index.lock().expect("log segment index"));
        if let (Some(job), Some(index)) = (query.job, cached.as_ref())
            && position.offset < index.end
            && index.end <= segment.size
        {
            if let Some(rows) = index.jobs.get(&job) {
                let first = rows.partition_point(|row| u64::from(row.start) < position.offset);
                for row in &rows[first..] {
                    query.check_cancelled()?;
                    if !query.in_range(row.timestamp_ms) {
                        continue;
                    }
                    line.resize(row.len as usize, 0);
                    segment
                        .file
                        .read_exact_at(&mut line, u64::from(row.start))?;
                    position.offset = u64::from(row.start) + u64::from(row.len);
                    if project(&line, position)? {
                        return Ok(true);
                    }
                }
            }
            position.offset = index.end;
            segment.file.seek(SeekFrom::Start(index.end))?;
        }

        let mut reader = BufReader::new((&mut segment.file).take(segment.size - position.offset));
        loop {
            query.check_cancelled()?;
            line.clear();
            let bytes = Read::by_ref(&mut reader)
                .take(MAX_RECORD_BYTES as u64 + 1)
                .read_until(b'\n', &mut line)?;
            if bytes == 0 {
                return Ok(false);
            }
            if bytes > MAX_RECORD_BYTES || (!latest && !line.ends_with(b"\n")) {
                return Err(Error::LogCorrupt);
            }
            if !line.ends_with(b"\n") {
                return Ok(false); // A concurrent append has no complete record yet.
            }
            let start = position.offset;
            position.offset += bytes as u64;
            if let (Some(job), Some(index)) = (query.job, cached.as_mut()) {
                let hit = job_record(&line)?;
                if index.end == start {
                    if let Some((id, timestamp_ms)) = hit {
                        index.jobs.entry(id).or_default().push(Posting {
                            timestamp_ms,
                            start: start as u32,
                            len: bytes as u32,
                        });
                    }
                    query
                        .indexed_bytes
                        .set(query.indexed_bytes.get() + bytes as u64);
                    index.end = position.offset;
                }
                if !hit.is_some_and(|(id, ms)| id == job && query.in_range(ms)) {
                    continue;
                }
            }
            if project(&line, position)? {
                return Ok(true);
            }
        }
    }
}
