//! Shared private-file, framing, process-liveness, and socket-ownership utilities
//! for rolling upgrade runtime components.

use serde::{Serialize, de::DeserializeOwned};
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::{
        fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
        net::UnixStream as StdUnixStream,
    },
    path::{Component, Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
};
use weft_host::BoundSocket;

/// Upper bound on a single length-prefixed JSON control frame (4 MiB).
pub(crate) const MAX_RPC_FRAME_BYTES: usize = 4 * 1024 * 1024;

/// Ensure `path` exists as a private `0700` directory owned by the current effective user.
pub(crate) fn ensure_private_dir(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => weft_host::private_directory(path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
                && !parent.exists()
            {
                DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(parent)?;
            }
            match DirBuilder::new().mode(0o700).create(path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
            weft_host::private_directory(path)
        }
        Err(error) => Err(error),
    }
}

/// Confirm `path` is either absent or a regular non-symlink file.
pub(crate) fn regular_or_missing(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && !meta.file_type().is_symlink() => Ok(()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a regular file without symlink indirection",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

/// Atomically persist `value` as `0600` JSON via temp file + fsync + rename + parent fsync.
pub(crate) fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> io::Result<()> {
    regular_or_missing(path)?;
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "target file has no parent"))?;
    let payload = serde_json::to_vec(value)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    let mut tmp = tempfile::Builder::new()
        .prefix(".rolling-")
        .suffix(".tmp")
        .tempfile_in(parent)?;
    tmp.as_file()
        .set_permissions(fs::Permissions::from_mode(0o600))?;
    tmp.write_all(&payload)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|error| error.error)?;
    File::open(parent)?.sync_all()?;
    Ok(())
}

/// Open a `0600` regular file with `O_NOFOLLOW`, rejecting symlinks.
pub(crate) fn open_private_regular(
    path: &Path,
    read: bool,
    write: bool,
    create: bool,
    truncate: bool,
) -> io::Result<File> {
    regular_or_missing(path)?;
    let file = OpenOptions::new()
        .read(read)
        .write(write)
        .create(create)
        .truncate(truncate)
        .mode(0o600)
        .custom_flags(nix::libc::O_NOFOLLOW)
        .open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path is not a regular file",
        ));
    }
    file.set_permissions(fs::Permissions::from_mode(0o600))?;
    Ok(file)
}

/// Validate an identifier used in filenames (transfer IDs, slot names).
pub(crate) fn validate_safe_id(value: &str, kind: &'static str) -> io::Result<()> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        || value == "."
        || value == ".."
        || value.contains("..")
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid {kind}"),
        ));
    }
    Ok(())
}

/// Verify an executable path is absolute, regular, non-symlink, executable, and not world-writable.
pub(crate) fn verify_pinned_executable(path: &Path) -> io::Result<PathBuf> {
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "pinned executable path must be absolute",
        ));
    }
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "pinned executable path must not contain '..'",
        ));
    }
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "pinned executable must not be a symlink",
        ));
    }
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "pinned executable must be a regular file",
        ));
    }
    let mode = meta.mode();
    if mode & 0o111 == 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "pinned executable lacks execute permission",
        ));
    }
    if mode & 0o002 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "pinned executable must not be world-writable",
        ));
    }
    Ok(path.to_path_buf())
}

/// Return whether a Unix process ID is currently alive (signal 0 probe).
pub(crate) fn is_pid_alive(pid: u32) -> bool {
    let Ok(raw) = i32::try_from(pid) else {
        return false;
    };
    if raw <= 0 {
        return false;
    }
    match nix::sys::signal::kill(nix::unistd::Pid::from_raw(raw), None) {
        Ok(()) => true,
        Err(nix::errno::Errno::EPERM) => true,
        Err(nix::errno::Errno::ESRCH) => false,
        Err(_) => true,
    }
}

/// Current Unix epoch timestamp in milliseconds.
pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Write a 4-byte big-endian length-prefixed JSON frame to an async Unix stream.
pub(crate) async fn write_frame<T: Serialize>(
    stream: &mut UnixStream,
    value: &T,
) -> io::Result<()> {
    let payload = serde_json::to_vec(value)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    if payload.is_empty() || payload.len() > MAX_RPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "control frame size out of bounds",
        ));
    }
    let len = u32::try_from(payload.len()).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidInput, "control frame length overflow")
    })?;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(&payload).await?;
    stream.flush().await
}

/// Read a 4-byte big-endian length-prefixed JSON frame from an async Unix stream.
/// Returns `Ok(None)` on clean EOF at a frame boundary.
pub(crate) async fn read_frame<T: DeserializeOwned>(
    stream: &mut UnixStream,
) -> io::Result<Option<T>> {
    let mut header = [0u8; 4];
    match stream.read_exact(&mut header).await {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }
    let len = u32::from_be_bytes(header) as usize;
    if len == 0 || len > MAX_RPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "control frame length out of bounds",
        ));
    }
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await?;
    let value = serde_json::from_slice(&buf)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(Some(value))
}

/// Write a 4-byte big-endian length-prefixed JSON frame to a blocking Unix stream.
pub(crate) fn write_frame_sync<T: Serialize>(
    stream: &mut StdUnixStream,
    value: &T,
) -> io::Result<()> {
    let payload = serde_json::to_vec(value)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    if payload.is_empty() || payload.len() > MAX_RPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "control frame size out of bounds",
        ));
    }
    let len = u32::try_from(payload.len()).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidInput, "control frame length overflow")
    })?;
    stream.write_all(&len.to_be_bytes())?;
    stream.write_all(&payload)?;
    stream.flush()
}

/// Read a 4-byte big-endian length-prefixed JSON frame from a blocking Unix stream.
pub(crate) fn read_frame_sync<T: DeserializeOwned>(
    stream: &mut StdUnixStream,
) -> io::Result<Option<T>> {
    let mut header = [0u8; 4];
    match stream.read_exact(&mut header) {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(error),
    }
    let len = u32::from_be_bytes(header) as usize;
    if len == 0 || len > MAX_RPC_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "control frame length out of bounds",
        ));
    }
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf)?;
    let value = serde_json::from_slice(&buf)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(Some(value))
}

/// Encode raw bytes as lowercase hexadecimal.
#[cfg(test)]
pub(crate) fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Encode bytes with standard RFC 4648 base64 (`+`, `/`, `=` padding).
pub(crate) fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// Decode standard RFC 4648 base64 (`+`, `/`, `=` padding).
pub(crate) fn decode_base64(input: &str) -> io::Result<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if !bytes.len().is_multiple_of(4) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid base64 length",
        ));
    }
    let decode_char = |b: u8| -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for (idx, chunk) in bytes.as_chunks::<4>().0.iter().enumerate() {
        let is_last = (idx + 1) * 4 == bytes.len();
        let a = decode_char(chunk[0])
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid base64 char"))?;
        let b = decode_char(chunk[1])
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid base64 char"))?;
        let pad_c = chunk[2] == b'=';
        let pad_d = chunk[3] == b'=';
        if (pad_c || pad_d) && !is_last {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unexpected base64 padding",
            ));
        }
        if pad_c && !pad_d {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "malformed base64 padding",
            ));
        }
        let c = if pad_c {
            0
        } else {
            decode_char(chunk[2])
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid base64 char"))?
        };
        let d = if pad_d {
            0
        } else {
            decode_char(chunk[3])
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid base64 char"))?
        };
        out.push((a << 2) | (b >> 4));
        if !pad_c {
            out.push((b << 4) | (c >> 2));
        }
        if !pad_d {
            out.push((c << 6) | d);
        }
    }
    Ok(out)
}

/// Environment variable naming an optional file where detached transfer workers
/// append `<pid> <pgid> <transfer_id> <started_ms>\n` so external harnesses can
/// prove process ownership before reaping sessions.
pub(crate) const WORKER_PIDFILE_ENV: &str = "TROVE_ROLLING_WORKER_PIDFILE";

/// Probe a process's monotonic OS birth identity (matching `weft-route`'s
/// `capture_process_start_id` format on both Linux and macOS).
pub(crate) fn probe_process_start_id(pid: u32) -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let rparen = stat.rfind(')')?;
        let rest = stat.get(rparen + 2..)?;
        let mut fields = rest.split_whitespace();
        let state = fields.next()?;
        if matches!(state, "Z" | "X") {
            return None;
        }
        // Field 3 is state; field 22 (starttime) is 19 tokens later.
        let starttime = fields.nth(18)?;
        if starttime.is_empty() || !starttime.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        Some(format!("linux:{starttime}"))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        None
    }
}

/// Extract `<transfer_id>` from CLI arguments containing `--transfer-id <id>` or
/// `--transfer-id=<id>`, returning `None` if absent or unsafe.
pub(crate) fn extract_transfer_id_from_args<I, S>(args: I) -> Option<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut iter = args.into_iter();
    let mut transfer_id: Option<String> = None;
    while let Some(arg) = iter.next() {
        let s = arg.as_ref();
        if s == "--transfer-id" {
            if let Some(next) = iter.next() {
                transfer_id = Some(next.as_ref().to_owned());
                break;
            }
        } else if let Some(rest) = s.strip_prefix("--transfer-id=") {
            transfer_id = Some(rest.to_owned());
            break;
        }
    }
    let transfer_id = transfer_id?;
    if validate_safe_id(&transfer_id, "transfer_id").is_ok() {
        Some(transfer_id)
    } else {
        None
    }
}

/// Atomically append `<pid> <pgid> <transfer_id_or_dash> <started_ms>\n` to `path`.
pub(crate) fn record_detached_worker_pidfile_to(
    path: &Path,
    pid: u32,
    pgid: u32,
    transfer_id: Option<&str>,
    started_ms: i64,
) {
    if regular_or_missing(path).is_err() {
        return;
    }
    let Ok(mut file) = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .custom_flags(nix::libc::O_NOFOLLOW)
        .open(path)
    else {
        return;
    };
    if file.lock().is_err() {
        return;
    }
    let tid = transfer_id
        .filter(|id| validate_safe_id(id, "transfer_id").is_ok())
        .unwrap_or("-");
    let started_ms = started_ms.max(0);
    let line = format!("{pid} {pgid} {tid} {started_ms}\n");
    let _ = file.write_all(line.as_bytes());
    let _ = file.flush();
    let _ = file.unlock();
}

/// Atomically append `<pid> <pgid> <transfer_id_or_dash> <started_ms>\n` to
/// `TROVE_ROLLING_WORKER_PIDFILE` when configured.
pub(crate) fn record_detached_worker_pidfile_with_id(
    pid: u32,
    pgid: u32,
    transfer_id: Option<&str>,
) {
    let Some(path) = std::env::var_os(WORKER_PIDFILE_ENV).filter(|v| !v.is_empty()) else {
        return;
    };
    record_detached_worker_pidfile_to(&PathBuf::from(path), pid, pgid, transfer_id, now_ms());
}

/// Atomically append `<pid> <pgid> <transfer_id_or_dash> <started_ms>\n` to
/// `TROVE_ROLLING_WORKER_PIDFILE` when configured, inferring `<transfer_id>` from
/// `--transfer-id` in the current process arguments when present.
#[allow(dead_code)]
pub(crate) fn record_detached_worker_pidfile(pid: u32, pgid: u32) {
    let inferred = extract_transfer_id_from_args(std::env::args());
    record_detached_worker_pidfile_with_id(pid, pgid, inferred.as_deref());
}

/// Unix socket path guard backed by [`weft_host::BoundSocket`] that can be disarmed on
/// `SCM_RIGHTS` handoff or adopted disarmed until handoff commit ACK succeeds.
pub(crate) struct ManagedUnixSocket {
    path: PathBuf,
    bound: BoundSocket,
}

impl ManagedUnixSocket {
    /// Bind a `0600` Unix stream listener, cleaning up any dead stale socket at `path`.
    /// Returned guard is armed to unlink on drop.
    pub(crate) fn bind(path: &Path) -> io::Result<(Self, UnixListener)> {
        let (bound, listener) = BoundSocket::bind(path)?;
        Ok((
            Self {
                path: path.to_path_buf(),
                bound,
            },
            listener,
        ))
    }

    /// Adopt ownership of an existing socket path whose FD arrived via `SCM_RIGHTS`.
    /// Starts **DISARMED** so dropping before handoff commit ACK never unlinks a live
    /// socket still owned by the outgoing ingress. Call [`Self::arm_unlink`] only after
    /// commit ACK succeeds.
    pub(crate) fn adopt_existing(path: PathBuf) -> io::Result<Self> {
        let bound = BoundSocket::adopt_existing(path.clone())?;
        Ok(Self { path, bound })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Arm unlink-on-drop once handoff ownership has committed.
    pub(crate) fn arm_unlink(&self) {
        self.bound.arm_unlink();
    }

    /// Disarm unlink-on-drop after a successful `SCM_RIGHTS` handoff.
    pub(crate) fn disarm_unlink(&self) {
        self.bound.disarm_unlink();
    }

    #[cfg(test)]
    pub(crate) fn is_unlink_armed(&self) -> bool {
        self.bound.is_unlink_armed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_round_trips_all_padding_lengths() {
        for sample in [
            b"".as_slice(),
            b"a",
            b"ab",
            b"abc",
            b"abcd",
            b"\x00\xff\x80\x7f\x01\x02",
        ] {
            let encoded = encode_base64(sample);
            let decoded = decode_base64(&encoded).unwrap();
            assert_eq!(decoded, sample);
        }
        assert!(decode_base64("abc").is_err());
        assert!(decode_base64("ab=c").is_err());
        assert!(decode_base64("====").is_err());
    }

    #[test]
    fn worker_pidfile_records_four_field_ownership_entries_and_extracts_transfer_id() {
        assert_eq!(
            extract_transfer_id_from_args([
                "trove-nas",
                "transfer-worker",
                "--transfer-id",
                "xfer-abc_123",
                "--spec-stdin",
            ]),
            Some("xfer-abc_123".to_owned())
        );
        assert_eq!(
            extract_transfer_id_from_args([
                "trove-nas",
                "transfer-worker",
                "--transfer-id=xfer.99",
                "--spec-stdin",
            ]),
            Some("xfer.99".to_owned())
        );
        assert_eq!(
            extract_transfer_id_from_args(["trove-nas", "run", "--slot", "blue"]),
            None
        );
        assert_eq!(
            extract_transfer_id_from_args(["trove-nas", "--transfer-id", "../bad space"]),
            None
        );

        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("workers.pids");
        record_detached_worker_pidfile_to(&pidfile, 4242, 4242, Some("xfer-1"), 1_735_000_000_123);
        record_detached_worker_pidfile_to(&pidfile, 5353, 5350, None, 1_735_000_000_456);
        record_detached_worker_pidfile_to(
            &pidfile,
            6464,
            6464,
            Some("bad/transfer id"),
            1_735_000_000_789,
        );

        let mode = fs::symlink_metadata(&pidfile).unwrap().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let content = fs::read_to_string(&pidfile).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(
            lines,
            vec![
                "4242 4242 xfer-1 1735000000123",
                "5353 5350 - 1735000000456",
                "6464 6464 - 1735000000789",
            ]
        );
        for line in &lines {
            let fields: Vec<&str> = line.split(' ').collect();
            assert_eq!(fields.len(), 4);
            assert!(fields[0].parse::<u32>().is_ok());
            assert!(fields[1].parse::<u32>().is_ok());
            assert!(!fields[2].is_empty());
            assert!(fields[3].parse::<u64>().is_ok());
        }

        // Refuse symlink pidfiles without following them.
        let target = dir.path().join("real-target");
        fs::write(&target, b"untouched\n").unwrap();
        let link = dir.path().join("link.pids");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        record_detached_worker_pidfile_to(&link, 9999, 9999, Some("xfer-link"), 1_735_000_001_000);
        assert_eq!(fs::read_to_string(&target).unwrap(), "untouched\n");
    }
}
