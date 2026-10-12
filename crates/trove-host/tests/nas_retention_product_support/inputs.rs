//! Private, finite caller coordination. These files are not a product protocol.
use super::{BoxError, Check, TestResult, b};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, Metadata, OpenOptions},
    io::{Read, Write},
    net::IpAddr,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

pub(super) const JSON_LIMIT: u64 = 32 * 1024;
const REF_LIMIT: u64 = 4096;

// No Debug: even credential references stay in the private exchange directory.
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FileRef {
    pub path: PathBuf,
    pub bytes: u64,
    pub sha256: String,
}
impl FileRef {
    pub fn shape(&self) -> TestResult<()> {
        require(
            self.path.is_absolute() && self.bytes > 0,
            "absolute nonempty ref required",
        )?;
        require(
            self.sha256.len() == 64
                && self
                    .sha256
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
            "lowercase SHA256 ref required",
        )
    }
    pub fn read(&self, limit: u64) -> TestResult<Vec<u8>> {
        self.shape()?;
        require(self.bytes <= limit, "ref exceeds input limit")?;
        let bytes = read_private(&self.path, limit)?;
        require(
            bytes.len() as u64 == self.bytes
                && format!("{:x}", Sha256::digest(&bytes)) == self.sha256,
            "input ref changed",
        )?;
        Ok(bytes)
    }
    pub fn json<T: DeserializeOwned>(&self) -> TestResult<T> {
        decode(&self.read(JSON_LIMIT)?)
    }
    pub fn text(&self, limit: u64) -> TestResult<String> {
        String::from_utf8(self.read(limit)?)
            .map_err(|_| Box::new(Check("input must be UTF-8")) as BoxError)
    }
}

pub(super) fn require(ok: bool, message: &'static str) -> TestResult<()> {
    if ok {
        Ok(())
    } else {
        Err(Box::new(Check(message)))
    }
}
fn decode<T: DeserializeOwned>(bytes: &[u8]) -> TestResult<T> {
    serde_json::from_slice(bytes)
        .map_err(|_| Box::new(Check("invalid or unexpected private JSON shape")) as BoxError)
}
fn stamp(m: &Metadata) -> (u64, u64, u64, u32, u32, u64, i64, i64, i64, i64) {
    (
        m.dev(),
        m.ino(),
        m.len(),
        m.mode(),
        m.uid(),
        m.nlink(),
        m.mtime(),
        m.mtime_nsec(),
        m.ctime(),
        m.ctime_nsec(),
    )
}
fn read_private(path: &Path, limit: u64) -> TestResult<Vec<u8>> {
    require(path.is_absolute(), "absolute private path required")?;
    let before = fs::symlink_metadata(path)?;
    require(
        before.is_file()
            && before.nlink() == 1
            && before.uid() == nix::unistd::Uid::current().as_raw()
            && before.mode() & 0o777 == 0o600
            && before.len() <= limit,
        "private regular 0600 bounded file required",
    )?;
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW)
        .open(path)?;
    require(
        stamp(&before) == stamp(&file.metadata()?),
        "opened input identity changed",
    )?;
    let mut bytes = Vec::with_capacity(before.len() as usize);
    (&mut file).take(limit + 1).read_to_end(&mut bytes)?;
    require(
        bytes.len() as u64 == before.len()
            && bytes.len() as u64 <= limit
            && stamp(&before) == stamp(&file.metadata()?)
            && stamp(&before) == stamp(&fs::symlink_metadata(path)?),
        "input changed during bounded read",
    )?;
    Ok(bytes)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Bootstrap {
    pub schema: String,
    pub nas_init_ref: FileRef,
    pub nas_init_config_ref: FileRef,
    pub nas_init_close_ref: FileRef,
    pub nas_store_ref: FileRef,
    pub exchange_dir: PathBuf,
    pub e_bind_ip: IpAddr,
    pub e_advertise_ip: IpAddr,
    pub e_certificate_ref: FileRef,
    pub e_private_key_ref: FileRef,
    pub e_token_ref: FileRef,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Endpoint {
    pub base_url: String,
    pub trusted_cert_ref: FileRef,
    pub token_ref: FileRef,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TargetInput {
    pub schema: String,
    pub cycle: u8,
    pub e_ready_ref: FileRef,
    pub nas_init_ref: FileRef,
    pub nas_run_ref: FileRef,
    // Opaque original-owner refs: shape/binding only, never read configuration
    // bodies, remote paths, database URLs or deployment/private reports here.
    pub nas_owner_config_ref: FileRef,
    pub nas_init_config_ref: FileRef,
    pub nas_config_transition_ref: FileRef,
    pub nas_deployment_ref: FileRef,
    pub nas_store_ref: FileRef,
    pub platform: String,
    pub source_release_enabled: bool,
    pub endpoint: Endpoint,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NasInit {
    pub initialized: bool,
    pub node_id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NasInitClose {
    schema: String,
    nas_init_ref: FileRef,
    nas_store_ref: FileRef,
    nas_init_owner_config_ref: FileRef,
    owner_record_ref: FileRef,
    retention_enabled: bool,
    normal_close: bool,
    waited: bool,
    resources_closed: bool,
    resources_drained: bool,
    exit_code: i32,
    exited_pid: u32,
    forced: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NasRun {
    pub management_socket: PathBuf,
    pub platform_socket: PathBuf,
    pub listen: std::net::SocketAddr,
    pub writeback_enabled: bool,
    pub image_preview_enabled: bool,
    pub remote_remux_enabled: bool,
}

#[derive(Deserialize)]
#[serde(tag = "disposition", deny_unknown_fields)]
pub(super) enum NasClose {
    #[serde(rename = "not_started")]
    NotStarted {
        schema: String,
        cycle: u8,
        e_ready_ref: FileRef,
        owner_record_ref: FileRef,
    },
    #[serde(rename = "closed")]
    Closed {
        schema: String,
        cycle: u8,
        e_ready_ref: FileRef,
        // None is legal only if NAS never produced a Run readiness receipt.
        nas_run_ref: Option<FileRef>,
        nas_owner_config_ref: FileRef,
        owner_record_ref: FileRef,
        normal_close: bool,
        waited: bool,
        resources_closed: bool,
        resources_drained: bool,
        exit_code: i32,
        exited_pid: u32,
        forced: bool,
    },
}

pub(super) struct Exchange {
    pub dir: PathBuf,
}
impl Exchange {
    pub fn new(dir: &Path) -> TestResult<Self> {
        require(
            dir.is_absolute(),
            "absolute new exchange directory required",
        )?;
        // Reject existing directories; never mix or replace an earlier attempt.
        fs::DirBuilder::new().mode(0o700).create(dir)?;
        Ok(Self {
            dir: dir.to_owned(),
        })
    }
    pub fn save<T: Serialize>(&self, name: &str, value: &T) -> TestResult<FileRef> {
        let bytes = serde_json::to_vec(value)?;
        require(
            bytes.len() as u64 <= JSON_LIMIT,
            "bounded exchange output required",
        )?;
        let reference = FileRef {
            path: self.dir.join(name),
            bytes: bytes.len() as u64,
            sha256: format!("{:x}", Sha256::digest(&bytes)),
        };
        let mut output = tempfile::NamedTempFile::new_in(&self.dir)?;
        output
            .as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))?;
        output.write_all(&bytes)?;
        output.as_file().sync_all()?;
        output
            .persist_noclobber(&reference.path)
            .map_err(|error| error.error)?;
        Ok(reference)
    }
    // Waiting for one readiness file is not an operation retry. The published
    // envelope/body is consumed once; invalid pins or JSON fail immediately.
    async fn arrival(&self, name: &str) -> TestResult<FileRef> {
        let path = self.dir.join(name);
        loop {
            match fs::symlink_metadata(&path) {
                Ok(_) => return decode(&read_private(&path, REF_LIMIT)?),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
    pub async fn target(&self, cycle: u8) -> TestResult<(FileRef, TargetInput)> {
        let reference = tokio::time::timeout(
            b::WAIT,
            self.arrival(&format!("nas-ready-{cycle}.ref.json")),
        )
        .await??;
        let value = reference.json()?;
        Ok((reference, value))
    }
    pub async fn closed(&self, cycle: u8) -> TestResult<(FileRef, NasClose, bool)> {
        let name = format!("nas-close-{cycle}.ref.json");
        let future = self.arrival(&name);
        tokio::pin!(future);
        let (reference, late) = match tokio::time::timeout(b::WAIT, &mut future).await {
            Ok(result) => (result?, false),
            Err(_) => {
                // The original owner must continue its normal close and wait.
                // Timeout is retained as FAIL, with the E listener still alive.
                eprintln!(
                    "nas_product phase=nas_close cycle={cycle} pending=true wait_exceeded=true"
                );
                (future.await?, true)
            }
        };
        let value = reference.json()?;
        Ok((reference, value, late))
    }
}

pub(super) fn bootstrap_ref() -> TestResult<FileRef> {
    let text = std::env::var("P25_NAS_PRODUCT_INPUT_REF")
        .map_err(|_| Check("explicit P25_NAS_PRODUCT_INPUT_REF required"))?;
    require(
        text.len() as u64 <= REF_LIMIT,
        "bootstrap ref exceeds limit",
    )?;
    let reference: FileRef = decode(text.as_bytes())?;
    reference.shape()?;
    Ok(reference)
}

pub(super) fn bootstrap(reference: &FileRef) -> TestResult<Bootstrap> {
    let input: Bootstrap = reference.json()?;
    require(
        input.schema == "p25-nas-product-bootstrap-v1",
        "bootstrap schema mismatch",
    )?;
    input.e_certificate_ref.shape()?;
    input.e_private_key_ref.shape()?;
    input.e_token_ref.shape()?;
    input.nas_store_ref.shape()?;
    input.nas_init_config_ref.shape()?;
    let init: NasInit = input.nas_init_ref.json()?;
    require(
        init.initialized && !init.node_id.is_empty(),
        "actual NAS Init required before E initialization",
    )?;
    let close: NasInitClose = input.nas_init_close_ref.json()?;
    close.nas_init_owner_config_ref.shape()?;
    close.owner_record_ref.shape()?;
    require(
        close.schema == "p25-nas-product-init-close-v1"
            && close.nas_init_ref == input.nas_init_ref
            && close.nas_init_owner_config_ref == input.nas_init_config_ref
            && close.nas_store_ref == input.nas_store_ref
            && !close.retention_enabled
            && close.normal_close
            && close.waited
            && close.resources_closed
            && close.resources_drained
            && close.exit_code == 0
            && close.exited_pid == 0
            && !close.forced,
        "NAS Init with retention=None must be normally closed before E starts",
    )?;
    Ok(input)
}
