use super::{Error, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};
use trove_core::library::ItemFile;

pub const WORKSPACE: &str = "m12-web-fixture";
pub const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

pub enum Mode {
    Serve(PathBuf),
    Replace(PathBuf),
    Restore(PathBuf),
    Help,
}

pub fn arguments() -> Result<Mode> {
    let mut args = std::env::args_os().skip(1);
    let mode = args
        .next()
        .ok_or_else(|| Error::new("需要模式和绝对输入路径；使用 --help"))?;
    if mode == "--help" && args.next().is_none() {
        return Ok(Mode::Help);
    }
    let path = PathBuf::from(
        args.next()
            .ok_or_else(|| Error::new("缺少私有 JSON 输入路径"))?,
    );
    if !path.is_absolute() || args.next().is_some() {
        return Err(Error::new("只接受一个模式和一个绝对输入路径"));
    }
    match mode.to_str() {
        Some("serve") => Ok(Mode::Serve(path)),
        Some("replace") => Ok(Mode::Replace(path)),
        Some("restore") => Ok(Mode::Restore(path)),
        _ => Err(Error::new("未知模式；使用 --help")),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Input {
    pub root: PathBuf,
    pub original_path: PathBuf,
    pub replacement_path: PathBuf,
    pub token_file: PathBuf,
    pub public_url: String,
    pub loopback_port: u16,
    pub media_type: String,
    pub seek_us: String,
}

impl Input {
    pub fn validate(&self) -> Result<()> {
        if [
            &self.root,
            &self.original_path,
            &self.replacement_path,
            &self.token_file,
        ]
        .iter()
        .any(|path| !path.is_absolute())
            || self.loopback_port == 0
            || !self.media_type.starts_with("video/")
            || self.media_type.len() > 128
            || !self.media_type.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(Error::new(
                "输入需要绝对路径、非零 loopbackPort 和明确 video MIME",
            ));
        }
        let url = url::Url::parse(&self.public_url).map_err(|_| Error::new("publicUrl 无效"))?;
        // Explicit HTTP input must name this exact numeric listener. Compare the
        // original text to reject URL normalization of abbreviated IPv4 or hostnames.
        let loopback_url = format!("http://127.0.0.1:{}", self.loopback_port);
        let allowed_origin = url.scheme() == "https"
            || self.public_url == loopback_url
            || self.public_url == format!("{loopback_url}/");
        if !allowed_origin
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(Error::new(
                "publicUrl 必须是显式 http://127.0.0.1:loopbackPort 或可信 HTTPS origin，无凭据、路径、query 或 fragment",
            ));
        }
        let seek = self
            .seek_us
            .parse::<u64>()
            .map_err(|_| Error::new("seekUs 必须为十进制微秒字符串"))?;
        if !self.seek_us.bytes().all(|byte| byte.is_ascii_digit())
            || seek == 0
            || seek > MAX_SAFE_INTEGER
        {
            return Err(Error::new("seekUs 超出宿主精确范围"));
        }
        for (path, minimum) in [
            (&self.original_path, 8_388_608),
            (&self.replacement_path, 0),
        ] {
            let metadata =
                fs::metadata(path).map_err(|_| Error::new("无法读取中央提供的媒体路径"))?;
            if !metadata.is_file() || metadata.len() <= minimum || metadata.len() > MAX_SAFE_INTEGER
            {
                return Err(Error::new(
                    "原片必须大于 8MiB，两个媒体都必须是宿主精确范围内的常规非空文件",
                ));
            }
        }
        Ok(())
    }

    pub fn create_root(&self) -> Result<()> {
        // Atomic create rejects existing directories, files and dangling symlinks.
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&self.root)
            .map_err(|_| Error::new("root 必须完全不存在，且其父目录已存在；不重开或覆盖"))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Control {
    pub loopback_url: String,
    pub workspace_id: String,
    pub item_id: String,
    pub token_file: PathBuf,
    pub original: ItemFile,
    pub replacement: ItemFile,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Receipt {
    pub url: String,
    pub workspace_id: String,
    pub folder_item_id: String,
    pub media: Media,
    pub replacement_hash: String,
    pub replace_command: Vec<String>,
    pub restore_command: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Media {
    pub item_id: String,
    pub parent_item_id: String,
    pub hash: String,
    pub size: String,
    pub seek_us: String,
}

fn read_private(path: &Path, limit: u64) -> Result<Vec<u8>> {
    let metadata = fs::symlink_metadata(path).map_err(|_| Error::new("无法读取私有输入"))?;
    if !path.is_absolute() || !metadata.is_file() || metadata.permissions().mode() & 0o077 != 0 {
        return Err(Error::new(
            "私有输入必须是绝对路径的常规文件，仅允许用户权限",
        ));
    }
    let mut bytes = Vec::new();
    fs::File::open(path)
        .map_err(|_| Error::new("无法打开私有输入"))?
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error::new("读取私有输入失败"))?;
    if bytes.len() as u64 > limit {
        return Err(Error::new("私有输入超出字节上限"));
    }
    Ok(bytes)
}

pub fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T> {
    serde_json::from_slice(&read_private(path, 65_536)?)
        .map_err(|_| Error::new("私有 JSON 输入格式无效"))
}

pub fn read_token(path: &Path) -> Result<String> {
    let bytes = read_private(path, 1024)?;
    let value = std::str::from_utf8(&bytes)
        .map_err(|_| Error::new("token 文件格式无效"))?
        .trim();
    if !(32..=512).contains(&value.len())
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._~+/=".contains(&byte))
    {
        return Err(Error::new("token 必须符合已有 Bearer 字符及长度合同"));
    }
    Ok(value.to_owned())
}

pub fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|_| Error::new("无法独占创建私有输出"))?;
    file.write_all(bytes)
        .and_then(|_| file.sync_all())
        .map_err(|_| Error::new("私有输出写入失败"))
}

pub fn write_json(path: &Path, value: &impl Serialize) -> Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(value).map_err(|_| Error::new("私有输出序列化失败"))?;
    bytes.push(b'\n');
    write_private(path, &bytes)?;
    Ok(bytes)
}
