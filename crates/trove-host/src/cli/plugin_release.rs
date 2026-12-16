//! Verify sealed NAS plugin and executor releases before starting their processes.
use super::*;
use std::fs;
use trove_browser_contract::rules::Declaration;
use trove_management::PluginInput;

#[cfg(test)]
#[path = "plugin_release_tests.rs"]
mod tests;

pub(crate) fn load(plugins_file: &Path, release: &str) -> trove_management::Result<PluginInput> {
    let root = plugins_file
        .parent()
        .ok_or(trove_management::Error::Invalid("invalid NAS plugin root"))?;
    read(root, release).map_err(|error| match error {
        Error::Io(cause) if cause.kind() == std::io::ErrorKind::NotFound => {
            trove_management::Error::NotFound
        }
        _ => trove_management::Error::Invalid("invalid NAS plugin release"),
    })
}

pub(crate) fn load_executor(
    plugins_file: &Path,
    version: &str,
) -> trove_management::Result<PathBuf> {
    let root = plugins_file
        .parent()
        .ok_or(trove_management::Error::Invalid(
            "invalid NAS executor root",
        ))?;
    read_executor(root, version)
        .map_err(|_| trove_management::Error::Invalid("invalid NAS executor release"))
}

fn read_executor(root: &Path, version: &str) -> Result<PathBuf> {
    if !is_sha256_hex(version) || !root.is_absolute() || !fs::symlink_metadata(root)?.is_dir() {
        return Err(Error::Invalid("invalid NAS executor identity or root"));
    }
    let executors = root.join("executors");
    let dir = executors.join(version);
    for (path, mode) in [(&executors, 0o700), (&dir, 0o500)] {
        weft_host::private_directory(path)?;
        if fs::symlink_metadata(path)?.mode() & 0o7777 != mode {
            return Err(Error::Invalid("unexpected NAS executor directory mode"));
        }
    }
    let binary = dir.join("trove-nas");
    for entry in fs::read_dir(&dir)? {
        if entry?.path() != binary {
            return Err(Error::Invalid("unexpected NAS executor release entry"));
        }
    }
    verify_binary(&binary, version)?;
    Ok(binary)
}

fn read(root: &Path, release: &str) -> Result<PluginInput> {
    if release.len() > 96
        || !release
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        || !release
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    {
        return Err(Error::Invalid("invalid plugin release name"));
    }
    let versions = root.join("versions");
    let dir = versions.join(release);
    if !root.is_absolute() || !fs::symlink_metadata(root)?.is_dir() {
        return Err(Error::Invalid("invalid plugin root"));
    }
    weft_host::private_directory(&versions)?;
    weft_host::private_directory(&dir)?;
    if fs::symlink_metadata(&dir)?.mode() & 0o7777 != 0o500 {
        return Err(Error::Invalid("plugin release must be sealed"));
    }
    let manifest = dir.join("plugins.json");
    let file = open_private(&manifest, 0o400)?;
    let config = Config::decode(&read_bounded(
        file,
        trove_management::rpc::MAX_CONTROL_BYTES,
    )?)?;
    let [plugin]: [Plugin; 1] = config
        .plugins
        .try_into()
        .map_err(|_| Error::Invalid("expected exactly one plugin per release"))?;
    plugin.validate()?;
    let mut files = BTreeSet::from([manifest.as_path(), plugin.executable.as_path()]);
    verify_executable(&dir, &plugin.executable, "executable-")?;
    let declaration = if let Some(path) = &plugin.browser_credentials {
        let digest = asset_digest(&dir, path, "browser_credentials-")?;
        let bytes = read_bounded(open_private(path, 0o400)?, MAX_DECLARATION_BYTES)?;
        if format!("{:x}", Sha256::digest(&bytes)) != digest {
            return Err(Error::Invalid("plugin browser declaration digest mismatch"));
        }
        let declaration = Declaration::parse(&bytes)
            .map_err(|_| Error::Invalid("invalid plugin browser declaration"))?;
        if declaration.provider != plugin.plugin_id {
            return Err(Error::Invalid("plugin browser provider mismatch"));
        }
        files.insert(path);
        Some(declaration)
    } else {
        None
    };
    let remux_worker = if let Some(worker) = plugin
        .companions
        .as_ref()
        .and_then(|c| c.remux_worker.as_ref())
    {
        if verify_executable(&dir, &worker.path, "remux_worker-")? != worker.sha256 {
            return Err(Error::Invalid("plugin worker digest mismatch"));
        }
        files.insert(&worker.path);
        Some(worker.path.canonicalize()?)
    } else {
        None
    };
    for entry in fs::read_dir(&dir)? {
        if !files.contains(entry?.path().as_path()) {
            return Err(Error::Invalid("unexpected plugin release entry"));
        }
    }
    Ok((plugin.into_registration(remux_worker), declaration))
}

fn verify_executable<'a>(dir: &Path, path: &'a Path, prefix: &str) -> Result<&'a str> {
    let digest = asset_digest(dir, path, prefix)?;
    verify_binary(path, digest)?;
    Ok(digest)
}

fn verify_binary(path: &Path, digest: &str) -> Result<()> {
    let mut executable = open_private(path, 0o500)?;
    if nix::unistd::access(path, AccessFlags::X_OK).is_err()
        || sha256_file(&mut executable)? != digest
    {
        return Err(Error::Invalid("invalid release executable"));
    }
    Ok(())
}

fn asset_digest<'a>(dir: &Path, path: &'a Path, prefix: &str) -> Result<&'a str> {
    let digest = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix(prefix))
        .filter(|digest| is_sha256_hex(digest))
        .ok_or(Error::Invalid("invalid plugin release asset name"))?;
    if path.as_os_str() != dir.join(format!("{prefix}{digest}")).as_os_str() {
        return Err(Error::Invalid("plugin asset outside release"));
    }
    Ok(digest)
}

fn open_private(path: &Path, mode: u32) -> Result<File> {
    let before = fs::symlink_metadata(path)?;
    if !before.is_file()
        || before.mode() & 0o7777 != mode
        || before.uid() != nix::unistd::geteuid().as_raw()
    {
        return Err(Error::Invalid("expected private read-only plugin asset"));
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags((OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK).bits())
        .open(path)?;
    let opened = file.metadata()?;
    if before.dev() != opened.dev()
        || before.ino() != opened.ino()
        || before.mode() != opened.mode()
        || before.uid() != opened.uid()
        || opened.len() == 0
    {
        return Err(Error::Invalid("plugin asset empty or changed"));
    }
    Ok(file)
}
