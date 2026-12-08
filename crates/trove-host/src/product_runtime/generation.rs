//! Exact immutable v2 binding. The active tuple is read only for a normal run;
//! offline candidate checks never change or pretend to be the active selection.
use super::{Action, Request, hex, offline};
use crate::{Error, Result};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Instance {
    schema: String,
    name: String,
    role: String,
    instance_id: String,
    scope: String,
    target: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    schema: String,
    artifact: String,
    format: String,
    generation: String,
    generation_sha256: String,
}
impl Selection {
    fn matches(&self, request: &Request) -> bool {
        self.schema == "weft-product-selection-v2"
            && self.artifact == request.artifact
            && self.format == request.format
            && self.generation == request.generation
            && self.generation_sha256 == request.generation_sha256
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Session {
    schema: String,
    id: String,
    artifact: String,
    format: String,
    generation: String,
    generation_sha256: String,
    state: String,
    #[serde(default, deserialize_with = "present_proof")]
    drain: Option<serde_json::Value>,
    #[serde(default, deserialize_with = "present_proof")]
    offline_check: Option<serde_json::Value>,
}

fn present_proof<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<serde_json::Value>, D::Error> {
    // Even JSON null is a present proof key, which a starting session forbids.
    serde_json::Value::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    schema: String,
    instance_id: String,
    generation: String,
    format: String,
    cas: Cas,
    pub(super) source_gates: Vec<SourceGate>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
enum Cas {
    Internal { root: String },
    External { root: String },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SourceGate {
    pub(super) role: String,
    pub(super) path: PathBuf,
    pub(super) device: u64,
    pub(super) inode: u64,
}

impl Binding {
    pub(super) fn cas_root(&self, request: &Request) -> PathBuf {
        match &self.cas {
            Cas::Internal { root } => Path::new(&request.data_root).join(root),
            Cas::External { root } => PathBuf::from(root),
        }
    }

    pub(super) fn external_cas(&self, request: &Request) -> Option<PathBuf> {
        matches!(self.cas, Cas::External { .. }).then(|| self.cas_root(request))
    }
}

pub(super) fn canonical(path: &Path) -> Result<()> {
    if !path.is_absolute()
        || path.as_os_str().as_encoded_bytes().len() > 4096
        || path.canonicalize()?.as_os_str() != path.as_os_str()
    {
        return Err(Error::Invalid("canonical nonsymlink binding path required"));
    }
    Ok(())
}

pub(super) fn load(request: &Request) -> Result<Binding> {
    let root = Path::new(&request.instance_root);
    let instance: Instance = offline::json(&root.join("instance.json"))?;
    let name = instance.name.as_bytes();
    if instance.schema != "weft-product-instance-v2"
        || name.is_empty()
        || name.len() > 24
        || !name[0].is_ascii_lowercase()
        || !name
            .iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
        || !matches!(instance.role.as_str(), "dev" | "daily")
        || instance.scope != "product"
        || instance.instance_id != request.instance_id
        || instance.target != request.target
    {
        return Err(Error::Invalid("request does not match the v2 instance"));
    }
    let generations = root.join("g");
    let generation = generations.join(&request.generation);
    for directory in [&generations, &generation] {
        offline::private_directory(directory)?;
        canonical(directory)?;
    }
    let bytes = offline::bytes(&generation.join("generation.json"))?;
    if format!("{:x}", Sha256::digest(&bytes)) != request.generation_sha256 {
        return Err(Error::Invalid("generation binding digest mismatch"));
    }
    let binding: Binding =
        serde_json::from_slice(&bytes).map_err(|_| Error::Invalid("invalid generation binding"))?;
    if binding.schema != "weft-product-generation-v1"
        || binding.instance_id != request.instance_id
        || binding.generation != request.generation
        || binding.format != request.format
    {
        return Err(Error::Invalid("generation binding identity mismatch"));
    }
    match &binding.cas {
        Cas::Internal { root } if root == "library/cas" && binding.source_gates.is_empty() => {}
        Cas::External { root } if binding.source_gates.len() == 2 => {
            let cas = Path::new(root);
            canonical(cas)?;
            if !fs::symlink_metadata(cas)?.is_dir() {
                return Err(Error::Invalid("external CAS directory required"));
            }
            for (gate, (role, basename)) in binding.source_gates.iter().zip([
                (super::SOURCE_LOCK_ROLES[0], "migration.lock"),
                (super::SOURCE_LOCK_ROLES[1], "active-writers.lock"),
            ]) {
                canonical(&gate.path)?;
                if gate.role != role
                    || gate.path.file_name() != Some(basename.as_ref())
                    || gate.inode == 0
                {
                    return Err(Error::Invalid("invalid source gate binding"));
                }
            }
            let [migration, writers] = binding.source_gates.as_slice() else {
                unreachable!()
            };
            if migration.path.parent() != writers.path.parent()
                || (migration.device, migration.inode) == (writers.device, writers.inode)
            {
                return Err(Error::Invalid(
                    "source gates must be distinct files in one directory",
                ));
            }
        }
        _ => return Err(Error::Invalid("unsupported CAS or source gate binding")),
    }
    if matches!(
        request.action,
        Action::Check | Action::Run | Action::Init | Action::Recover
    ) && (request.source_lock_fds.len() != binding.source_gates.len()
        || request
            .source_lock_fds
            .iter()
            .zip(&binding.source_gates)
            .any(|(fd, gate)| fd.role != gate.role))
    {
        return Err(Error::Invalid(
            "source descriptors do not match generation binding",
        ));
    }
    if request.action == Action::Recover {
        let selection: Selection = offline::json(&root.join("active.json"))?;
        if !selection.matches(request) {
            return Err(Error::Invalid(
                "recover requires the complete selected tuple",
            ));
        }
        let path = root.join("session.json");
        match fs::symlink_metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(_) => {
                let session: Session = offline::json(&path)?;
                if session.schema != "weft-product-session-v2"
                    || !hex(&session.id, 32)
                    || session.artifact != request.artifact
                    || session.format != request.format
                    || session.generation != request.generation
                    || session.generation_sha256 != request.generation_sha256
                    || !matches!(
                        session.state.as_str(),
                        "starting" | "running" | "drained" | "stopped"
                    )
                {
                    return Err(Error::Invalid("recover session does not match selection"));
                }
            }
        }
    }
    if request.action == Action::Run {
        let selection: Selection = offline::json(&root.join("active.json"))?;
        let session: Session = offline::json(&root.join("session.json"))?;
        if !selection.matches(request)
            || session.schema != "weft-product-session-v2"
            || session.id != request.session_id
            || !hex(&session.id, 32)
            || session.artifact != request.artifact
            || session.format != request.format
            || session.generation != request.generation
            || session.generation_sha256 != request.generation_sha256
            || session.state != "starting"
            || session.drain.is_some()
            || session.offline_check.is_some()
        {
            return Err(Error::Invalid(
                "run requires the complete selected tuple and starting session",
            ));
        }
    }
    Ok(binding)
}
