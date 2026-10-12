use serde::{Deserialize, Serialize};
use trove_core::library::remux::{ReadyRemux, RemuxRequest};
use weft_storage::{
    items::{ItemFile, ItemSpaceKey, ItemVersion},
    jobs::{JobKey, SourceTarget, SubmitJob},
};

pub const MAX_SAVE_NODES: usize = 8;

/// A node-qualified reference to the existing P12 file job, not a new task ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementKey {
    pub execution_node_id: String,
    pub job: JobKey,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Processing {
    Original,
    Mp4StreamCopy { streams: Vec<u32> },
}

/// Source revision and an inspected exact file are mandatory at admission.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementIntent {
    pub key: PlacementKey,
    pub source_id: String,
    pub expected_source_revision: u64,
    pub association_id: Option<String>,
    pub artifact: String,
    pub max_file_bytes: u64,
    pub expected_root: SourceTarget,
    pub save_node_ids: Vec<String>,
    pub processing: Processing,
}

/// Exact P12 publication facts. Provider version belongs to `target`, never to
/// ItemFile. `required_applied` is the published Item causal fence, not a cursor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishedFile {
    pub publication: SubmitJob,
    pub target_key: String,
    pub target: SourceTarget,
    pub item_id: String,
    pub file: ItemFile,
    pub required_applied: ItemVersion,
}

impl PublishedFile {
    pub fn space(&self) -> &ItemSpaceKey {
        &self.publication.space
    }
}

/// One final artifact per intent. Original is retained independently from the
/// derived output; all identities come from actual published P12/Item facts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FixedArtifact {
    pub key: PlacementKey,
    pub original: PublishedFile,
    pub output: PublishedFile,
    pub remux: Option<ReadyRemux>,
}

/// The exact recipe is durably frozen before remux admission. Its SubmitJob
/// determines recovery even if the final response or in-memory operation is lost.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedRemux {
    pub original: PublishedFile,
    pub request: RemuxRequest,
    pub publication: SubmitJob,
    pub recipe_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ProcessingState {
    Pending,
    OriginalReady { original: Box<PublishedFile> },
    RemuxPrepared { prepared: Box<PreparedRemux> },
    Fixed { artifact: Box<FixedArtifact> },
}

pub use super::retention::{SaveState, SaveTargetState};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReleaseState {
    Pending,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementSnapshot {
    pub intent: PlacementIntent,
    pub placement_digest: String,
    pub p12_digest: String,
    pub processing: ProcessingState,
    pub saves: Vec<SaveTargetState>,
    pub release: ReleaseState,
}

impl PlacementSnapshot {
    pub fn artifact(&self) -> Option<&FixedArtifact> {
        match &self.processing {
            ProcessingState::Fixed { artifact } => Some(artifact),
            _ => None,
        }
    }
}
