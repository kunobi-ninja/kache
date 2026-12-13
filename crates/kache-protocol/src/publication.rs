use crate::BuildEvent;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HandoffFile {
    /// Absolute path of the snapshot, under the store's handoff directory.
    pub path: String,
    /// Name the file takes in the entry.
    pub store_name: String,
    /// blake3 digest of the bytes the wrapper snapshotted. A rustc hand-off
    /// carries one for every file, and the daemon stores the file under it
    /// without reading the bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
    /// The file's identity once it held the hashed bytes (`path` unused). A
    /// rustc hand-off carries one for every file, and the daemon stores the
    /// file only while it keeps this identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<FileFingerprint>,
    /// The identity of the compiler's output this file snapshots, `path`
    /// included, taken once the wrapper had hashed it. A rustc hand-off
    /// carries one for each output the compiler wrote, never for kache's
    /// private files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live: Option<FileFingerprint>,
}

/// Which compiler produced a hand-off, with what that compiler's put needs.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum PublishKind {
    /// A C/C++ object. Requests without a kind are this one.
    #[default]
    Cc,
    /// A rustc unit.
    Rustc(Box<RustcPublish>),
}

/// The rustc-specific part of a hand-off.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RustcPublish {
    pub crate_types: Vec<String>,
    pub features: Vec<String>,
    pub profile: String,
    /// First line of `rustc -vV`, without the `rustc ` prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rustc_version: Option<String>,
    pub post_put: RustcPostPut,
}

/// What follows a rustc put, in whichever process did the put.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct RustcPostPut {
    /// Cargo's `-C metadata` of the unit, empty without one.
    pub unit: String,
    /// `<name>@<version>` of a registry package.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub package: Option<String>,
    /// Outputs the next build of this target directory may copy ahead of
    /// its restore, once the entry holds them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prestage: Vec<PrestageCandidate>,
    /// Input prediction rows to record for the unit.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub predictions: Vec<PredictionRow>,
}

/// An output that is remembered for prestaging if the stored entry holds a
/// large enough file under `store_name`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PrestageCandidate {
    pub target_dir: String,
    pub dest: String,
    pub store_name: String,
}

/// One input prediction row, encoded as the file-hash cache stores it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PredictionRow {
    pub identity: String,
    pub schema: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crate_name: Option<String>,
    pub json: String,
}

/// A wrapper's request that the daemon store a compile it has finished.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PublishRequest {
    #[serde(default)]
    pub kind: PublishKind,
    /// Client executable mtime. Daemons from 1.0.x and earlier drain when it
    /// is newer than their own; later daemons ignore it.
    #[serde(default)]
    pub client_epoch: u64,
    /// Release requesting an upgrade. Absent from legacy and read-only requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_version: Option<String>,
    pub cache_key: String,
    pub crate_name: String,
    pub target: String,
    pub files: Vec<HandoffFile>,
    pub stdout: String,
    pub stderr: String,
    pub compile_time_ms: u64,
    /// Whether the entry may be uploaded to a writable remote.
    pub publishes_to_remote: bool,
    /// The build event the wrapper would have logged, with the store fields
    /// still empty. The daemon fills them in and writes it.
    pub event: BuildEvent,
    /// The read-set memo of a deferred compile, recorded here instead of in
    /// the wrapper: a hundred-row write transaction the next compile of the
    /// build script would otherwise wait for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memo: Option<CcMemoHandoff>,
}

impl PublishRequest {
    /// The rustc part, for a rustc hand-off.
    pub fn rustc(&self) -> Option<&RustcPublish> {
        match &self.kind {
            PublishKind::Rustc(rustc) => Some(rustc),
            PublishKind::Cc => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CcMemoHandoff {
    pub memo_key: String,
    pub preprocessed_hash: String,
    pub inputs: Vec<CcPreprocessMemoInput>,
}

/// A compiler input and the filesystem identity observed by its wrapper.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CcPreprocessMemoInput {
    pub name: String,
    #[serde(flatten)]
    pub fingerprint: FileFingerprint,
    pub content: String,
    #[serde(default)]
    pub mapped: String,
    #[serde(default)]
    pub observed_ns: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FileFingerprint {
    pub path: String,
    pub size: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub inode: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refs_id: Option<[u8; 24]>,
}
