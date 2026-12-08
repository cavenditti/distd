//! Persistent client synchronization and atomic working-tree activation backed by [`crate::Store`].
//!
//! Replaces legacy `FsStorage` for both the `distd_client` CLI (`get`, `get --lazy`, `start`)
//! and embedded [`AuthenticatedSession`] consumers (`distd-snix`).
//!
//! - Embedded sessions (`materialize = false`) stream verified QUIC chunks directly into a
//!   [`crate::Stage`] and publish a pinned [`crate::Generation`] with **zero redundant
//!   working-tree copies**.
//! - CLI activations (`materialize = true`) additionally materialize a private, verified
//!   working-tree file or directory under `root/<destination>`, never hard-linking immutable
//!   shared CAS blobs into mutable user directories.

use crate::{write_immutable_atomic, Address, Generation, Scheme, Stage, Store};
use distd_core::{
    chunk_storage::{prepared_tree, validate_revision_metadata, ReceivedChunk, StorageError},
    chunks::ChunkInfo,
    composefs::{build_composefs_erofs, ComposefsImageInfo, ComposefsOptions},
    error::Error as CoreError,
    hash::{hash as do_hash, Hash},
    item::{EntryKind, Item, Manifest, Name as ItemName},
};
use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    io::{self, Write},
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, Weak},
};

pub const STORE_DIR_NAME: &str = ".distd-store-v1";
const INGEST_FLUSH_BYTES: usize = 8 * 1024 * 1024;

fn retained_stores() -> &'static Mutex<BTreeMap<PathBuf, Weak<crate::Inner>>> {
    static STORES: OnceLock<Mutex<BTreeMap<PathBuf, Weak<crate::Inner>>>> = OnceLock::new();
    STORES.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn chunk_address(hash: &Hash) -> Address {
    Address {
        scheme: Scheme::DistdTreeV1,
        digest: (*hash).into(),
    }
}

fn is_reserved_top_level(path: &Path) -> bool {
    path.components().next().is_some_and(|c| {
        let s = c.as_os_str();
        s == STORE_DIR_NAME || s == ".distd-revisions-v1" || s == ".distd-activation-v1"
    })
}

fn destination_namespace(prefix: &str, canonical_rel: &Path) -> String {
    let key = canonical_rel
        .to_str()
        .expect("canonical relative destination is UTF-8");
    format!(
        "{prefix}/{}",
        blake3::hash(key.as_bytes()).to_hex().as_str()
    )
}

/// Durably recorded metadata-only revision and its `composefs` EROFS image.
#[derive(Clone)]
pub struct LazyActivation {
    pub item: Item,
    pub image_path: PathBuf,
    pub image_hash: Hash,
    pub image: ComposefsImageInfo,
    pub generation: Generation,
}

impl std::fmt::Debug for LazyActivation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LazyActivation")
            .field("item", &self.item)
            .field("image_path", &self.image_path)
            .field("image_hash", &self.image_hash)
            .finish()
    }
}

struct ClientStoreInner {
    root: PathBuf,
    store: Store,
    _client_lease: File,
}

/// Persistent client store rooted at `root`, keeping CAS state inside `root/.distd-store-v1`.
#[derive(Clone)]
pub struct ClientStore(Arc<ClientStoreInner>);

impl std::fmt::Debug for ClientStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientStore")
            .field("root", &self.0.root)
            .finish()
    }
}

impl ClientStore {
    pub fn open(root: impl AsRef<Path>) -> io::Result<Self> {
        let root = root.as_ref().to_path_buf();
        std::fs::create_dir_all(&root)?;
        let canonical_root = root.canonicalize().unwrap_or(root);
        let store_dir = canonical_root.join(STORE_DIR_NAME);
        std::fs::create_dir_all(&store_dir)?;

        // Single-ClientStore exclusivity lease: released when the last ClientStore clone
        // drops, even if read-only `Generation` pins from an earlier session remain alive.
        let client_lease = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(store_dir.join("client.lock"))?;
        client_lease.try_lock().map_err(io::Error::other)?;

        let store = {
            let mut map = retained_stores().lock().unwrap();
            map.retain(|_, weak| weak.strong_count() > 0);
            if let Some(existing) = map.get(&store_dir).and_then(Weak::upgrade) {
                Store::from_upgraded(existing)
            } else {
                let opened = Store::open(&store_dir)?;
                map.insert(store_dir.clone(), opened.downgrade());
                opened
            }
        };

        let work_dir = store_dir.join("work");
        if work_dir.exists() {
            let _ = std::fs::remove_dir_all(&work_dir);
        }
        Ok(Self(Arc::new(ClientStoreInner {
            root: canonical_root,
            store,
            _client_lease: client_lease,
        })))
    }

    #[must_use]
    pub fn root(&self) -> &Path {
        &self.0.root
    }

    #[must_use]
    pub fn store(&self) -> &Store {
        &self.0.store
    }

    #[must_use]
    pub fn store_dir(&self) -> PathBuf {
        self.0.root.join(STORE_DIR_NAME)
    }

    #[must_use]
    pub fn cas_blobs_root(&self) -> PathBuf {
        self.store_dir().join("blobs")
    }

    /// Resolve a caller-supplied destination (`"download.bin"` or `root.join("download.bin")`)
    /// into a validated canonical relative path inside `self.root`.
    pub fn canonical_relative(&self, destination: &Path) -> Result<PathBuf, CoreError> {
        let stripped = if destination.is_absolute() {
            if let Ok(rel) = destination.strip_prefix(&self.0.root) {
                rel.to_path_buf()
            } else if let Some(parent) = destination.parent() {
                if let Ok(canon_parent) = parent.canonicalize() {
                    if let Ok(rel_parent) = canon_parent.strip_prefix(&self.0.root) {
                        let name = destination.file_name().ok_or_else(|| {
                            CoreError::Other("destination missing file name".to_string())
                        })?;
                        rel_parent.join(name)
                    } else {
                        return Err(CoreError::Other(
                            "destination path escapes client storage root".to_string(),
                        ));
                    }
                } else {
                    return Err(CoreError::Other(
                        "destination path escapes client storage root".to_string(),
                    ));
                }
            } else {
                return Err(CoreError::Other(
                    "destination path escapes client storage root".to_string(),
                ));
            }
        } else {
            destination.to_path_buf()
        };

        if stripped.as_os_str().is_empty()
            || stripped
                .components()
                .any(|c| !matches!(c, Component::Normal(_)))
        {
            return Err(CoreError::Other(
                "destination must be a non-empty canonical relative path".to_string(),
            ));
        }
        let validated = distd_core::utils::path::validate_relative(&stripped)?;
        if validated.to_str().is_none() {
            return Err(CoreError::Other(
                "destination path must be valid UTF-8".to_string(),
            ));
        }
        if is_reserved_top_level(&validated) {
            return Err(CoreError::Other(
                "destination path uses a reserved storage namespace".to_string(),
            ));
        }
        Ok(validated)
    }

    /// Full working-tree path inside `self.root` for `destination`.
    pub fn path(&self, destination: &Path) -> Result<PathBuf, CoreError> {
        Ok(self.0.root.join(self.canonical_relative(destination)?))
    }

    /// Look up the currently active revision and its pinned [`Generation`] for `destination`.
    pub fn active_for_path(
        &self,
        destination: &Path,
    ) -> Result<Option<(Item, Generation)>, CoreError> {
        let rel = self.canonical_relative(destination)?;
        let ns = destination_namespace("distd-active-v1", &rel);
        let Some(generation) = self.0.store.current(&ns)? else {
            return Ok(None);
        };
        let item: Item = serde_json::from_slice(generation.metadata())
            .map_err(|e| CoreError::Other(format!("invalid active generation metadata: {e}")))?;
        Ok(Some((item, generation)))
    }

    /// Return the most recent [`Item`] active at `destination`, if any.
    #[must_use]
    pub fn item_for_path(&self, destination: &Path) -> Option<Item> {
        self.active_for_path(destination)
            .ok()
            .flatten()
            .map(|(item, _)| item)
    }

    /// Verify that `generation` holds every chunk declared by `item` with matching size and BLAKE3.
    pub fn verify_generation_revision(
        &self,
        generation: &Generation,
        item: &Item,
    ) -> Result<(), CoreError> {
        validate_revision_metadata(item)?;
        for (idx, chunk) in item.chunks.iter().enumerate() {
            if chunk.size == 0 {
                if chunk.hash != do_hash(&[]) {
                    return Err(CoreError::Other(format!(
                        "empty chunk {idx} has non-empty digest"
                    )));
                }
                continue;
            }
            let bytes = generation
                .read(chunk_address(&chunk.hash))?
                .ok_or_else(|| CoreError::Other(format!("chunk {idx} is missing from store")))?;
            if bytes.len() as u64 != chunk.size || do_hash(&bytes) != chunk.hash {
                return Err(CoreError::Other(format!(
                    "chunk {idx} failed verification in store"
                )));
            }
        }
        Ok(())
    }

    /// Ensure the working-tree copy at `root/<destination>` exists (re-materializing from
    /// `generation` if absent).
    pub fn ensure_working_tree(
        &self,
        generation: &Generation,
        item: &Item,
        destination: &Path,
    ) -> Result<(), CoreError> {
        let target = self.path(destination)?;
        if !target.exists() {
            self.materialize_working_tree(generation, item, &target)?;
        }
        Ok(())
    }

    /// Begin a bounded streaming synchronization ingest into [`Store`].
    #[allow(clippy::too_many_arguments)]
    pub fn begin_sync_ingest(
        &self,
        name: ItemName,
        destination: PathBuf,
        revision: u32,
        description: Option<String>,
        manifest: Manifest,
        chunk_infos: Vec<ChunkInfo>,
        local_hashes: Vec<Hash>,
    ) -> Result<SyncIngest, CoreError> {
        let rel = self.canonical_relative(&destination)?;
        if chunk_infos.is_empty() || chunk_infos.len() != manifest.chunk_count as usize {
            return Err(CoreError::Storage(StorageError::TreeReconstruct));
        }
        let root = prepared_tree(&chunk_infos)?;
        if root.hash != manifest.root_hash || root.size != manifest.total_size {
            return Err(CoreError::Storage(StorageError::TreeReconstruct));
        }
        let item = Item::make_with_entries(
            name,
            rel.clone(),
            revision,
            description,
            root,
            chunk_infos,
            manifest.entries,
            manifest.chunk_algorithm,
        )?
        .with_artifact_id(manifest.artifact_id);
        validate_revision_metadata(&item)?;

        let stage = self.0.store.stage()?;
        // Declare all chunk references upfront; empty chunk is stored immediately if needed.
        let mut refs: Vec<Address> = item.chunks.iter().map(|c| chunk_address(&c.hash)).collect();
        let empty_addr = chunk_address(&do_hash(&[]));
        let has_empty = item.chunks.iter().any(|c| c.size == 0);
        if has_empty {
            refs.push(empty_addr);
        }
        stage.reference_many(refs)?;
        if has_empty {
            stage.put_addressed([(empty_addr, &[][..])])?;
        }

        let allowed_basis: HashSet<Hash> = local_hashes.into_iter().collect();
        let mut satisfied = vec![false; item.chunks.len()];
        for (idx, chunk) in item.chunks.iter().enumerate() {
            if chunk.size == 0
                || (allowed_basis.contains(&chunk.hash)
                    && stage
                        .read(chunk_address(&chunk.hash))?
                        .is_some_and(|bytes| bytes.len() as u64 == chunk.size))
            {
                satisfied[idx] = true;
            }
        }

        Ok(SyncIngest {
            client_store: self.clone(),
            rel_destination: rel,
            item,
            stage,
            satisfied,
            pending: Vec::new(),
            pending_bytes: 0,
            received_chunks: 0,
            received_bytes: 0,
        })
    }

    /// Record a verified metadata-only revision and emit its `composefs` EROFS image.
    pub fn activate_lazy_revision(
        &self,
        name: ItemName,
        destination: &Path,
        revision: u32,
        description: Option<String>,
        manifest: &Manifest,
        chunk_infos: &[ChunkInfo],
    ) -> Result<LazyActivation, CoreError> {
        let rel = self.canonical_relative(destination)?;
        if chunk_infos.is_empty() || chunk_infos.len() != manifest.chunk_count as usize {
            return Err(CoreError::Storage(StorageError::TreeReconstruct));
        }
        let root = prepared_tree(chunk_infos)?;
        if root.hash != manifest.root_hash || root.size != manifest.total_size {
            return Err(CoreError::Storage(StorageError::TreeReconstruct));
        }
        let item = Item::make_with_entries(
            name,
            rel.clone(),
            revision,
            description,
            root,
            chunk_infos.to_vec(),
            manifest.entries.clone(),
            manifest.chunk_algorithm,
        )?
        .with_artifact_id(manifest.artifact_id.clone());
        validate_revision_metadata(&item)?;

        let (image_bytes, image) = build_composefs_erofs(&item, &ComposefsOptions::default())?;
        let image_hash = do_hash(&image_bytes);
        let composefs_dir = self.store_dir().join("composefs");
        let image_path = composefs_dir.join(format!("{image_hash}.erofs"));
        if !image_path.exists() {
            write_immutable_atomic(&self.store_dir().join("staging"), &image_path, |out| {
                out.write_all(&image_bytes)
            })?;
        }

        let ns = destination_namespace("distd-lazy-v1", &rel);
        let prev = self.0.store.current(&ns)?.map(|g| g.id().to_owned());
        let stage = self.0.store.stage()?;
        stage.reference_many(item.chunks.iter().map(|c| chunk_address(&c.hash)))?;
        let meta = serde_json::to_vec(&item)
            .map_err(|e| CoreError::Other(format!("cannot encode lazy item metadata: {e}")))?;
        let generation = stage.publish(&ns, meta)?;
        if let Some(prev_id) = prev.filter(|id| id != generation.id()) {
            let _ = self.0.store.retain(&prev_id, false);
            let _ = self.0.store.collect();
        }

        Ok(LazyActivation {
            item,
            image_path,
            image_hash,
            image,
            generation,
        })
    }

    pub(crate) fn materialize_working_tree(
        &self,
        generation: &Generation,
        item: &Item,
        final_target: &Path,
    ) -> Result<(), CoreError> {
        let work_root = self.store_dir().join("work");
        std::fs::create_dir_all(&work_root)?;
        if let Some(parent) = final_target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let staging_target = work_root.join(format!("mat-{}", uuid::Uuid::new_v4()));

        let write_result = (|| -> io::Result<()> {
            if item.manifest.entries.is_empty() {
                write_chunks_to_path(generation, &item.chunks, &staging_target, false)?;
            } else {
                std::fs::create_dir_all(&staging_target)?;
                for entry in &item.manifest.entries {
                    let entry_path = staging_target.join(&entry.relative_path);
                    if let Some(parent) = entry_path.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                    match &entry.kind {
                        EntryKind::Symlink { target } => {
                            create_symlink(target, &entry_path)?;
                        }
                        EntryKind::Regular | EntryKind::Executable => {
                            let slice = &item.chunks
                                [entry.chunk_range.0 as usize..entry.chunk_range.1 as usize];
                            write_chunks_to_path(
                                generation,
                                slice,
                                &entry_path,
                                entry.kind == EntryKind::Executable,
                            )?;
                        }
                    }
                }
            }
            swap_into_place(&staging_target, final_target, &work_root)
        })();

        if write_result.is_err() {
            let _ = remove_any(&staging_target);
        }
        write_result.map_err(CoreError::from)
    }
}

fn write_chunks_to_path(
    generation: &Generation,
    chunks: &[ChunkInfo],
    path: &Path,
    executable: bool,
) -> io::Result<()> {
    let mut out = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)?;
    for chunk in chunks {
        if chunk.size == 0 {
            continue;
        }
        let bytes = generation
            .read(chunk_address(&chunk.hash))?
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "missing chunk during export")
            })?;
        if bytes.len() as u64 != chunk.size || do_hash(&bytes) != chunk.hash {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "chunk verification failed during export",
            ));
        }
        out.write_all(&bytes)?;
    }
    out.sync_all()?;
    drop(out);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = if executable { 0o755 } else { 0o644 };
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    {
        let _ = executable;
    }
    Ok(())
}

fn create_symlink(target: &str, link_path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link_path)
    }
    #[cfg(not(unix))]
    {
        let _ = (target, link_path);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "symlinks require a Unix target",
        ))
    }
}

fn remove_any(path: &Path) -> io::Result<()> {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return Ok(());
    };
    if meta.is_dir() && !meta.file_type().is_symlink() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    }
}

fn swap_into_place(staged: &Path, target: &Path, trash_dir: &Path) -> io::Result<()> {
    let staged_is_dir = std::fs::symlink_metadata(staged)?.is_dir();
    let target_meta = std::fs::symlink_metadata(target).ok();
    match target_meta {
        None => std::fs::rename(staged, target),
        Some(meta) if !staged_is_dir && !meta.is_dir() => std::fs::rename(staged, target),
        Some(_) => {
            let backup = trash_dir.join(format!("old-{}", uuid::Uuid::new_v4()));
            std::fs::rename(target, &backup)?;
            match std::fs::rename(staged, target) {
                Ok(()) => {
                    let _ = remove_any(&backup);
                    Ok(())
                }
                Err(err) => {
                    let _ = std::fs::rename(&backup, target);
                    Err(err)
                }
            }
        }
    }
}

/// Bounded streaming sync ingest into a [`ClientStore`].
pub struct SyncIngest {
    client_store: ClientStore,
    rel_destination: PathBuf,
    item: Item,
    stage: Stage,
    satisfied: Vec<bool>,
    pending: Vec<(Address, ReceivedChunk)>,
    pending_bytes: usize,
    received_chunks: usize,
    received_bytes: u64,
}

impl SyncIngest {
    #[must_use]
    pub fn received_chunks(&self) -> usize {
        self.received_chunks
    }

    #[must_use]
    pub fn received_bytes(&self) -> u64 {
        self.received_bytes
    }

    pub fn push_chunk(&mut self, index: u32, chunk: &ReceivedChunk) -> Result<(), CoreError> {
        let idx = usize::try_from(index)
            .ok()
            .filter(|&i| i < self.item.chunks.len())
            .ok_or_else(|| CoreError::Other(format!("chunk index {index} out of bounds")))?;
        let expected = &self.item.chunks[idx];
        if chunk.len() as u64 != expected.size || do_hash(chunk.as_ref()) != expected.hash {
            return Err(CoreError::Storage(StorageError::ImmutableConflict));
        }
        let addr = chunk_address(&expected.hash);
        self.pending.push((addr, chunk.clone()));
        self.pending_bytes += chunk.len();
        self.satisfied[idx] = true;
        self.received_chunks += 1;
        self.received_bytes += chunk.len() as u64;

        // Also mark any duplicate positions in the manifest sharing the same chunk hash!
        for (other_idx, other_info) in self.item.chunks.iter().enumerate() {
            if other_info.hash == expected.hash && other_info.size == expected.size {
                self.satisfied[other_idx] = true;
            }
        }

        if self.pending_bytes >= INGEST_FLUSH_BYTES {
            self.flush_pending()?;
        }
        Ok(())
    }

    fn flush_pending(&mut self) -> Result<(), CoreError> {
        if self.pending.is_empty() {
            return Ok(());
        }
        self.stage.put_addressed(
            self.pending
                .iter()
                .map(|(addr, chunk)| (*addr, chunk.as_ref())),
        )?;
        self.pending.clear();
        self.pending_bytes = 0;
        Ok(())
    }

    /// Commit the verified revision into [`Store`] and materialize its working tree.
    pub fn finish(self) -> Result<Item, CoreError> {
        self.finish_with_mode(true).map(|(item, _)| item)
    }

    /// Commit the verified revision into [`Store`], optionally materializing a working-tree copy.
    pub fn finish_with_mode(mut self, materialize: bool) -> Result<(Item, Generation), CoreError> {
        self.flush_pending()?;
        if let Some(missing_idx) = self.satisfied.iter().position(|&ok| !ok) {
            return Err(CoreError::Other(format!(
                "incomplete sync transfer: chunk {missing_idx} was not received"
            )));
        }

        let ns = destination_namespace("distd-active-v1", &self.rel_destination);
        let prev = self
            .client_store
            .0
            .store
            .current(&ns)?
            .map(|g| g.id().to_owned());
        let meta = serde_json::to_vec(&self.item)
            .map_err(|e| CoreError::Other(format!("cannot serialize revision metadata: {e}")))?;
        let generation = self.stage.publish(&ns, meta)?;

        if materialize {
            let final_target = self.client_store.0.root.join(&self.rel_destination);
            self.client_store
                .materialize_working_tree(&generation, &self.item, &final_target)?;
        }

        if let Some(prev_id) = prev.filter(|id| id != generation.id()) {
            let _ = self.client_store.0.store.retain(&prev_id, false);
            let _ = self.client_store.0.store.collect();
        }

        Ok((self.item, generation))
    }
}

/// Open a verified read-only file handle to an active single-file working-tree revision.
pub fn open_working_file(path: &Path) -> io::Result<File> {
    File::open(path)
}

/// Read a single verified [`Scheme::DistdTreeV1`] chunk from a pinned [`Generation`]
/// for [`distd_core::blob::BlobChunkSource`] consumers.
pub fn read_generation_chunk(
    generation: &Generation,
    expected: &ChunkInfo,
) -> io::Result<distd_core::chunk_storage::node::ArcChunk> {
    if expected.size == 0 {
        if expected.hash != do_hash(&[]) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "empty chunk has nonempty identity",
            ));
        }
        return Ok(std::sync::Arc::new(Vec::new()));
    }
    let bytes = generation
        .read(chunk_address(&expected.hash))?
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                distd_core::blob::MissingChunk { chunk: *expected },
            )
        })?;
    if bytes.len() as u64 != expected.size {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "chunk size differs from manifest",
        ));
    }
    Ok(std::sync::Arc::new(bytes))
}
