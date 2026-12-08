//! High-performance hybrid `redb` + sharded on-disk blob [`ChunkStorage`] backend for `distd_server`.
//!
//! Small chunks (`< 64 KiB`), Merkle parent links, and positional revision chunk-lists live in
//! `server-v1.redb`; large chunks (`>= 64 KiB`) live in immutable `0o400` files under
//! `<root>/blobs/<2-hex>/<blake3-hex>`, paired with an optional bounded in-memory chunk cache
//! for zero-syscall hot QUIC fan-out reads.

use crate::{remove_readonly_file, sharded_path, write_immutable_atomic};
use bytes::Bytes;
use distd_core::{
    blob::BlobChunkSource,
    chunk_storage::{node::ArcChunk, ChunkStorage, Node, StorageError},
    chunks::ChunkInfo,
    error::Error as CoreError,
    hash::{hash as do_hash, merge_hashes, Hash, HashTreeCapable},
    item::Item,
};
use redb::{Database, ReadTransaction, ReadableTable, TableDefinition};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs::File,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};

const CHUNK_TABLE: TableDefinition<&[u8; 32], &[u8]> = TableDefinition::new("server_chunks_v1");
const LINK_TABLE: TableDefinition<&[u8; 32], ([u8; 32], [u8; 32])> =
    TableDefinition::new("server_links_v1");
const CHUNK_LIST_TABLE: TableDefinition<&[u8; 32], &[u8]> =
    TableDefinition::new("server_chunk_lists_v1");

const TAG_INLINE: u8 = 0x00;
const TAG_EXTERNAL: u8 = 0x01;
const INLINE_THRESHOLD: usize = 64 * 1024;
const DEFAULT_MAX_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Cache tuning for [`ServerStorage`].
#[derive(Clone, Copy, Debug)]
pub struct ServerStorageConfig {
    pub max_chunk_cache_bytes: usize,
}

impl Default for ServerStorageConfig {
    fn default() -> Self {
        Self {
            max_chunk_cache_bytes: DEFAULT_MAX_CACHE_BYTES,
        }
    }
}

#[derive(Default)]
struct HotChunkCache {
    entries: HashMap<Hash, ArcChunk>,
    order: VecDeque<Hash>,
    current_bytes: usize,
    max_bytes: usize,
}

impl HotChunkCache {
    fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            ..Self::default()
        }
    }

    fn get(&self, hash: &Hash) -> Option<ArcChunk> {
        self.entries.get(hash).cloned()
    }

    fn insert(&mut self, hash: Hash, chunk: ArcChunk) {
        if self.max_bytes == 0 || chunk.len() > self.max_bytes {
            return;
        }
        if self.entries.contains_key(&hash) {
            return;
        }
        while self.current_bytes + chunk.len() > self.max_bytes {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(removed) = self.entries.remove(&oldest) {
                self.current_bytes -= removed.len();
            }
        }
        self.current_bytes += chunk.len();
        self.order.push_back(hash);
        self.entries.insert(hash, chunk);
    }
}

struct Inner {
    root: PathBuf,
    db: Database,
    cache: RwLock<HotChunkCache>,
    _lease: File,
}

/// Persistent hybrid `redb` + sharded-blob [`ChunkStorage`] for `distd_server`.
#[derive(Clone)]
pub struct ServerStorage(Arc<Inner>);

impl std::fmt::Debug for ServerStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerStorage")
            .field("root", &self.0.root)
            .finish()
    }
}

fn same_revision(candidate: &Item, actual: &Item) -> bool {
    candidate.metadata.artifact_id == actual.metadata.artifact_id
        && candidate.metadata.name == actual.metadata.name
        && candidate.metadata.description == actual.metadata.description
        && candidate.metadata.revision == actual.metadata.revision
        && candidate.metadata.path == actual.metadata.path
        && candidate.metadata.root == actual.metadata.root
        && candidate.manifest == actual.manifest
        && candidate.chunks == actual.chunks
}

fn encode_external_meta(size: u64) -> [u8; 9] {
    let mut out = [0u8; 9];
    out[0] = TAG_EXTERNAL;
    out[1..9].copy_from_slice(&size.to_le_bytes());
    out
}

fn decode_entry_size(raw: &[u8]) -> Option<u64> {
    match *raw.first()? {
        TAG_INLINE => Some((raw.len() - 1) as u64),
        TAG_EXTERNAL if raw.len() == 9 => Some(u64::from_le_bytes(raw[1..9].try_into().ok()?)),
        _ => None,
    }
}

impl ServerStorage {
    pub fn open(root: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with_config(root, ServerStorageConfig::default())
    }

    pub fn open_with_config(
        root: impl AsRef<Path>,
        config: ServerStorageConfig,
    ) -> io::Result<Self> {
        let root = root.as_ref().to_path_buf();
        std::fs::create_dir_all(&root)?;
        let lease = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("owner.lock"))?;
        lease.try_lock().map_err(io::Error::other)?;
        let staging = root.join("staging");
        if staging.exists() {
            let _ = std::fs::remove_dir_all(&staging);
        }
        let db = Database::builder()
            .set_cache_size(32 * 1024 * 1024)
            .create(root.join("server-v1.redb"))
            .map_err(io::Error::other)?;
        let tx = db.begin_write().map_err(io::Error::other)?;
        {
            tx.open_table(CHUNK_TABLE).map_err(io::Error::other)?;
            tx.open_table(LINK_TABLE).map_err(io::Error::other)?;
            tx.open_table(CHUNK_LIST_TABLE).map_err(io::Error::other)?;
        }
        tx.commit().map_err(io::Error::other)?;
        Ok(Self(Arc::new(Inner {
            root,
            db,
            cache: RwLock::new(HotChunkCache::new(config.max_chunk_cache_bytes)),
            _lease: lease,
        })))
    }

    fn blobs_dir(&self) -> PathBuf {
        self.0.root.join("blobs")
    }

    fn staging_dir(&self) -> PathBuf {
        self.0.root.join("staging")
    }

    fn blob_path(&self, hash: &Hash) -> PathBuf {
        let hex = hash.to_string();
        sharded_path(&self.blobs_dir(), &hex)
    }

    fn read_external_verified(&self, hash: &Hash, expected_size: u64) -> io::Result<Vec<u8>> {
        let path = self.blob_path(hash);
        let mut file = File::open(&path)?;
        let meta = file.metadata()?;
        if !meta.is_file() || meta.len() != expected_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "external chunk size mismatch",
            ));
        }
        let mut out = Vec::with_capacity(usize::try_from(expected_size).map_err(io::Error::other)?);
        file.read_to_end(&mut out)?;
        if out.len() as u64 != expected_size || do_hash(&out) != *hash {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "external chunk failed BLAKE3 verification",
            ));
        }
        Ok(out)
    }

    fn stage_external(&self, hash: &Hash, data: &[u8]) -> io::Result<()> {
        let path = self.blob_path(hash);
        if path.exists() {
            if self.read_external_verified(hash, data.len() as u64).is_ok() {
                return Ok(());
            }
            remove_readonly_file(&path);
        }
        write_immutable_atomic(&self.staging_dir(), &path, |out| out.write_all(data))
    }

    fn load_chunk_bytes(&self, read_txn: &ReadTransaction, hash: &Hash) -> Option<ArcChunk> {
        if let Some(cached) = self.0.cache.read().unwrap().get(hash) {
            return Some(cached);
        }
        let chunks = read_txn.open_table(CHUNK_TABLE).ok()?;
        let guard = chunks.get(hash.as_bytes()).ok()??;
        let raw = guard.value();
        let bytes = match *raw.first()? {
            TAG_INLINE => {
                let slice = &raw[1..];
                if do_hash(slice) != *hash {
                    return None;
                }
                Arc::new(slice.to_vec())
            }
            TAG_EXTERNAL if raw.len() == 9 => {
                let size = u64::from_le_bytes(raw[1..9].try_into().ok()?);
                drop(guard);
                Arc::new(self.read_external_verified(hash, size).ok()?)
            }
            _ => return None,
        };
        self.0.cache.write().unwrap().insert(*hash, bytes.clone());
        Some(bytes)
    }

    fn get_from_snapshot(&self, read_txn: &ReadTransaction, root: &Hash) -> Option<Arc<Node>> {
        enum Visit {
            Enter(Hash),
            Parent { hash: Hash, left: Hash, right: Hash },
        }

        let chunks = read_txn.open_table(CHUNK_TABLE).ok()?;
        let links = read_txn.open_table(LINK_TABLE).ok();
        let mut pending = vec![Visit::Enter(*root)];
        let mut completed: HashMap<Hash, Arc<Node>> = HashMap::new();
        let mut active = HashSet::new();
        while let Some(visit) = pending.pop() {
            match visit {
                Visit::Enter(hash) => {
                    if completed.contains_key(&hash) {
                        continue;
                    }
                    if chunks.get(hash.as_bytes()).ok()?.is_some() {
                        let data = self.load_chunk_bytes(read_txn, &hash)?;
                        completed.insert(hash, Arc::new(Node::Stored { hash, data }));
                        continue;
                    }
                    if !active.insert(hash) {
                        return None;
                    }
                    let (left, right) = links.as_ref()?.get(hash.as_bytes()).ok()??.value();
                    let left = Hash::from_bytes(left);
                    let right = Hash::from_bytes(right);
                    pending.push(Visit::Parent { hash, left, right });
                    pending.push(Visit::Enter(right));
                    pending.push(Visit::Enter(left));
                }
                Visit::Parent { hash, left, right } => {
                    let left = completed.get(&left)?.clone();
                    let right = completed.get(&right)?.clone();
                    completed.insert(
                        hash,
                        Arc::new(Node::Parent {
                            hash,
                            size: left.size().checked_add(right.size())?,
                            left,
                            right,
                        }),
                    );
                    active.remove(&hash);
                }
            }
        }
        completed.remove(root)
    }

    fn commit_prepared_payloads(&self, item: Item, payloads: &[Bytes]) -> Result<Item, CoreError> {
        let mut leaves = Vec::with_capacity(item.chunks.len());
        for payload in payloads {
            let boundaries = if payload.is_empty() {
                vec![(0, 0)]
            } else {
                item.manifest
                    .chunk_algorithm
                    .chunk_boundaries(payload.as_ref())
            };
            for (offset, length) in boundaries {
                leaves.push(payload.slice(offset..offset + length));
            }
        }
        if leaves.len() != item.chunks.len()
            || leaves.iter().zip(&item.chunks).any(|(data, chunk)| {
                data.len() as u64 != chunk.size || do_hash(data.as_ref()) != chunk.hash
            })
        {
            return Err(CoreError::Other(
                "prepared server revision does not match supplied payloads".to_string(),
            ));
        }

        // Write external blobs (>= 64 KiB) to sharded immutable files before opening redb tx.
        for (data, chunk) in leaves.iter().zip(&item.chunks) {
            if data.len() >= INLINE_THRESHOLD {
                self.stage_external(&chunk.hash, data.as_ref())?;
            }
        }

        let write_txn = self
            .db()
            .begin_write()
            .map_err(|e| CoreError::Other(e.to_string()))?;
        {
            let mut chunks = write_txn
                .open_table(CHUNK_TABLE)
                .map_err(|e| CoreError::Other(e.to_string()))?;
            let mut links = write_txn
                .open_table(LINK_TABLE)
                .map_err(|e| CoreError::Other(e.to_string()))?;

            let mut inline_buf = Vec::new();
            for (data, chunk) in leaves.iter().zip(&item.chunks) {
                if links
                    .get(chunk.hash.as_bytes())
                    .map_err(|e| CoreError::Other(e.to_string()))?
                    .is_some()
                {
                    return Err(StorageError::ImmutableConflict.into());
                }
                let encoded_external;
                let encoded: &[u8] = if data.len() >= INLINE_THRESHOLD {
                    encoded_external = encode_external_meta(data.len() as u64);
                    &encoded_external
                } else {
                    inline_buf.clear();
                    inline_buf.reserve(1 + data.len());
                    inline_buf.push(TAG_INLINE);
                    inline_buf.extend_from_slice(data.as_ref());
                    &inline_buf
                };

                let exists = chunks
                    .get(chunk.hash.as_bytes())
                    .map_err(|e| CoreError::Other(e.to_string()))?
                    .map(|val| decode_entry_size(val.value()) == Some(data.len() as u64));
                match exists {
                    Some(true) => {}
                    Some(false) => return Err(StorageError::ImmutableConflict.into()),
                    None => {
                        chunks
                            .insert(chunk.hash.as_bytes(), encoded)
                            .map_err(|e| CoreError::Other(e.to_string()))?;
                    }
                }
            }

            let mut partials = item
                .chunks
                .iter()
                .map(|c| (c.hash, c.size))
                .collect::<Vec<_>>();
            while partials.len() > 1 {
                let n = partials.len();
                for (to, index) in (0..n - 1).step_by(2).enumerate() {
                    let left = partials[index];
                    let right = partials[index + 1];
                    let hash = merge_hashes(&left.0, &right.0);
                    let size = left.1.checked_add(right.1).ok_or_else(|| {
                        CoreError::Other("server revision size overflows u64".to_string())
                    })?;
                    if chunks
                        .get(hash.as_bytes())
                        .map_err(|e| CoreError::Other(e.to_string()))?
                        .is_some()
                    {
                        return Err(StorageError::ImmutableConflict.into());
                    }
                    let expected = (*left.0.as_bytes(), *right.0.as_bytes());
                    let existing = links
                        .get(hash.as_bytes())
                        .map_err(|e| CoreError::Other(e.to_string()))?
                        .map(|val| val.value());
                    if let Some(existing) = existing {
                        if existing != expected {
                            return Err(StorageError::ImmutableConflict.into());
                        }
                    } else {
                        links
                            .insert(hash.as_bytes(), expected)
                            .map_err(|e| CoreError::Other(e.to_string()))?;
                    }
                    partials[to] = (hash, size);
                }
                let half = n / 2;
                if n % 2 != 0 {
                    partials.swap(half, n - 1);
                    partials.truncate(half + 1);
                } else {
                    partials.truncate(half);
                }
            }
            if partials.as_slice() != [(item.metadata.root.hash, item.metadata.root.size)] {
                return Err(CoreError::Other(
                    "server revision root does not match prepared metadata".to_string(),
                ));
            }

            let mut lists = write_txn
                .open_table(CHUNK_LIST_TABLE)
                .map_err(|e| CoreError::Other(e.to_string()))?;
            let encoded_list = item
                .chunks
                .iter()
                .flat_map(|c| c.hash.as_bytes().iter().copied())
                .collect::<Vec<_>>();
            let existing = lists
                .get(item.metadata.root.hash.as_bytes())
                .map_err(|e| CoreError::Other(e.to_string()))?
                .map(|val| val.value() == encoded_list.as_slice());
            if let Some(existing) = existing {
                if !existing {
                    return Err(StorageError::ImmutableConflict.into());
                }
            } else {
                lists
                    .insert(item.metadata.root.hash.as_bytes(), encoded_list.as_slice())
                    .map_err(|e| CoreError::Other(e.to_string()))?;
            }
        }
        write_txn
            .commit()
            .map_err(|e| CoreError::Other(e.to_string()))?;
        Ok(item)
    }

    fn db(&self) -> &Database {
        &self.0.db
    }
}

impl BlobChunkSource for ServerStorage {
    fn read_chunk(&self, expected: &ChunkInfo) -> io::Result<ArcChunk> {
        if let Some(cached) = self.0.cache.read().unwrap().get(&expected.hash) {
            if cached.len() as u64 != expected.size {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "cached chunk size mismatch",
                ));
            }
            return Ok(cached);
        }
        let read_txn = self.db().begin_read().map_err(io::Error::other)?;
        let chunk = self
            .load_chunk_bytes(&read_txn, &expected.hash)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    distd_core::blob::MissingChunk { chunk: *expected },
                )
            })?;
        if chunk.len() as u64 != expected.size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "chunk size differs from manifest",
            ));
        }
        Ok(chunk)
    }
}

impl ChunkStorage for ServerStorage {
    fn get(&self, hash: &Hash) -> Option<Arc<Node>> {
        let read_txn = self.db().begin_read().ok()?;
        self.get_from_snapshot(&read_txn, hash)
    }

    fn store_chunk(&self, hash: Hash, chunk: &[u8]) -> Result<Arc<Node>, StorageError> {
        if do_hash(chunk) != hash {
            return Err(StorageError::ImmutableConflict);
        }
        if chunk.len() >= INLINE_THRESHOLD {
            self.stage_external(&hash, chunk)?;
        }
        let write_txn = self
            .db()
            .begin_write()
            .map_err(|e| StorageError::Io(io::Error::other(e)))?;
        {
            let links = write_txn
                .open_table(LINK_TABLE)
                .map_err(|e| StorageError::Io(io::Error::other(e)))?;
            if links
                .get(hash.as_bytes())
                .map_err(|e| StorageError::Io(io::Error::other(e)))?
                .is_some()
            {
                return Err(StorageError::ImmutableConflict);
            }
            let mut table = write_txn
                .open_table(CHUNK_TABLE)
                .map_err(|e| StorageError::Io(io::Error::other(e)))?;
            let ext_meta;
            let inline_vec;
            let encoded: &[u8] = if chunk.len() >= INLINE_THRESHOLD {
                ext_meta = encode_external_meta(chunk.len() as u64);
                &ext_meta
            } else {
                let mut v = Vec::with_capacity(1 + chunk.len());
                v.push(TAG_INLINE);
                v.extend_from_slice(chunk);
                inline_vec = v;
                &inline_vec
            };
            let existing = table
                .get(hash.as_bytes())
                .map_err(|e| StorageError::Io(io::Error::other(e)))?
                .map(|val| decode_entry_size(val.value()) == Some(chunk.len() as u64));
            match existing {
                Some(true) => {}
                Some(false) => return Err(StorageError::ImmutableConflict),
                None => {
                    table
                        .insert(hash.as_bytes(), encoded)
                        .map_err(|e| StorageError::Io(io::Error::other(e)))?;
                }
            }
        }
        write_txn
            .commit()
            .map_err(|e| StorageError::Io(io::Error::other(e)))?;
        let arc_data = Arc::new(chunk.to_vec());
        self.0.cache.write().unwrap().insert(hash, arc_data.clone());
        Ok(Arc::new(Node::Stored {
            hash,
            data: arc_data,
        }))
    }

    fn store_link(
        &self,
        hash: Hash,
        left: Arc<Node>,
        right: Arc<Node>,
    ) -> Result<Arc<Node>, StorageError> {
        if merge_hashes(left.hash(), right.hash()) != hash {
            return Err(StorageError::ImmutableConflict);
        }
        let size = left
            .size()
            .checked_add(right.size())
            .ok_or(StorageError::LinkCreation)?;
        let write_txn = self
            .db()
            .begin_write()
            .map_err(|e| StorageError::Io(io::Error::other(e)))?;
        {
            let chunks = write_txn
                .open_table(CHUNK_TABLE)
                .map_err(|e| StorageError::Io(io::Error::other(e)))?;
            if chunks
                .get(hash.as_bytes())
                .map_err(|e| StorageError::Io(io::Error::other(e)))?
                .is_some()
            {
                return Err(StorageError::ImmutableConflict);
            }
            let mut links = write_txn
                .open_table(LINK_TABLE)
                .map_err(|e| StorageError::Io(io::Error::other(e)))?;
            let expected = (*left.hash().as_bytes(), *right.hash().as_bytes());
            let existing = links
                .get(hash.as_bytes())
                .map_err(|e| StorageError::Io(io::Error::other(e)))?
                .map(|val| val.value());
            if let Some(existing) = existing {
                if existing != expected {
                    return Err(StorageError::ImmutableConflict);
                }
            } else {
                links
                    .insert(hash.as_bytes(), expected)
                    .map_err(|e| StorageError::Io(io::Error::other(e)))?;
            }
        }
        write_txn
            .commit()
            .map_err(|e| StorageError::Io(io::Error::other(e)))?;
        Ok(Arc::new(Node::Parent {
            hash,
            size,
            left,
            right,
        }))
    }

    fn chunks(&self) -> Vec<Hash> {
        let Ok(read_txn) = self.db().begin_read() else {
            return Vec::new();
        };
        let Ok(table) = read_txn.open_table(CHUNK_TABLE) else {
            return Vec::new();
        };
        let Ok(iter) = table.iter() else {
            return Vec::new();
        };
        iter.filter_map(Result::ok)
            .map(|(k, _)| Hash::from_bytes(*k.value()))
            .collect()
    }

    fn size(&self) -> u64 {
        let Ok(read_txn) = self.db().begin_read() else {
            return 0;
        };
        let Ok(table) = read_txn.open_table(CHUNK_TABLE) else {
            return 0;
        };
        let Ok(iter) = table.iter() else {
            return 0;
        };
        iter.filter_map(Result::ok)
            .filter_map(|(_, v)| decode_entry_size(v.value()))
            .sum()
    }

    fn chunk_list(&self, root: &Hash) -> Vec<Hash> {
        let direct = self.db().begin_read().ok().and_then(|read_txn| {
            let table = read_txn.open_table(CHUNK_LIST_TABLE).ok()?;
            let bytes = table.get(root.as_bytes()).ok()??;
            let raw = bytes.value();
            if raw.len() % 32 != 0 {
                return None;
            }
            Some(
                raw.chunks_exact(32)
                    .map(|c| Hash::from_bytes(c.try_into().expect("32-byte hash")))
                    .collect(),
            )
        });
        direct.unwrap_or_else(|| {
            self.get(root)
                .and_then(|n| n.flatten().ok())
                .unwrap_or_default()
        })
    }

    fn get_chunk_by_index(&self, root: &Hash, index: u32) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        self.append_chunk_by_index(root, index, &mut out)?;
        Some(out)
    }

    fn append_chunk_by_index(
        &self,
        root: &Hash,
        index: u32,
        destination: &mut Vec<u8>,
    ) -> Option<usize> {
        let read_txn = self.db().begin_read().ok()?;
        if let Ok(lists) = read_txn.open_table(CHUNK_LIST_TABLE) {
            if let Some(encoded) = lists.get(root.as_bytes()).ok().flatten() {
                let raw = encoded.value();
                if raw.len() % 32 != 0 {
                    return None;
                }
                let start = usize::try_from(index).ok()?.checked_mul(32)?;
                let end = start.checked_add(32)?;
                let hash = Hash::from_bytes(raw.get(start..end)?.try_into().ok()?);
                drop(encoded);
                let chunk = self.load_chunk_bytes(&read_txn, &hash)?;
                destination.extend_from_slice(&chunk);
                return Some(chunk.len());
            }
        }
        let node = self.get_from_snapshot(&read_txn, root)?;
        let leaves = node.flatten_iter().ok()?;
        let chunk = leaves.get(index as usize)?;
        destination.extend_from_slice(chunk);
        Some(chunk.len())
    }

    fn commit_revision(&self, item: Item, file: Bytes) -> Result<Item, CoreError>
    where
        Self: Sized,
    {
        let expected = self.prepare_revision(
            item.metadata.artifact_id.clone(),
            item.metadata.name.clone(),
            item.metadata.path.clone(),
            item.metadata.revision,
            item.metadata.description.clone(),
            file.clone(),
            item.manifest.chunk_algorithm,
        )?;
        if !same_revision(&item, &expected) {
            return Err(CoreError::Other(
                "prepared server revision does not match supplied bytes".to_string(),
            ));
        }
        self.commit_prepared_payloads(item, &[file])
    }

    fn commit_revision_from_files(
        &self,
        item: Item,
        mut files: Vec<(PathBuf, Bytes)>,
    ) -> Result<Item, CoreError>
    where
        Self: Sized,
    {
        let kinds = item
            .manifest
            .entries
            .iter()
            .filter(|entry| !entry.kind.is_regular())
            .map(|entry| (PathBuf::from(&entry.relative_path), entry.kind.clone()))
            .collect();
        let expected = self.prepare_revision_from_entries(
            item.metadata.artifact_id.clone(),
            item.metadata.name.clone(),
            item.metadata.path.clone(),
            item.metadata.revision,
            item.metadata.description.clone(),
            files.clone(),
            kinds,
            item.manifest.chunk_algorithm,
        )?;
        if !same_revision(&item, &expected) {
            return Err(CoreError::Other(
                "prepared server directory revision does not match supplied files".to_string(),
            ));
        }
        files.sort_by(|a, b| a.0.cmp(&b.0));
        let payloads: Vec<Bytes> = files.into_iter().map(|(_, data)| data).collect();
        self.commit_prepared_payloads(item, &payloads)
    }
}

impl HashTreeCapable<Arc<Node>, CoreError> for ServerStorage {
    fn func(&self, data: &[u8]) -> Result<Arc<Node>, CoreError> {
        self.insert_chunk(data).map_err(Into::into)
    }

    fn merge(&self, left: &Arc<Node>, right: &Arc<Node>) -> Result<Arc<Node>, CoreError> {
        self.link(left.clone(), right.clone()).map_err(Into::into)
    }
}
