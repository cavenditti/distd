//! Single-owner persistent verified CAS shared by protocol adapters.
//!
//! Authentication belongs to adapters. A generation is a local reachability
//! capability, never a substitute for a publisher signature or a UXP handle.
pub mod client_store;
pub mod identity;
pub mod lazy;
pub mod mount;
pub mod server_storage;
pub mod uxp;
pub use identity::{Address, ChunkRef, Digest, FilePlan, Profile, Scheme};

use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

const DATA: TableDefinition<&str, &[u8]> = TableDefinition::new("cas-v1");
const ALIASES: TableDefinition<&str, &str> = TableDefinition::new("addresses-v1");
const RECORDS: TableDefinition<&str, &[u8]> = TableDefinition::new("generations-v1");
const CURRENT: TableDefinition<&str, &str> = TableDefinition::new("current-v1");
const PASSTHROUGH: TableDefinition<&[u8; 32], &[u8]> = TableDefinition::new("passthrough-v1");

const MAX_OBJECT: usize = 5 * 1024 * 1024;
const MAX_RECORD: usize = 64 * 1024 * 1024;
/// Objects at or above 64 KiB live in immutable sharded files under `<root>/blobs/<2-hex>/<hex>`,
/// keeping `store-v1.redb` B-tree pages compact while avoiding tiny-file metadata overhead.
const INLINE_THRESHOLD: usize = 64 * 1024;
/// Flush streaming `Stage::ingest` writes in bounded 16 MiB batches (1 `redb` transaction per batch).
const INGEST_BATCH_BYTES: usize = 16 * 1024 * 1024;
const EMPTY_BLAKE3_KEY: &str =
    "blake3-v1/af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262";

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn missing() -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        "object is not reachable or resident",
    )
}
fn encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
    if bytes.len() > MAX_RECORD {
        return Err(invalid("generation metadata exceeds limit"));
    }
    Ok(bytes)
}
fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    if bytes.len() > MAX_RECORD {
        return Err(invalid("generation metadata exceeds limit"));
    }
    serde_json::from_slice(bytes).map_err(io::Error::other)
}

#[derive(Clone, Serialize, Deserialize)]
struct Record {
    staging: bool,
    retained: bool,
    refs: BTreeSet<Address>,
    #[serde(default)]
    dependencies: BTreeSet<String>,
    metadata: Vec<u8>,
}

#[derive(Clone, Serialize, Deserialize)]
struct PassthroughRecord {
    flat: Digest,
    size: u64,
    chunks: Vec<Address>,
}

struct Inner {
    root: PathBuf,
    db: Database,
    // Serialize GC with pin acquisition and all writes. Read transactions remain concurrent.
    pins: Mutex<BTreeMap<String, usize>>,
    _lease: File,
}

#[derive(Clone)]
pub struct Store(Arc<Inner>);

/// Private upload scope. Dropping it aborts publication; verified bytes are GC candidates.
pub struct Stage {
    store: Store,
    id: String,
}

/// Reader/mount pin; keeps this exact generation alive until the last clone drops.
#[derive(Clone)]
pub struct Generation(Arc<GenerationInner>);
struct GenerationInner {
    store: Store,
    id: String,
    record: Record,
}

pub(crate) fn hex_digest(digest: &Digest) -> String {
    blake3::Hash::from(*digest).to_hex().to_string()
}

pub(crate) fn sharded_path(base: &Path, hex: &str) -> PathBuf {
    base.join(&hex[..2]).join(hex)
}

pub(crate) fn set_readonly_permissions(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o400))?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

pub(crate) fn remove_readonly_file(path: &Path) {
    #[cfg(not(unix))]
    if let Ok(meta) = std::fs::metadata(path) {
        let mut perms = meta.permissions();
        if perms.readonly() {
            perms.set_readonly(false);
            let _ = std::fs::set_permissions(path, perms);
        }
    }
    let _ = std::fs::remove_file(path);
}

pub(crate) fn write_immutable_atomic<F>(
    staging_dir: &Path,
    final_path: &Path,
    write_fn: F,
) -> io::Result<()>
where
    F: FnOnce(&mut File) -> io::Result<()>,
{
    std::fs::create_dir_all(staging_dir)?;
    if let Some(parent) = final_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let temp = staging_dir.join(format!("{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| -> io::Result<()> {
        let mut out = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temp)?;
        write_fn(&mut out)?;
        out.sync_all()?;
        drop(out);
        set_readonly_permissions(&temp)?;
        #[cfg(not(unix))]
        if final_path.exists() {
            remove_readonly_file(final_path);
        }
        std::fs::rename(&temp, final_path)?;
        Ok(())
    })();
    if result.is_err() {
        remove_readonly_file(&temp);
    }
    result
}

fn verify_file_blake3(file: &mut File, expected_size: u64, expected: &Digest) -> io::Result<()> {
    let meta = file.metadata()?;
    if !meta.is_file() || meta.len() != expected_size {
        return Err(invalid("on-disk blob length mismatch"));
    }
    file.seek(SeekFrom::Start(0))?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; 256 * 1024];
    let mut read_total = 0u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        read_total += n as u64;
    }
    if read_total != expected_size || hasher.finalize().as_bytes() != expected {
        return Err(invalid("on-disk blob failed BLAKE3 verification"));
    }
    file.seek(SeekFrom::Start(0))?;
    Ok(())
}

fn passthrough_plan_id(chunks: &[ChunkRef]) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"distd-store-passthrough-v1\0");
    hasher.update(&(chunks.len() as u64).to_le_bytes());
    for chunk in chunks {
        let scheme_tag: u8 = match chunk.address.scheme {
            Scheme::Blake3V1 => 1,
            Scheme::UxpFileNodeV1 => 2,
            Scheme::UxpDirNodeV1 => 3,
            Scheme::DistdTreeV1 => 4,
        };
        hasher.update(&[scheme_tag]);
        hasher.update(&chunk.address.digest);
        hasher.update(&chunk.size.to_le_bytes());
    }
    *hasher.finalize().as_bytes()
}

fn sweep_unreferenced_shards(base: &Path, keep_hex: &BTreeSet<String>) {
    let Ok(shards) = std::fs::read_dir(base) else {
        return;
    };
    for shard in shards.flatten() {
        let shard_path = shard.path();
        if !shard_path.is_dir() {
            continue;
        }
        let mut empty = true;
        if let Ok(files) = std::fs::read_dir(&shard_path) {
            for entry in files.flatten() {
                let name = entry.file_name();
                let keep = name.to_str().is_some_and(|hex| keep_hex.contains(hex));
                if keep {
                    empty = false;
                } else {
                    remove_readonly_file(&entry.path());
                }
            }
        }
        if empty {
            let _ = std::fs::remove_dir(&shard_path);
        }
    }
}

impl Store {
    pub fn open(root: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(root)?;
        let lease = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("owner.lock"))?;
        lease.try_lock().map_err(io::Error::other)?;
        // Clean up any leftover atomic temp files from an interrupted write.
        let staging = root.join("staging");
        if staging.exists() {
            let _ = std::fs::remove_dir_all(&staging);
        }
        let db = Database::builder()
            .set_cache_size(32 * 1024 * 1024)
            .create(root.join("store-v1.redb"))
            .map_err(io::Error::other)?;
        let tx = db.begin_write().map_err(io::Error::other)?;
        {
            tx.open_table(DATA).map_err(io::Error::other)?;
            tx.open_table(ALIASES).map_err(io::Error::other)?;
            tx.open_table(RECORDS).map_err(io::Error::other)?;
            tx.open_table(CURRENT).map_err(io::Error::other)?;
            tx.open_table(PASSTHROUGH).map_err(io::Error::other)?;
        }
        tx.commit().map_err(io::Error::other)?;
        Ok(Self(Arc::new(Inner {
            root: root.to_path_buf(),
            db,
            pins: Mutex::new(BTreeMap::new()),
            _lease: lease,
        })))
    }

    #[must_use]
    pub fn root(&self) -> &Path {
        &self.0.root
    }

    pub(crate) fn downgrade(&self) -> std::sync::Weak<Inner> {
        Arc::downgrade(&self.0)
    }

    pub(crate) fn from_upgraded(inner: Arc<Inner>) -> Self {
        Self(inner)
    }

    fn blobs_dir(&self) -> PathBuf {
        self.0.root.join("blobs")
    }

    fn passthrough_dir(&self) -> PathBuf {
        self.0.root.join("passthrough")
    }

    fn staging_dir(&self) -> PathBuf {
        self.0.root.join("staging")
    }

    fn blob_path(&self, payload_key: &str) -> Option<PathBuf> {
        let hex = payload_key.strip_prefix("blake3-v1/")?;
        if hex.len() != 64 {
            return None;
        }
        Some(sharded_path(&self.blobs_dir(), hex))
    }

    pub fn stage(&self) -> io::Result<Stage> {
        let id = uuid::Uuid::new_v4().to_string();
        let _lock = self.0.pins.lock().unwrap();
        let tx = self.0.db.begin_write().map_err(io::Error::other)?;
        let bytes = encode(&Record {
            staging: true,
            retained: true,
            refs: BTreeSet::new(),
            dependencies: BTreeSet::new(),
            metadata: Vec::new(),
        })?;
        tx.open_table(RECORDS)
            .map_err(io::Error::other)?
            .insert(id.as_str(), bytes.as_slice())
            .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)?;
        Ok(Stage {
            store: self.clone(),
            id,
        })
    }

    fn record(&self, id: &str) -> io::Result<Record> {
        let tx = self.0.db.begin_read().map_err(io::Error::other)?;
        let table = tx.open_table(RECORDS).map_err(io::Error::other)?;
        let value = table
            .get(id)
            .map_err(io::Error::other)?
            .ok_or_else(missing)?;
        decode(value.value())
    }

    pub fn generation(&self, id: &str) -> io::Result<Generation> {
        let mut pins = self.0.pins.lock().unwrap();
        let record = self.record(id)?;
        if record.staging {
            return Err(missing());
        }
        *pins.entry(id.to_owned()).or_default() += 1;
        Ok(Generation(Arc::new(GenerationInner {
            store: self.clone(),
            id: id.to_owned(),
            record,
        })))
    }

    pub fn current(&self, namespace: &str) -> io::Result<Option<Generation>> {
        // Keep the current lookup and pin acquisition indivisible with respect to GC.
        let mut pins = self.0.pins.lock().unwrap();
        let tx = self.0.db.begin_read().map_err(io::Error::other)?;
        let table = tx.open_table(CURRENT).map_err(io::Error::other)?;
        let Some(value) = table.get(namespace).map_err(io::Error::other)? else {
            return Ok(None);
        };
        let id = value.value().to_owned();
        let record = self.record(&id)?;
        if record.staging {
            return Err(invalid("current generation is staging"));
        }
        *pins.entry(id.clone()).or_default() += 1;
        Ok(Some(Generation(Arc::new(GenerationInner {
            store: self.clone(),
            id,
            record,
        }))))
    }

    pub fn retain(&self, id: &str, retain: bool) -> io::Result<()> {
        let _lock = self.0.pins.lock().unwrap();
        let mut record = self.record(id)?;
        if record.staging {
            return Err(invalid("use abandon_upload for staging"));
        }
        record.retained = retain;
        let tx = self.0.db.begin_write().map_err(io::Error::other)?;
        let bytes = encode(&record)?;
        tx.open_table(RECORDS)
            .map_err(io::Error::other)?
            .insert(id, bytes.as_slice())
            .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)
    }

    /// Recover or explicitly abandon an interrupted upload after a restart.
    pub fn uploads(&self) -> io::Result<Vec<String>> {
        let tx = self.0.db.begin_read().map_err(io::Error::other)?;
        let table = tx.open_table(RECORDS).map_err(io::Error::other)?;
        let mut ids = Vec::new();
        for entry in table.iter().map_err(io::Error::other)? {
            let (id, value) = entry.map_err(io::Error::other)?;
            if decode::<Record>(value.value())?.staging {
                ids.push(id.value().to_owned());
            }
        }
        Ok(ids)
    }

    pub fn abandon_upload(&self, id: &str) -> io::Result<()> {
        let _lock = self.0.pins.lock().unwrap();
        if !self.record(id)?.staging {
            return Err(invalid("cannot abandon a published generation"));
        }
        let tx = self.0.db.begin_write().map_err(io::Error::other)?;
        tx.open_table(RECORDS)
            .map_err(io::Error::other)?
            .remove(id)
            .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)
    }

    /// Transactional mark/sweep across all consumers, uploads, active readers,
    /// and on-disk chunk/passthrough backing files.
    pub fn collect(&self) -> io::Result<usize> {
        let pins = self.0.pins.lock().unwrap();
        let tx = self.0.db.begin_write().map_err(io::Error::other)?;
        let removed;
        let live_blob_hex: BTreeSet<String>;
        let live_passthrough_hex: BTreeSet<String>;
        {
            let mut roots = BTreeSet::new();
            let current = tx.open_table(CURRENT).map_err(io::Error::other)?;
            for row in current.iter().map_err(io::Error::other)? {
                roots.insert(row.map_err(io::Error::other)?.1.value().to_owned());
            }
            let mut records = tx.open_table(RECORDS).map_err(io::Error::other)?;
            let mut all = BTreeMap::new();
            for row in records.iter().map_err(io::Error::other)? {
                let (id, value) = row.map_err(io::Error::other)?;
                let record: Record = decode(value.value())?;
                if record.retained || record.staging || pins.contains_key(id.value()) {
                    roots.insert(id.value().to_owned());
                }
                all.insert(id.value().to_owned(), record);
            }
            let mut pending: Vec<_> = roots.iter().cloned().collect();
            while let Some(id) = pending.pop() {
                let record = all
                    .get(&id)
                    .ok_or_else(|| invalid("missing generation dependency"))?;
                for dependency in &record.dependencies {
                    if roots.insert(dependency.clone()) {
                        pending.push(dependency.clone());
                    }
                }
            }
            let mut live = BTreeSet::new();
            for (id, record) in all {
                if roots.contains(&id) {
                    live.extend(record.refs.into_iter().map(Address::key));
                } else {
                    records.remove(id.as_str()).map_err(io::Error::other)?;
                }
            }
            let mut aliases = tx.open_table(ALIASES).map_err(io::Error::other)?;
            let mut live_payloads: BTreeSet<_> = live
                .iter()
                .filter(|key| key.starts_with("blake3-v1/"))
                .cloned()
                .collect();
            let mut dead_aliases = Vec::new();
            for row in aliases.iter().map_err(io::Error::other)? {
                let (key, payload) = row.map_err(io::Error::other)?;
                if live.contains(key.value()) {
                    live_payloads.insert(payload.value().to_owned());
                } else {
                    dead_aliases.push(key.value().to_owned());
                }
            }
            for key in dead_aliases {
                aliases.remove(key.as_str()).map_err(io::Error::other)?;
            }
            let mut data = tx.open_table(DATA).map_err(io::Error::other)?;
            let mut dead = Vec::new();
            for row in data.iter().map_err(io::Error::other)? {
                let (key, _) = row.map_err(io::Error::other)?;
                if !live_payloads.contains(key.value()) {
                    dead.push(key.value().to_owned());
                }
            }
            removed = dead.len();
            for key in &dead {
                data.remove(key.as_str()).map_err(io::Error::other)?;
            }
            live_blob_hex = live_payloads
                .iter()
                .filter_map(|k| k.strip_prefix("blake3-v1/").map(str::to_owned))
                .collect();

            let mut passthrough = tx.open_table(PASSTHROUGH).map_err(io::Error::other)?;
            let mut dead_passthrough = Vec::new();
            let mut keep_pt = BTreeSet::new();
            for row in passthrough.iter().map_err(io::Error::other)? {
                let (plan_id, encoded) = row.map_err(io::Error::other)?;
                let id = *plan_id.value();
                let entry: PassthroughRecord = decode(encoded.value())?;
                if entry.chunks.iter().all(|addr| {
                    addr.digest == *blake3::hash(&[]).as_bytes() || live.contains(&addr.key())
                }) {
                    keep_pt.insert(hex_digest(&id));
                } else {
                    dead_passthrough.push(id);
                }
            }
            for id in dead_passthrough {
                passthrough.remove(&id).map_err(io::Error::other)?;
            }
            live_passthrough_hex = keep_pt;
        }
        tx.commit().map_err(io::Error::other)?;

        sweep_unreferenced_shards(&self.blobs_dir(), &live_blob_hex);
        sweep_unreferenced_shards(&self.passthrough_dir(), &live_passthrough_hex);
        Ok(removed)
    }

    fn resolve_external_blob_for(&self, address: Address) -> io::Result<Option<(PathBuf, Digest)>> {
        let tx = self.0.db.begin_read().map_err(io::Error::other)?;
        let table = tx.open_table(DATA).map_err(io::Error::other)?;
        let aliases = tx.open_table(ALIASES).map_err(io::Error::other)?;
        let key = address.key();
        let payload = if address.scheme == Scheme::Blake3V1 {
            key
        } else {
            let Some(payload) = aliases.get(key.as_str()).map_err(io::Error::other)? else {
                return Ok(None);
            };
            payload.value().to_owned()
        };
        let Some(value) = table.get(payload.as_str()).map_err(io::Error::other)? else {
            return Ok(None);
        };
        if !value.value().is_empty() || payload == EMPTY_BLAKE3_KEY {
            return Ok(None);
        }
        let Some(hex) = payload.strip_prefix("blake3-v1/") else {
            return Ok(None);
        };
        let flat = blake3::Hash::from_hex(hex).map_err(io::Error::other)?;
        let path = sharded_path(&self.blobs_dir(), hex);
        Ok(Some((path, *flat.as_bytes())))
    }

    fn has(&self, address: Address) -> io::Result<bool> {
        let tx = self.0.db.begin_read().map_err(io::Error::other)?;
        let table = tx.open_table(DATA).map_err(io::Error::other)?;
        let aliases = tx.open_table(ALIASES).map_err(io::Error::other)?;
        let key = address.key();
        let payload = if address.scheme == Scheme::Blake3V1 {
            key
        } else {
            let Some(payload) = aliases.get(key.as_str()).map_err(io::Error::other)? else {
                return Ok(false);
            };
            payload.value().to_owned()
        };
        let Some(value) = table.get(payload.as_str()).map_err(io::Error::other)? else {
            return Ok(false);
        };
        if value.value().is_empty() && payload != EMPTY_BLAKE3_KEY {
            let Some(path) = self.blob_path(&payload) else {
                return Ok(false);
            };
            return Ok(path.is_file());
        }
        Ok(true)
    }

    fn read(&self, address: Address) -> io::Result<Option<Vec<u8>>> {
        let tx = self.0.db.begin_read().map_err(io::Error::other)?;
        let table = tx.open_table(DATA).map_err(io::Error::other)?;
        let aliases = tx.open_table(ALIASES).map_err(io::Error::other)?;
        let key = address.key();
        let payload = if address.scheme == Scheme::Blake3V1 {
            key
        } else {
            let Some(payload) = aliases.get(key.as_str()).map_err(io::Error::other)? else {
                return Ok(None);
            };
            payload.value().to_owned()
        };
        let Some(value) = table.get(payload.as_str()).map_err(io::Error::other)? else {
            return Ok(None);
        };
        let inline = value.value();
        let bytes = if inline.is_empty() && payload != EMPTY_BLAKE3_KEY {
            drop(value);
            drop(tx);
            let path = self
                .blob_path(&payload)
                .ok_or_else(|| invalid("malformed external blob key"))?;
            let meta = match std::fs::metadata(&path) {
                Ok(meta) => meta,
                Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(err) => return Err(err),
            };
            if meta.len() > MAX_OBJECT as u64 {
                return Err(invalid("object exceeds size limit"));
            }
            std::fs::read(&path)?
        } else {
            if inline.len() > MAX_OBJECT {
                return Err(invalid("object exceeds size limit"));
            }
            inline.to_vec()
        };
        address.verify(&bytes)?;
        Ok(Some(bytes))
    }

    fn stage_external_blob(&self, payload_addr: Address, bytes: &[u8]) -> io::Result<()> {
        let payload_key = payload_addr.key();
        let path = self
            .blob_path(&payload_key)
            .ok_or_else(|| invalid("malformed external blob key"))?;
        if let Ok(mut existing) = File::open(&path) {
            if verify_file_blake3(&mut existing, bytes.len() as u64, &payload_addr.digest).is_ok() {
                return Ok(());
            }
        }
        write_immutable_atomic(&self.staging_dir(), &path, |file| file.write_all(bytes))
    }

    fn write_batch(&self, items: &[(Address, &[u8])], stage_id: Option<&str>) -> io::Result<()> {
        // Caller holds `self.0.pins` lock and has verified reachability if caching.
        let mut prepared = Vec::with_capacity(items.len());
        for &(address, bytes) in items {
            if bytes.len() > MAX_OBJECT {
                return Err(invalid("object exceeds size limit"));
            }
            address.verify(bytes)?;
            let payload_addr = Address::of(Scheme::Blake3V1, bytes);
            if bytes.len() >= INLINE_THRESHOLD {
                self.stage_external_blob(payload_addr, bytes)?;
            }
            prepared.push((address, payload_addr, bytes));
        }

        let mut updated_record = if let Some(id) = stage_id {
            let mut record = self.record(id)?;
            if !record.staging {
                return Err(invalid("upload is already published"));
            }
            record.refs.extend(items.iter().map(|(addr, _)| *addr));
            Some((id, encode(&record)?))
        } else {
            None
        };

        let tx = self.0.db.begin_write().map_err(io::Error::other)?;
        {
            if let Some((id, bytes)) = updated_record.take() {
                tx.open_table(RECORDS)
                    .map_err(io::Error::other)?
                    .insert(id, bytes.as_slice())
                    .map_err(io::Error::other)?;
            }
            let mut data = tx.open_table(DATA).map_err(io::Error::other)?;
            let mut aliases = tx.open_table(ALIASES).map_err(io::Error::other)?;
            for (address, payload_addr, bytes) in prepared {
                let payload_key = payload_addr.key();
                let stored: &[u8] = if bytes.len() >= INLINE_THRESHOLD {
                    &[]
                } else {
                    bytes
                };
                data.insert(payload_key.as_str(), stored)
                    .map_err(io::Error::other)?;
                aliases
                    .insert(address.key().as_str(), payload_key.as_str())
                    .map_err(io::Error::other)?;
            }
        }
        tx.commit().map_err(io::Error::other)
    }
}

impl Stage {
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Declare an authenticated metadata-only object before its payload exists.
    pub fn reference(&self, address: Address) -> io::Result<()> {
        self.reference_many([address])
    }

    pub fn reference_many(&self, addresses: impl IntoIterator<Item = Address>) -> io::Result<()> {
        let _lock = self.store.0.pins.lock().unwrap();
        let mut record = self.store.record(&self.id)?;
        if !record.staging {
            return Err(invalid("upload is already published"));
        }
        record.refs.extend(addresses);
        let bytes = encode(&record)?;
        let tx = self.store.0.db.begin_write().map_err(io::Error::other)?;
        tx.open_table(RECORDS)
            .map_err(io::Error::other)?
            .insert(self.id.as_str(), bytes.as_slice())
            .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)
    }

    /// Keep another published generation alive as a durable metadata dependency.
    pub fn depend_on(&self, generation: &Generation) -> io::Result<()> {
        if !Arc::ptr_eq(&self.store.0, &generation.0.store.0) {
            return Err(invalid("cross-store dependency"));
        }
        let _lock = self.store.0.pins.lock().unwrap();
        let mut record = self.store.record(&self.id)?;
        if !record.staging {
            return Err(invalid("upload is already published"));
        }
        record.dependencies.insert(generation.id().to_owned());
        let bytes = encode(&record)?;
        let tx = self.store.0.db.begin_write().map_err(io::Error::other)?;
        tx.open_table(RECORDS)
            .map_err(io::Error::other)?
            .insert(self.id.as_str(), bytes.as_slice())
            .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)
    }

    pub fn read(&self, address: Address) -> io::Result<Option<Vec<u8>>> {
        let _lock = self.store.0.pins.lock().unwrap();
        let record = self.store.record(&self.id)?;
        if !record.staging || !record.refs.contains(&address) {
            return Err(missing());
        }
        self.store.read(address)
    }

    pub fn put(&self, scheme: Scheme, bytes: &[u8]) -> io::Result<Address> {
        let address = Address::of(scheme, bytes);
        let _lock = self.store.0.pins.lock().unwrap();
        self.store
            .write_batch(&[(address, bytes)], Some(&self.id))?;
        Ok(address)
    }

    /// Write multiple typed objects and record their references in a single `redb` transaction.
    pub fn put_many<'a>(
        &self,
        items: impl IntoIterator<Item = (Scheme, &'a [u8])>,
    ) -> io::Result<Vec<Address>> {
        let mut batch = Vec::new();
        let mut addresses = Vec::new();
        for (scheme, bytes) in items {
            let addr = Address::of(scheme, bytes);
            addresses.push(addr);
            batch.push((addr, bytes));
        }
        if batch.is_empty() {
            return Ok(addresses);
        }
        let _lock = self.store.0.pins.lock().unwrap();
        self.store.write_batch(&batch, Some(&self.id))?;
        Ok(addresses)
    }

    /// Verify and store pre-addressed objects in a single `redb` transaction.
    pub fn put_addressed<'a>(
        &self,
        items: impl IntoIterator<Item = (Address, &'a [u8])>,
    ) -> io::Result<()> {
        let batch: Vec<(Address, &'a [u8])> = items.into_iter().collect();
        if batch.is_empty() {
            return Ok(());
        }
        let _lock = self.store.0.pins.lock().unwrap();
        self.store.write_batch(&batch, Some(&self.id))
    }

    /// Streaming canonical chunking with bounded memory and batched `redb` commits.
    pub fn ingest(&self, profile: Profile, mut source: impl Read) -> io::Result<FilePlan> {
        let mut window = Vec::with_capacity(uxp_store::MAX_CHUNK as usize);
        let mut flat = blake3::Hasher::new();
        let mut chunks = Vec::new();
        let mut pending: Vec<Vec<u8>> = Vec::new();
        let mut pending_bytes = 0usize;

        let flush_pending =
            |pending: &mut Vec<Vec<u8>>, pending_bytes: &mut usize| -> io::Result<()> {
                if pending.is_empty() {
                    return Ok(());
                }
                self.put_many(
                    pending
                        .iter()
                        .map(|chunk| (Scheme::Blake3V1, chunk.as_slice())),
                )?;
                pending.clear();
                *pending_bytes = 0;
                Ok(())
            };

        loop {
            let capacity = uxp_store::MAX_CHUNK as usize - window.len();
            source
                .by_ref()
                .take(capacity as u64)
                .read_to_end(&mut window)?;
            if window.is_empty() && !chunks.is_empty() {
                break;
            }
            let len = uxp_store::chunker::cut(profile, &window);
            let slice = &window[..len];
            flat.update(slice);
            let address = Address::of(Scheme::Blake3V1, slice);
            pending.push(slice.to_vec());
            pending_bytes += len;
            if pending_bytes >= INGEST_BATCH_BYTES {
                flush_pending(&mut pending, &mut pending_bytes)?;
            }
            chunks.push(ChunkRef {
                address,
                size: len as u64,
            });
            if chunks.len() > 1_000_000 {
                return Err(invalid("too many chunks"));
            }
            if len == 0 {
                break;
            }
            window.drain(..len);
        }
        flush_pending(&mut pending, &mut pending_bytes)?;

        let leaves: Vec<_> = chunks
            .iter()
            .map(|c| uxp_store::file::Child {
                id: c.address.digest,
                size: c.size,
            })
            .collect();
        let tree = uxp_store::file::build(profile, &leaves).map_err(io::Error::other)?;
        self.put_many(
            tree.nodes
                .iter()
                .map(|node| (Scheme::UxpFileNodeV1, node.bytes.as_slice())),
        )?;
        Ok(FilePlan {
            version: 1,
            profile: profile.code(),
            flat: *flat.finalize().as_bytes(),
            cid: tree.root,
            chunks,
        })
    }

    /// Atomically publish all immutable references and switch one namespace.
    /// Metadata-only generations may reference absent payloads for lazy hydration.
    pub fn publish(self, namespace: &str, metadata: Vec<u8>) -> io::Result<Generation> {
        if namespace.is_empty() || namespace.len() > 1024 {
            return Err(invalid("invalid namespace"));
        }
        {
            let _lock = self.store.0.pins.lock().unwrap();
            let mut record = self.store.record(&self.id)?;
            if !record.staging {
                return Err(invalid("upload is already published"));
            }
            record.staging = false;
            record.metadata = metadata;
            let bytes = encode(&record)?;
            let tx = self.store.0.db.begin_write().map_err(io::Error::other)?;
            tx.open_table(RECORDS)
                .map_err(io::Error::other)?
                .insert(self.id.as_str(), bytes.as_slice())
                .map_err(io::Error::other)?;
            tx.open_table(CURRENT)
                .map_err(io::Error::other)?
                .insert(namespace, self.id.as_str())
                .map_err(io::Error::other)?;
            tx.commit().map_err(io::Error::other)?;
        }
        self.store.generation(&self.id)
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        let _ = self.store.abandon_upload(&self.id);
    }
}
impl Drop for GenerationInner {
    fn drop(&mut self) {
        let mut pins = self.store.0.pins.lock().unwrap();
        if let Some(count) = pins.get_mut(&self.id) {
            *count -= 1;
            if *count == 0 {
                pins.remove(&self.id);
            }
        }
    }
}
impl Generation {
    pub fn id(&self) -> &str {
        &self.0.id
    }
    pub fn store(&self) -> &Store {
        &self.0.store
    }
    pub fn metadata(&self) -> &[u8] {
        &self.0.record.metadata
    }
    pub fn references(&self) -> &BTreeSet<Address> {
        &self.0.record.refs
    }
    pub fn has(&self, address: Address) -> io::Result<bool> {
        if !self.0.record.refs.contains(&address) {
            return Err(missing());
        }
        self.0.store.has(address)
    }
    pub fn has_all(&self, chunks: &[ChunkRef]) -> io::Result<bool> {
        for chunk in chunks {
            if chunk.size == 0 {
                continue;
            }
            if !self.has(chunk.address)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    pub fn read(&self, address: Address) -> io::Result<Option<Vec<u8>>> {
        if !self.0.record.refs.contains(&address) {
            return Err(missing());
        }
        self.0.store.read(address)
    }
    pub fn cache(&self, address: Address, bytes: &[u8]) -> io::Result<()> {
        self.cache_many([(address, bytes)])
    }
    pub fn cache_many<'a>(
        &self,
        items: impl IntoIterator<Item = (Address, &'a [u8])>,
    ) -> io::Result<()> {
        let batch: Vec<(Address, &'a [u8])> = items.into_iter().collect();
        for &(address, _) in &batch {
            if !self.0.record.refs.contains(&address) {
                return Err(missing());
            }
        }
        if batch.is_empty() {
            return Ok(());
        }
        let _lock = self.0.store.0.pins.lock().unwrap();
        self.0.store.write_batch(&batch, None)
    }
    pub fn read_range(&self, plan: &FilePlan, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        let size = plan.validate()?;
        let end = offset
            .checked_add(length as u64)
            .filter(|&end| end <= size)
            .ok_or_else(|| invalid("range exceeds file"))?;
        if length > 4 * 1024 * 1024 {
            return Err(invalid("range exceeds 4 MiB limit"));
        }
        let profile = Profile::from_code(plan.profile).unwrap();
        let mut result = Vec::with_capacity(length);
        let mut at = 0;
        for chunk in &plan.chunks {
            let next = at + chunk.size;
            if at < end && next > offset {
                let bytes = self.read(chunk.address)?.ok_or_else(missing)?;
                if bytes.len() as u64 != chunk.size
                    || !uxp_store::chunker::is_canonical_cut(profile, &bytes, size - at)
                {
                    return Err(invalid("noncanonical chunk"));
                }
                result.extend_from_slice(
                    &bytes[(offset.saturating_sub(at)) as usize..(end.min(next) - at) as usize],
                );
            }
            at = next;
            if at >= end {
                break;
            }
        }
        Ok(result)
    }

    /// Return a verified read-only on-disk backing [`File`] suitable for kernel
    /// `FUSE_PASSTHROUGH` (`FUSE_DEV_IOC_BACKING_OPEN`) across files of any size.
    ///
    /// Returns `Ok(None)` when one or more non-empty chunks are not resident yet.
    /// Never performs network I/O, and never hard-links shared CAS blobs into
    /// mutable working trees.
    pub fn passthrough_backing(&self, chunks: &[ChunkRef]) -> io::Result<Option<File>> {
        let mut total_size = 0u64;
        for chunk in chunks {
            if chunk.size > 0 && !self.0.record.refs.contains(&chunk.address) {
                return Err(missing());
            }
            total_size = total_size
                .checked_add(chunk.size)
                .ok_or_else(|| invalid("passthrough file size overflow"))?;
        }

        // Fast path for single-chunk files >= INLINE_THRESHOLD: reuse the verified
        // immutable chunk file directly from `<root>/blobs/<2-hex>/<payload_hex>`!
        if chunks.len() == 1 && chunks[0].size >= INLINE_THRESHOLD as u64 {
            let chunk = &chunks[0];
            if !self.has(chunk.address)? {
                return Ok(None);
            }
            if let Some((blob_path, flat_digest)) =
                self.0.store.resolve_external_blob_for(chunk.address)?
            {
                if blob_path.exists() {
                    let mut file = File::open(&blob_path)?;
                    verify_file_blake3(&mut file, chunk.size, &flat_digest)?;
                    return Ok(Some(file));
                }
            }
        }

        let plan_id = passthrough_plan_id(chunks);
        let plan_hex = hex_digest(&plan_id);
        let pt_path = sharded_path(&self.0.store.passthrough_dir(), &plan_hex);

        // Check if an indexed passthrough file already exists and passes BLAKE3 verification.
        {
            let tx = self.0.store.0.db.begin_read().map_err(io::Error::other)?;
            let table = tx.open_table(PASSTHROUGH).map_err(io::Error::other)?;
            if let Some(encoded) = table.get(&plan_id).map_err(io::Error::other)? {
                let record: PassthroughRecord = decode(encoded.value())?;
                drop(encoded);
                drop(tx);
                if record.size != total_size {
                    return Err(invalid("passthrough record size mismatch"));
                }
                if pt_path.exists() {
                    let mut file = File::open(&pt_path)?;
                    verify_file_blake3(&mut file, record.size, &record.flat)?;
                    return Ok(Some(file));
                }
            }
        }

        // Fast existence scan before materializing: if any chunk is still cold, keep lazy mode.
        if !self.has_all(chunks)? {
            return Ok(None);
        }

        let _lock = self.0.store.0.pins.lock().unwrap();
        // Re-check under the write lock in case a concurrent open materialized it first.
        {
            let tx = self.0.store.0.db.begin_read().map_err(io::Error::other)?;
            let table = tx.open_table(PASSTHROUGH).map_err(io::Error::other)?;
            if let Some(encoded) = table.get(&plan_id).map_err(io::Error::other)? {
                let record: PassthroughRecord = decode(encoded.value())?;
                drop(encoded);
                drop(tx);
                if pt_path.exists() {
                    let mut file = File::open(&pt_path)?;
                    verify_file_blake3(&mut file, record.size, &record.flat)?;
                    return Ok(Some(file));
                }
            }
        }

        let mut flat_hasher = blake3::Hasher::new();
        let mut chunk_addresses = Vec::with_capacity(chunks.len());
        write_immutable_atomic(&self.0.store.staging_dir(), &pt_path, |out| {
            for chunk in chunks {
                chunk_addresses.push(chunk.address);
                if chunk.size == 0 {
                    continue;
                }
                let bytes = self.0.store.read(chunk.address)?.ok_or_else(missing)?;
                if bytes.len() as u64 != chunk.size {
                    return Err(invalid("resident chunk size mismatch"));
                }
                flat_hasher.update(&bytes);
                out.write_all(&bytes)?;
            }
            Ok(())
        })?;
        let flat = *flat_hasher.finalize().as_bytes();
        let pt_record = PassthroughRecord {
            flat,
            size: total_size,
            chunks: chunk_addresses,
        };
        let encoded = encode(&pt_record)?;
        let tx = self.0.store.0.db.begin_write().map_err(io::Error::other)?;
        tx.open_table(PASSTHROUGH)
            .map_err(io::Error::other)?
            .insert(&plan_id, encoded.as_slice())
            .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)?;

        let mut file = File::open(&pt_path)?;
        verify_file_blake3(&mut file, total_size, &flat)?;
        Ok(Some(file))
    }

    /// Create a private copy, verify its flat digest, then return a read-only FD.
    /// Never hard-link shared CAS content into a mutable consumer namespace.
    pub fn materialize(&self, plan: &FilePlan, destination: &Path) -> io::Result<File> {
        let size = plan.validate()?;
        let mut output = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(destination)?;
        let result = (|| {
            let mut hash = blake3::Hasher::new();
            let mut offset = 0;
            while offset < size {
                let bytes =
                    self.read_range(plan, offset, (size - offset).min(1024 * 1024) as usize)?;
                output.write_all(&bytes)?;
                hash.update(&bytes);
                offset += bytes.len() as u64;
            }
            if hash.finalize().as_bytes() != &plan.flat {
                return Err(invalid("flat alias mismatch"));
            }
            output.sync_all()?;
            Ok(())
        })();
        drop(output);
        if let Err(error) = result {
            let _ = std::fs::remove_file(destination);
            return Err(error);
        }
        File::open(destination)
    }
}
