//! Single-owner persistent verified CAS shared by protocol adapters.
//!
//! Authentication belongs to adapters. A generation is a local reachability
//! capability, never a substitute for a publisher signature or a UXP handle.
pub mod identity;
pub mod lazy;
pub mod mount;
pub mod uxp;
pub use identity::{Address, ChunkRef, Digest, FilePlan, Profile, Scheme};

use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, Read, Write},
    path::Path,
    sync::{Arc, Mutex},
};

const DATA: TableDefinition<&str, &[u8]> = TableDefinition::new("cas-v1");
const ALIASES: TableDefinition<&str, &str> = TableDefinition::new("addresses-v1");
const RECORDS: TableDefinition<&str, &[u8]> = TableDefinition::new("generations-v1");
const CURRENT: TableDefinition<&str, &str> = TableDefinition::new("current-v1");
const MAX_OBJECT: usize = 5 * 1024 * 1024;
const MAX_RECORD: usize = 64 * 1024 * 1024;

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

struct Inner {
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
        }
        tx.commit().map_err(io::Error::other)?;
        Ok(Self(Arc::new(Inner {
            db,
            pins: Mutex::new(BTreeMap::new()),
            _lease: lease,
        })))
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

    /// Transactional mark/sweep across all consumers, uploads and active readers.
    pub fn collect(&self) -> io::Result<usize> {
        let pins = self.0.pins.lock().unwrap();
        let tx = self.0.db.begin_write().map_err(io::Error::other)?;
        let removed;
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
            for key in dead {
                data.remove(key.as_str()).map_err(io::Error::other)?;
            }
        }
        tx.commit().map_err(io::Error::other)?;
        Ok(removed)
    }

    fn read(&self, address: Address) -> io::Result<Option<Vec<u8>>> {
        let tx = self.0.db.begin_read().map_err(io::Error::other)?;
        let table = tx.open_table(DATA).map_err(io::Error::other)?;
        let aliases = tx.open_table(ALIASES).map_err(io::Error::other)?;
        let key = address.key();
        let payload = if address.scheme == Scheme::Blake3V1 {
            key.clone()
        } else {
            let Some(payload) = aliases.get(key.as_str()).map_err(io::Error::other)? else {
                return Ok(None);
            };
            payload.value().to_owned()
        };
        let Some(value) = table.get(payload.as_str()).map_err(io::Error::other)? else {
            return Ok(None);
        };
        if value.value().len() > MAX_OBJECT {
            return Err(invalid("object exceeds size limit"));
        }
        address.verify(value.value())?;
        Ok(Some(value.value().to_vec()))
    }

    fn write(&self, address: Address, bytes: &[u8]) -> io::Result<()> {
        // Caller holds the pin/write lock and has established scope reachability.
        if bytes.len() > MAX_OBJECT {
            return Err(invalid("object exceeds size limit"));
        }
        address.verify(bytes)?;
        let tx = self.0.db.begin_write().map_err(io::Error::other)?;
        let payload = Address::of(Scheme::Blake3V1, bytes).key();
        tx.open_table(DATA)
            .map_err(io::Error::other)?
            .insert(payload.as_str(), bytes)
            .map_err(io::Error::other)?;
        tx.open_table(ALIASES)
            .map_err(io::Error::other)?
            .insert(address.key().as_str(), payload.as_str())
            .map_err(io::Error::other)?;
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
        self.reference(address)?;
        let _lock = self.store.0.pins.lock().unwrap();
        if !self.store.record(&self.id)?.staging {
            return Err(invalid("upload is already published"));
        }
        self.store.write(address, bytes)?;
        Ok(address)
    }

    /// Streaming canonical chunking with at most a 1 MiB payload window.
    pub fn ingest(&self, profile: Profile, mut source: impl Read) -> io::Result<FilePlan> {
        let mut window = Vec::with_capacity(uxp_store::MAX_CHUNK as usize);
        let mut flat = blake3::Hasher::new();
        let mut chunks = Vec::new();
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
            flat.update(&window[..len]);
            let address = self.put(Scheme::Blake3V1, &window[..len])?;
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
        let leaves: Vec<_> = chunks
            .iter()
            .map(|c| uxp_store::file::Child {
                id: c.address.digest,
                size: c.size,
            })
            .collect();
        let tree = uxp_store::file::build(profile, &leaves).map_err(io::Error::other)?;
        for node in tree.nodes {
            self.put(Scheme::UxpFileNodeV1, &node.bytes)?;
        }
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
    pub fn metadata(&self) -> &[u8] {
        &self.0.record.metadata
    }
    pub fn references(&self) -> &BTreeSet<Address> {
        &self.0.record.refs
    }
    pub fn read(&self, address: Address) -> io::Result<Option<Vec<u8>>> {
        if !self.0.record.refs.contains(&address) {
            return Err(missing());
        }
        self.0.store.read(address)
    }
    pub fn cache(&self, address: Address, bytes: &[u8]) -> io::Result<()> {
        if !self.0.record.refs.contains(&address) {
            return Err(missing());
        }
        let _lock = self.0.store.0.pins.lock().unwrap();
        self.0.store.write(address, bytes)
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
