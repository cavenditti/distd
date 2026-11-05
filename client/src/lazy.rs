//! Persistent, revision-bound lazy reads. No artifact activation is performed.
use crate::{
    server::{
        accepted::{Accepted, Retained},
        Server,
    },
    session::AuthenticatedSession,
};
use distd_core::{
    chunks::ChunkInfo,
    durable_state::{read_enveloped_state, replace_enveloped_state, DurableStateKind},
    item::{EntryKind, Item},
};
use distd_store::{Address, Generation, Scheme, Store};
use std::{
    io,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::sync::{Mutex, Semaphore};

const MAX_ADMISSION: u64 = 64 * 1024 * 1024;
pub(crate) struct Limits {
    permits: Semaphore,
    stripes: Vec<Mutex<()>>,
}
impl Limits {
    pub(crate) fn new() -> Self {
        Self {
            permits: Semaphore::new(4),
            stripes: (0..64).map(|_| Mutex::new(())).collect(),
        }
    }
}

#[derive(Default)]
struct Traffic {
    payload: AtomicU64,
    wire: AtomicU64,
}

#[derive(Clone)]
pub struct LazyRevision {
    accepted: Accepted,
    server: Server,
    generation: Generation,
    limits: Arc<Limits>,
    traffic: Arc<Traffic>,
}

#[derive(Clone)]
pub struct LazyFile {
    revision: LazyRevision,
    chunks: Arc<Vec<ChunkInfo>>,
    ends: Arc<Vec<u64>>,
    size: u64,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn address(chunk: &ChunkInfo) -> Address {
    Address {
        scheme: Scheme::DistdTreeV1,
        digest: chunk.hash.into(),
    }
}

impl AuthenticatedSession {
    /// Admit the current signed revision and durably publish its metadata only.
    pub async fn accept_lazy(
        &mut self,
        artifact_id: &str,
        store: Store,
    ) -> io::Result<LazyRevision> {
        self.client.server.fetch().await.map_err(io::Error::other)?;
        let accepted = self
            .client
            .server
            .accept_revision(artifact_id)
            .await
            .map_err(io::Error::other)?;
        let retained = accepted.retained();
        let directory = self.accepted_directory.clone();
        let item = accepted.item.clone();
        let namespace = format!(
            "distd/{}/{}",
            blake3::hash(accepted.authority.as_str().as_bytes()),
            blake3::hash(artifact_id.as_bytes())
        );
        let generation = tokio::task::spawn_blocking(move || {
            std::fs::create_dir_all(&directory)?;
            let bytes = bitcode::serialize(&retained).map_err(io::Error::other)?;
            let token = blake3::hash(&bytes).to_hex().to_string();
            replace_enveloped_state(
                &directory.join(&token),
                DurableStateKind::ClientAcceptedRevision,
                1,
                &bytes,
                MAX_ADMISSION,
            )
            .map_err(io::Error::other)?;
            let stage = store.stage()?;
            stage.reference_many(item.chunks.iter().map(address))?;
            stage.publish(&namespace, token.into_bytes())
        })
        .await
        .map_err(io::Error::other)??;
        Ok(self.lazy_handle(accepted, generation))
    }

    /// Restore only a generation with a private durable admission record from
    /// this authority. Current publisher trust is checked before cache access.
    pub async fn resume_lazy(&self, store: Store, generation_id: &str) -> io::Result<LazyRevision> {
        let generation_id = generation_id.to_owned();
        let directory = self.accepted_directory.clone();
        let server = self.client.server.clone();
        let (accepted, generation) = tokio::task::spawn_blocking(move || {
            let generation = store.generation(&generation_id)?;
            let token = std::str::from_utf8(generation.metadata()).map_err(io::Error::other)?;
            if token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(invalid("invalid admission token"));
            }
            let bytes = read_enveloped_state(
                &directory.join(token),
                DurableStateKind::ClientAcceptedRevision,
                1,
                MAX_ADMISSION,
            )
            .map_err(io::Error::other)?;
            if blake3::hash(&bytes).to_hex().as_str() != token {
                return Err(invalid("admission record changed"));
            }
            let retained: Retained = bitcode::deserialize(&bytes).map_err(io::Error::other)?;
            let accepted = server
                .restore_accepted(retained)
                .map_err(io::Error::other)?;
            let refs: std::collections::BTreeSet<_> =
                accepted.item.chunks.iter().map(address).collect();
            if &refs != generation.references() {
                return Err(invalid("generation differs from admitted manifest"));
            }
            Ok((accepted, generation))
        })
        .await
        .map_err(io::Error::other)??;
        Ok(self.lazy_handle(accepted, generation))
    }

    fn lazy_handle(&self, accepted: Accepted, generation: Generation) -> LazyRevision {
        LazyRevision {
            accepted,
            server: self.client.server.clone(),
            generation,
            limits: self.lazy_limits.clone(),
            traffic: Arc::default(),
        }
    }
}

impl LazyRevision {
    pub fn item(&self) -> &Item {
        &self.accepted.item
    }
    pub fn generation(&self) -> Generation {
        self.generation.clone()
    }
    pub fn generation_id(&self) -> &str {
        self.generation.id()
    }
    /// Verified payload and sync response wire bytes fetched by this handle.
    pub fn traffic(&self) -> (u64, u64) {
        (
            self.traffic.payload.load(Ordering::Relaxed),
            self.traffic.wire.load(Ordering::Relaxed),
        )
    }

    pub fn open_file(&self, relative_path: Option<&str>) -> io::Result<LazyFile> {
        let item = self.item();
        let chunks = if let Some(path) = relative_path {
            let entry = item
                .manifest
                .entries
                .iter()
                .find(|e| e.relative_path == path)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "file is absent"))?;
            if matches!(entry.kind, EntryKind::Symlink { .. }) {
                return Err(invalid("cannot read a symlink as a file"));
            }
            item.chunks[entry.chunk_range.0 as usize..entry.chunk_range.1 as usize].to_vec()
        } else {
            if !item.manifest.entries.is_empty() {
                return Err(invalid("directory requires a relative file path"));
            }
            item.chunks.clone()
        };
        let mut size = 0u64;
        let ends = chunks
            .iter()
            .map(|chunk| {
                size += chunk.size;
                size
            })
            .collect();
        Ok(LazyFile {
            revision: self.clone(),
            chunks: Arc::new(chunks),
            ends: Arc::new(ends),
            size,
        })
    }

    async fn chunk(&self, chunk: ChunkInfo) -> io::Result<Vec<u8>> {
        let stripe = chunk.hash.as_bytes()[0] as usize % self.limits.stripes.len();
        let _coalesced = self.limits.stripes[stripe].lock().await;
        let _permit = self
            .limits
            .permits
            .acquire()
            .await
            .map_err(io::Error::other)?;
        let generation = self.generation.clone();
        let resident = tokio::task::spawn_blocking(move || generation.read(address(&chunk)))
            .await
            .map_err(io::Error::other)??;
        if let Some(bytes) = resident {
            if bytes.len() as u64 != chunk.size {
                return Err(invalid("cached chunk size mismatch"));
            }
            return Ok(bytes);
        }
        let (mut pairs, wire) = self
            .server
            .fetch_accepted(&self.accepted, &[chunk])
            .await
            .map_err(io::Error::other)?;
        let (_, bytes) = pairs
            .pop()
            .ok_or_else(|| invalid("missing requested chunk"))?;
        let bytes = bytes.as_ref().to_vec();
        let generation = self.generation.clone();
        let bytes = tokio::task::spawn_blocking(move || {
            generation.cache(address(&chunk), &bytes)?;
            Ok::<_, io::Error>(bytes)
        })
        .await
        .map_err(io::Error::other)??;
        self.traffic
            .payload
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        self.traffic.wire.fetch_add(wire, Ordering::Relaxed);
        Ok(bytes)
    }
}

impl LazyFile {
    pub fn len(&self) -> u64 {
        self.size
    }
    pub fn is_empty(&self) -> bool {
        self.size == 0
    }
    /// Return a verified sealed Linux snapshot only when every chunk is resident.
    /// Larger files retain bounded lazy reads. No network request occurs here.
    #[cfg(target_os = "linux")]
    pub fn resident_snapshot(&self) -> io::Result<Option<std::fs::File>> {
        use rustix::fs::{fcntl_add_seals, memfd_create, MemfdFlags, SealFlags};
        use std::io::{Seek, Write};
        if self.size > 16 * 1024 * 1024 {
            return Ok(None);
        }
        let mut file = std::fs::File::from(memfd_create(
            "distd-lazy",
            MemfdFlags::ALLOW_SEALING | MemfdFlags::CLOEXEC,
        )?);
        for chunk in self.chunks.iter() {
            let Some(bytes) = self.revision.generation.read(address(chunk))? else {
                return Ok(None);
            };
            if bytes.len() as u64 != chunk.size {
                return Err(invalid("resident chunk size mismatch"));
            }
            file.write_all(&bytes)?;
        }
        fcntl_add_seals(
            &file,
            SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL,
        )?;
        file.rewind()?;
        Ok(Some(file))
    }

    /// Bounded range read. The prepared index avoids whole-manifest work per miss.
    pub async fn read_at(&self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        if length > 4 * 1024 * 1024 {
            return Err(invalid("read exceeds 4 MiB"));
        }
        if offset >= self.size || length == 0 {
            return Ok(Vec::new());
        }
        let end = offset.saturating_add(length as u64).min(self.size);
        let mut index = self.ends.partition_point(|&at| at <= offset);
        let mut result = Vec::with_capacity((end - offset) as usize);
        let mut at = offset;
        while at < end {
            let start = if index == 0 { 0 } else { self.ends[index - 1] };
            let next = self.ends[index].min(end);
            let bytes = self.revision.chunk(self.chunks[index]).await?;
            result.extend_from_slice(&bytes[(at - start) as usize..(next - start) as usize]);
            at = next;
            index += 1;
        }
        Ok(result)
    }
}
