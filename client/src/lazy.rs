//! Persistent, revision-bound lazy reads over [`distd_store::lazy`].
//! No artifact activation is performed.

use crate::{
    server::{
        accepted::{Accepted, Retained},
        Server,
    },
    session::AuthenticatedSession,
};
use distd_core::{
    chunk_storage::file_blob_hash,
    chunks::ChunkInfo,
    durable_state::{read_enveloped_state, replace_enveloped_state, DurableStateKind},
    item::{EntryKind, Item},
};
use distd_store::{
    lazy::{ChunkFetcher, FetchedChunk, LazyLimits, LazyTraffic},
    mount::{MountNode, MountTree},
    Address, ChunkRef, Generation, Scheme, Store,
};
use std::{future::Future, io, pin::Pin, sync::Arc};

pub use distd_store::lazy::LazyFile;

const MAX_ADMISSION: u64 = 64 * 1024 * 1024;

struct DswpFetcher {
    accepted: Accepted,
    server: Server,
}

impl ChunkFetcher for DswpFetcher {
    fn fetch_chunk(
        &self,
        chunk: ChunkRef,
    ) -> Pin<Box<dyn Future<Output = io::Result<FetchedChunk>> + Send + '_>> {
        Box::pin(async move {
            let info = ChunkInfo {
                hash: chunk.address.digest.into(),
                size: chunk.size,
            };
            let (mut pairs, wire_bytes) = self
                .server
                .fetch_accepted(&self.accepted, &[info])
                .await
                .map_err(io::Error::other)?;
            let (_, bytes) = pairs
                .pop()
                .ok_or_else(|| invalid("missing requested chunk"))?;
            Ok(FetchedChunk {
                bytes: bytes.as_ref().to_vec(),
                wire_bytes,
            })
        })
    }
}

#[derive(Clone)]
pub struct LazyRevision {
    accepted: Accepted,
    fetcher: Arc<dyn ChunkFetcher>,
    generation: Generation,
    limits: Arc<LazyLimits>,
    traffic: Arc<LazyTraffic>,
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

fn chunk_ref(chunk: &ChunkInfo) -> ChunkRef {
    ChunkRef {
        address: address(chunk),
        size: chunk.size,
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
        let fetcher: Arc<dyn ChunkFetcher> = Arc::new(DswpFetcher {
            accepted: accepted.clone(),
            server: self.client.server.clone(),
        });
        LazyRevision {
            accepted,
            fetcher,
            generation,
            limits: self.lazy_limits.clone(),
            traffic: Arc::default(),
        }
    }
}

impl LazyRevision {
    #[must_use]
    pub fn item(&self) -> &Item {
        &self.accepted.item
    }

    #[must_use]
    pub fn generation(&self) -> Generation {
        self.generation.clone()
    }

    #[must_use]
    pub fn generation_id(&self) -> &str {
        self.generation.id()
    }

    #[must_use]
    pub fn fetcher(&self) -> Arc<dyn ChunkFetcher> {
        self.fetcher.clone()
    }

    #[must_use]
    pub fn limits(&self) -> Arc<LazyLimits> {
        self.limits.clone()
    }

    #[must_use]
    pub fn traffic_counter(&self) -> Arc<LazyTraffic> {
        self.traffic.clone()
    }

    /// Verified payload and sync response wire bytes fetched by this handle.
    #[must_use]
    pub fn traffic(&self) -> (u64, u64) {
        self.traffic.snapshot()
    }

    pub fn open_file(&self, relative_path: Option<&str>) -> io::Result<LazyFile> {
        let chunks = self.file_chunks(relative_path)?;
        LazyFile::new(
            self.generation.clone(),
            self.fetcher.clone(),
            self.limits.clone(),
            self.traffic.clone(),
            chunks,
        )
    }

    /// Fetch and verify a file's raw chunk sequence on demand without writing a
    /// duplicate [`Scheme::DistdTreeV1`] cache record into this transport generation
    /// when a consumer caches the verified bytes under its own typed generation.
    pub async fn read_uncached_file(&self, relative_path: Option<&str>) -> io::Result<Vec<u8>> {
        let chunks = self.file_chunks(relative_path)?;
        let mut out = Vec::new();
        for chunk in chunks {
            if chunk.size == 0 {
                continue;
            }
            if let Some(resident) = self.generation.read(chunk.address)? {
                if resident.len() as u64 != chunk.size {
                    return Err(invalid("cached chunk size mismatch"));
                }
                out.extend_from_slice(&resident);
                continue;
            }
            let fetched = self.fetcher.fetch_chunk(chunk.clone()).await?;
            if fetched.bytes.len() as u64 != chunk.size {
                return Err(invalid("fetched chunk size mismatch"));
            }
            chunk.address.verify(&fetched.bytes)?;
            self.traffic
                .record_fetch(fetched.bytes.len() as u64, fetched.wire_bytes);
            out.extend_from_slice(&fetched.bytes);
        }
        Ok(out)
    }

    fn file_chunks(&self, relative_path: Option<&str>) -> io::Result<Vec<ChunkRef>> {
        let item = self.item();
        if let Some(path) = relative_path {
            let entry = item
                .manifest
                .entries
                .iter()
                .find(|e| e.relative_path == path)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "file is absent"))?;
            if matches!(entry.kind, EntryKind::Symlink { .. }) {
                return Err(invalid("cannot read a symlink as a file"));
            }
            Ok(
                item.chunks[entry.chunk_range.0 as usize..entry.chunk_range.1 as usize]
                    .iter()
                    .map(chunk_ref)
                    .collect(),
            )
        } else {
            if !item.manifest.entries.is_empty() {
                return Err(invalid("directory requires a relative file path"));
            }
            Ok(item.chunks.iter().map(chunk_ref).collect())
        }
    }

    /// Project this authenticated revision into a transport-independent [`MountTree`].
    pub fn mount_tree(&self) -> io::Result<MountTree> {
        let item = self.item();
        let mut nodes = Vec::new();
        if item.manifest.entries.is_empty() {
            let file_name = item
                .metadata
                .path
                .file_name()
                .and_then(|os| os.to_str())
                .unwrap_or("content")
                .to_owned();
            let blob_hash: [u8; 32] = file_blob_hash(&item.chunks)
                .map_err(io::Error::other)?
                .into();
            nodes.push(MountNode::File {
                relative_path: file_name,
                blob_hash,
                executable: false,
                mtime_sec: None,
                file: self.open_file(None)?,
            });
        } else {
            for entry in &item.manifest.entries {
                match &entry.kind {
                    EntryKind::Symlink { target } => {
                        nodes.push(MountNode::Symlink {
                            relative_path: entry.relative_path.clone(),
                            target: target.clone(),
                            mtime_sec: None,
                        });
                    }
                    EntryKind::Regular | EntryKind::Executable => {
                        let chunks = &item.chunks
                            [entry.chunk_range.0 as usize..entry.chunk_range.1 as usize];
                        let blob_hash: [u8; 32] =
                            file_blob_hash(chunks).map_err(io::Error::other)?.into();
                        nodes.push(MountNode::File {
                            relative_path: entry.relative_path.clone(),
                            blob_hash,
                            executable: entry.kind == EntryKind::Executable,
                            mtime_sec: None,
                            file: self.open_file(Some(&entry.relative_path))?,
                        });
                    }
                }
            }
        }
        Ok(MountTree {
            generation: self.generation.clone(),
            root_digest: item.metadata.root.hash.into(),
            nodes,
        })
    }
}
