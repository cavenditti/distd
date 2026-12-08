//! Transport-agnostic, generation-pinned lazy chunk hydration and range reads.
//!
//! Protocol adapters (`distd` DSWP, `UXP-STORE` GET, or local test harnesses)
//! implement [`ChunkFetcher`] to supply missing verified chunks on demand while
//! sharing bounded concurrency, 64-stripe single-flight coalescing, persistent
//! [`Generation`] caching, and Linux sealed-`memfd` snapshots.

use crate::{ChunkRef, Generation};
use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::sync::{Mutex, Semaphore};

/// Fetched chunk payload plus wire-traffic accounting bytes.
pub struct FetchedChunk {
    pub bytes: Vec<u8>,
    pub wire_bytes: u64,
}

/// Transport-independent async chunk source for cache misses.
pub trait ChunkFetcher: Send + Sync + 'static {
    fn fetch_chunk(
        &self,
        chunk: ChunkRef,
    ) -> Pin<Box<dyn Future<Output = io::Result<FetchedChunk>> + Send + '_>>;
}

/// Shared concurrency semaphore and 64-stripe single-flight coalescing locks.
pub struct LazyLimits {
    permits: Semaphore,
    stripes: Vec<Mutex<()>>,
}

impl Default for LazyLimits {
    fn default() -> Self {
        Self::new(4, 64)
    }
}

impl LazyLimits {
    #[must_use]
    pub fn new(max_concurrent_fetches: usize, coalescing_stripes: usize) -> Self {
        let stripes = coalescing_stripes.max(1);
        Self {
            permits: Semaphore::new(max_concurrent_fetches.max(1)),
            stripes: (0..stripes).map(|_| Mutex::new(())).collect(),
        }
    }
}

/// Payload and wire byte counters accumulated across cache misses.
#[derive(Default)]
pub struct LazyTraffic {
    payload: AtomicU64,
    wire: AtomicU64,
}

impl LazyTraffic {
    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.payload.load(Ordering::Relaxed),
            self.wire.load(Ordering::Relaxed),
        )
    }

    pub fn record_fetch(&self, payload_bytes: u64, wire_bytes: u64) {
        self.payload.fetch_add(payload_bytes, Ordering::Relaxed);
        self.wire.fetch_add(wire_bytes, Ordering::Relaxed);
    }
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// Seekable, generation-pinned lazy file over typed [`ChunkRef`] leaves.
#[derive(Clone)]
pub struct LazyFile {
    generation: Generation,
    fetcher: Arc<dyn ChunkFetcher>,
    limits: Arc<LazyLimits>,
    traffic: Arc<LazyTraffic>,
    chunks: Arc<Vec<ChunkRef>>,
    ends: Arc<Vec<u64>>,
    size: u64,
}

impl LazyFile {
    pub fn new(
        generation: Generation,
        fetcher: Arc<dyn ChunkFetcher>,
        limits: Arc<LazyLimits>,
        traffic: Arc<LazyTraffic>,
        chunks: Vec<ChunkRef>,
    ) -> io::Result<Self> {
        let mut size = 0u64;
        let mut ends = Vec::with_capacity(chunks.len());
        for chunk in &chunks {
            size = size
                .checked_add(chunk.size)
                .ok_or_else(|| invalid("lazy file size overflow"))?;
            ends.push(size);
        }
        Ok(Self {
            generation,
            fetcher,
            limits,
            traffic,
            chunks: Arc::new(chunks),
            ends: Arc::new(ends),
            size,
        })
    }

    #[must_use]
    pub fn len(&self) -> u64 {
        self.size
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.size == 0
    }

    #[must_use]
    pub fn generation(&self) -> &Generation {
        &self.generation
    }

    #[must_use]
    pub fn chunks(&self) -> &[ChunkRef] {
        &self.chunks
    }

    #[must_use]
    pub fn traffic(&self) -> (u64, u64) {
        self.traffic.snapshot()
    }

    async fn chunk(&self, chunk: ChunkRef) -> io::Result<Vec<u8>> {
        if chunk.size == 0 {
            return Ok(Vec::new());
        }
        let stripe = chunk.address.digest[0] as usize % self.limits.stripes.len();
        let _coalesced = self.limits.stripes[stripe].lock().await;
        let _permit = self
            .limits
            .permits
            .acquire()
            .await
            .map_err(io::Error::other)?;
        let generation = self.generation.clone();
        let resident = tokio::task::spawn_blocking(move || generation.read(chunk.address))
            .await
            .map_err(io::Error::other)??;
        if let Some(bytes) = resident {
            if bytes.len() as u64 != chunk.size {
                return Err(invalid("cached chunk size mismatch"));
            }
            return Ok(bytes);
        }
        let fetched = self.fetcher.fetch_chunk(chunk.clone()).await?;
        if fetched.bytes.len() as u64 != chunk.size {
            return Err(invalid("fetched chunk size mismatch"));
        }
        let bytes = fetched.bytes;
        let generation = self.generation.clone();
        let address = chunk.address;
        let bytes = tokio::task::spawn_blocking(move || {
            generation.cache(address, &bytes)?;
            Ok::<_, io::Error>(bytes)
        })
        .await
        .map_err(io::Error::other)??;
        self.traffic
            .payload
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        self.traffic
            .wire
            .fetch_add(fetched.wire_bytes, Ordering::Relaxed);
        Ok(bytes)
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
            if chunk.size == 0 {
                continue;
            }
            let Some(bytes) = self.generation.read(chunk.address)? else {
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

    /// Bounded range read (at most 4 MiB). Binary-searches chunk offsets without
    /// scanning the entire manifest on each miss.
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
        while at < end && index < self.chunks.len() {
            let start = if index == 0 { 0 } else { self.ends[index - 1] };
            let next = self.ends[index].min(end);
            let bytes = self.chunk(self.chunks[index].clone()).await?;
            result.extend_from_slice(&bytes[(at - start) as usize..(next - start) as usize]);
            at = next;
            index += 1;
        }
        Ok(result)
    }
}
