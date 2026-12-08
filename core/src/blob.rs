//! Verified, random-access file views over ordered chunk manifests.
//!
//! Opening a reader validates revision metadata without reading payloads. Callers
//! must authenticate the revision separately (publisher policy, signature and
//! rollback checks). A Merkle root is not a whole-file BLAKE3 digest.
//!
//! ```
//! use std::io::{self, Read, Seek, SeekFrom};
//! use distd_core::{blob::{BlobChunkSource, BlobReader}, item::Item};
//!
//! fn read_header(source: &impl BlobChunkSource, revision: &Item) -> io::Result<[u8; 64]> {
//!     let mut reader = BlobReader::new(source, revision)?;
//!     reader.seek(SeekFrom::Start(4096))?;
//!     let mut header = [0; 64];
//!     reader.read_exact(&mut header)?;
//!     Ok(header)
//! }
//! ```

use std::{
    collections::{HashMap, VecDeque},
    io::{self, Read, Seek, SeekFrom},
    sync::{Arc, RwLock},
};

use crate::{
    chunk_storage::{node::ArcChunk, validate_revision_metadata, ReceivedChunk},
    chunks::ChunkInfo,
    hash::{hash, Hash},
    item::Item,
};

/// A source of individual resident chunks, independent of complete hash trees.
///
/// Implementations should read only the requested chunk, check its declared size
/// before allocating, and return [`MissingChunk`] when it is unavailable. The
/// reader checks both length and BLAKE3 identity before exposing any bytes.
pub trait BlobChunkSource {
    fn read_chunk(&self, expected: &ChunkInfo) -> io::Result<ArcChunk>;
}

/// Identifies a chunk that a caller may fetch before retrying the same read.
/// Available through [`io::Error::get_ref`] on a `NotFound` error.
#[derive(Debug, thiserror::Error)]
#[error("chunk {chunk:?} is not resident")]
pub struct MissingChunk {
    pub chunk: ChunkInfo,
}

pub(crate) fn missing_chunk(chunk: &ChunkInfo) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, MissingChunk { chunk: *chunk })
}

pub(crate) fn invalid_chunk_size() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "chunk size differs from manifest",
    )
}

/// A seekable, read-only view of one file in a validated revision.
///
/// The reader borrows its source and manifest, indexes actual chunk sizes (also
/// for content-defined chunking), and retains at most one verified chunk. The
/// offset index uses O(number of file chunks) memory; payload retention is bounded
/// by the largest selected chunk. Storage backends may have their own caches.
/// Missing chunks do not prevent opening or reading other regions. No network
/// fetch, materialization, or activation takes place here.
pub struct BlobReader<'a, S: BlobChunkSource + ?Sized> {
    source: &'a S,
    chunks: &'a [ChunkInfo],
    ends: Vec<u64>,
    position: u64,
    cached: Option<(ChunkInfo, ArcChunk)>,
}

impl<'a, S: BlobChunkSource + ?Sized> BlobReader<'a, S> {
    /// Open a single-file artifact. Directory artifacts require [`Self::open_file`].
    pub fn new(source: &'a S, item: &'a Item) -> io::Result<Self> {
        validate_revision_metadata(item)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if !item.manifest.entries.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "select a file within the directory artifact",
            ));
        }
        Self::from_chunks(source, &item.chunks)
    }

    /// Open an exact, canonical relative path from a directory manifest.
    /// The path is a manifest lookup, never a host filesystem path.
    pub fn open_file(source: &'a S, item: &'a Item, relative_path: &str) -> io::Result<Self> {
        validate_revision_metadata(item)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if item.manifest.entries.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "artifact is not a directory",
            ));
        }
        let entry = item
            .manifest
            .entries
            .iter()
            .find(|entry| entry.relative_path == relative_path)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "file is not in manifest"))?;
        Self::from_chunks(
            source,
            &item.chunks[entry.chunk_range.0 as usize..entry.chunk_range.1 as usize],
        )
    }

    fn from_chunks(source: &'a S, chunks: &'a [ChunkInfo]) -> io::Result<Self> {
        let mut ends = Vec::new();
        ends.try_reserve_exact(chunks.len())
            .map_err(io::Error::other)?;
        let mut end = 0u64;
        for chunk in chunks {
            usize::try_from(chunk.size).map_err(|_| invalid_chunk_size())?;
            if chunk.size == 0 && chunk.hash != hash(&[]) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "empty chunk has a nonempty identity",
                ));
            }
            end = end.checked_add(chunk.size).ok_or_else(invalid_chunk_size)?;
            ends.push(end);
        }
        Ok(Self {
            source,
            chunks,
            ends,
            position: 0,
            cached: None,
        })
    }

    #[must_use]
    pub fn len(&self) -> u64 {
        self.ends.last().copied().unwrap_or(0)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return the ordered slice of [`ChunkInfo`] descriptors for this file.
    #[must_use]
    pub fn chunks(&self) -> &'a [ChunkInfo] {
        self.chunks
    }

    /// Return the cumulative byte end offsets (prefix sum of chunk sizes) for this file.
    #[must_use]
    pub fn chunk_ends(&self) -> &[u64] {
        &self.ends
    }

    /// Resolve the exact subset of `(file_chunk_index, ChunkInfo)` intersecting `[offset, offset + len)`
    /// in $O(\log N + K)$ time via binary search over cumulative chunk offsets.
    #[must_use]
    pub fn chunks_for_range(&self, offset: u64, len: usize) -> Vec<(usize, ChunkInfo)> {
        if len == 0 || offset >= self.len() {
            return Vec::new();
        }
        let range_end = offset.saturating_add(len as u64).min(self.len());
        let first_idx = self.ends.partition_point(|end| *end <= offset);
        let mut selected = Vec::new();
        for idx in first_idx..self.chunks.len() {
            let chunk_start = if idx == 0 { 0 } else { self.ends[idx - 1] };
            if chunk_start >= range_end {
                break;
            }
            selected.push((idx, self.chunks[idx]));
        }
        selected
    }

    /// Return the subset of `(file_chunk_index, ChunkInfo)` intersecting `[offset, offset + len)`
    /// that are not currently resident in the underlying [`BlobChunkSource`].
    pub fn missing_chunks_for_range(
        &self,
        offset: u64,
        len: usize,
    ) -> io::Result<Vec<(usize, ChunkInfo)>> {
        let mut missing = Vec::new();
        for (idx, chunk) in self.chunks_for_range(offset, len) {
            match self.source.read_chunk(&chunk) {
                Ok(_) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    missing.push((idx, chunk));
                }
                Err(err) => return Err(err),
            }
        }
        Ok(missing)
    }

    /// Read from a file-relative offset without moving the stream cursor.
    ///
    /// Reads span chunk boundaries and stop at EOF. If a later chunk is missing
    /// or invalid, return the verified prefix already copied; retry at the next
    /// offset to observe that error. An error before any bytes are copied leaves
    /// the output untouched. Empty buffers and offsets at/past EOF return zero.
    pub fn read_at(&mut self, offset: u64, output: &mut [u8]) -> io::Result<usize> {
        let mut copied = 0;
        while copied < output.len() {
            match self.read_one_at(offset + copied as u64, &mut output[copied..]) {
                Ok(0) => break,
                Ok(count) => copied += count,
                Err(_) if copied > 0 => break,
                Err(error) => return Err(error),
            }
        }
        Ok(copied)
    }

    fn read_one_at(&mut self, offset: u64, output: &mut [u8]) -> io::Result<usize> {
        if offset >= self.len() {
            return Ok(0);
        }
        let index = self.ends.partition_point(|end| *end <= offset);
        let expected = self.chunks[index];
        if self.cached.as_ref().map(|(chunk, _)| *chunk) != Some(expected) {
            self.cached = None;
            let bytes = self.source.read_chunk(&expected)?;
            if bytes.len() as u64 != expected.size {
                return Err(invalid_chunk_size());
            }
            if hash(bytes.as_slice()) != expected.hash {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("chunk {} failed BLAKE3 verification", expected.hash),
                ));
            }
            self.cached = Some((expected, bytes));
        }
        let start = if index == 0 { 0 } else { self.ends[index - 1] };
        let within = (offset - start) as usize;
        let bytes = &self.cached.as_ref().expect("verified chunk is cached").1;
        let count = output.len().min(bytes.len() - within);
        output[..count].copy_from_slice(&bytes[within..within + count]);
        Ok(count)
    }
}

impl<S: BlobChunkSource + ?Sized> Read for BlobReader<'_, S> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let count = self.read_at(self.position, output)?;
        self.position += count as u64;
        Ok(count)
    }
}

impl<S: BlobChunkSource + ?Sized> Seek for BlobReader<'_, S> {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let position = match from {
            SeekFrom::Start(position) => Some(position),
            SeekFrom::End(delta) => self.len().checked_add_signed(delta),
            SeekFrom::Current(delta) => self.position.checked_add_signed(delta),
        }
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek offset out of range"))?;
        self.position = position;
        Ok(position)
    }

    fn stream_position(&mut self) -> io::Result<u64> {
        Ok(self.position)
    }
}

const FETCHED_CACHE_BYTES: usize = 8 * 1024 * 1024;
#[derive(Default)]
struct FetchedChunks {
    chunks: HashMap<Hash, ArcChunk>,
    order: VecDeque<Hash>,
    bytes: usize,
}

/// Wraps a [`BlobChunkSource`] with an 8 MiB FIFO cache of verified fetched chunks.
pub struct CachedBlobChunkSource<'a, S: BlobChunkSource + ?Sized> {
    base: &'a S,
    fetched: RwLock<FetchedChunks>,
}

impl<'a, S: BlobChunkSource + ?Sized> CachedBlobChunkSource<'a, S> {
    #[must_use]
    pub fn new(base: &'a S) -> Self {
        Self {
            base,
            fetched: RwLock::new(FetchedChunks::default()),
        }
    }

    /// Verify and insert a fetched chunk into the overlay cache.
    pub fn insert_verified(&self, expected: &ChunkInfo, chunk: ReceivedChunk) -> io::Result<()> {
        if chunk.len() as u64 != expected.size {
            return Err(invalid_chunk_size());
        }
        if hash(chunk.as_ref()) != expected.hash {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("fetched chunk {} failed BLAKE3 verification", expected.hash),
            ));
        }
        if chunk.len() > 4 * 1024 * 1024 {
            return Err(invalid_chunk_size());
        }
        let mut cache = self.fetched.write().unwrap();
        if cache.chunks.contains_key(&expected.hash) {
            return Ok(());
        }
        while cache.bytes + chunk.len() > FETCHED_CACHE_BYTES {
            let oldest = cache.order.pop_front().expect("nonempty bounded cache");
            cache.bytes -= cache.chunks.remove(&oldest).unwrap().len();
        }
        cache.bytes += chunk.len();
        cache.order.push_back(expected.hash);
        cache
            .chunks
            .insert(expected.hash, Arc::new(chunk.into_vec()));
        Ok(())
    }

    /// Return true if `expected` is available in either the overlay cache or the base source.
    pub fn has_chunk(&self, expected: &ChunkInfo) -> io::Result<bool> {
        if self
            .fetched
            .read()
            .unwrap()
            .chunks
            .get(&expected.hash)
            .is_some_and(|bytes| bytes.len() as u64 == expected.size)
        {
            return Ok(true);
        }
        match self.base.read_chunk(expected) {
            Ok(_) => Ok(true),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(err),
        }
    }
}

impl<S: BlobChunkSource + ?Sized> BlobChunkSource for CachedBlobChunkSource<'_, S> {
    fn read_chunk(&self, expected: &ChunkInfo) -> io::Result<ArcChunk> {
        if let Some(cached) = self
            .fetched
            .read()
            .unwrap()
            .chunks
            .get(&expected.hash)
            .cloned()
        {
            if cached.len() as u64 != expected.size {
                return Err(invalid_chunk_size());
            }
            return Ok(cached);
        }
        self.base.read_chunk(expected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct PartialMemorySource {
        resident: RwLock<HashMap<Hash, ArcChunk>>,
    }

    impl BlobChunkSource for PartialMemorySource {
        fn read_chunk(&self, expected: &ChunkInfo) -> io::Result<ArcChunk> {
            self.resident
                .read()
                .unwrap()
                .get(&expected.hash)
                .cloned()
                .ok_or_else(|| missing_chunk(expected))
        }
    }

    #[test]
    fn fetched_payload_cache_is_bounded_and_evicted_bytes_can_be_refetched() {
        let source = PartialMemorySource {
            resident: RwLock::new(HashMap::new()),
        };
        let cache = CachedBlobChunkSource::new(&source);
        let mut first = None;
        for i in 0..12u8 {
            let data = vec![i; 1024 * 1024];
            let expected = ChunkInfo {
                hash: hash(&data),
                size: data.len() as u64,
            };
            if i == 0 {
                first = Some(expected);
            }
            cache
                .insert_verified(&expected, ReceivedChunk::copy_from_slice(&data))
                .unwrap();
            assert!(cache.fetched.read().unwrap().bytes <= FETCHED_CACHE_BYTES);
        }
        assert!(!cache.has_chunk(&first.unwrap()).unwrap());
    }
}
