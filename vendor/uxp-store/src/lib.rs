#![cfg_attr(not(feature = "std"), no_std)]

//! UXP-STORE content identities (spec: Profile-F, UXP-STORE; ADR-0009).
//!
//! A file's CID is the root of a tree of nodes over its chunks; a directory's CID is the root of
//! a tree of nodes over its sorted entries. Both trees split by content-defined boundaries, so an
//! edit changes only the nodes above it. This crate builds trees, encodes and decodes nodes, and
//! checks everything a receiver must check before trusting a node or chunk. It does no I/O.

extern crate alloc;

pub mod castore;
pub mod cbor;
pub mod chunker;
pub mod dir;
pub mod file;
mod split;

pub use chunker::Profile;

/// A BLAKE3 digest: a CID, a chunk ID or a node ID.
pub type Digest = [u8; 32];

/// The largest chunk under any profile.
pub const MAX_CHUNK: u64 = 1 << 20;

/// `H(bytes)`: unkeyed BLAKE3.
pub fn hash(bytes: &[u8]) -> Digest {
    *blake3::hash(bytes).as_bytes()
}

/// A node as sent and stored: its ID, its height and its canonical encoding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedNode {
    pub id: Digest,
    pub height: u64,
    pub bytes: alloc::vec::Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("malformed or non-deterministic CBOR")]
    Cbor,
    #[error("node does not have the expected shape")]
    Shape,
    #[error("unknown chunking profile")]
    Profile,
    #[error("node ID does not match its parent's reference")]
    NodeId,
    #[error("chunk does not match its leaf entry")]
    ChunkId,
    #[error("node height differs from the expected height")]
    Height,
    #[error("too few or too many children")]
    Fanout,
    #[error("node does not end where the split rule ends it")]
    Boundary,
    #[error("sizes are inconsistent or overflow")]
    Size,
    #[error("chunk does not end where its profile cuts")]
    Cut,
    #[error("name breaks the RID segment rules")]
    Name,
    #[error("symbolic link target breaks the target rules")]
    Target,
    #[error("names are not strictly increasing or leave their node's range")]
    Order,
    #[error("a referenced node or digest is not available")]
    Missing,
}
