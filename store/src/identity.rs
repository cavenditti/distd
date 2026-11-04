//! Versioned addresses. Legacy distd trees never masquerade as flat digests.
use serde::{Deserialize, Serialize};
use std::io;

pub use uxp_store::chunker::Profile;
pub type Digest = [u8; 32];

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub enum Scheme {
    DistdTreeV1,
    Blake3V1,
    UxpFileNodeV1,
    UxpDirNodeV1,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct Address {
    pub scheme: Scheme,
    pub digest: Digest,
}

impl Address {
    pub fn of(scheme: Scheme, bytes: &[u8]) -> Self {
        let digest = match scheme {
            Scheme::DistdTreeV1 => distd_core::hash::hash(bytes).into(),
            Scheme::Blake3V1 => *blake3::hash(bytes).as_bytes(),
            Scheme::UxpFileNodeV1 => uxp_store::file::node_id(bytes),
            Scheme::UxpDirNodeV1 => uxp_store::dir::node_id(bytes),
        };
        Self { scheme, digest }
    }

    pub fn key(self) -> String {
        let prefix = match self.scheme {
            Scheme::DistdTreeV1 => "distd-tree-v1",
            Scheme::Blake3V1 => "blake3-v1",
            Scheme::UxpFileNodeV1 => "uxp-file-node-v1",
            Scheme::UxpDirNodeV1 => "uxp-dir-node-v1",
        };
        format!("{prefix}/{}", blake3::Hash::from(self.digest).to_hex())
    }

    pub fn verify(self, bytes: &[u8]) -> io::Result<()> {
        if Self::of(self.scheme, bytes) != self {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "content digest mismatch",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ChunkRef {
    pub address: Address,
    pub size: u64,
}

/// Flat digest and canonical UXP CID remain separate, even for a one-chunk file.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FilePlan {
    pub version: u32,
    pub profile: u64,
    pub flat: Digest,
    pub cid: Digest,
    pub chunks: Vec<ChunkRef>,
}

impl FilePlan {
    pub fn validate(&self) -> io::Result<u64> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid file plan");
        let profile = Profile::from_code(self.profile).ok_or_else(invalid)?;
        if self.version != 1 || self.chunks.is_empty() || self.chunks.len() > 1_000_000 {
            return Err(invalid());
        }
        let mut size = 0u64;
        let mut leaves = Vec::with_capacity(self.chunks.len());
        for chunk in &self.chunks {
            if chunk.address.scheme != Scheme::Blake3V1
                || chunk.size > uxp_store::MAX_CHUNK
                || (chunk.size == 0
                    && (self.chunks.len() != 1
                        || chunk.address != Address::of(Scheme::Blake3V1, &[])))
            {
                return Err(invalid());
            }
            size = size.checked_add(chunk.size).ok_or_else(invalid)?;
            leaves.push(uxp_store::file::Child {
                id: chunk.address.digest,
                size: chunk.size,
            });
        }
        let tree = uxp_store::file::build(profile, &leaves).map_err(io::Error::other)?;
        if tree.root != self.cid {
            return Err(invalid());
        }
        Ok(size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn large_chunks_keep_legacy_and_plain_identities_distinct() {
        let bytes = vec![7; 700_000];
        let legacy = Address::of(Scheme::DistdTreeV1, &bytes);
        let plain = Address::of(Scheme::Blake3V1, &bytes);
        assert_ne!(legacy.digest, plain.digest);
        assert_ne!(legacy.key(), plain.key());
        assert_eq!(plain.digest, uxp_store::hash(&bytes));
        legacy.verify(&bytes).unwrap();
        plain.verify(&bytes).unwrap();
    }
}
