//! Chunking profiles. A profile is part of a file's identity: its code is in every node of the
//! file's tree, and a receiver checks that every chunk ends where the profile cuts.

use alloc::vec::Vec;

use crate::{file::Child, hash, MAX_CHUNK};

/// The content-defined default profile's parameters.
pub const CDC_MIN: usize = 64 * 1024;
pub const CDC_AVG: usize = 256 * 1024;
pub const CDC_MAX: usize = MAX_CHUNK as usize;
pub const CDC_SEED: u64 = 0x1234_5678_9abc_def0;
/// The fixed profile's chunk size.
pub const FIXED: usize = 64 * 1024;

const MASK_BEFORE_AVG: u64 = (1 << 20) - 1;
const MASK_FROM_AVG: u64 = (1 << 16) - 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Profile {
    /// `cdc-v1`: content-defined chunks of 64 KiB to 1 MiB, 256 KiB on average.
    Cdc,
    /// `fixed64k-v1`: 64 KiB chunks, for files edited in place such as databases and VM images.
    Fixed64k,
}

impl Profile {
    pub fn code(self) -> u64 {
        match self {
            Profile::Cdc => 0,
            Profile::Fixed64k => 1,
        }
    }

    pub fn from_code(code: u64) -> Option<Self> {
        match code {
            0 => Some(Profile::Cdc),
            1 => Some(Profile::Fixed64k),
            _ => None,
        }
    }
}

const fn gear_table(seed: u64) -> [u64; 256] {
    let mut table = [0u64; 256];
    let mut s = seed;
    let mut i = 0;
    while i < 256 {
        s = s
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        table[i] = s;
        i += 1;
    }
    table
}

static GEAR: [u64; 256] = gear_table(CDC_SEED);

/// The cut after the first boundary byte in `chunk`, scanning from `CDC_MIN`, if any.
fn first_boundary(chunk: &[u8]) -> Option<usize> {
    let mut h = 0u64;
    for (pos, &byte) in chunk.iter().enumerate().skip(CDC_MIN) {
        h = (h << 1).wrapping_add(GEAR[byte as usize]);
        let mask = if pos < CDC_AVG {
            MASK_BEFORE_AVG
        } else {
            MASK_FROM_AVG
        };
        if h & mask == 0 {
            return Some(pos + 1);
        }
    }
    None
}

/// Length of the chunk that starts at `rest[0]`, where `rest` runs to the end of the file.
pub fn cut(profile: Profile, rest: &[u8]) -> usize {
    match profile {
        Profile::Fixed64k => rest.len().min(FIXED),
        Profile::Cdc => {
            if rest.len() <= CDC_MIN {
                return rest.len();
            }
            let window = &rest[..rest.len().min(CDC_MAX)];
            first_boundary(window).unwrap_or(window.len())
        }
    }
}

/// The leaves of a file's tree. An empty file has one empty chunk.
pub fn chunks(profile: Profile, data: &[u8]) -> Vec<Child> {
    if data.is_empty() {
        return alloc::vec![Child {
            id: hash(b""),
            size: 0
        }];
    }
    let mut out = Vec::new();
    let mut offset = 0;
    while offset < data.len() {
        let len = cut(profile, &data[offset..]);
        out.push(Child {
            id: hash(&data[offset..offset + len]),
            size: len as u64,
        });
        offset += len;
    }
    out
}

/// Whether `chunk` ends where `profile` cuts, given the `remaining` bytes of the file from the
/// chunk's start. Needs only the chunk's own bytes.
pub fn is_canonical_cut(profile: Profile, chunk: &[u8], remaining: u64) -> bool {
    let len = chunk.len() as u64;
    if len > remaining || len > MAX_CHUNK {
        return false;
    }
    if remaining == 0 {
        return true;
    }
    match profile {
        Profile::Fixed64k => len == remaining.min(FIXED as u64),
        Profile::Cdc => {
            if remaining <= CDC_MIN as u64 {
                return len == remaining;
            }
            if len <= CDC_MIN as u64 {
                return false;
            }
            match first_boundary(chunk) {
                Some(at) => at as u64 == len,
                None => len == remaining.min(MAX_CHUNK),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn noise(len: usize) -> Vec<u8> {
        let mut out = alloc::vec![0u8; len];
        blake3::Hasher::new()
            .update(b"chunker")
            .finalize_xof()
            .fill(&mut out);
        out
    }

    #[test]
    fn chunks_respect_the_profile_bounds_and_are_canonical() {
        let data = noise(5 << 20);
        for profile in [Profile::Cdc, Profile::Fixed64k] {
            let leaves = chunks(profile, &data);
            let mut offset = 0usize;
            for (i, leaf) in leaves.iter().enumerate() {
                let len = leaf.size as usize;
                let last = i + 1 == leaves.len();
                assert!(len as u64 <= MAX_CHUNK);
                if profile == Profile::Cdc && !last {
                    assert!(len > CDC_MIN);
                }
                let rest = (data.len() - offset) as u64;
                assert!(is_canonical_cut(profile, &data[offset..offset + len], rest));
                offset += len;
            }
            assert_eq!(offset, data.len());
        }
    }

    #[test]
    fn moved_cuts_are_rejected() {
        let data = noise(3 << 20);
        let first = cut(Profile::Cdc, &data);
        let rest = data.len() as u64;
        assert!(is_canonical_cut(Profile::Cdc, &data[..first], rest));
        assert!(!is_canonical_cut(Profile::Cdc, &data[..first - 1], rest));
        assert!(!is_canonical_cut(Profile::Cdc, &data[..first + 1], rest));
        assert!(!is_canonical_cut(
            Profile::Fixed64k,
            &data[..FIXED - 1],
            rest
        ));
    }

    #[test]
    fn periodic_data_cuts_at_the_maximum() {
        let data: Vec<u8> = (0..(3usize << 20)).map(|i| (i % 251) as u8).collect();
        let leaves = chunks(Profile::Cdc, &data);
        assert!(
            leaves.iter().rev().skip(1).all(|c| c.size == MAX_CHUNK),
            "{leaves:?}"
        );
    }

    #[test]
    fn short_tails_are_one_chunk() {
        let data = noise(CDC_MIN);
        assert_eq!(chunks(Profile::Cdc, &data).len(), 1);
        assert!(is_canonical_cut(Profile::Cdc, &data, CDC_MIN as u64));
        assert!(!is_canonical_cut(Profile::Cdc, &data[..10], CDC_MIN as u64));
    }
}
