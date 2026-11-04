//! The castore-v1 export profile: a directory as the canonical `snix.castore.v1` `Directory`
//! message that Snix would compute for the same tree. File digests are flat aliases (plain BLAKE3
//! of the whole file). Castore has no mtimes, so the export drops them: directories that differ
//! only in mtimes export alike. An export is never a UXP identity; it exists for Snix interop.

use alloc::vec::Vec;

use crate::dir::{Entry, Kind};
use crate::{hash, Digest, Error};

/// A directory's castore-v1 encoding, its digest and the `size` its parent's entry carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Exported {
    pub bytes: Vec<u8>,
    pub digest: Digest,
    pub size: u64,
}

fn varint(buf: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        buf.push(value as u8 | 0x80);
        value >>= 7;
    }
    buf.push(value as u8);
}

fn length_delimited(buf: &mut Vec<u8>, field: u64, value: &[u8]) {
    varint(buf, field << 3 | 2);
    varint(buf, value.len() as u64);
    buf.extend_from_slice(value);
}

/// A varint field, omitted when zero as canonical form requires.
fn uint_field(buf: &mut Vec<u8>, field: u64, value: u64) {
    if value != 0 {
        varint(buf, field << 3);
        varint(buf, value);
    }
}

/// Exports one directory. `flat_alias` gives each file's flat digest by CID, and `subdirectory`
/// gives each subdirectory's export by CID. Entries keep UXP's bytewise name order, which is
/// castore's.
pub fn export(
    entries: &[Entry],
    flat_alias: impl Fn(&Digest) -> Option<Digest>,
    subdirectory: impl Fn(&Digest) -> Option<(Digest, u64)>,
) -> Result<Exported, Error> {
    let mut directories = Vec::new();
    let mut files = Vec::new();
    let mut symlinks = Vec::new();
    let mut size = entries.len() as u64;
    for entry in entries {
        let mut message = Vec::new();
        length_delimited(&mut message, 1, entry.name.as_bytes());
        match &entry.kind {
            Kind::Directory { cid } => {
                let (digest, child_size) = subdirectory(cid).ok_or(Error::Missing)?;
                length_delimited(&mut message, 2, &digest);
                uint_field(&mut message, 3, child_size);
                size = size.checked_add(child_size).ok_or(Error::Size)?;
                length_delimited(&mut directories, 1, &message);
            }
            Kind::File {
                cid,
                size: file_size,
                executable,
            } => {
                length_delimited(&mut message, 2, &flat_alias(cid).ok_or(Error::Missing)?);
                uint_field(&mut message, 3, *file_size);
                uint_field(&mut message, 4, u64::from(*executable));
                length_delimited(&mut files, 2, &message);
            }
            Kind::Symlink { target } => {
                length_delimited(&mut message, 2, target.as_bytes());
                length_delimited(&mut symlinks, 3, &message);
            }
        }
    }
    let mut bytes = directories;
    bytes.extend_from_slice(&files);
    bytes.extend_from_slice(&symlinks);
    Ok(Exported {
        digest: hash(&bytes),
        bytes,
        size,
    })
}
