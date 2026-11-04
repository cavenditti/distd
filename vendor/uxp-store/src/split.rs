//! The content-defined split rule that file and directory trees share. A node ends after a child
//! whose key is a boundary once it has at least `min` children, after its `max`th child, or at
//! the end of its level.

use alloc::vec::Vec;

use crate::{Digest, Error};

#[derive(Clone, Copy, Debug)]
pub(crate) struct Fanout {
    pub bits: u32,
    pub min: usize,
    pub max: usize,
}

/// The first two bytes of `key`, read as a little-endian integer, have their low `bits` bits zero.
pub(crate) fn is_boundary(key: &Digest, bits: u32) -> bool {
    u32::from(u16::from_le_bytes([key[0], key[1]])) & ((1 << bits) - 1) == 0
}

/// The number of children in each node of the level built over `keys`.
pub(crate) fn split(keys: &[Digest], fanout: Fanout) -> Vec<usize> {
    let mut sizes = Vec::new();
    let mut count = 0;
    for (i, key) in keys.iter().enumerate() {
        count += 1;
        let last = i + 1 == keys.len();
        if last || count == fanout.max || (count >= fanout.min && is_boundary(key, fanout.bits)) {
            sizes.push(count);
            count = 0;
        }
    }
    sizes
}

/// Checks one node's children against the rule. `rightmost` says the node is the last of its
/// level, which is the only node allowed to end without a boundary or a full count.
pub(crate) fn check(keys: &[Digest], fanout: Fanout, rightmost: bool) -> Result<(), Error> {
    let n = keys.len();
    if n == 0 || n > fanout.max {
        return Err(Error::Fanout);
    }
    for (i, key) in keys[..n - 1].iter().enumerate() {
        if i + 1 >= fanout.min && is_boundary(key, fanout.bits) {
            return Err(Error::Boundary);
        }
    }
    let ends = n == fanout.max || (n >= fanout.min && is_boundary(&keys[n - 1], fanout.bits));
    if !rightmost && !ends {
        return Err(Error::Boundary);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SMALL: Fanout = Fanout {
        bits: 2,
        min: 3,
        max: 6,
    };

    fn key(boundary: bool) -> Digest {
        let mut k = [0xff; 32];
        if boundary {
            k[0] = 0;
        }
        k
    }

    #[test]
    fn boundaries_count_only_from_the_minimum() {
        let keys: Vec<Digest> = [true, false, true, false, true, false, false]
            .iter()
            .map(|&b| key(b))
            .collect();
        assert_eq!(split(&keys, SMALL), [3, 4]);
    }

    #[test]
    fn nodes_end_at_the_maximum_without_a_boundary() {
        let keys: Vec<Digest> = (0..13).map(|_| key(false)).collect();
        assert_eq!(split(&keys, SMALL), [6, 6, 1]);
    }

    #[test]
    fn check_accepts_exactly_what_split_produces() {
        let keys: Vec<Digest> = [true, false, true, false, true, false, false]
            .iter()
            .map(|&b| key(b))
            .collect();
        let mut start = 0;
        let sizes = split(&keys, SMALL);
        for (i, &n) in sizes.iter().enumerate() {
            let node = &keys[start..start + n];
            assert_eq!(check(node, SMALL, i + 1 == sizes.len()), Ok(()));
            start += n;
        }
        assert_eq!(check(&keys[..4], SMALL, false), Err(Error::Boundary));
        assert_eq!(check(&keys[..2], SMALL, false), Err(Error::Boundary));
        assert_eq!(check(&keys[..2], SMALL, true), Ok(()));
        assert_eq!(check(&[], SMALL, true), Err(Error::Fanout));
    }
}
