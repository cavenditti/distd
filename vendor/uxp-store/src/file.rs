//! File trees. A file's CID is the ID of the root of a tree over its chunks; each node is
//! `[profile, height, [* [id, size]]]`, hashed in BLAKE3's derive-key mode under
//! [`NODE_CONTEXT`] so that no chunk can pass for a node.

use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use crate::chunker::{self, Profile, CDC_MIN, FIXED};
use crate::split::{self, Fanout};
use crate::{cbor, hash, Digest, EncodedNode, Error, MAX_CHUNK};

pub const NODE_CONTEXT: &str = "uxp store tree node v1";
pub const BOUNDARY_BITS: u32 = 10;
pub const MIN_FANOUT: usize = 256;
pub const MAX_FANOUT: usize = 4096;
/// No canonical file tree is higher: a file has at most 2^48 chunks, and every node but the last
/// of a level has at least 256 children.
pub const MAX_HEIGHT: u64 = 5;

const FANOUT: Fanout = Fanout {
    bits: BOUNDARY_BITS,
    min: MIN_FANOUT,
    max: MAX_FANOUT,
};

/// A chunk (in a height-0 node) or a node (above), with the bytes of the file it covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Child {
    pub id: Digest,
    pub size: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileNode {
    pub profile: Profile,
    pub height: u64,
    pub children: Vec<Child>,
}

pub fn node_id(encoded: &[u8]) -> Digest {
    blake3::derive_key(NODE_CONTEXT, encoded)
}

/// What a node's parent, or the reference to a root, says about the node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Expected {
    pub id: Digest,
    /// `None` for a root.
    pub height: Option<u64>,
    pub profile: Option<Profile>,
    pub size: Option<u64>,
    /// The node is the last of its level.
    pub rightmost: bool,
}

impl Expected {
    /// The root of the file `cid`, with its size when a directory entry or `stat` gave one.
    pub fn root(cid: Digest, size: Option<u64>) -> Self {
        Self {
            id: cid,
            height: None,
            profile: None,
            size,
            rightmost: true,
        }
    }
}

impl FileNode {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(8 + self.children.len() * 44);
        cbor::array(&mut buf, 3);
        cbor::uint(&mut buf, self.profile.code());
        cbor::uint(&mut buf, self.height);
        cbor::array(&mut buf, self.children.len());
        for child in &self.children {
            cbor::array(&mut buf, 2);
            cbor::bytes(&mut buf, &child.id);
            cbor::uint(&mut buf, child.size);
        }
        buf
    }

    /// Decodes a node, checking its encoding and bounds but not its place in a tree.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let mut d = cbor::Decoder::new(bytes);
        if d.array()? != 3 {
            return Err(Error::Shape);
        }
        let profile = Profile::from_code(d.uint()?).ok_or(Error::Profile)?;
        let height = d.uint()?;
        if height > MAX_HEIGHT {
            return Err(Error::Height);
        }
        let n = d.array()?;
        if n == 0 || n > MAX_FANOUT {
            return Err(Error::Fanout);
        }
        let mut children = Vec::with_capacity(n);
        for _ in 0..n {
            if d.array()? != 2 {
                return Err(Error::Shape);
            }
            children.push(Child {
                id: d.digest()?,
                size: d.uint()?,
            });
        }
        d.finish()?;
        Ok(Self {
            profile,
            height,
            children,
        })
    }

    /// Bytes of the file the node covers.
    pub fn size(&self) -> Result<u64, Error> {
        self.children
            .iter()
            .try_fold(0u64, |sum, c| sum.checked_add(c.size))
            .ok_or(Error::Size)
    }

    /// Decodes a node received for `expected` and checks it: its ID, profile, height, size and
    /// split points, and at height 0 the chunk sizes its profile allows.
    pub fn verify(bytes: &[u8], expected: &Expected) -> Result<Self, Error> {
        if node_id(bytes) != expected.id {
            return Err(Error::NodeId);
        }
        let node = Self::decode(bytes)?;
        if expected.profile.is_some_and(|p| p != node.profile) {
            return Err(Error::Profile);
        }
        if expected.height.is_some_and(|h| h != node.height) {
            return Err(Error::Height);
        }
        if expected
            .size
            .is_some_and(|s| s != node.size().unwrap_or(u64::MAX))
            || node.size().is_err()
        {
            return Err(Error::Size);
        }
        let root = expected.height.is_none();
        if root && node.height > 0 && node.children.len() < 2 {
            return Err(Error::Fanout);
        }
        let keys: Vec<Digest> = node.children.iter().map(|c| c.id).collect();
        split::check(&keys, FANOUT, expected.rightmost)?;
        if node.height == 0 {
            node.check_chunk_sizes(root, expected.rightmost)?;
        } else if node.children.iter().any(|c| c.size == 0) {
            return Err(Error::Size);
        }
        Ok(node)
    }

    fn check_chunk_sizes(&self, root: bool, rightmost: bool) -> Result<(), Error> {
        let n = self.children.len();
        if self.children.iter().any(|c| c.size == 0) {
            // Only an empty file has an empty chunk, as the single child of its root.
            let empty = root && n == 1 && self.children[0].id == hash(b"");
            return if empty { Ok(()) } else { Err(Error::Size) };
        }
        for (i, child) in self.children.iter().enumerate() {
            let file_last = rightmost && i + 1 == n;
            let ok = child.size <= MAX_CHUNK
                && match self.profile {
                    Profile::Fixed64k => {
                        child.size == FIXED as u64 || (file_last && child.size < FIXED as u64)
                    }
                    Profile::Cdc => file_last || child.size > CDC_MIN as u64,
                };
            if !ok {
                return Err(Error::Cut);
            }
        }
        Ok(())
    }

    /// What this node, verified as `this`, says about child `i`. Only for nodes above height 0.
    pub fn expected_child(&self, this: &Expected, i: usize) -> Expected {
        let child = self.children[i];
        Expected {
            id: child.id,
            height: Some(self.height - 1),
            profile: Some(self.profile),
            size: Some(child.size),
            rightmost: this.rightmost && i + 1 == self.children.len(),
        }
    }

    /// Checks chunk `i` of a height-0 node: its length and ID, and that it ends where the profile
    /// cuts, given the `remaining` bytes of the file from the chunk's start.
    pub fn verify_chunk(&self, i: usize, chunk: &[u8], remaining: u64) -> Result<(), Error> {
        let child = self.children[i];
        if chunk.len() as u64 != child.size || hash(chunk) != child.id {
            return Err(Error::ChunkId);
        }
        if !chunker::is_canonical_cut(self.profile, chunk, remaining) {
            return Err(Error::Cut);
        }
        Ok(())
    }
}

/// A file's tree, built by a writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileTree {
    pub profile: Profile,
    pub root: Digest,
    pub size: u64,
    pub height: u64,
    /// Every distinct node, root first, then level by level from left to right.
    pub nodes: Vec<EncodedNode>,
}

/// Builds the tree over `leaves`, the chunks of a file in order (one empty chunk for an empty
/// file).
pub fn build(profile: Profile, leaves: &[Child]) -> Result<FileTree, Error> {
    if leaves.is_empty() {
        return Err(Error::Fanout);
    }
    let mut level = leaves.to_vec();
    let mut levels: Vec<Vec<EncodedNode>> = Vec::new();
    let mut height = 0;
    loop {
        let keys: Vec<Digest> = level.iter().map(|c| c.id).collect();
        let mut next = Vec::new();
        let mut encoded = Vec::new();
        let mut start = 0;
        for n in split::split(&keys, FANOUT) {
            let node = FileNode {
                profile,
                height,
                children: level[start..start + n].to_vec(),
            };
            let size = node.size()?;
            let bytes = node.encode();
            let id = node_id(&bytes);
            next.push(Child { id, size });
            encoded.push(EncodedNode { id, height, bytes });
            start += n;
        }
        levels.push(encoded);
        if next.len() == 1 {
            let mut seen = BTreeSet::new();
            let nodes = levels
                .into_iter()
                .rev()
                .flatten()
                .filter(|n| seen.insert(n.id))
                .collect();
            return Ok(FileTree {
                profile,
                root: next[0].id,
                size: next[0].size,
                height,
                nodes,
            });
        }
        level = next;
        height += 1;
    }
}

/// Builds the tree of `data` under `profile`.
pub fn build_from_bytes(profile: Profile, data: &[u8]) -> FileTree {
    build(profile, &chunker::chunks(profile, data)).expect("a chunked file always has a tree")
}

/// Verifies the whole tree of `cid` from the nodes `get` returns, top down, and returns its
/// leaves in order. Each node is checked against its parent's reference before it is used.
pub fn verify_tree<'a>(
    cid: Digest,
    size: Option<u64>,
    get: impl Fn(&Digest) -> Option<&'a [u8]>,
) -> Result<Vec<Child>, Error> {
    fn walk<'a>(
        expected: &Expected,
        get: &impl Fn(&Digest) -> Option<&'a [u8]>,
        leaves: &mut Vec<Child>,
    ) -> Result<(), Error> {
        let bytes = get(&expected.id).ok_or(Error::Missing)?;
        let node = FileNode::verify(bytes, expected)?;
        if node.height == 0 {
            leaves.extend_from_slice(&node.children);
            return Ok(());
        }
        for i in 0..node.children.len() {
            walk(&node.expected_child(expected, i), get, leaves)?;
        }
        Ok(())
    }
    let mut leaves = Vec::new();
    walk(&Expected::root(cid, size), &get, &mut leaves)?;
    Ok(leaves)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::collections::BTreeMap;

    fn leaves(n: u64) -> Vec<Child> {
        (0..n)
            .map(|i| Child {
                id: hash(&i.to_le_bytes()),
                size: FIXED as u64,
            })
            .collect()
    }

    fn store(tree: &FileTree) -> BTreeMap<Digest, Vec<u8>> {
        tree.nodes.iter().map(|n| (n.id, n.bytes.clone())).collect()
    }

    #[test]
    fn one_chunk_file_is_still_a_node() {
        let tree = build_from_bytes(Profile::Cdc, b"abc");
        assert_eq!(tree.height, 0);
        assert_eq!(tree.nodes.len(), 1);
        assert_ne!(tree.root, hash(b"abc"));
    }

    #[test]
    fn profiles_give_different_cids_for_the_same_chunks() {
        assert_ne!(
            build_from_bytes(Profile::Cdc, b"abc").root,
            build_from_bytes(Profile::Fixed64k, b"abc").root
        );
    }

    #[test]
    fn built_trees_verify_and_return_their_leaves() {
        for n in [1, 255, 256, 257, 3000, 20_000] {
            let input = leaves(n);
            let tree = build(Profile::Fixed64k, &input).unwrap();
            let nodes = store(&tree);
            let got = verify_tree(tree.root, Some(tree.size), |id| {
                nodes.get(id).map(Vec::as_slice)
            })
            .unwrap();
            assert_eq!(got, input, "{n} leaves");
        }
    }

    #[test]
    fn identical_full_nodes_end_at_the_maximum() {
        let zero = Child {
            id: hash(&[0u8; FIXED]),
            size: FIXED as u64,
        };
        let tree = build(Profile::Fixed64k, &alloc::vec![zero; MAX_FANOUT + 1]).unwrap();
        assert_eq!(tree.height, 1);
        let root = FileNode::decode(&tree.nodes[0].bytes).unwrap();
        assert_eq!(root.children.len(), 2);
        assert_eq!(root.children[0].size, (MAX_FANOUT * FIXED) as u64);
    }

    #[test]
    fn a_node_cut_short_is_rejected() {
        let tree = build(Profile::Fixed64k, &leaves(20_000)).unwrap();
        let mut first = FileNode::decode(&tree.nodes[1].bytes).unwrap();
        first.children.pop();
        let bytes = first.encode();
        let expected = Expected {
            id: node_id(&bytes),
            height: Some(0),
            profile: Some(Profile::Fixed64k),
            size: Some(first.size().unwrap()),
            rightmost: false,
        };
        assert_eq!(FileNode::verify(&bytes, &expected), Err(Error::Boundary));
    }

    #[test]
    fn a_root_above_height_zero_needs_two_children() {
        let child = build(Profile::Fixed64k, &leaves(2)).unwrap();
        let wrapper = FileNode {
            profile: Profile::Fixed64k,
            height: 1,
            children: alloc::vec![Child {
                id: child.root,
                size: child.size
            }],
        };
        let bytes = wrapper.encode();
        assert_eq!(
            FileNode::verify(&bytes, &Expected::root(node_id(&bytes), None)),
            Err(Error::Fanout)
        );
    }

    #[test]
    fn chunks_are_checked_against_their_leaves_and_cuts() {
        let data: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
        let tree = build_from_bytes(Profile::Fixed64k, &data);
        let node = FileNode::verify(
            &tree.nodes[0].bytes,
            &Expected::root(tree.root, Some(200_000)),
        )
        .unwrap();
        assert_eq!(node.verify_chunk(0, &data[..FIXED], 200_000), Ok(()));
        assert_eq!(
            node.verify_chunk(0, &data[1..=FIXED], 200_000),
            Err(Error::ChunkId)
        );
    }

    #[test]
    fn wrong_sizes_and_ids_are_rejected() {
        let tree = build_from_bytes(Profile::Cdc, b"abc");
        let bytes = &tree.nodes[0].bytes;
        assert_eq!(
            FileNode::verify(bytes, &Expected::root(tree.root, Some(4))),
            Err(Error::Size)
        );
        assert_eq!(
            FileNode::verify(bytes, &Expected::root(hash(b"abc"), None)),
            Err(Error::NodeId)
        );
    }
}
