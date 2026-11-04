//! Directory trees. An immutable directory's CID is the ID of the root of a tree over its entries,
//! sorted by name. Height-0 nodes list entries; higher nodes list `[first-name, id]` for each
//! child. Splits depend only on names, so changing a file's content or an entry's mtime never
//! moves one. Nodes are hashed under [`NODE_CONTEXT`], so a directory node never passes for a
//! file node.

use alloc::string::{String, ToString};
use alloc::vec::Vec;

use crate::split::{self, Fanout};
use crate::{cbor, hash, Digest, EncodedNode, Error};

pub const NODE_CONTEXT: &str = "uxp store dir node v1";
pub const BOUNDARY_BITS: u32 = 8;
pub const MIN_FANOUT: usize = 256;
pub const MAX_FANOUT: usize = 1024;
pub const MAX_HEIGHT: u64 = 7;
pub const MAX_NAME: usize = 255;
pub const MAX_TARGET: usize = 4095;

const FANOUT: Fanout = Fanout {
    bits: BOUNDARY_BITS,
    min: MIN_FANOUT,
    max: MAX_FANOUT,
};

const FILE: u64 = 0;
const DIRECTORY: u64 = 1;
const SYMLINK: u64 = 2;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Kind {
    File {
        cid: Digest,
        size: u64,
        executable: bool,
    },
    Directory {
        cid: Digest,
    },
    Symlink {
        target: String,
    },
}

/// The mtime that Nix gives every store path, and that imports from Nix and Snix use.
pub const NIX_MTIME: u64 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub name: String,
    /// Seconds since the Unix epoch, as `stat` key 4 carries it.
    pub mtime: u64,
    pub kind: Kind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirChild {
    pub first_name: String,
    pub id: Digest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Items {
    /// Height 0.
    Entries(Vec<Entry>),
    /// Above height 0.
    Children(Vec<DirChild>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirNode {
    pub height: u64,
    pub items: Items,
}

pub fn node_id(encoded: &[u8]) -> Digest {
    blake3::derive_key(NODE_CONTEXT, encoded)
}

/// A decoded RID segment: NFC UTF-8 of 1 to 255 bytes, not `.` or `..`, without `/`, U+0000 to
/// U+001F or U+007F.
pub fn check_name(name: &str) -> Result<(), Error> {
    let ok = !name.is_empty()
        && name.len() <= MAX_NAME
        && name != "."
        && name != ".."
        && !name
            .chars()
            .any(|c| c == '/' || c < '\u{20}' || c == '\u{7f}')
        && unicode_normalization::is_nfc(name);
    if ok {
        Ok(())
    } else {
        Err(Error::Name)
    }
}

/// A symbolic link target: nonempty NFC UTF-8 of at most 4095 bytes without NUL.
pub fn check_target(target: &str) -> Result<(), Error> {
    let ok = !target.is_empty()
        && target.len() <= MAX_TARGET
        && !target.contains('\0')
        && unicode_normalization::is_nfc(target);
    if ok {
        Ok(())
    } else {
        Err(Error::Target)
    }
}

impl Entry {
    fn encode(&self, buf: &mut Vec<u8>) {
        match &self.kind {
            Kind::File {
                cid,
                size,
                executable,
            } => {
                cbor::array(buf, 6);
                cbor::text(buf, &self.name);
                cbor::uint(buf, FILE);
                cbor::uint(buf, self.mtime);
                cbor::bytes(buf, cid);
                cbor::uint(buf, *size);
                cbor::boolean(buf, *executable);
            }
            Kind::Directory { cid } => {
                cbor::array(buf, 4);
                cbor::text(buf, &self.name);
                cbor::uint(buf, DIRECTORY);
                cbor::uint(buf, self.mtime);
                cbor::bytes(buf, cid);
            }
            Kind::Symlink { target } => {
                cbor::array(buf, 4);
                cbor::text(buf, &self.name);
                cbor::uint(buf, SYMLINK);
                cbor::uint(buf, self.mtime);
                cbor::text(buf, target);
            }
        }
    }

    fn decode(d: &mut cbor::Decoder<'_>) -> Result<Self, Error> {
        let len = d.array()?;
        let name = d.text()?;
        check_name(name)?;
        let code = d.uint()?;
        let fields = match code {
            FILE => 6,
            DIRECTORY | SYMLINK => 4,
            _ => return Err(Error::Shape),
        };
        if len != fields {
            return Err(Error::Shape);
        }
        let mtime = d.uint()?;
        let kind = match code {
            FILE => Kind::File {
                cid: d.digest()?,
                size: d.uint()?,
                executable: d.boolean()?,
            },
            DIRECTORY => Kind::Directory { cid: d.digest()? },
            _ => {
                let target = d.text()?;
                check_target(target)?;
                Kind::Symlink {
                    target: target.to_string(),
                }
            }
        };
        Ok(Self {
            name: name.to_string(),
            mtime,
            kind,
        })
    }
}

/// What a node's parent, or the reference to a root, says about the node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Expected<'a> {
    pub id: Digest,
    /// `None` for a root.
    pub height: Option<u64>,
    /// The name the node's first item must have.
    pub first_name: Option<&'a str>,
    /// Every name in the node must sort before this one: the next sibling's first name.
    pub upper: Option<&'a str>,
    /// The node is the last of its level.
    pub rightmost: bool,
}

impl Expected<'_> {
    pub fn root(cid: Digest) -> Self {
        Self {
            id: cid,
            height: None,
            first_name: None,
            upper: None,
            rightmost: true,
        }
    }
}

impl DirNode {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        cbor::array(&mut buf, 2);
        cbor::uint(&mut buf, self.height);
        match &self.items {
            Items::Entries(entries) => {
                cbor::array(&mut buf, entries.len());
                for entry in entries {
                    entry.encode(&mut buf);
                }
            }
            Items::Children(children) => {
                cbor::array(&mut buf, children.len());
                for child in children {
                    cbor::array(&mut buf, 2);
                    cbor::text(&mut buf, &child.first_name);
                    cbor::bytes(&mut buf, &child.id);
                }
            }
        }
        buf
    }

    /// Decodes a node, checking its encoding, names and targets but not its place in a tree.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let mut d = cbor::Decoder::new(bytes);
        if d.array()? != 2 {
            return Err(Error::Shape);
        }
        let height = d.uint()?;
        if height > MAX_HEIGHT {
            return Err(Error::Height);
        }
        let n = d.array()?;
        if n > MAX_FANOUT || (n == 0 && height > 0) {
            return Err(Error::Fanout);
        }
        let items = if height == 0 {
            Items::Entries(
                (0..n)
                    .map(|_| Entry::decode(&mut d))
                    .collect::<Result<_, _>>()?,
            )
        } else {
            let mut children = Vec::with_capacity(n);
            for _ in 0..n {
                if d.array()? != 2 {
                    return Err(Error::Shape);
                }
                let first_name = d.text()?;
                check_name(first_name)?;
                children.push(DirChild {
                    first_name: first_name.to_string(),
                    id: d.digest()?,
                });
            }
            Items::Children(children)
        };
        d.finish()?;
        Ok(Self { height, items })
    }

    /// The names that order this node and choose its split points: entry names, or children's
    /// first names.
    fn names(&self) -> Vec<&str> {
        match &self.items {
            Items::Entries(entries) => entries.iter().map(|e| e.name.as_str()).collect(),
            Items::Children(children) => children.iter().map(|c| c.first_name.as_str()).collect(),
        }
    }

    /// Decodes a node received for `expected` and checks it: its ID and height, the order and
    /// range of its names, and its split points.
    pub fn verify(bytes: &[u8], expected: &Expected<'_>) -> Result<Self, Error> {
        if node_id(bytes) != expected.id {
            return Err(Error::NodeId);
        }
        let node = Self::decode(bytes)?;
        if expected.height.is_some_and(|h| h != node.height) {
            return Err(Error::Height);
        }
        let root = expected.height.is_none();
        let names = node.names();
        if names.is_empty() {
            // Only an empty directory has an empty node, as its root.
            return if root { Ok(node) } else { Err(Error::Fanout) };
        }
        if root && node.height > 0 && names.len() < 2 {
            return Err(Error::Fanout);
        }
        let in_order = names.windows(2).all(|w| w[0] < w[1])
            && expected.first_name.is_none_or(|first| names[0] == first)
            && expected
                .upper
                .is_none_or(|upper| *names.last().unwrap() < upper);
        if !in_order {
            return Err(Error::Order);
        }
        let keys: Vec<Digest> = names.iter().map(|n| hash(n.as_bytes())).collect();
        split::check(&keys, FANOUT, expected.rightmost)?;
        Ok(node)
    }

    /// What this node, verified as `this`, says about child `i`. Only for nodes above height 0.
    pub fn expected_child<'a>(&'a self, this: &Expected<'a>, i: usize) -> Expected<'a> {
        let Items::Children(children) = &self.items else {
            panic!("height-0 nodes have no child nodes")
        };
        let last = i + 1 == children.len();
        Expected {
            id: children[i].id,
            height: Some(self.height - 1),
            first_name: Some(&children[i].first_name),
            upper: if last {
                this.upper
            } else {
                Some(&children[i + 1].first_name)
            },
            rightmost: this.rightmost && last,
        }
    }
}

/// A directory's tree, built by a writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirTree {
    pub root: Digest,
    pub height: u64,
    /// Every node, root first, then level by level from left to right.
    pub nodes: Vec<EncodedNode>,
}

/// Builds the tree of a directory with `entries`, in any order. Names must be unique and valid.
pub fn build(mut entries: Vec<Entry>) -> Result<DirTree, Error> {
    for entry in &entries {
        check_name(&entry.name)?;
        if let Kind::Symlink { target } = &entry.kind {
            check_target(target)?;
        }
    }
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    if entries.windows(2).any(|w| w[0].name == w[1].name) {
        return Err(Error::Order);
    }
    if entries.is_empty() {
        let bytes = DirNode {
            height: 0,
            items: Items::Entries(Vec::new()),
        }
        .encode();
        let id = node_id(&bytes);
        return Ok(DirTree {
            root: id,
            height: 0,
            nodes: alloc::vec![EncodedNode {
                id,
                height: 0,
                bytes
            }],
        });
    }

    let mut levels: Vec<Vec<EncodedNode>> = Vec::new();
    let keys: Vec<Digest> = entries.iter().map(|e| hash(e.name.as_bytes())).collect();
    let mut next: Vec<DirChild> = Vec::new();
    let mut encoded = Vec::new();
    let mut rest = entries.into_iter();
    for n in split::split(&keys, FANOUT) {
        let group: Vec<Entry> = rest.by_ref().take(n).collect();
        let first_name = group[0].name.clone();
        let bytes = DirNode {
            height: 0,
            items: Items::Entries(group),
        }
        .encode();
        let id = node_id(&bytes);
        next.push(DirChild { first_name, id });
        encoded.push(EncodedNode {
            id,
            height: 0,
            bytes,
        });
    }
    levels.push(encoded);

    let mut height = 0;
    while next.len() > 1 {
        height += 1;
        let keys: Vec<Digest> = next.iter().map(|c| hash(c.first_name.as_bytes())).collect();
        let mut level = Vec::new();
        let mut encoded = Vec::new();
        let mut rest = next.into_iter();
        for n in split::split(&keys, FANOUT) {
            let group: Vec<DirChild> = rest.by_ref().take(n).collect();
            let first_name = group[0].first_name.clone();
            let bytes = DirNode {
                height,
                items: Items::Children(group),
            }
            .encode();
            let id = node_id(&bytes);
            level.push(DirChild { first_name, id });
            encoded.push(EncodedNode { id, height, bytes });
        }
        levels.push(encoded);
        next = level;
    }
    let nodes: Vec<EncodedNode> = levels.into_iter().rev().flatten().collect();
    Ok(DirTree {
        root: nodes[0].id,
        height,
        nodes,
    })
}

/// Verifies a directory's whole tree from the nodes `get` returns, top down, and returns its
/// entries in order. Subdirectories are not visited.
pub fn verify_tree<'a>(
    cid: Digest,
    get: impl Fn(&Digest) -> Option<&'a [u8]>,
) -> Result<Vec<Entry>, Error> {
    fn walk<'a>(
        expected: &Expected<'_>,
        get: &impl Fn(&Digest) -> Option<&'a [u8]>,
        out: &mut Vec<Entry>,
    ) -> Result<(), Error> {
        let bytes = get(&expected.id).ok_or(Error::Missing)?;
        let node = DirNode::verify(bytes, expected)?;
        match &node.items {
            Items::Entries(entries) => out.extend(entries.iter().cloned()),
            Items::Children(children) => {
                for i in 0..children.len() {
                    walk(&node.expected_child(expected, i), get, out)?;
                }
            }
        }
        Ok(())
    }
    let mut out = Vec::new();
    walk(&Expected::root(cid), &get, &mut out)?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::collections::BTreeMap;
    use alloc::format;

    fn file(name: &str) -> Entry {
        Entry {
            name: name.to_string(),
            mtime: NIX_MTIME,
            kind: Kind::File {
                cid: hash(name.as_bytes()),
                size: 1,
                executable: false,
            },
        }
    }

    fn store(tree: &DirTree) -> BTreeMap<Digest, Vec<u8>> {
        tree.nodes.iter().map(|n| (n.id, n.bytes.clone())).collect()
    }

    /// The number of nodes in `after` that `before` lacks.
    fn new_nodes(before: &DirTree, after: &DirTree) -> usize {
        let old = store(before);
        after
            .nodes
            .iter()
            .filter(|n| !old.contains_key(&n.id))
            .count()
    }

    #[test]
    fn large_directories_split_and_verify() {
        for n in [0, 1, 256, 257, 3000, 40_000] {
            let entries: Vec<Entry> = (0..n).map(|i| file(&format!("e{i:06}"))).collect();
            let tree = build(entries.clone()).unwrap();
            let nodes = store(&tree);
            let got = verify_tree(tree.root, |id| nodes.get(id).map(Vec::as_slice)).unwrap();
            assert_eq!(got, entries, "{n} entries");
            if n >= 3000 {
                assert!(tree.height >= 1);
            }
        }
    }

    #[test]
    fn changing_a_file_keeps_the_splits() {
        let mut entries: Vec<Entry> = (0..3000).map(|i| file(&format!("e{i:06}"))).collect();
        let before = build(entries.clone()).unwrap();
        entries[1500].kind = Kind::File {
            cid: hash(b"new"),
            size: 3,
            executable: false,
        };
        let after = build(entries).unwrap();
        assert_eq!(new_nodes(&before, &after) as u64, after.height + 1);
    }

    #[test]
    fn touching_an_entry_changes_only_its_path() {
        let mut entries: Vec<Entry> = (0..3000).map(|i| file(&format!("e{i:06}"))).collect();
        let before = build(entries.clone()).unwrap();
        entries[1500].mtime = 1_700_000_000;
        let after = build(entries).unwrap();
        assert_ne!(before.root, after.root);
        assert_eq!(new_nodes(&before, &after) as u64, after.height + 1);
    }

    #[test]
    fn mtimes_round_trip_at_every_head_size() {
        let mut entries = alloc::vec![file("a"), file("b"), file("c"), file("d")];
        for (entry, mtime) in entries.iter_mut().zip([0, 23, 1_700_000_000, 1 << 32]) {
            entry.mtime = mtime;
        }
        let tree = build(entries.clone()).unwrap();
        let nodes = store(&tree);
        let got = verify_tree(tree.root, |id| nodes.get(id).map(Vec::as_slice)).unwrap();
        assert_eq!(got, entries);
    }

    #[test]
    fn entries_are_sorted_and_unique() {
        let tree = build(alloc::vec![file("b"), file("a")]).unwrap();
        let node = DirNode::decode(&tree.nodes[0].bytes).unwrap();
        assert_eq!(node.names(), ["a", "b"]);
        assert_eq!(build(alloc::vec![file("a"), file("a")]), Err(Error::Order));
    }

    #[test]
    fn unsorted_nodes_are_rejected() {
        let node = DirNode {
            height: 0,
            items: Items::Entries(alloc::vec![file("b"), file("a")]),
        };
        let bytes = node.encode();
        assert_eq!(
            DirNode::verify(&bytes, &Expected::root(node_id(&bytes))),
            Err(Error::Order)
        );
    }

    #[test]
    fn names_and_targets_follow_the_segment_rules() {
        for bad in ["", ".", "..", "a/b", "a\u{1}", "a\u{7f}", "e\u{301}"] {
            assert_eq!(check_name(bad), Err(Error::Name), "{bad:?}");
        }
        assert_eq!(check_name("\u{e9}t\u{e9}"), Ok(()));
        assert_eq!(check_target(""), Err(Error::Target));
        assert_eq!(check_target("a\0b"), Err(Error::Target));
        assert_eq!(check_target("/nix/store/x"), Ok(()));
    }

    #[test]
    fn a_child_with_the_wrong_first_name_is_rejected() {
        let entries: Vec<Entry> = (0..3000).map(|i| file(&format!("e{i:06}"))).collect();
        let tree = build(entries).unwrap();
        let root = DirNode::decode(&tree.nodes[0].bytes).unwrap();
        let Items::Children(children) = &root.items else {
            panic!("expected an interior root")
        };
        let leaf = &tree
            .nodes
            .iter()
            .find(|n| n.id == children[1].id)
            .unwrap()
            .bytes;
        let wrong = Expected {
            id: children[1].id,
            height: Some(0),
            first_name: Some("e000000"),
            upper: None,
            rightmost: false,
        };
        assert_eq!(DirNode::verify(leaf, &wrong), Err(Error::Order));
    }
}
