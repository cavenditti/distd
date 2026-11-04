use super::{Error, Object, Result};
use crate::{Address, Digest, Profile, Scheme};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use uxp_store::{dir, file};

pub fn address(object: Object) -> Address {
    Address {
        scheme: if object.directory {
            Scheme::UxpDirNodeV1
        } else {
            Scheme::UxpFileNodeV1
        },
        digest: object.cid,
    }
}
pub fn chunk(id: Digest) -> Address {
    Address {
        scheme: Scheme::Blake3V1,
        digest: id,
    }
}

#[derive(Clone)]
pub struct File {
    pub profile: Profile,
    pub leaves: Vec<file::Child>,
}
impl File {
    pub fn size(&self) -> u64 {
        self.leaves.iter().map(|c| c.size).sum()
    }
}
pub struct Graph {
    pub nodes: BTreeMap<Address, Vec<u8>>,
    pub order: Vec<Address>,
    pub owners: BTreeMap<Address, Object>,
    pub missing: BTreeSet<Address>,
    pub objects: BTreeSet<Object>,
    pub files: BTreeMap<Digest, File>,
}

enum Expected {
    File(file::Expected),
    Dir {
        id: Digest,
        height: Option<u64>,
        first: Option<String>,
        upper: Option<String>,
        rightmost: bool,
    },
}
impl Expected {
    fn root(object: Object, size: Option<u64>) -> Self {
        if object.directory {
            Self::Dir {
                id: object.cid,
                height: None,
                first: None,
                upper: None,
                rightmost: true,
            }
        } else {
            Self::File(file::Expected::root(object.cid, size))
        }
    }
    fn address(&self) -> Address {
        match self {
            Self::File(e) => Address {
                scheme: Scheme::UxpFileNodeV1,
                digest: e.id,
            },
            Self::Dir { id, .. } => Address {
                scheme: Scheme::UxpDirNodeV1,
                digest: *id,
            },
        }
    }
}

impl Graph {
    pub fn scan(root: Object, get: impl Fn(Address) -> Result<Option<Vec<u8>>>) -> Result<Self> {
        let mut graph = Self {
            nodes: BTreeMap::new(),
            order: Vec::new(),
            owners: BTreeMap::new(),
            missing: BTreeSet::new(),
            objects: BTreeSet::from([root]),
            files: BTreeMap::new(),
        };
        let mut queue = VecDeque::from([(Expected::root(root, None), root, 0usize)]);
        let mut file_roots = BTreeMap::new();
        if !root.directory {
            file_roots.insert(root.cid, None);
        }
        let mut steps = 0;
        let mut total = 0usize;
        while let Some((expected, owner, depth)) = queue.pop_front() {
            steps += 1;
            if steps > 200_000 || depth > 256 {
                return Err(Error::TooLarge);
            }
            let key = expected.address();
            let bytes = match graph.nodes.get(&key) {
                Some(bytes) => Some(bytes.clone()),
                None => get(key)?,
            };
            let Some(bytes) = bytes else {
                graph.missing.insert(key);
                continue;
            };
            if bytes.len() > 5 * 1024 * 1024 {
                return Err(Error::TooLarge);
            }
            match expected {
                Expected::File(e) => {
                    let node = file::FileNode::verify(&bytes, &e).map_err(|_| Error::BadMessage)?;
                    if node.height > 0 {
                        for i in 0..node.children.len() {
                            queue.push_back((
                                Expected::File(node.expected_child(&e, i)),
                                owner,
                                depth + 1,
                            ));
                        }
                    }
                }
                Expected::Dir {
                    id,
                    height,
                    first,
                    upper,
                    rightmost,
                } => {
                    let e = dir::Expected {
                        id,
                        height,
                        first_name: first.as_deref(),
                        upper: upper.as_deref(),
                        rightmost,
                    };
                    let node = dir::DirNode::verify(&bytes, &e).map_err(|_| Error::BadMessage)?;
                    match &node.items {
                        dir::Items::Children(children) => {
                            for i in 0..children.len() {
                                let child = node.expected_child(&e, i);
                                queue.push_back((
                                    Expected::Dir {
                                        id: child.id,
                                        height: child.height,
                                        first: child.first_name.map(str::to_owned),
                                        upper: child.upper.map(str::to_owned),
                                        rightmost: child.rightmost,
                                    },
                                    owner,
                                    depth + 1,
                                ));
                            }
                        }
                        dir::Items::Entries(entries) => {
                            for entry in entries {
                                let (object, size) = match entry.kind {
                                    dir::Kind::File { cid, size, .. } => (
                                        Object {
                                            cid,
                                            directory: false,
                                        },
                                        Some(size),
                                    ),
                                    dir::Kind::Directory { cid } => (
                                        Object {
                                            cid,
                                            directory: true,
                                        },
                                        None,
                                    ),
                                    dir::Kind::Symlink { .. } => continue,
                                };
                                graph.objects.insert(object);
                                if !object.directory {
                                    if let Some(old) = file_roots.insert(object.cid, size) {
                                        if old != size {
                                            return Err(Error::BadMessage);
                                        }
                                    }
                                }
                                queue.push_back((Expected::root(object, size), object, depth + 1));
                            }
                        }
                    }
                }
            }
            if !graph.nodes.contains_key(&key) {
                total += bytes.len();
                if total > 64 * 1024 * 1024 {
                    return Err(Error::TooLarge);
                }
                graph.order.push(key);
                graph.owners.insert(key, owner);
                graph.nodes.insert(key, bytes);
            }
        }
        for (cid, size) in file_roots {
            let get = |id: &Digest| {
                graph
                    .nodes
                    .get(&Address {
                        scheme: Scheme::UxpFileNodeV1,
                        digest: *id,
                    })
                    .map(Vec::as_slice)
            };
            match file::verify_tree(cid, size, get) {
                Ok(leaves) => {
                    let root = file::FileNode::decode(get(&cid).ok_or(Error::NotFound)?)
                        .map_err(|_| Error::BadMessage)?;
                    graph.files.insert(
                        cid,
                        File {
                            profile: root.profile,
                            leaves,
                        },
                    );
                }
                Err(uxp_store::Error::Missing) => {}
                Err(_) => return Err(Error::BadMessage),
            }
        }
        Ok(graph)
    }
}
