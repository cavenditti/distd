//! UXP Profile-F STORE exchanges over the shared engine.
//! The transport supplies an Authorizer backed by its authenticated session.
//! There is deliberately no permissive default authorizer.
mod graph;
pub mod transport;
pub mod wire;
use crate::{Address, Digest, Generation, Scheme, Stage, Store};
use graph::Graph;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};
use wire::{field, fields, map, message, Value as V};

pub type Result<T> = std::result::Result<T, Error>;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    BadMessage,
    Unsupported,
    NotFound,
    Denied,
    Expired,
    Revoked,
    ReadOnly,
    TooLarge,
    Storage,
}
impl Error {
    pub fn code(self) -> u64 {
        match self {
            Self::BadMessage => 1,
            Self::Unsupported => 2,
            Self::NotFound => 3,
            Self::Denied => 4,
            Self::Expired => 6,
            Self::Revoked => 7,
            Self::ReadOnly => 14,
            Self::TooLarge => 20,
            Self::Storage => 23,
        }
    }
    pub fn response(self) -> V {
        message(0xff, map([(1, V::Uint(self.code()))]))
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "UXP STORE {self:?}")
    }
}
impl std::error::Error for Error {}
impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Self::Storage
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Object {
    pub cid: Digest,
    pub directory: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Read,
    Upload,
    Commit,
}
/// A grant covers this entire immutable subtree, including all included entries.
/// The issuer must perform capability attenuation, expiry, revocation and quota
/// checks on every call. Commit additionally checks target namespace authority,
/// source access and sealing; it returns the authorized destination namespace.
pub struct Grant {
    pub root: Object,
    pub generation: Option<Generation>,
    pub namespace: String,
    pub immutable: bool,
}
pub trait Authorizer: Send + Sync {
    fn authorize(
        &self,
        handle: u64,
        operation: Operation,
        requested: Object,
        transferred: u64,
    ) -> Result<Grant>;
}

#[derive(Clone)]
pub struct Service {
    store: Store,
    auth: Arc<dyn Authorizer>,
    completed: Arc<Mutex<BTreeMap<(u64, Object), Stage>>>,
}
impl Service {
    pub fn new(store: Store, auth: Arc<dyn Authorizer>) -> Self {
        Self {
            store,
            auth,
            completed: Arc::default(),
        }
    }
    pub fn exchange(&self, mms: usize) -> Result<Exchange> {
        if !(16384..=1048576).contains(&mms) {
            return Err(Error::BadMessage);
        }
        Ok(Exchange {
            service: self.clone(),
            mms,
            assembler: Default::default(),
            upload: None,
            terminal: false,
            end: false,
            first: None,
            download: None,
        })
    }
    /// Called by the namespace CREATE/WSTAT implementation after normal checks.
    /// PUT alone never switches a user namespace.
    pub fn commit(&self, handle: u64, object: Object) -> Result<Generation> {
        let grant = self.auth.authorize(handle, Operation::Commit, object, 0)?;
        if grant.immutable {
            return Err(Error::ReadOnly);
        }
        if grant.root != object {
            return Err(Error::NotFound);
        }
        let stage = self
            .completed
            .lock()
            .unwrap()
            .remove(&(handle, object))
            .ok_or(Error::NotFound)?;
        Ok(stage.publish(&grant.namespace, object_metadata(object))?)
    }
    pub fn discard(&self, handle: u64, object: Object) -> Result<()> {
        self.auth.authorize(handle, Operation::Upload, object, 0)?;
        self.completed.lock().unwrap().remove(&(handle, object));
        Ok(())
    }
}
fn object_metadata(object: Object) -> Vec<u8> {
    message(
        1,
        map([
            (1, V::Bytes(object.cid.to_vec())),
            (2, V::Bool(object.directory)),
        ]),
    )
    .encode()
}

struct Download {
    generation: Generation,
    file: graph::File,
    selected: BTreeSet<Digest>,
    index: usize,
    offset: u64,
    handle: u64,
    object: Object,
}

struct Upload {
    stage: Stage,
    handle: u64,
    root: Object,
    offered: BTreeMap<Address, Vec<u8>>,
    graph: Graph,
    received: BTreeSet<Digest>,
    data: bool,
}
pub struct Exchange {
    service: Service,
    mms: usize,
    assembler: wire::Assembler,
    upload: Option<Upload>,
    terminal: bool,
    end: bool,
    first: Option<(u64, Object, u64)>,
    download: Option<Download>,
}
impl Exchange {
    /// One physical CBOR frame, already bounded by the transport's length parser.
    /// On error the caller sends ERROR and terminates the request stream.
    pub fn receive(&mut self, frame: &[u8]) -> Result<Vec<Vec<u8>>> {
        if self.terminal || self.end {
            return Err(Error::BadMessage);
        }
        let result = self.receive_inner(frame);
        if result.is_err() {
            self.terminal = true;
            self.upload = None;
        }
        result
    }
    fn receive_inner(&mut self, frame: &[u8]) -> Result<Vec<Vec<u8>>> {
        if let Some((handle, object, kind)) = self.first {
            self.service.auth.authorize(
                handle,
                if kind == 0x62 {
                    Operation::Upload
                } else {
                    Operation::Read
                },
                object,
                0,
            )?;
        }
        let Some(value) = self.assembler.push(frame, self.mms, false)? else {
            return Ok(Vec::new());
        };
        let (kind, body) = wire::split(&value)?;
        let handle = field(body, 1)?.uint()?;
        let object = Object {
            cid: field(body, 2)?.digest()?,
            directory: if kind == 0x61 {
                false
            } else {
                match field(body, 3)?.uint()? {
                    0 => false,
                    1 => true,
                    _ => return Err(Error::BadMessage),
                }
            },
        };
        if let Some(first) = self.first {
            if first != (handle, object, kind) {
                return Err(Error::BadMessage);
            }
        } else {
            self.first = Some((handle, object, kind));
        }
        let replies = match kind {
            0x60 => {
                let replies = self.have(handle, object, body)?;
                self.terminal = true;
                replies
            }
            0x61 => {
                let replies = self.get(handle, object, body)?;
                self.terminal = true;
                replies
            }
            0x62 => self.put(handle, object, body)?,
            _ => return Err(Error::Unsupported),
        };
        let mut output = Vec::new();
        for reply in replies {
            output.extend(wire::fragment(&reply, self.mms, true)?);
        }
        Ok(output)
    }
    /// The PUT done response is produced only after the sender's FIN. Premature
    /// FIN, cancellation and dropping an Exchange abandon its private upload.
    pub fn finish(&mut self) -> Result<Vec<Vec<u8>>> {
        if self.assembler.incomplete() || !self.end {
            self.upload = None;
            return if self.terminal {
                Ok(Vec::new())
            } else {
                Err(Error::BadMessage)
            };
        }
        let upload = self.upload.take().ok_or(Error::BadMessage)?;
        self.service
            .auth
            .authorize(upload.handle, Operation::Upload, upload.root, 0)?;
        let complete = complete(&upload.graph, |address| match upload.stage.read(address) {
            Ok(v) => Ok(v),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(_) => Err(Error::Storage),
        })?;
        if complete {
            let mut completed = self.service.completed.lock().unwrap();
            if completed.len() >= 1024 {
                return Err(Error::TooLarge);
            }
            completed.insert((upload.handle, upload.root), upload.stage);
        }
        self.terminal = true;
        wire::fragment(
            &message(0xe2, map([(1, V::Bool(complete)), (4, V::Uint(1))])),
            self.mms,
            true,
        )
    }

    fn read_graph(&self, handle: u64, object: Object) -> Result<(Generation, Graph)> {
        let grant = self
            .service
            .auth
            .authorize(handle, Operation::Read, object, 0)?;
        let generation = grant.generation.ok_or(Error::NotFound)?;
        let read = |address| match generation.read(address) {
            Ok(v) => Ok(v),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(_) => Err(Error::Storage),
        };
        let scope = Graph::scan(grant.root, read)?;
        if !scope.objects.contains(&object) {
            return Err(Error::NotFound);
        }
        let graph = if object == grant.root {
            scope
        } else {
            Graph::scan(object, read)?
        };
        if !graph.nodes.contains_key(&graph::address(object)) {
            return Err(Error::NotFound);
        }
        Ok((generation, graph))
    }

    fn have(&self, handle: u64, object: Object, body: &BTreeMap<u64, V>) -> Result<Vec<V>> {
        fields(body, &[1, 2, 3, 4, 5])?;
        let want = body.get(&5).map(V::boolean).transpose()?.unwrap_or(false);
        if want && object.directory {
            return Err(Error::BadMessage);
        }
        let (generation, graph) = self.read_graph(handle, object)?;
        let read = |a| generation.read(a).map_err(Into::into);
        let all = complete(&graph, read)?;
        let mut result = BTreeMap::from([(1, V::Bool(all))]);
        if want && !all {
            if let Some(file) = graph.files.get(&object.cid) {
                result.insert(2, V::Bytes(possession(file, read)?));
            }
        }
        if let Some(select) = body.get(&4) {
            let keys = match select {
                V::Uint(scope) => match scope {
                    0 => vec![graph::address(object)],
                    1 => graph
                        .order
                        .iter()
                        .filter(|a| graph.owners.get(a) == Some(&object))
                        .copied()
                        .collect(),
                    2 if object.directory => graph
                        .order
                        .iter()
                        .filter(|a| a.scheme == Scheme::UxpDirNodeV1)
                        .copied()
                        .collect(),
                    3 if object.directory => graph.order.clone(),
                    _ => return Err(Error::BadMessage),
                },
                V::Array(ids) if !ids.is_empty() => {
                    let mut keys = Vec::new();
                    let mut seen = BTreeSet::new();
                    for id in ids {
                        let digest = id.digest()?;
                        if !seen.insert(digest) {
                            return Err(Error::BadMessage);
                        }
                        keys.push(
                            *graph
                                .nodes
                                .keys()
                                .find(|a| a.digest == digest)
                                .ok_or(Error::NotFound)?,
                        );
                    }
                    keys
                }
                _ => return Err(Error::BadMessage),
            };
            if !keys.is_empty() {
                result.insert(
                    3,
                    V::Array(
                        keys.iter()
                            .map(|a| V::Bytes(graph.nodes[a].clone()))
                            .collect(),
                    ),
                );
            }
        }
        let reply = message(0xe0, V::Map(result));
        self.service.auth.authorize(
            handle,
            Operation::Read,
            object,
            reply.encode().len() as u64,
        )?;
        Ok(vec![reply])
    }

    fn get(&mut self, handle: u64, object: Object, body: &BTreeMap<u64, V>) -> Result<Vec<V>> {
        fields(body, &[1, 2, 3, 4, 5])?;
        if [3, 4, 5].iter().filter(|k| body.contains_key(k)).count() > 1 {
            return Err(Error::BadMessage);
        }
        let (generation, graph) = self.read_graph(handle, object)?;
        let file = graph.files.get(&object.cid).ok_or(Error::NotFound)?;
        let mut selected = BTreeSet::new();
        if let Some(ids) = body.get(&3) {
            let ids = ids.array()?;
            if ids.is_empty() {
                return Err(Error::BadMessage);
            }
            for id in ids {
                let id = id.digest()?;
                if !selected.insert(id) || !file.leaves.iter().any(|c| c.id == id) {
                    return Err(Error::NotFound);
                }
            }
        } else if let Some(range) = body.get(&4) {
            let range = range.array()?;
            if range.len() != 2 {
                return Err(Error::BadMessage);
            }
            let start = range[0].uint()?;
            let length = range[1].uint()?;
            let end = start
                .checked_add(length)
                .filter(|&end| length > 0 && end <= file.size())
                .ok_or(Error::BadMessage)?;
            let mut at = 0;
            for c in &file.leaves {
                if at < end && at + c.size > start {
                    selected.insert(c.id);
                }
                at += c.size;
            }
        } else if let Some(bits) = body.get(&5) {
            let bits = validate_possession(bits.bytes()?, file.leaves.len())?;
            for (i, c) in file.leaves.iter().enumerate() {
                if bits[4 + i / 8] & (1 << (i % 8)) == 0 {
                    selected.insert(c.id);
                }
            }
        } else {
            selected.extend(file.leaves.iter().map(|c| c.id));
        }
        self.download = Some(Download {
            generation,
            file: file.clone(),
            selected,
            index: 0,
            offset: 0,
            handle,
            object,
        });
        Ok(Vec::new())
    }

    /// Drain GET incrementally, retaining at most one chunk of response payload.
    pub fn next_response(&mut self) -> Result<Option<Vec<Vec<u8>>>> {
        let Some(download) = self.download.as_mut() else {
            return Ok(None);
        };
        let result = (|| {
            while let Some(leaf) = download.file.leaves.get(download.index) {
                let remaining = download.file.size() - download.offset;
                download.offset += leaf.size;
                download.index += 1;
                if leaf.size == 0 || !download.selected.remove(&leaf.id) {
                    continue;
                }
                self.service.auth.authorize(
                    download.handle,
                    Operation::Read,
                    download.object,
                    0,
                )?;
                let bytes = download
                    .generation
                    .read(graph::chunk(leaf.id))?
                    .ok_or(Error::NotFound)?;
                verify_chunk(download.file.profile, leaf, &bytes, remaining)?;
                self.service.auth.authorize(
                    download.handle,
                    Operation::Read,
                    download.object,
                    leaf.size,
                )?;
                return wire::fragment(
                    &message(0xe1, map([(1, batch(leaf.id, bytes)), (2, V::Bool(true))])),
                    self.mms,
                    true,
                )
                .map(Some);
            }
            Ok(None)
        })();
        match result {
            Ok(Some(frames)) => Ok(Some(frames)),
            Ok(None) => {
                self.download = None;
                Ok(Some(wire::fragment(
                    &message(0xe1, map([(2, V::Bool(false))])),
                    self.mms,
                    true,
                )?))
            }
            Err(error) => {
                self.download = None;
                Err(error)
            }
        }
    }

    fn put(&mut self, handle: u64, object: Object, body: &BTreeMap<u64, V>) -> Result<Vec<V>> {
        fields(body, &[1, 2, 3, 4, 5, 6])?;
        let grant = self
            .service
            .auth
            .authorize(handle, Operation::Upload, object, 0)?;
        if grant.immutable {
            return Err(Error::ReadOnly);
        }
        if grant.root != object {
            return Err(Error::NotFound);
        }
        let more = field(body, 6)?.boolean()?;
        if !more {
            if body.contains_key(&4) || body.contains_key(&5) || self.upload.is_none() {
                return Err(Error::BadMessage);
            }
            self.end = true;
            return Ok(Vec::new());
        }
        if body.contains_key(&4) == body.contains_key(&5) {
            return Err(Error::BadMessage);
        }
        if self.upload.is_none() {
            if !body.contains_key(&4) {
                return Err(Error::BadMessage);
            }
            self.upload = Some(Upload {
                stage: self.service.store.stage()?,
                handle,
                root: object,
                offered: BTreeMap::new(),
                graph: Graph::scan(object, |_| Ok(None))?,
                received: BTreeSet::new(),
                data: false,
            });
        }
        let upload = self.upload.as_mut().unwrap();
        if let Some(nodes) = body.get(&4) {
            if upload.data {
                return Err(Error::BadMessage);
            }
            let nodes = nodes.array()?;
            if nodes.is_empty() {
                return Err(Error::BadMessage);
            }
            for node in nodes {
                let bytes = node.bytes()?;
                if bytes.len() > 5 * 1024 * 1024 {
                    return Err(Error::TooLarge);
                }
                let key = *upload
                    .graph
                    .missing
                    .iter()
                    .find(|a| Address::of(a.scheme, bytes) == **a)
                    .ok_or(Error::BadMessage)?;
                if upload.offered.insert(key, bytes.to_vec()).is_some() {
                    return Err(Error::BadMessage);
                }
                upload.graph = Graph::scan(object, |a| Ok(upload.offered.get(&a).cloned()))?;
                self.service.auth.authorize(
                    handle,
                    Operation::Upload,
                    object,
                    bytes.len() as u64,
                )?;
                upload.stage.put(key.scheme, bytes)?;
            }
            let mut response = BTreeMap::from([(1, V::Bool(false)), (4, V::Uint(0))]);
            if !upload.graph.missing.is_empty() {
                response.insert(
                    2,
                    V::Array(
                        upload
                            .graph
                            .missing
                            .iter()
                            .map(|a| a.digest)
                            .collect::<std::collections::BTreeSet<_>>()
                            .into_iter()
                            .map(|digest| V::Bytes(digest.to_vec()))
                            .collect(),
                    ),
                );
            } else {
                let mut absent = Vec::new();
                for (cid, file) in &upload.graph.files {
                    let bits = possession(file, |a| match upload.stage.read(a) {
                        Ok(v) => Ok(v),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                        Err(_) => Err(Error::Storage),
                    })?;
                    if !bits_complete(&bits, file.leaves.len()) {
                        absent.push(V::Array(vec![V::Bytes(cid.to_vec()), V::Bytes(bits)]));
                    }
                }
                if !absent.is_empty() {
                    response.insert(3, V::Array(absent));
                }
                response.insert(
                    1,
                    V::Bool(complete(&upload.graph, |a| match upload.stage.read(a) {
                        Ok(v) => Ok(v),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                        Err(_) => Err(Error::Storage),
                    })?),
                );
            }
            return Ok(vec![message(0xe2, V::Map(response))]);
        }
        if !upload.graph.missing.is_empty() {
            return Err(Error::BadMessage);
        }
        upload.data = true;
        let batch = field(body, 5)?.map()?;
        fields(batch, &[1, 2, 3, 4])?;
        let ids = field(batch, 1)?.array()?;
        if ids.is_empty() {
            return Err(Error::BadMessage);
        }
        let declared = usize::try_from(field(batch, 3)?.uint()?).map_err(|_| Error::TooLarge)?;
        if declared > 4 * 1024 * 1024 {
            return Err(Error::TooLarge);
        }
        let bytes = decode_batch(
            field(batch, 2)?.uint()?,
            field(batch, 4)?.bytes()?,
            declared,
        )?;
        let mut offset = 0usize;
        for id in ids {
            let id = id.digest()?;
            if !upload.received.insert(id) {
                return Err(Error::BadMessage);
            }
            let mut uses = Vec::new();
            for file in upload.graph.files.values() {
                let mut remaining = file.size();
                for leaf in &file.leaves {
                    if leaf.id == id {
                        uses.push((file.profile, *leaf, remaining));
                    }
                    remaining -= leaf.size;
                }
            }
            let (_, leaf, _) = uses.first().ok_or(Error::BadMessage)?;
            if leaf.size == 0 {
                return Err(Error::BadMessage);
            }
            let end = offset
                .checked_add(leaf.size as usize)
                .filter(|&end| end <= bytes.len())
                .ok_or(Error::BadMessage)?;
            for (profile, leaf, remaining) in uses {
                verify_chunk(profile, &leaf, &bytes[offset..end], remaining)?;
            }
            self.service.auth.authorize(
                handle,
                Operation::Upload,
                object,
                (end - offset) as u64,
            )?;
            upload.stage.put(Scheme::Blake3V1, &bytes[offset..end])?;
            offset = end;
        }
        if offset != bytes.len() {
            return Err(Error::BadMessage);
        }
        Ok(Vec::new())
    }
}

fn verify_chunk(
    profile: crate::Profile,
    leaf: &uxp_store::file::Child,
    bytes: &[u8],
    remaining: u64,
) -> Result<()> {
    if bytes.len() as u64 != leaf.size
        || uxp_store::hash(bytes) != leaf.id
        || !uxp_store::chunker::is_canonical_cut(profile, bytes, remaining)
    {
        Err(Error::BadMessage)
    } else {
        Ok(())
    }
}
fn possession(
    file: &graph::File,
    get: impl Fn(Address) -> Result<Option<Vec<u8>>>,
) -> Result<Vec<u8>> {
    let mut bits = (file.leaves.len() as u32).to_le_bytes().to_vec();
    bits.resize(4 + file.leaves.len().div_ceil(8), 0);
    let mut remaining = file.size();
    for (i, leaf) in file.leaves.iter().enumerate() {
        if leaf.size == 0 {
            bits[4 + i / 8] |= 1 << (i % 8);
        } else if let Some(bytes) = get(graph::chunk(leaf.id))? {
            verify_chunk(file.profile, leaf, &bytes, remaining)?;
            bits[4 + i / 8] |= 1 << (i % 8);
        }
        remaining -= leaf.size;
    }
    Ok(bits)
}
fn validate_possession(bits: &[u8], count: usize) -> Result<&[u8]> {
    if bits.len() != 4 + count.div_ceil(8)
        || u32::from_le_bytes(bits[..4].try_into().unwrap()) as usize != count
        || (count % 8 != 0 && bits.last().unwrap() >> (count % 8) != 0)
    {
        Err(Error::BadMessage)
    } else {
        Ok(bits)
    }
}
fn bits_complete(bits: &[u8], count: usize) -> bool {
    (0..count).all(|i| bits[4 + i / 8] & (1 << (i % 8)) != 0)
}
fn complete(graph: &Graph, get: impl Fn(Address) -> Result<Option<Vec<u8>>>) -> Result<bool> {
    if !graph.missing.is_empty() {
        return Ok(false);
    }
    for file in graph.files.values() {
        if !bits_complete(&possession(file, &get)?, file.leaves.len()) {
            return Ok(false);
        }
    }
    Ok(true)
}
fn batch(id: Digest, bytes: Vec<u8>) -> V {
    map([
        (1, V::Array(vec![V::Bytes(id.to_vec())])),
        (2, V::Uint(0)),
        (3, V::Uint(bytes.len() as u64)),
        (4, V::Bytes(bytes)),
    ])
}
fn decode_batch(codec: u64, bytes: &[u8], size: usize) -> Result<Vec<u8>> {
    match codec {
        0 if bytes.len() == size => Ok(bytes.to_vec()),
        1 => {
            // Require exactly one frame and bound the decompression window/output.
            if zstd::zstd_safe::find_frame_compressed_size(bytes).map_err(|_| Error::BadMessage)?
                != bytes.len()
            {
                return Err(Error::BadMessage);
            }
            let mut decoder = zstd::bulk::Decompressor::new().map_err(|_| Error::Storage)?;
            decoder
                .set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(22))
                .map_err(|_| Error::Storage)?;
            let out = decoder
                .decompress(bytes, size)
                .map_err(|_| Error::BadMessage)?;
            if out.len() != size {
                return Err(Error::BadMessage);
            }
            Ok(out)
        }
        _ => Err(Error::BadMessage),
    }
}
