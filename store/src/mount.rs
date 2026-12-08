//! Transport-agnostic read-only FUSE and `composefs` (`EROFS` + `OverlayFS`) mount
//! projections over verified [`LazyFile`] trees.
//!
//! Both `distd` (`Item` manifests) and `UXP-STORE` (`UxpDirNodeV1` directory trees)
//! build a [`MountTree`] and share the exact same kernel `FUSE_PASSTHROUGH` over
//! verified on-disk CAS blobs (with automatic sealed-`memfd` fallback inside nested
//! `OverlayFS` containers) and `OverlayFS(image::data)` mount orchestration.

use crate::{
    lazy::{ChunkFetcher, LazyFile, LazyLimits, LazyTraffic},
    Address, ChunkRef, Digest, Generation, Scheme,
};
use distd_core::{
    composefs::{build_composefs_erofs_from_entries, ComposefsEntry, ComposefsOptions},
    hash::Hash,
};
use std::{collections::BTreeMap, io, sync::Arc};

/// Single entry in a transport-independent [`MountTree`].
#[derive(Clone)]
pub enum MountNode {
    Directory {
        relative_path: String,
        mtime_sec: Option<u64>,
    },
    File {
        relative_path: String,
        blob_hash: Digest,
        executable: bool,
        mtime_sec: Option<u64>,
        file: LazyFile,
    },
    Symlink {
        relative_path: String,
        target: String,
        mtime_sec: Option<u64>,
    },
}

impl MountNode {
    #[must_use]
    pub fn to_composefs_entry(&self) -> ComposefsEntry {
        match self {
            Self::Directory {
                relative_path,
                mtime_sec,
            } => ComposefsEntry::Directory {
                relative_path: relative_path.clone(),
                mtime_sec: *mtime_sec,
            },
            Self::File {
                relative_path,
                blob_hash,
                executable,
                mtime_sec,
                file,
            } => ComposefsEntry::File {
                relative_path: relative_path.clone(),
                size: file.len(),
                blob_hash: Hash::from(*blob_hash),
                executable: *executable,
                mtime_sec: *mtime_sec,
            },
            Self::Symlink {
                relative_path,
                target,
                mtime_sec,
            } => ComposefsEntry::Symlink {
                relative_path: relative_path.clone(),
                target: target.clone(),
                mtime_sec: *mtime_sec,
            },
        }
    }
}

/// Verified directory projection ready to be rendered to `composefs` EROFS or
/// mounted via FUSE / `OverlayFS`.
#[derive(Clone)]
pub struct MountTree {
    /// Pin keeping the backing [`Generation`] alive for the mount's lifetime.
    pub generation: Generation,
    /// Deterministic root digest used to derive the EROFS volume UUID.
    pub root_digest: Digest,
    /// Ordered entries inside the projected root directory.
    pub nodes: Vec<MountNode>,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

impl MountTree {
    /// Build a deterministic `composefs` EROFS v1 metadata image for this tree.
    pub fn build_composefs_erofs(&self, options: &ComposefsOptions) -> io::Result<Vec<u8>> {
        let root_hash = Hash::from(self.root_digest);
        let entries = self.nodes.iter().map(MountNode::to_composefs_entry);
        let (bytes, _) = build_composefs_erofs_from_entries(&root_hash, entries, options)
            .map_err(io::Error::other)?;
        Ok(bytes)
    }

    /// Construct a [`MountTree`] directly from a verified `UXP-STORE` directory root
    /// (`UxpDirNodeV1`) whose metadata closure (`UxpDirNodeV1` + `UxpFileNodeV1`) is
    /// resident in `generation`. Payload chunks (`Blake3V1`) may be absent and fetched
    /// lazily on read through `fetcher`.
    pub fn from_uxp_directory(
        generation: Generation,
        root_cid: Digest,
        fetcher: Arc<dyn ChunkFetcher>,
        limits: Arc<LazyLimits>,
        traffic: Arc<LazyTraffic>,
    ) -> io::Result<Self> {
        let mut nodes = Vec::new();
        let mut file_cache: BTreeMap<Digest, Vec<ChunkRef>> = BTreeMap::new();
        walk_uxp_dir(
            &generation,
            root_cid,
            "",
            0,
            &fetcher,
            &limits,
            &traffic,
            &mut file_cache,
            &mut nodes,
        )?;
        Ok(Self {
            generation,
            root_digest: root_cid,
            nodes,
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn walk_uxp_dir(
    generation: &Generation,
    dir_cid: Digest,
    prefix: &str,
    depth: usize,
    fetcher: &Arc<dyn ChunkFetcher>,
    limits: &Arc<LazyLimits>,
    traffic: &Arc<LazyTraffic>,
    file_cache: &mut BTreeMap<Digest, Vec<ChunkRef>>,
    out: &mut Vec<MountNode>,
) -> io::Result<()> {
    if depth > 128 {
        return Err(invalid("UXP directory tree exceeds maximum mount depth"));
    }
    let mut entries = Vec::new();
    collect_uxp_dir_entries(
        generation,
        &uxp_store::dir::Expected::root(dir_cid),
        &mut entries,
    )?;
    if entries.is_empty() && !prefix.is_empty() {
        out.push(MountNode::Directory {
            relative_path: prefix.to_owned(),
            mtime_sec: None,
        });
        return Ok(());
    }
    for entry in entries {
        let rel = if prefix.is_empty() {
            entry.name.clone()
        } else {
            format!("{prefix}/{}", entry.name)
        };
        match entry.kind {
            uxp_store::dir::Kind::Directory { cid } => {
                out.push(MountNode::Directory {
                    relative_path: rel.clone(),
                    mtime_sec: Some(entry.mtime),
                });
                walk_uxp_dir(
                    generation,
                    cid,
                    &rel,
                    depth + 1,
                    fetcher,
                    limits,
                    traffic,
                    file_cache,
                    out,
                )?;
            }
            uxp_store::dir::Kind::Symlink { target } => {
                out.push(MountNode::Symlink {
                    relative_path: rel,
                    target,
                    mtime_sec: Some(entry.mtime),
                });
            }
            uxp_store::dir::Kind::File {
                cid,
                size,
                executable,
            } => {
                let chunks = if let Some(cached) = file_cache.get(&cid) {
                    cached.clone()
                } else {
                    let resolved = load_uxp_file_chunks(generation, cid, size)?;
                    file_cache.insert(cid, resolved.clone());
                    resolved
                };
                let lazy = LazyFile::new(
                    generation.clone(),
                    fetcher.clone(),
                    limits.clone(),
                    traffic.clone(),
                    chunks,
                )?;
                if lazy.len() != size {
                    return Err(invalid("UXP file tree size does not match directory entry"));
                }
                out.push(MountNode::File {
                    relative_path: rel,
                    blob_hash: cid,
                    executable,
                    mtime_sec: Some(entry.mtime),
                    file: lazy,
                });
            }
        }
    }
    Ok(())
}

fn collect_uxp_dir_entries(
    generation: &Generation,
    expected: &uxp_store::dir::Expected<'_>,
    out: &mut Vec<uxp_store::dir::Entry>,
) -> io::Result<()> {
    let bytes = generation
        .read(Address {
            scheme: Scheme::UxpDirNodeV1,
            digest: expected.id,
        })?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing UXP directory node"))?;
    let node = uxp_store::dir::DirNode::verify(&bytes, expected)
        .map_err(|e| invalid(&format!("invalid UXP directory node: {e}")))?;
    match &node.items {
        uxp_store::dir::Items::Entries(entries) => out.extend(entries.iter().cloned()),
        uxp_store::dir::Items::Children(children) => {
            for i in 0..children.len() {
                let child = node.expected_child(expected, i);
                collect_uxp_dir_entries(generation, &child, out)?;
            }
        }
    }
    Ok(())
}

fn load_uxp_file_chunks(
    generation: &Generation,
    file_cid: Digest,
    expected_size: u64,
) -> io::Result<Vec<ChunkRef>> {
    let mut nodes: BTreeMap<Digest, Vec<u8>> = BTreeMap::new();
    let mut queue = std::collections::VecDeque::from([uxp_store::file::Expected::root(
        file_cid,
        Some(expected_size),
    )]);
    while let Some(expected) = queue.pop_front() {
        if nodes.contains_key(&expected.id) {
            continue;
        }
        let bytes = generation
            .read(Address {
                scheme: Scheme::UxpFileNodeV1,
                digest: expected.id,
            })?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing UXP file node"))?;
        let node = uxp_store::file::FileNode::verify(&bytes, &expected)
            .map_err(|e| invalid(&format!("invalid UXP file node: {e}")))?;
        if node.height > 0 {
            for i in 0..node.children.len() {
                queue.push_back(node.expected_child(&expected, i));
            }
        }
        nodes.insert(expected.id, bytes);
    }
    let leaves = uxp_store::file::verify_tree(file_cid, Some(expected_size), |id| {
        nodes.get(id).map(Vec::as_slice)
    })
    .map_err(|e| invalid(&format!("incomplete UXP file tree: {e}")))?;
    Ok(leaves
        .into_iter()
        .map(|leaf| ChunkRef {
            address: Address {
                scheme: Scheme::Blake3V1,
                digest: leaf.id,
            },
            size: leaf.size,
        })
        .collect())
}

#[cfg(all(target_os = "linux", feature = "fuse"))]
mod linux {
    use super::*;
    use distd_core::chunk_storage::cas_blob_relative_path;
    use fuser::*;
    use std::{
        collections::BTreeSet,
        ffi::OsStr,
        path::{Path, PathBuf},
        sync::Mutex,
        time::{Duration, UNIX_EPOCH},
    };

    const TTL: Duration = Duration::from_secs(3600);
    const MAX_HANDLES: usize = 4096;
    /// Maximum idle cached on-disk kernel `BackingId` registrations retained across `close()`.
    /// On-disk backings consume zero anonymous RAM (only kernel VFS page cache).
    const MAX_CACHED_DISK_BACKINGS: usize = 4096;
    /// Anonymous RAM budget used ONLY when the store root itself sits on a stacked
    /// container `OverlayFS` and falls back to sealed `memfd` registration.
    const MEMFD_FALLBACK_BUDGET: u64 = 256 * 1024 * 1024;

    #[derive(Default)]
    pub struct Statistics {
        pub registered: std::sync::atomic::AtomicU64,
        pub lazy_reads: std::sync::atomic::AtomicU64,
    }

    struct Entry {
        attr: FileAttr,
        parent: u64,
        children: BTreeMap<String, u64>,
        file: Option<LazyFile>,
        link: Option<String>,
    }

    impl Entry {
        fn new(
            ino: u64,
            parent: u64,
            kind: FileType,
            perm: u16,
            size: u64,
            mtime_sec: u64,
        ) -> Self {
            let ts = UNIX_EPOCH + Duration::from_secs(mtime_sec);
            Self {
                attr: FileAttr {
                    ino: INodeNo(ino),
                    size,
                    blocks: size.div_ceil(512),
                    atime: ts,
                    mtime: ts,
                    ctime: ts,
                    crtime: ts,
                    kind,
                    perm,
                    nlink: if kind == FileType::Directory { 2 } else { 1 },
                    uid: 0,
                    gid: 0,
                    rdev: 0,
                    flags: 0,
                    blksize: 4096,
                },
                parent,
                children: BTreeMap::new(),
                file: None,
                link: None,
            }
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum BackingKind {
        Disk,
        Memfd,
    }

    struct Backing {
        id: Arc<BackingId>,
        size: u64,
        opens: usize,
        kind: BackingKind,
    }

    #[derive(Default)]
    struct Handles {
        next: u64,
        open: BTreeMap<u64, (u64, bool)>,
        backing: BTreeMap<u64, Backing>,
        disk_backings: usize,
        memfd_bytes: u64,
    }

    impl Handles {
        fn evict_one_idle_disk_backing(&mut self) {
            if self.disk_backings < MAX_CACHED_DISK_BACKINGS {
                return;
            }
            if let Some(idle_ino) = self
                .backing
                .iter()
                .find(|(_, b)| b.opens == 0 && b.kind == BackingKind::Disk)
                .map(|(&ino, _)| ino)
            {
                self.backing.remove(&idle_ino);
                self.disk_backings -= 1;
            }
        }
    }

    struct TreeFs {
        _generation: crate::Generation,
        entries: Vec<Entry>,
        runtime: tokio::runtime::Handle,
        passthrough: bool,
        handles: Mutex<Handles>,
        stats: Arc<Statistics>,
    }

    impl TreeFs {
        fn new(tree: MountTree, stats: Arc<Statistics>, cas: bool) -> io::Result<Self> {
            let mut entries = vec![Entry::new(1, 1, FileType::Directory, 0o555, 0, 0)];
            let mut paths = BTreeMap::from([(String::new(), 1u64)]);
            let mut cas_paths = BTreeSet::new();

            let ensure_dir_chain =
                |dir_path: &str,
                 mtime_opt: Option<u64>,
                 entries: &mut Vec<Entry>,
                 paths: &mut BTreeMap<String, u64>| {
                    let mut parent = 1u64;
                    let mut prefix = String::new();
                    for component in dir_path.split('/').filter(|c| !c.is_empty()) {
                        if !prefix.is_empty() {
                            prefix.push('/');
                        }
                        prefix.push_str(component);
                        parent = if let Some(&ino) = paths.get(&prefix) {
                            ino
                        } else {
                            let ino = entries.len() as u64 + 1;
                            entries[(parent - 1) as usize]
                                .children
                                .insert(component.to_owned(), ino);
                            entries[(parent - 1) as usize].attr.nlink += 1;
                            entries.push(Entry::new(ino, parent, FileType::Directory, 0o555, 0, 0));
                            paths.insert(prefix.clone(), ino);
                            ino
                        };
                    }
                    if let Some(m) = mtime_opt {
                        let ts = UNIX_EPOCH + Duration::from_secs(m);
                        let e = &mut entries[(parent - 1) as usize];
                        e.attr.mtime = ts;
                        e.attr.atime = ts;
                        e.attr.ctime = ts;
                    }
                    parent
                };

            for node in tree.nodes {
                match node {
                    MountNode::Directory {
                        relative_path,
                        mtime_sec,
                    } => {
                        if !cas {
                            ensure_dir_chain(&relative_path, mtime_sec, &mut entries, &mut paths);
                        }
                    }
                    MountNode::Symlink {
                        relative_path,
                        target,
                        mtime_sec,
                    } => {
                        if cas {
                            continue;
                        }
                        let (parent_dir, name) = match relative_path.rsplit_once('/') {
                            Some((dir, name)) => (dir, name),
                            None => ("", relative_path.as_str()),
                        };
                        let parent = ensure_dir_chain(parent_dir, None, &mut entries, &mut paths);
                        let ino = entries.len() as u64 + 1;
                        let mut entry = Entry::new(
                            ino,
                            parent,
                            FileType::Symlink,
                            0o777,
                            target.len() as u64,
                            mtime_sec.unwrap_or(0),
                        );
                        entry.link = Some(target);
                        entries[(parent - 1) as usize]
                            .children
                            .insert(name.to_owned(), ino);
                        entries.push(entry);
                    }
                    MountNode::File {
                        relative_path,
                        blob_hash,
                        executable,
                        mtime_sec,
                        file,
                    } => {
                        let projected = if cas {
                            let hash = Hash::from(blob_hash);
                            let rel = cas_blob_relative_path(&hash)
                                .to_string_lossy()
                                .replace('\\', "/");
                            if !cas_paths.insert(rel.clone()) {
                                continue;
                            }
                            rel
                        } else {
                            relative_path
                        };
                        let (parent_dir, name) = match projected.rsplit_once('/') {
                            Some((dir, name)) => (dir, name),
                            None => ("", projected.as_str()),
                        };
                        let parent = ensure_dir_chain(parent_dir, None, &mut entries, &mut paths);
                        let ino = entries.len() as u64 + 1;
                        let perm = if executable { 0o555 } else { 0o444 };
                        let mut entry = Entry::new(
                            ino,
                            parent,
                            FileType::RegularFile,
                            perm,
                            file.len(),
                            mtime_sec.unwrap_or(0),
                        );
                        entry.file = Some(file);
                        entries[(parent - 1) as usize]
                            .children
                            .insert(name.to_owned(), ino);
                        entries.push(entry);
                    }
                }
            }

            Ok(Self {
                _generation: tree.generation,
                entries,
                runtime: tokio::runtime::Handle::current(),
                passthrough: false,
                handles: Mutex::default(),
                stats,
            })
        }

        fn entry(&self, ino: INodeNo) -> Option<&Entry> {
            ino.0
                .checked_sub(1)
                .and_then(|n| self.entries.get(n as usize))
        }
    }

    impl Filesystem for TreeFs {
        fn init(&mut self, _: &Request, config: &mut KernelConfig) -> io::Result<()> {
            self.passthrough = config.add_capabilities(InitFlags::FUSE_PASSTHROUGH).is_ok();
            if self.passthrough {
                config
                    .set_max_stack_depth(1)
                    .map_err(|_| io::Error::other("invalid stack depth"))?;
            }
            Ok(())
        }
        fn lookup(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
            match self
                .entry(parent)
                .and_then(|p| name.to_str().and_then(|n| p.children.get(n)))
                .and_then(|ino| self.entry(INodeNo(*ino)))
            {
                Some(entry) => reply.entry(&TTL, &entry.attr, fuser::Generation(0)),
                None => reply.error(Errno::ENOENT),
            }
        }
        fn getattr(&self, _: &Request, ino: INodeNo, _: Option<FileHandle>, reply: ReplyAttr) {
            match self.entry(ino) {
                Some(e) => reply.attr(&TTL, &e.attr),
                None => reply.error(Errno::ENOENT),
            }
        }
        fn readlink(&self, _: &Request, ino: INodeNo, reply: ReplyData) {
            match self.entry(ino).and_then(|e| e.link.as_ref()) {
                Some(link) => reply.data(link.as_bytes()),
                None => reply.error(Errno::EINVAL),
            }
        }
        fn open(&self, _: &Request, ino: INodeNo, flags: OpenFlags, reply: ReplyOpen) {
            if flags.acc_mode() != OpenAccMode::O_RDONLY {
                reply.error(Errno::EROFS);
                return;
            }
            let Some(file) = self.entry(ino).and_then(|e| e.file.as_ref()) else {
                reply.error(Errno::ENOENT);
                return;
            };
            let mut state = self.handles.lock().unwrap();
            if state.open.len() >= MAX_HANDLES || state.next == u64::MAX {
                reply.error(Errno::EMFILE);
                return;
            }
            state.next += 1;
            let handle = state.next;

            if self.passthrough && !state.backing.contains_key(&ino.0) {
                // 1. Primary high-performance path: verified on-disk CAS backing file
                //    (zero RAM copy, no 16 MiB file-size cap, persistent across closes).
                let disk_registered = match file.open_passthrough_backing() {
                    Ok(Some(disk_file)) => match reply.open_backing(disk_file) {
                        Ok(id) => {
                            state.evict_one_idle_disk_backing();
                            state.disk_backings += 1;
                            state.backing.insert(
                                ino.0,
                                Backing {
                                    id: Arc::new(id),
                                    size: file.len(),
                                    opens: 0,
                                    kind: BackingKind::Disk,
                                },
                            );
                            self.stats
                                .registered
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            true
                        }
                        // Host store root sits on a stacked filesystem (e.g. container OverlayFS
                        // with s_stack_depth >= 1); fall back to depth-0 sealed memfd below.
                        Err(_) => false,
                    },
                    Ok(None) => false,
                    Err(_) => {
                        reply.error(Errno::EIO);
                        return;
                    }
                };

                // 2. Fallback for nested container OverlayFS roots: depth-0 sealed memfd.
                if !disk_registered
                    && !state.backing.contains_key(&ino.0)
                    && state.memfd_bytes + file.len() <= MEMFD_FALLBACK_BUDGET
                {
                    match file.resident_snapshot() {
                        Ok(Some(snapshot)) => {
                            if let Ok(id) = reply.open_backing(snapshot) {
                                state.memfd_bytes += file.len();
                                state.backing.insert(
                                    ino.0,
                                    Backing {
                                        id: Arc::new(id),
                                        size: file.len(),
                                        opens: 0,
                                        kind: BackingKind::Memfd,
                                    },
                                );
                                self.stats
                                    .registered
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            }
                        }
                        Ok(None) => {}
                        Err(_) => {
                            reply.error(Errno::EIO);
                            return;
                        }
                    }
                }
            }

            let id = state.backing.get_mut(&ino.0).map(|b| {
                b.opens += 1;
                b.id.clone()
            });
            state.open.insert(handle, (ino.0, id.is_some()));
            if let Some(id) = id {
                reply.opened_passthrough(FileHandle(handle), FopenFlags::empty(), &id);
            } else {
                reply.opened(FileHandle(handle), FopenFlags::FOPEN_DIRECT_IO);
            }
        }
        fn read(
            &self,
            _: &Request,
            ino: INodeNo,
            handle: FileHandle,
            offset: u64,
            size: u32,
            _: OpenFlags,
            _: Option<LockOwner>,
            reply: ReplyData,
        ) {
            if !self
                .handles
                .lock()
                .unwrap()
                .open
                .get(&handle.0)
                .is_some_and(|(n, _)| *n == ino.0)
            {
                reply.error(Errno::EBADF);
                return;
            }
            let Some(file) = self.entry(ino).and_then(|e| e.file.as_ref()) else {
                reply.error(Errno::ENOENT);
                return;
            };
            self.stats
                .lazy_reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            match self.runtime.block_on(file.read_at(offset, size as usize)) {
                Ok(bytes) => reply.data(&bytes),
                Err(_) => reply.error(Errno::EIO),
            }
        }
        fn release(
            &self,
            _: &Request,
            _: INodeNo,
            handle: FileHandle,
            _: OpenFlags,
            _: Option<LockOwner>,
            _: bool,
            reply: ReplyEmpty,
        ) {
            let mut state = self.handles.lock().unwrap();
            if let Some((ino, true)) = state.open.remove(&handle.0) {
                let reclaim_memfd = if let Some(backing) = state.backing.get_mut(&ino) {
                    backing.opens -= 1;
                    backing.opens == 0 && backing.kind == BackingKind::Memfd
                } else {
                    false
                };
                if reclaim_memfd {
                    if let Some(removed) = state.backing.remove(&ino) {
                        state.memfd_bytes -= removed.size;
                    }
                }
            }
            reply.ok();
        }
        fn readdir(
            &self,
            _: &Request,
            ino: INodeNo,
            _: FileHandle,
            offset: u64,
            mut reply: ReplyDirectory,
        ) {
            let Some(entry) = self.entry(ino) else {
                reply.error(Errno::ENOENT);
                return;
            };
            if entry.attr.kind != FileType::Directory {
                reply.error(Errno::ENOTDIR);
                return;
            }
            let special = [(".", ino.0), ("..", entry.parent)];
            let children = special.into_iter().chain(
                entry
                    .children
                    .iter()
                    .map(|(name, ino)| (name.as_str(), *ino)),
            );
            for (i, (name, child)) in children
                .enumerate()
                .skip(usize::try_from(offset).unwrap_or(usize::MAX))
            {
                if reply.add(
                    INodeNo(child),
                    i as u64 + 1,
                    self.entries[(child - 1) as usize].attr.kind,
                    name,
                ) {
                    break;
                }
            }
            reply.ok();
        }
    }

    /// Mount a [`MountTree`] directly as a read-only FUSE filesystem.
    pub fn mount(
        tree: MountTree,
        mountpoint: impl AsRef<Path>,
        stats: Arc<Statistics>,
    ) -> io::Result<BackgroundSession> {
        mount_projection(tree, mountpoint.as_ref(), stats, false)
    }

    /// Mount only the `/<2-hex>/<digest>` CAS data layer for `OverlayFS` `lowerdir=image::data`.
    pub fn mount_cas_layer(
        tree: MountTree,
        mountpoint: impl AsRef<Path>,
        stats: Arc<Statistics>,
    ) -> io::Result<BackgroundSession> {
        mount_projection(tree, mountpoint.as_ref(), stats, true)
    }

    fn mount_projection(
        tree: MountTree,
        mountpoint: &Path,
        stats: Arc<Statistics>,
        cas: bool,
    ) -> io::Result<BackgroundSession> {
        let fs = TreeFs::new(tree, stats, cas)?;
        let mut config = Config::default();
        config.mount_options = vec![
            MountOption::RO,
            MountOption::NoSuid,
            MountOption::NoDev,
            MountOption::DefaultPermissions,
            MountOption::FSName("distd".into()),
        ];
        config.n_threads = Some(4);
        fuser::spawn_mount2(fs, mountpoint, &config)
    }

    /// Composefs mount lifetime (`OverlayFS` over loop-mounted `EROFS` + hidden FUSE CAS layer).
    pub struct ComposefsMount {
        mountpoint: PathBuf,
        work: PathBuf,
        data: Option<BackgroundSession>,
        overlay_mounted: bool,
        image_mounted: bool,
    }

    fn command(program: &str, args: &[&OsStr]) -> io::Result<()> {
        let output = std::process::Command::new(program).args(args).output()?;
        if output.status.success() {
            Ok(())
        } else {
            Err(io::Error::other(format!(
                "{program}: {}",
                String::from_utf8_lossy(&output.stderr)
            )))
        }
    }

    fn checked_path(path: &Path) -> io::Result<PathBuf> {
        let path = path.canonicalize()?;
        use std::os::unix::ffi::OsStrExt;
        if path
            .as_os_str()
            .as_bytes()
            .iter()
            .any(|c| b",:\\\n".contains(c))
        {
            return Err(io::Error::other("mount path contains an option delimiter"));
        }
        Ok(path)
    }

    impl ComposefsMount {
        /// Explicit teardown reports errors and leaves failed mounts intact for retry.
        pub fn unmount(&mut self) -> io::Result<()> {
            if self.overlay_mounted {
                command("umount", &[self.mountpoint.as_os_str()])?;
                self.overlay_mounted = false;
            }
            if self.image_mounted {
                command("umount", &[self.work.join("image").as_os_str()])?;
                self.image_mounted = false;
            }
            if let Some(data) = self.data.take() {
                data.umount_and_join()?;
            }
            if self.work.exists() {
                std::fs::remove_dir_all(&self.work)?;
            }
            Ok(())
        }
    }

    impl Drop for ComposefsMount {
        fn drop(&mut self) {
            if let Err(error) = self.unmount() {
                tracing::warn!(%error, "composefs unmount requires retry");
            }
        }
    }

    /// Requires Linux EROFS, OverlayFS data-only layers, FUSE and mount privileges.
    /// No shell interpolation is used. Existing mountpoints must be empty directories.
    pub fn mount_composefs(
        tree: MountTree,
        mountpoint: impl AsRef<Path>,
        work_parent: impl AsRef<Path>,
        stats: Arc<Statistics>,
    ) -> io::Result<ComposefsMount> {
        let mountpoint = checked_path(mountpoint.as_ref())?;
        if std::fs::read_dir(&mountpoint)?.next().is_some() {
            return Err(io::Error::other("mountpoint must be empty"));
        }
        let work = checked_path(work_parent.as_ref())?
            .join(format!("distd-mount-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&work)?;
        let mut mounted = ComposefsMount {
            mountpoint,
            work,
            data: None,
            overlay_mounted: false,
            image_mounted: false,
        };
        std::fs::create_dir(mounted.work.join("image"))?;
        std::fs::create_dir(mounted.work.join("data"))?;
        let bytes = tree.build_composefs_erofs(&ComposefsOptions::default())?;
        let image = mounted.work.join("metadata.erofs");
        std::fs::write(&image, bytes)?;
        mounted.data = Some(mount_projection(
            tree,
            &mounted.work.join("data"),
            stats,
            true,
        )?);
        command(
            "mount",
            &[
                OsStr::new("-t"),
                OsStr::new("erofs"),
                OsStr::new("-o"),
                OsStr::new("ro,loop,nodev,nosuid"),
                image.as_os_str(),
                mounted.work.join("image").as_os_str(),
            ],
        )?;
        mounted.image_mounted = true;
        let options = format!(
            "ro,nodev,nosuid,metacopy=on,redirect_dir=on,lowerdir={}::{}",
            mounted.work.join("image").display(),
            mounted.work.join("data").display()
        );
        command(
            "mount",
            &[
                OsStr::new("-t"),
                OsStr::new("overlay"),
                OsStr::new("-o"),
                OsStr::new(&options),
                OsStr::new("overlay"),
                mounted.mountpoint.as_os_str(),
            ],
        )?;
        mounted.overlay_mounted = true;
        Ok(mounted)
    }
}

#[cfg(all(target_os = "linux", feature = "fuse"))]
pub use fuser::BackgroundSession;
#[cfg(all(target_os = "linux", feature = "fuse"))]
pub use linux::{mount, mount_cas_layer, mount_composefs, ComposefsMount, Statistics};
