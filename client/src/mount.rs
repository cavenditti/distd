//! Read-only Linux FUSE mount of a previously authenticated lazy revision.
//! The mount owns a generation pin. Passthrough is optional and only uses sealed
//! verified snapshots; failure to negotiate/register falls back to lazy reads.
use crate::lazy::{LazyFile, LazyRevision};
use distd_core::item::EntryKind;
use fuser::*;
use std::{
    collections::BTreeMap,
    ffi::OsStr,
    io,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, UNIX_EPOCH},
};

const TTL: Duration = Duration::from_secs(3600);
const MAX_HANDLES: usize = 1024;
const SNAPSHOT_BUDGET: u64 = 64 * 1024 * 1024;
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
    fn new(ino: u64, parent: u64, kind: FileType, perm: u16, size: u64) -> Self {
        Self {
            attr: FileAttr {
                ino: INodeNo(ino),
                size,
                blocks: size.div_ceil(512),
                atime: UNIX_EPOCH,
                mtime: UNIX_EPOCH,
                ctime: UNIX_EPOCH,
                crtime: UNIX_EPOCH,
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
struct Backing {
    id: Arc<BackingId>,
    size: u64,
    opens: usize,
}
#[derive(Default)]
struct Handles {
    next: u64,
    open: BTreeMap<u64, (u64, bool)>,
    backing: BTreeMap<u64, Backing>,
    bytes: u64,
}
struct RevisionFs {
    _revision: LazyRevision,
    entries: Vec<Entry>,
    runtime: tokio::runtime::Handle,
    passthrough: bool,
    handles: Mutex<Handles>,
    stats: Arc<Statistics>,
}
impl RevisionFs {
    fn new(revision: LazyRevision, stats: Arc<Statistics>, cas: bool) -> io::Result<Self> {
        let mut entries = vec![Entry::new(1, 1, FileType::Directory, 0o555, 0)];
        let mut paths = BTreeMap::from([(String::new(), 1u64)]);
        let files: Vec<_> = if revision.item().manifest.entries.is_empty() {
            vec![("content".to_owned(), EntryKind::Regular, None)]
        } else {
            revision
                .item()
                .manifest
                .entries
                .iter()
                .map(|e| {
                    (
                        e.relative_path.clone(),
                        e.kind.clone(),
                        Some(e.relative_path.clone()),
                    )
                })
                .collect()
        };
        let mut cas_paths = std::collections::BTreeSet::new();
        for (mut path, kind, source) in files {
            if cas {
                if matches!(kind, EntryKind::Symlink { .. }) {
                    continue;
                }
                let item = revision.item();
                let chunks = source
                    .as_ref()
                    .map(|name| {
                        let entry = item
                            .manifest
                            .entries
                            .iter()
                            .find(|e| &e.relative_path == name)
                            .unwrap();
                        &item.chunks[entry.chunk_range.0 as usize..entry.chunk_range.1 as usize]
                    })
                    .unwrap_or(&item.chunks);
                let hash = distd_core::chunk_storage::fs_storage::FsStorage::file_blob_hash(chunks)
                    .map_err(io::Error::other)?;
                path =
                    distd_core::chunk_storage::fs_storage::FsStorage::cas_blob_relative_path(&hash)
                        .to_string_lossy()
                        .into_owned();
                if !cas_paths.insert(path.clone()) {
                    continue;
                }
            }
            let components: Vec<_> = path.split('/').collect();
            let mut parent = 1;
            let mut prefix = String::new();
            for component in &components[..components.len() - 1] {
                if !prefix.is_empty() {
                    prefix.push('/');
                }
                prefix.push_str(component);
                parent = if let Some(ino) = paths.get(&prefix) {
                    *ino
                } else {
                    let ino = entries.len() as u64 + 1;
                    entries[(parent - 1) as usize]
                        .children
                        .insert((*component).to_owned(), ino);
                    entries.push(Entry::new(ino, parent, FileType::Directory, 0o555, 0));
                    paths.insert(prefix.clone(), ino);
                    ino
                };
            }
            let ino = entries.len() as u64 + 1;
            let file = if matches!(kind, EntryKind::Symlink { .. }) {
                None
            } else {
                Some(revision.open_file(source.as_deref())?)
            };
            let size = file.as_ref().map_or_else(
                || kind.symlink_target().unwrap_or("").len() as u64,
                LazyFile::len,
            );
            let mut entry = Entry::new(
                ino,
                parent,
                if file.is_some() {
                    FileType::RegularFile
                } else {
                    FileType::Symlink
                },
                kind.permissions(),
                size,
            );
            entry.file = file;
            entry.link = kind.symlink_target().map(str::to_owned);
            entries[(parent - 1) as usize]
                .children
                .insert(components.last().unwrap().to_string(), ino);
            entries.push(entry);
        }
        Ok(Self {
            _revision: revision,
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
impl Filesystem for RevisionFs {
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
        if self.passthrough
            && !state.backing.contains_key(&ino.0)
            && state.bytes + file.len() <= SNAPSHOT_BUDGET
        {
            match file.resident_snapshot() {
                Ok(Some(snapshot)) => {
                    if let Ok(id) = reply.open_backing(snapshot) {
                        state.bytes += file.len();
                        state.backing.insert(
                            ino.0,
                            Backing {
                                id: Arc::new(id),
                                size: file.len(),
                                opens: 0,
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
            let backing = state.backing.get_mut(&ino).unwrap();
            backing.opens -= 1;
            if backing.opens == 0 {
                state.bytes -= state.backing.remove(&ino).unwrap().size;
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

/// Mount without changing any current namespace. Dropping the returned session
/// unmounts and releases reader pins and all registered backing IDs.
pub fn mount(
    revision: LazyRevision,
    mountpoint: impl AsRef<Path>,
    stats: Arc<Statistics>,
) -> io::Result<BackgroundSession> {
    mount_projection(revision, mountpoint.as_ref(), stats, false)
}

fn mount_projection(
    revision: LazyRevision,
    mountpoint: &Path,
    stats: Arc<Statistics>,
    cas: bool,
) -> io::Result<BackgroundSession> {
    let fs = RevisionFs::new(revision, stats, cas)?;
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

/// Composefs mount lifetime. The hidden data layer is the same verified lazy FUSE
/// revision, so it needs neither mutable hard links nor eager hydration.
pub struct ComposefsMount {
    mountpoint: std::path::PathBuf,
    work: std::path::PathBuf,
    data: Option<BackgroundSession>,
    overlay_mounted: bool,
    image_mounted: bool,
}
fn command(program: &str, args: &[&std::ffi::OsStr]) -> io::Result<()> {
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
fn checked_path(path: &Path) -> io::Result<std::path::PathBuf> {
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
    revision: LazyRevision,
    mountpoint: impl AsRef<Path>,
    work_parent: impl AsRef<Path>,
    stats: Arc<Statistics>,
) -> io::Result<ComposefsMount> {
    use std::ffi::OsStr;
    let mountpoint = checked_path(mountpoint.as_ref())?;
    if std::fs::read_dir(&mountpoint)?.next().is_some() {
        return Err(io::Error::other("mountpoint must be empty"));
    }
    let work =
        checked_path(work_parent.as_ref())?.join(format!("distd-mount-{}", uuid::Uuid::new_v4()));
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
    let (bytes, _) =
        distd_core::composefs::build_composefs_erofs(revision.item(), &Default::default())
            .map_err(io::Error::other)?;
    let image = mounted.work.join("metadata.erofs");
    std::fs::write(&image, bytes)?;
    mounted.data = Some(mount_projection(
        revision,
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
