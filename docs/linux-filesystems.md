# Linux filesystem frontends

Enable `distd_client`'s optional `fuse` feature and call `mount::mount` with an
already authenticated `LazyRevision`, an empty mount directory and shared
`Statistics`. Call it from a live multithreaded Tokio runtime. Keep the returned
session alive; call `umount_and_join` for explicit teardown. The mount owns its
immutable generation pin. Direct mounts expose the manifest tree (a single-file
artifact is named `content`). Mounts are read-only, nodev and nosuid and do not
switch the persistent current generation.

Cold reads use the bounded authenticated lazy reader. On open, completely
resident files up to 16 MiB can be copied into sealed, verified memfds. The mount
negotiates `FUSE_PASSTHROUGH` and `max_stack_depth=1`, registers each backing FD
through the pinned fuser API, and returns its registered backing ID in OPEN.
The same inode reuses its ID until its last handle closes, when the registration
is released. At most 1024 handles and 64 MiB of backing snapshots are retained.
Unsupported kernels or denied registration fall back to lazy reads. Integrity
failures return EIO. A descriptor alone never implies kernel passthrough.

`mount::mount_composefs` orchestrates a read-only EROFS metadata mount, a verified
lazy FUSE CAS data mount, and an OverlayFS view using `lowerdir=image::data`.
The double separator hides CAS shard directories from the visible namespace.
The data layer retains the same generation pin and validates chunks before
returning bytes, so the path needs no eager mutable whole-file cache. Explicit
unmount tears down the overlay before its lower layers. It requires EROFS,
OverlayFS data-only layers, FUSE, `mount`/`umount`, and mount privileges.
Use a private mount namespace for applications that should not expose mounts
outside their process tree. These helpers do not alter the host root filesystem.

The sibling Snix workspace separately exposes `NativeGeneration::serve_virtiofs`
with its `vm` feature, using the existing pinned Snix frontend and the exact
`Arc<dyn ChunkStore>` reader type that frontend requires.

## Validation status

Core regressions cover same-size corruption, bounded fetched cache eviction and
the data-only separator. Linux compile and kernel mount checks are separate
required gates. No new initrd boot is claimed by these APIs.

Protocol references: [OverlayFS data-only layers](https://docs.kernel.org/filesystems/overlayfs.html),
[FUSE passthrough](https://docs.kernel.org/filesystems/fuse/fuse-passthrough.html),
[fuser 0.17](https://docs.rs/fuser/0.17.0/fuser/).
