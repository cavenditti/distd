# Linux filesystem frontends

Enable `distd_store`'s (or `distd_client`'s) optional `fuse` feature to mount
verified lazy trees on Linux. `distd_store::mount` accepts any transport-agnostic
`MountTree` (built either from a `UXP-STORE` `UxpDirNodeV1` directory closure via
`MountTree::from_uxp_directory` or from an authenticated `distd_client`
`LazyRevision::mount_tree`), while `distd_client::mount` keeps its thin
`LazyRevision` convenience wrappers. Call `mount::mount` from a live
multithreaded Tokio runtime with an empty mount directory and shared
`Statistics`. Keep the returned session alive; call `umount_and_join` for
explicit teardown. The mount owns its immutable generation pin. Direct mounts
expose the projected tree (a single-file `distd` artifact is named `content`).
Mounts are read-only, nodev and nosuid and do not switch the persistent current
generation.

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

On 2026-11-05 the isolated aarch64 Linux lab passed both kernel acceptance tests
in `distd-snix/tests/quic/mount.rs`:

- Cold direct FUSE reads fetched only touched content. Warm opens registered
  passthrough backing IDs and kernel reads bypassed the FUSE READ handler.
- EROFS plus OverlayFS mounted successfully, returned the expected bytes, hid
  CAS shard directories and rejected writes. This caught and corrected the
  extended EROFS inode offsets, which an internal encoder/decoder round trip
  alone had not detected.
- Snix virtiofs served cold generation A, accepted B while A stayed mounted,
  read uncached A bytes, survived backend restart, reused its persistent cache,
  fetched another cold region and safely collected A after its pins were gone.

The FUSE/OverlayFS host ran Linux 7.0.0-42-generic; the QEMU TCG probe guest used
the existing pinned Linux 6.18.51 kernel/modules. Passthrough registration was
required, not skipped. Core regressions separately passed same-size corruption,
sealed descriptor immutability, cache eviction and the data-only separator.
This is a tiny read-only test guest, not a self-fetching production initrd.

Reproduce from the Snix workspace with a disposable Linux Docker context and
the existing boot lab's kernel/initrd artifacts:

```sh
DISTD_DOCKER_CONTEXT=<disposable-context> \
DISTD_LAZY_ARTIFACTS=<kernel-initrd-directory> \
  ./scripts/test-filesystem-linux.sh
```

Protocol references: [OverlayFS data-only layers](https://docs.kernel.org/filesystems/overlayfs.html),
[FUSE passthrough](https://docs.kernel.org/filesystems/fuse/fuse-passthrough.html),
[fuser 0.17](https://docs.rs/fuser/0.17.0/fuser/).
