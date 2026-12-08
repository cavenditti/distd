//! Read-only Linux FUSE and `composefs` mounts of an authenticated [`LazyRevision`],
//! delegating kernel passthrough and `OverlayFS` orchestration to [`distd_store::mount`].

use crate::lazy::LazyRevision;
pub use distd_store::mount::{BackgroundSession, ComposefsMount, Statistics};
use std::{io, path::Path, sync::Arc};

/// Mount without changing any current namespace. Dropping the returned session
/// unmounts and releases reader pins and all registered backing IDs.
pub fn mount(
    revision: LazyRevision,
    mountpoint: impl AsRef<Path>,
    stats: Arc<Statistics>,
) -> io::Result<BackgroundSession> {
    let mut tree = revision.mount_tree()?;
    if revision.item().manifest.entries.is_empty() {
        if let Some(distd_store::mount::MountNode::File { relative_path, .. }) =
            tree.nodes.first_mut()
        {
            *relative_path = "content".to_owned();
        }
    }
    distd_store::mount::mount(tree, mountpoint, stats)
}

/// Requires Linux EROFS, OverlayFS data-only layers, FUSE and mount privileges.
/// No shell interpolation is used. Existing mountpoints must be empty directories.
pub fn mount_composefs(
    revision: LazyRevision,
    mountpoint: impl AsRef<Path>,
    work_parent: impl AsRef<Path>,
    stats: Arc<Statistics>,
) -> io::Result<ComposefsMount> {
    let tree = revision.mount_tree()?;
    distd_store::mount::mount_composefs(tree, mountpoint, work_parent, stats)
}
