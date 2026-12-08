# Shared persistent store

`distd_store` is an activation-independent, single-owner CAS. Multiple adapters
share one `Store` in a process. An OS lock rejects a second owner of the same
directory. Its redb database uses a 32 MiB page cache and atomic transactions.

## Identities and compatibility

The existing distd wire protocol, chunker, signed statements and persisted
objects keep their original identities. New content uses explicitly typed
addresses: `blake3-v1`, `distd-tree-v1`, `uxp-file-node-v1` and
`uxp-dir-node-v1`. A plain chunk digest is never interpreted as a legacy tree
digest. Typed aliases share one physical plain-BLAKE3 payload without sharing
authorization. File plans contain separate flat BLAKE3 and canonical UXP CID fields.

Canonical `cdc-v1` and `fixed64k-v1` chunking and UXP node validation come from
the source snapshot in `vendor/uxp-store`, whose provenance records the exact
upstream revision. Its original content-identity conformance vectors are run
locally. Snix directory metadata remains independent of UXP names and mtimes.

## Storage lifetime

`Store::stage` creates an upload scope. `Stage::ingest` streams data through a
1 MiB window, batches `redb` commits per 16 MiB window (`Stage::put_many` /
`Stage::put_addressed`), stores small objects (`< 64 KiB`) inline in
`store-v1.redb` and larger chunks (`>= 64 KiB`) in immutable `0400` sharded
files under `<root>/blobs/<2-hex>/<blake3>`, and returns a file plan.
`Stage::reference` supports metadata-only lazy generations. `Stage::publish`
atomically publishes immutable references and switches the named namespace.
Publication never activates files on the host filesystem.

Published generations are retained by default. `Store::retain(id, false)` makes
a superseded generation eligible for collection; current namespace roots and
live `Generation` reader/mount handles still protect it. GC is transactional
across `redb` records, sharded `blobs/`, and materialized whole-file
`passthrough/` backings, considering all consumers, uploads and durable
generation dependencies. A normal upload drop aborts staging.
After a process crash, `uploads` lists interrupted scopes for explicit recovery
or `abandon_upload`; they are conservatively retained until abandoned.

Every read checks reachability before consulting the cache, then verifies the
stored content digest. This is a local scope boundary, not network
authorization. Protocol adapters must still check publisher admission or UXP
capabilities. `materialize` creates a private verified copy, so mutable clients
cannot change CAS bytes through hard links.

## Transport-agnostic lazy hydration & mounts

`distd_store::lazy` provides `ChunkFetcher`, `LazyLimits` (four concurrent
transfers and 64 single-flight coalescing stripes by default), `LazyTraffic`,
and `LazyFile`. Protocol adapters (`distd_client`'s DSWP `LazyRevision`, a
`UXP-STORE` `GET` client, or Snix) supply a `ChunkFetcher` while sharing
binary-searched 4 MiB range reads, persistent `Generation` verification/caching,
and verified on-disk `FUSE_PASSTHROUGH` backing files (`Generation::passthrough_backing`)
with automatic sealed-`memfd` fallback inside nested `OverlayFS` containers.

`distd_core::composefs::build_composefs_erofs_from_entries` generalizes EROFS v1
metadata generation over `ComposefsEntry` (`Directory`, `File`, `Symlink` with
optional per-entry `mtime`), and `distd_store::mount` (`MountTree`, including
`MountTree::from_uxp_directory`) provides transport-independent read-only FUSE
passthrough and `OverlayFS(image::data)` mounts behind `distd_store/fuse`.

`distd_store::client_store::ClientStore` and `distd_store::server_storage::ServerStorage`
replace the retired legacy `FsStorage` engine on `distd_client`,
`AuthenticatedSession`, and `distd_server` (`DISTD_STORAGE=store` / `"fs"`).

## Revision-bound lazy client

`AuthenticatedSession::accept_lazy` authenticates current metadata, records the
normal durable rollback watermark, saves a private admission record, and
publishes a payload-free generation. `resume_lazy` restores a retained exact
generation after restart and rechecks publisher trust and its signature.

`LazyRevision::open_file` prepares a `distd_store::lazy::LazyFile` backed by a
DSWP `ChunkFetcher`. Warm reads still require a valid admitted handle.

Reads from accepted A request A's explicit version even after accepting B.
They compare the returned manifest to the exact admitted response; they do not
propose A as a new release or lower the watermark. The V1 protocol still sends
a manifest and possession bitfield for each miss, so their wire/decoding cost
remains, although tree and signature verification is not repeated per chunk.

## Validation and remaining integration

`cargo test -p distd_store -p uxp-store` covers large legacy/plain digest
separation, canonical chunking, UXP conformance vectors, persistent scoped
reads, restart, upload cancellation, current/reader pins and GC.
The distd-snix QUIC suite adds cold A, advance B, uncached reads from A,
restart, coalescing and failure/retry acceptance tests.

## UXP STORE service boundary

`distd_store::uxp::Service` implements HAVE, GET and staged PUT. It checks typed
reachability, canonical node trees and chunk boundaries, bounded deterministic
CBOR, continuation offsets, possession fields and independent bounded zstd
frames. GET is drained one chunk at a time. PUT requires offer/ready, data,
explicit end and sender FIN. Only a subsequent authorized `commit` switches a
namespace. Unknown fields, malformed selectors, truncated streams and revoked
handles fail closed. Upload scopes never consult unrelated global possession.
Tests also grant access to a directory whose generation contains a private
sibling: a warm sibling remains unreadable, and revocation stops an in-progress
download before its next chunk.

The caller must supply an `Authorizer` tied to its authenticated session;
there is no default grant. It must check store/read/write capability operations,
expiry, revocation, quotas and full subtree scope on each call. Commit must also
check CREATE/WSTAT destination authority and sealing. `uxp::transport::serve`
adapts one already-authenticated request stream with negotiated `mms`; it does
not implement HELLO, ATTACH, TLS or capability-token cryptography. Those owning
UXP crates are still stubs in the source checkout.

The native Snix backend is implemented in the sibling distd-snix workspace and
has real QUIC lazy-read/restart tests. The optional Linux client `fuse` feature
adds read-only mounts and backing-FD registration, described in
[Linux filesystems](linux-filesystems.md). A deployed UXP listener still needs
the caller's authenticated session/capability layer.

## Native file integrity

`Generation::passthrough_backing` returns a verified read-only (`0400`) on-disk
file descriptor suitable for kernel `FUSE_PASSTHROUGH` across files of any size:
single-chunk external blobs (`>= 64 KiB`) reuse their verified shard under
`<root>/blobs/<2-hex>/<blake3>`, while multi-chunk files materialize a verified
whole-file backing under `<root>/passthrough/<2-hex>/<plan_id>` indexed by flat
BLAKE3 digest in `passthrough-v1` and reclaimed transactionally by `Store::collect()`.
Same-size tampering is detected by BLAKE3 verification before registration and
fails closed with `EIO`. When the store root itself sits on a stacked container
filesystem (`OverlayFS` with `s_stack_depth >= 1`) that Linux rejects for
`FUSE_DEV_IOC_BACKING_OPEN`, `distd_store::mount` automatically falls back to a
sealed depth-0 Linux `memfd`.
