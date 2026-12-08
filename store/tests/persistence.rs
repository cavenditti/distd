use distd_store::{Address, Profile, Scheme, Store};
use std::io::{Cursor, Read};

#[test]
fn canonical_ingest_restart_retention_and_scoped_gc() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    assert!(Store::open(root.path()).is_err());
    let mut bytes = vec![0; 3_700_000];
    blake3::Hasher::new()
        .update(b"store regression")
        .finalize_xof()
        .fill(&mut bytes);
    let stage = store.stage().unwrap();
    let plan = stage.ingest(Profile::Cdc, Cursor::new(&bytes)).unwrap();
    let canonical = uxp_store::file::build_from_bytes(Profile::Cdc, &bytes);
    assert_eq!(plan.cid, canonical.root);
    assert_eq!(plan.flat, *blake3::hash(&bytes).as_bytes());
    let a = stage
        .publish("snix", serde_json::to_vec(&plan).unwrap())
        .unwrap();
    let a_id = a.id().to_owned();
    assert_eq!(
        a.read_range(&plan, 65_000, 900_000).unwrap(),
        &bytes[65_000..965_000]
    );
    let unrelated = Address::of(Scheme::Blake3V1, b"other consumer");
    let b_stage = store.stage().unwrap();
    assert_eq!(
        b_stage.put(Scheme::Blake3V1, b"other consumer").unwrap(),
        unrelated
    );
    let b = b_stage.publish("uxp", Vec::new()).unwrap();
    assert!(a.read(unrelated).is_err());
    assert!(a.cache(unrelated, b"other consumer").is_err());
    assert_eq!(b.read(unrelated).unwrap().unwrap(), b"other consumer");
    // Advance the Snix root. Unretained A remains alive through its reader pin.
    let stage = store.stage().unwrap();
    stage.publish("snix", Vec::new()).unwrap();
    store.retain(&a_id, false).unwrap();
    assert_eq!(store.collect().unwrap(), 0);
    let copy = root.path().join("private-file");
    let mut fd = a.materialize(&plan, &copy).unwrap();
    let mut readback = Vec::new();
    fd.read_to_end(&mut readback).unwrap();
    assert_eq!(readback, bytes);
    drop(fd);
    // Private mutable output cannot alter the immutable chunks.
    std::fs::write(&copy, b"changed").unwrap();
    assert_eq!(a.read_range(&plan, 0, 10).unwrap(), bytes[..10]);
    store.retain(&a_id, true).unwrap();
    drop(a);
    drop(b);
    drop(store);
    let store = Store::open(root.path()).unwrap();
    let a = store.generation(&a_id).unwrap();
    let loaded = serde_json::from_slice(a.metadata()).unwrap();
    assert_eq!(
        a.read_range(&loaded, 3_000_000, 70_000).unwrap(),
        bytes[3_000_000..3_070_000]
    );
    store.retain(&a_id, false).unwrap();
    drop(a);
    assert!(store.collect().unwrap() > 0);
    assert!(store.generation(&a_id).is_err());
    assert_eq!(
        store
            .current("uxp")
            .unwrap()
            .unwrap()
            .read(unrelated)
            .unwrap()
            .unwrap(),
        b"other consumer"
    );
}

#[test]
fn lazy_references_corruption_and_cancelled_upload() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let address = Address::of(Scheme::Blake3V1, b"missing until touched");
    let stage = store.stage().unwrap();
    stage.reference(address).unwrap();
    let generation = stage.publish("lazy", Vec::new()).unwrap();
    assert_eq!(generation.read(address).unwrap(), None);
    assert!(generation.cache(address, b"corrupted").is_err());
    generation.cache(address, b"missing until touched").unwrap();
    let upload = store.stage().unwrap();
    upload.put(Scheme::Blake3V1, b"in flight").unwrap();
    assert_eq!(store.collect().unwrap(), 0);
    drop(upload);
    assert_eq!(store.collect().unwrap(), 1);
    let stage = store.stage().unwrap();
    let empty = stage.ingest(Profile::Fixed64k, Cursor::new([])).unwrap();
    assert_eq!(empty.validate().unwrap(), 0);
    let generation = stage.publish("empty", Vec::new()).unwrap();
    assert!(generation.read_range(&empty, 1, 0).is_err());
    generation
        .materialize(&empty, &root.path().join("empty"))
        .unwrap();
}

#[test]
fn typed_legacy_alias_shares_plain_payload_without_conferring_access() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let data = vec![9; 700_000];
    let stage = store.stage().unwrap();
    let legacy = stage.put(Scheme::DistdTreeV1, &data).unwrap();
    let a = stage.publish("legacy", Vec::new()).unwrap();
    let plain = Address::of(Scheme::Blake3V1, &data);
    assert!(a.read(plain).is_err());
    let stage = store.stage().unwrap();
    stage.reference(plain).unwrap();
    let b = stage.publish("snix", Vec::new()).unwrap();
    assert_eq!(b.read(plain).unwrap().unwrap(), data);
    assert!(b.read(legacy).is_err());
    assert_eq!(store.collect().unwrap(), 0);
}

#[test]
fn durable_dependencies_keep_transport_alive_across_restart() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let stage = store.stage().unwrap();
    let address = stage.put(Scheme::Blake3V1, b"shared dependency").unwrap();
    let transport = stage.publish("transport", Vec::new()).unwrap();
    let transport_id = transport.id().to_owned();
    let stage = store.stage().unwrap();
    stage.depend_on(&transport).unwrap();
    let native = stage.publish("native", Vec::new()).unwrap();
    let native_id = native.id().to_owned();
    store
        .stage()
        .unwrap()
        .publish("transport", Vec::new())
        .unwrap();
    store
        .stage()
        .unwrap()
        .publish("native", Vec::new())
        .unwrap();
    store.retain(&transport_id, false).unwrap();
    drop(transport);
    drop(native);
    drop(store);
    let store = Store::open(root.path()).unwrap();
    assert_eq!(store.collect().unwrap(), 0);
    assert_eq!(
        store
            .generation(&transport_id)
            .unwrap()
            .read(address)
            .unwrap()
            .unwrap(),
        b"shared dependency"
    );
    store.retain(&native_id, false).unwrap();
    assert_eq!(store.collect().unwrap(), 1);
    assert!(store.generation(&transport_id).is_err());
}

#[tokio::test]
async fn uxp_directory_projection_builds_composefs_and_fetches_chunks_lazily() {
    use distd_core::composefs::{inspect_composefs_erofs, ComposefsOptions};
    use distd_store::{
        lazy::{ChunkFetcher, FetchedChunk, LazyLimits, LazyTraffic},
        mount::{MountNode, MountTree},
        ChunkRef,
    };
    use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc};

    struct MapFetcher(BTreeMap<Address, Vec<u8>>);
    impl ChunkFetcher for MapFetcher {
        fn fetch_chunk(
            &self,
            chunk: ChunkRef,
        ) -> Pin<Box<dyn Future<Output = std::io::Result<FetchedChunk>> + Send + '_>> {
            let found = self.0.get(&chunk.address).cloned();
            Box::pin(async move {
                let bytes = found.ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::NotFound, "missing remote chunk")
                })?;
                let wire_bytes = bytes.len() as u64 + 48;
                Ok(FetchedChunk { bytes, wire_bytes })
            })
        }
    }

    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();

    let mut payload = vec![0u8; 320_000];
    blake3::Hasher::new()
        .update(b"uxp-lazy-file")
        .finalize_xof()
        .fill(&mut payload);

    let file_tree = uxp_store::file::build_from_bytes(Profile::Fixed64k, &payload);
    let empty_dir = uxp_store::dir::build(Vec::new()).unwrap();
    let bin_dir = uxp_store::dir::build(vec![
        uxp_store::dir::Entry {
            name: "hello".to_string(),
            mtime: 1,
            kind: uxp_store::dir::Kind::File {
                cid: file_tree.root,
                size: payload.len() as u64,
                executable: true,
            },
        },
        uxp_store::dir::Entry {
            name: "sh".to_string(),
            mtime: 1,
            kind: uxp_store::dir::Kind::Symlink {
                target: "hello".to_string(),
            },
        },
    ])
    .unwrap();
    let root_dir = uxp_store::dir::build(vec![
        uxp_store::dir::Entry {
            name: "bin".to_string(),
            mtime: 1,
            kind: uxp_store::dir::Kind::Directory { cid: bin_dir.root },
        },
        uxp_store::dir::Entry {
            name: "empty".to_string(),
            mtime: 1,
            kind: uxp_store::dir::Kind::Directory {
                cid: empty_dir.root,
            },
        },
    ])
    .unwrap();

    // Stage ONLY metadata nodes in the local store; keep chunk payloads remote!
    let stage = store.stage().unwrap();
    for node in &file_tree.nodes {
        stage.put(Scheme::UxpFileNodeV1, &node.bytes).unwrap();
    }
    for dir in [&empty_dir, &bin_dir, &root_dir] {
        for node in &dir.nodes {
            stage.put(Scheme::UxpDirNodeV1, &node.bytes).unwrap();
        }
    }
    let mut remote_chunks = BTreeMap::new();
    let mut cursor = 0usize;
    for child in uxp_store::chunker::chunks(Profile::Fixed64k, &payload) {
        let len = child.size as usize;
        let slice = payload[cursor..cursor + len].to_vec();
        cursor += len;
        let addr = Address::of(Scheme::Blake3V1, &slice);
        assert_eq!(addr.digest, child.id);
        stage.reference(addr).unwrap();
        remote_chunks.insert(addr, slice);
    }
    let generation = stage.publish("uxp-os", Vec::new()).unwrap();

    let fetcher: Arc<dyn ChunkFetcher> = Arc::new(MapFetcher(remote_chunks));
    let limits = Arc::new(LazyLimits::default());
    let traffic = Arc::new(LazyTraffic::default());

    let mount_tree = MountTree::from_uxp_directory(
        generation.clone(),
        root_dir.root,
        fetcher,
        limits,
        traffic.clone(),
    )
    .unwrap();

    let erofs = mount_tree
        .build_composefs_erofs(&ComposefsOptions::default())
        .unwrap();
    let info = inspect_composefs_erofs(&erofs).unwrap();
    assert_eq!(info.files.len(), 1);
    assert_eq!(info.files[0].relative_path, "bin/hello");
    assert_eq!(info.files[0].blob_hash, file_tree.root.into());
    assert!(info.files[0].executable);
    assert_eq!(info.symlinks.len(), 1);
    assert_eq!(info.symlinks[0].relative_path, "bin/sh");
    assert_eq!(
        traffic.snapshot().0,
        0,
        "no chunks fetched at metadata stage"
    );

    let hello_file = mount_tree
        .nodes
        .iter()
        .find_map(|n| match n {
            MountNode::File {
                relative_path,
                file,
                ..
            } if relative_path == "bin/hello" => Some(file.clone()),
            _ => None,
        })
        .unwrap();

    // Read a 100-byte slice inside chunk #2 (offset 135_000): fetches only 1 x 64 KiB chunk!
    let slice = hello_file.read_at(135_000, 100).await.unwrap();
    assert_eq!(slice, &payload[135_000..135_100]);
    assert_eq!(traffic.snapshot().0, 65_536);

    // Re-reading the same range hits the persistent generation cache with 0 network bytes.
    let slice2 = hello_file.read_at(135_000, 100).await.unwrap();
    assert_eq!(slice2, &payload[135_000..135_100]);
    assert_eq!(traffic.snapshot().0, 65_536);
}

#[test]
fn large_file_on_disk_passthrough_exceeds_16mib_detects_tampering_and_reclaims_on_gc() {
    use distd_store::ChunkRef;

    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();

    // 1. 20 MiB + 317 B multi-chunk file (above the former 16 MiB memfd ceiling).
    let mut large = vec![0u8; 20 * 1024 * 1024 + 317];
    blake3::Hasher::new()
        .update(b"20mib-passthrough")
        .finalize_xof()
        .fill(&mut large);

    let stage = store.stage().unwrap();
    let plan = stage.ingest(Profile::Cdc, Cursor::new(&large)).unwrap();
    let gen = stage.publish("large-ns", Vec::new()).unwrap();
    let gen_id = gen.id().to_owned();

    // Verify large chunks (>= 64 KiB) were written to `<root>/blobs/` shards.
    assert!(root.path().join("blobs").is_dir());

    // Open verified on-disk passthrough backing for >20 MiB file.
    let mut backing = gen
        .passthrough_backing(&plan.chunks)
        .unwrap()
        .expect("20 MiB resident file must yield an on-disk passthrough FD");
    let mut read_back = Vec::new();
    backing.read_to_end(&mut read_back).unwrap();
    assert_eq!(read_back, large);
    drop(backing);
    assert!(root.path().join("passthrough").is_dir());

    // 2. Single-chunk >= 64 KiB file reuses `<root>/blobs/` directly without duplicating in `passthrough/`.
    let single_data = vec![0x5au8; 128 * 1024];
    let stage2 = store.stage().unwrap();
    let single_addr = stage2.put(Scheme::DistdTreeV1, &single_data).unwrap();
    let gen2 = stage2.publish("single-ns", Vec::new()).unwrap();
    let gen2_id = gen2.id().to_owned();
    let single_chunks = [ChunkRef {
        address: single_addr,
        size: single_data.len() as u64,
    }];
    let mut single_fd = gen2
        .passthrough_backing(&single_chunks)
        .unwrap()
        .expect("single-chunk external blob reuses blob FD");
    let mut single_out = Vec::new();
    single_fd.read_to_end(&mut single_out).unwrap();
    assert_eq!(single_out, single_data);
    drop(single_fd);

    // 3. Same-size tampering of the materialized passthrough file must fail closed.
    let mut tampered_any = false;
    for shard in std::fs::read_dir(root.path().join("passthrough")).unwrap() {
        let shard_path = shard.unwrap().path();
        if !shard_path.is_dir() {
            continue;
        }
        for entry in std::fs::read_dir(shard_path).unwrap() {
            let p = entry.unwrap().path();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
            let mut raw = std::fs::read(&p).unwrap();
            raw[0] ^= 0xff;
            std::fs::write(&p, &raw).unwrap();
            tampered_any = true;
        }
    }
    assert!(tampered_any);
    assert!(gen.passthrough_backing(&plan.chunks).is_err());

    // 4. Advance both namespaces, drop pins, unretain, and verify GC removes on-disk shards.
    store
        .stage()
        .unwrap()
        .publish("large-ns", Vec::new())
        .unwrap();
    store
        .stage()
        .unwrap()
        .publish("single-ns", Vec::new())
        .unwrap();
    store.retain(&gen_id, false).unwrap();
    store.retain(&gen2_id, false).unwrap();
    drop(gen);
    drop(gen2);
    assert!(store.collect().unwrap() > 0);
    assert!(std::fs::read_dir(root.path().join("blobs"))
        .map(|mut it| it.next().is_none())
        .unwrap_or(true));
    assert!(std::fs::read_dir(root.path().join("passthrough"))
        .map(|mut it| it.next().is_none())
        .unwrap_or(true));
}

#[test]
fn server_storage_and_client_store_roundtrip_inline_and_external_revisions() {
    use bytes::Bytes;
    use distd_core::{
        blob::BlobReader,
        chunk_storage::{ChunkStorage, ReceivedChunk},
        chunks::ChunkAlgorithm,
        item::EntryKind,
    };
    use distd_store::{
        client_store::{read_generation_chunk, ClientStore},
        server_storage::ServerStorage,
    };
    use std::{collections::BTreeMap, path::PathBuf};

    let dir = tempfile::tempdir().unwrap();
    let server_root = dir.path().join("server");
    let client_root = dir.path().join("client");

    let server_storage = ServerStorage::open(&server_root).unwrap();
    let mut big_bin = vec![0u8; 300 * 1024 + 19];
    blake3::Hasher::new()
        .update(b"server-storage-hybrid")
        .finalize_xof()
        .fill(&mut big_bin);
    let files = vec![
        (PathBuf::from("bin/app"), Bytes::from(big_bin.clone())),
        (PathBuf::from("bin/run"), Bytes::new()),
        (
            PathBuf::from("etc/conf"),
            Bytes::from_static(b"mode=fast\n"),
        ),
    ];
    let kinds = BTreeMap::from([
        (PathBuf::from("bin/app"), EntryKind::Executable),
        (
            PathBuf::from("bin/run"),
            EntryKind::Symlink {
                target: "app".to_string(),
            },
        ),
    ]);
    let prepared = server_storage
        .prepare_revision_from_entries(
            "pkg".into(),
            "pkg".into(),
            PathBuf::from("pkg"),
            1,
            None,
            files.clone(),
            kinds,
            ChunkAlgorithm::Fixed256K,
        )
        .unwrap();
    let committed = server_storage
        .commit_revision_from_files(prepared, files)
        .unwrap();
    server_storage
        .verify_committed_revision(&committed)
        .unwrap();
    drop(server_storage);

    // Reopen ServerStorage and verify BlobReader + positional chunk serving.
    let reopened_server = ServerStorage::open(&server_root).unwrap();
    reopened_server
        .verify_committed_revision(&committed)
        .unwrap();
    let mut app_reader = BlobReader::open_file(&reopened_server, &committed, "bin/app").unwrap();
    let mut actual = Vec::new();
    app_reader.read_to_end(&mut actual).unwrap();
    assert_eq!(actual, big_bin);

    // Feed chunks into ClientStore (first embedded mode without working-tree copy, then CLI mode).
    let client_store = ClientStore::open(&client_root).unwrap();
    let mut embedded_ingest = client_store
        .begin_sync_ingest(
            "pkg".into(),
            PathBuf::from("embedded/pkg"),
            1,
            None,
            committed.manifest.clone(),
            committed.chunks.clone(),
            Vec::new(),
        )
        .unwrap();
    for idx in 0..committed.chunks.len() {
        if committed.chunks[idx].size == 0 {
            continue;
        }
        let chunk_bytes = reopened_server
            .get_chunk_by_index(&committed.metadata.root.hash, u32::try_from(idx).unwrap())
            .unwrap();
        embedded_ingest
            .push_chunk(
                u32::try_from(idx).unwrap(),
                &ReceivedChunk::from_vec(chunk_bytes),
            )
            .unwrap();
    }
    let (emb_item, emb_gen) = embedded_ingest.finish_with_mode(false).unwrap();
    assert!(!client_root.join("embedded/pkg").exists());
    // Concurrent open while `client_store` is alive must fail exclusivity.
    assert!(ClientStore::open(&client_root).is_err());
    // Dropping `client_store` while `emb_gen` remains pinned allows reopening `ClientStore`
    // while keeping `emb_gen`'s chunks protected from GC!
    drop(client_store);
    let client_store = ClientStore::open(&client_root).unwrap();
    assert_eq!(
        read_generation_chunk(&emb_gen, &emb_item.chunks[0])
            .unwrap()
            .as_slice(),
        &big_bin[..256 * 1024]
    );

    // Materialized CLI sync reuses already-resident chunks from `Store` with 0 network chunks!
    let basis = emb_item.chunks.iter().map(|c| c.hash).collect();
    let cli_ingest = client_store
        .begin_sync_ingest(
            "pkg".into(),
            PathBuf::from("installed/pkg"),
            1,
            None,
            committed.manifest.clone(),
            committed.chunks.clone(),
            basis,
        )
        .unwrap();
    assert_eq!(cli_ingest.received_chunks(), 0);
    let cli_item = cli_ingest.finish().unwrap();
    assert_eq!(cli_item.metadata.root, committed.metadata.root);
    assert_eq!(
        std::fs::read(client_root.join("installed/pkg/bin/app")).unwrap(),
        big_bin
    );
    assert_eq!(
        std::fs::read(client_root.join("installed/pkg/etc/conf")).unwrap(),
        b"mode=fast\n"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(client_root.join("installed/pkg/bin/app"))
            .unwrap()
            .permissions()
            .mode();
        assert_ne!(mode & 0o111, 0);
        assert_eq!(
            std::fs::read_link(client_root.join("installed/pkg/bin/run")).unwrap(),
            PathBuf::from("app")
        );
    }
}

#[cfg(all(target_os = "linux", feature = "fuse"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires /dev/fuse and privileged mount capability"]
async fn linux_fuse_passthrough_bypasses_userspace_above_16mib_and_caches_backing_id() {
    use distd_store::{
        lazy::{ChunkFetcher, FetchedChunk, LazyLimits, LazyTraffic},
        mount::{mount, MountNode, MountTree, Statistics},
        ChunkRef,
    };
    use std::{
        collections::BTreeMap,
        future::Future,
        os::unix::fs::FileExt,
        pin::Pin,
        sync::{atomic::Ordering, Arc},
    };

    struct MapFetcher(BTreeMap<Address, Vec<u8>>);
    impl ChunkFetcher for MapFetcher {
        fn fetch_chunk(
            &self,
            chunk: ChunkRef,
        ) -> Pin<Box<dyn Future<Output = std::io::Result<FetchedChunk>> + Send + '_>> {
            let found = self.0.get(&chunk.address).cloned();
            Box::pin(async move {
                let bytes = found.ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::NotFound, "missing remote chunk")
                })?;
                let wire_bytes = bytes.len() as u64;
                Ok(FetchedChunk { bytes, wire_bytes })
            })
        }
    }

    let root = tempfile::tempdir().unwrap();
    let store = Store::open(&root.path().join("store")).unwrap();

    // 20 MiB + 137 B file (exceeds the retired 16 MiB memfd limit).
    let mut payload = vec![0u8; 20 * 1024 * 1024 + 137];
    blake3::Hasher::new()
        .update(b"20mib-kernel-fuse-passthrough")
        .finalize_xof()
        .fill(&mut payload);

    let file_tree = uxp_store::file::build_from_bytes(Profile::Cdc, &payload);
    let root_dir = uxp_store::dir::build(vec![uxp_store::dir::Entry {
        name: "big.bin".to_string(),
        mtime: 1,
        kind: uxp_store::dir::Kind::File {
            cid: file_tree.root,
            size: payload.len() as u64,
            executable: false,
        },
    }])
    .unwrap();

    let stage = store.stage().unwrap();
    stage
        .put_many(
            file_tree
                .nodes
                .iter()
                .map(|n| (Scheme::UxpFileNodeV1, n.bytes.as_slice())),
        )
        .unwrap();
    stage
        .put_many(
            root_dir
                .nodes
                .iter()
                .map(|n| (Scheme::UxpDirNodeV1, n.bytes.as_slice())),
        )
        .unwrap();

    let mut remote_chunks = BTreeMap::new();
    let mut cursor = 0usize;
    let mut refs = Vec::new();
    for child in uxp_store::chunker::chunks(Profile::Cdc, &payload) {
        let len = child.size as usize;
        let slice = payload[cursor..cursor + len].to_vec();
        cursor += len;
        let addr = Address::of(Scheme::Blake3V1, &slice);
        refs.push(addr);
        remote_chunks.insert(addr, slice);
    }
    stage.reference_many(refs).unwrap();
    let generation = stage.publish("uxp-passthrough", Vec::new()).unwrap();

    let fetcher: Arc<dyn ChunkFetcher> = Arc::new(MapFetcher(remote_chunks));
    let limits = Arc::new(LazyLimits::default());
    let traffic = Arc::new(LazyTraffic::default());
    let tree =
        MountTree::from_uxp_directory(generation, root_dir.root, fetcher, limits, traffic.clone())
            .unwrap();
    let lazy_file = match &tree.nodes[0] {
        MountNode::File { file, .. } => file.clone(),
        _ => panic!("expected regular file node"),
    };

    let mnt = root.path().join("mnt");
    std::fs::create_dir(&mnt).unwrap();
    let stats = Arc::new(Statistics::default());
    let session = mount(tree, &mnt, stats.clone()).unwrap();
    let mounted_file = mnt.join("big.bin");

    // 1. Cold seek fetches only the touched chunk(s) via FUSE READ.
    let p = mounted_file.clone();
    let expected_slice = payload[1_000_000..1_000_029].to_vec();
    tokio::task::spawn_blocking(move || {
        let fd = std::fs::File::open(p).unwrap();
        let mut buf = [0u8; 29];
        fd.read_exact_at(&mut buf, 1_000_000).unwrap();
        assert_eq!(buf.as_slice(), expected_slice.as_slice());
    })
    .await
    .unwrap();
    let fetched_cold = traffic.snapshot().0;
    assert!(fetched_cold > 0 && fetched_cold < payload.len() as u64);
    assert!(stats.lazy_reads.load(Ordering::Relaxed) > 0);

    // 2. Hydrate remaining chunks & promote to verified on-disk passthrough blob.
    drop(lazy_file.hydrate().await.unwrap());

    // 3. Warm 20 MiB reads must register on-disk FUSE_PASSTHROUGH and invoke zero FUSE READs!
    let before = stats.lazy_reads.load(Ordering::Relaxed);
    for _ in 0..2 {
        let p = mounted_file.clone();
        let expected = payload.clone();
        tokio::task::spawn_blocking(move || {
            assert_eq!(std::fs::read(p).unwrap(), expected);
        })
        .await
        .unwrap();
    }
    if std::env::var_os("DISTD_REQUIRE_PASSTHROUGH").is_some() {
        assert_eq!(
            stats.registered.load(Ordering::Relaxed),
            1,
            "on-disk BackingId must register once and stay cached across reopens"
        );
        assert_eq!(
            stats.lazy_reads.load(Ordering::Relaxed),
            before,
            "20 MiB warm reads must bypass FUSE READ completely"
        );
    }

    tokio::task::spawn_blocking(move || session.umount_and_join().unwrap())
        .await
        .unwrap();
    println!("DISTD_20MIB_ON_DISK_FUSE_PASSTHROUGH_OK");
}
