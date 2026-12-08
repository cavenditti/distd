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
