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
