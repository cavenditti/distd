use distd_store::{
    uxp::{
        wire::{self, Value as V},
        Authorizer, Error, Grant, Object, Operation, Service,
    },
    Generation, Profile, Store,
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

struct Policy {
    root: Object,
    current: Mutex<Option<Generation>>,
    revoked: AtomicBool,
}
impl Authorizer for Policy {
    fn authorize(
        &self,
        handle: u64,
        _op: Operation,
        requested: Object,
        _charge: u64,
    ) -> Result<Grant, Error> {
        if self.revoked.load(Ordering::SeqCst) {
            return Err(Error::Revoked);
        }
        if handle != 7 || requested != self.root {
            return Err(Error::NotFound);
        }
        Ok(Grant {
            root: self.root,
            generation: self.current.lock().unwrap().clone(),
            namespace: "uxp/user/file".into(),
            immutable: false,
        })
    }
}
fn request(kind: u64, object: Object, extra: Vec<(u64, V)>) -> V {
    let mut fields = vec![(1, V::Uint(7)), (2, V::Bytes(object.cid.to_vec()))];
    if kind != 0x61 {
        fields.push((3, V::Uint(u64::from(object.directory))));
    }
    fields.extend(extra);
    wire::message(kind, wire::map(fields))
}
fn deliver(exchange: &mut distd_store::uxp::Exchange, value: &V) -> Vec<V> {
    let mut frames = Vec::new();
    for frame in wire::fragment(value, 16384, false).unwrap() {
        frames.extend(exchange.receive(&frame).unwrap());
    }
    while let Some(more) = exchange.next_response().unwrap() {
        frames.extend(more);
    }
    decode(frames)
}
fn decode(frames: Vec<Vec<u8>>) -> Vec<V> {
    let mut assembler = wire::Assembler::default();
    let mut result = Vec::new();
    for frame in frames {
        if let Some(value) = assembler.push(&frame, 16384, true).unwrap() {
            result.push(value);
        }
    }
    result
}

#[test]
fn put_is_private_until_authorized_commit_then_have_and_get_are_scoped() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let data = vec![8; 150_000];
    let tree = uxp_store::file::build_from_bytes(Profile::Fixed64k, &data);
    let object = Object {
        cid: tree.root,
        directory: false,
    };
    let policy = Arc::new(Policy {
        root: object,
        current: Mutex::new(None),
        revoked: AtomicBool::new(false),
    });
    let service = Service::new(store.clone(), policy.clone());
    let mut exchange = service.exchange(16384).unwrap();
    let ready = deliver(
        &mut exchange,
        &request(
            0x62,
            object,
            vec![
                (
                    4,
                    V::Array(
                        tree.nodes
                            .iter()
                            .rev()
                            .map(|n| V::Bytes(n.bytes.clone()))
                            .collect(),
                    ),
                ),
                (6, V::Bool(true)),
            ],
        ),
    );
    assert_eq!(ready.len(), 1);
    assert_eq!(
        wire::field(wire::split(&ready[0]).unwrap().1, 4)
            .unwrap()
            .uint()
            .unwrap(),
        0
    );
    assert!(store.current("uxp/user/file").unwrap().is_none());
    let mut distinct = std::collections::BTreeSet::new();
    for bytes in data.chunks(65536) {
        let id = uxp_store::hash(bytes);
        if !distinct.insert(id) {
            continue;
        }
        let compressed = zstd::bulk::compress(bytes, 1).unwrap();
        let batch = wire::map([
            (1, V::Array(vec![V::Bytes(id.to_vec())])),
            (2, V::Uint(1)),
            (3, V::Uint(bytes.len() as u64)),
            (4, V::Bytes(compressed)),
        ]);
        assert!(deliver(
            &mut exchange,
            &request(0x62, object, vec![(5, batch), (6, V::Bool(true))])
        )
        .is_empty());
    }
    assert!(deliver(
        &mut exchange,
        &request(0x62, object, vec![(6, V::Bool(false))])
    )
    .is_empty());
    let done = decode(exchange.finish().unwrap());
    assert!(wire::field(wire::split(&done[0]).unwrap().1, 1)
        .unwrap()
        .boolean()
        .unwrap());
    assert!(store.current("uxp/user/file").unwrap().is_none());
    let generation = service.commit(7, object).unwrap();
    *policy.current.lock().unwrap() = Some(generation);
    let mut have = service.exchange(16384).unwrap();
    let answer = deliver(
        &mut have,
        &request(0x60, object, vec![(4, V::Uint(1)), (5, V::Bool(true))]),
    );
    assert!(wire::field(wire::split(&answer[0]).unwrap().1, 1)
        .unwrap()
        .boolean()
        .unwrap());
    let mut get = service.exchange(16384).unwrap();
    let answer = deliver(
        &mut get,
        &request(
            0x61,
            object,
            vec![(4, V::Array(vec![V::Uint(70_000), V::Uint(10)]))],
        ),
    );
    assert_eq!(answer.len(), 2);
    let batch = wire::field(wire::split(&answer[0]).unwrap().1, 1)
        .unwrap()
        .map()
        .unwrap();
    assert_eq!(
        wire::field(batch, 4).unwrap().bytes().unwrap(),
        &data[65536..131072]
    );
    assert_eq!(wire::split(&answer[1]).unwrap().1.len(), 1);
    let outsider = Object {
        cid: [1; 32],
        directory: false,
    };
    let mut get = service.exchange(16384).unwrap();
    assert_eq!(
        get.receive(&request(0x61, outsider, Vec::new()).encode())
            .unwrap_err(),
        Error::NotFound
    );
    policy.revoked.store(true, Ordering::SeqCst);
    let mut have = service.exchange(16384).unwrap();
    assert_eq!(
        have.receive(&request(0x60, object, Vec::new()).encode())
            .unwrap_err(),
        Error::Revoked
    );
}

#[test]
fn premature_fin_incomplete_upload_and_unknown_fields_never_publish() {
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let tree = uxp_store::file::build_from_bytes(Profile::Cdc, b"not uploaded");
    let object = Object {
        cid: tree.root,
        directory: false,
    };
    let policy = Arc::new(Policy {
        root: object,
        current: Mutex::new(None),
        revoked: AtomicBool::new(false),
    });
    let service = Service::new(store.clone(), policy);
    let mut exchange = service.exchange(16384).unwrap();
    deliver(
        &mut exchange,
        &request(
            0x62,
            object,
            vec![
                (4, V::Array(vec![V::Bytes(tree.nodes[0].bytes.clone())])),
                (6, V::Bool(true)),
            ],
        ),
    );
    assert_eq!(exchange.finish().unwrap_err(), Error::BadMessage);
    assert!(service.commit(7, object).is_err());
    let mut exchange = service.exchange(16384).unwrap();
    deliver(
        &mut exchange,
        &request(
            0x62,
            object,
            vec![
                (4, V::Array(vec![V::Bytes(tree.nodes[0].bytes.clone())])),
                (6, V::Bool(true)),
            ],
        ),
    );
    deliver(
        &mut exchange,
        &request(0x62, object, vec![(6, V::Bool(false))]),
    );
    let done = decode(exchange.finish().unwrap());
    assert!(!wire::field(wire::split(&done[0]).unwrap().1, 1)
        .unwrap()
        .boolean()
        .unwrap());
    assert!(service.commit(7, object).is_err());
    let mut exchange = service.exchange(16384).unwrap();
    assert_eq!(
        exchange
            .receive(&request(0x60, object, vec![(99, V::Bool(true))]).encode())
            .unwrap_err(),
        Error::BadMessage
    );
    assert!(store.current("uxp/user/file").unwrap().is_none());
}

#[tokio::test]
async fn framed_get_streams_more_than_sixteen_chunks_and_rejects_oversized_frame() {
    use distd_store::uxp::transport::{read_message, serve, write_message};
    use tokio::io::{split, AsyncWriteExt};
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let mut data = vec![0; 23 * 65536 + 117];
    blake3::Hasher::new()
        .update(b"many chunks")
        .finalize_xof()
        .fill(&mut data);
    let stage = store.stage().unwrap();
    let plan = stage
        .ingest(Profile::Fixed64k, std::io::Cursor::new(&data))
        .unwrap();
    let object = Object {
        cid: plan.cid,
        directory: false,
    };
    let generation = stage.publish("uxp/user/file", Vec::new()).unwrap();
    let policy = Arc::new(Policy {
        root: object,
        current: Mutex::new(Some(generation)),
        revoked: AtomicBool::new(false),
    });
    let service = Service::new(store, policy);
    let (client, server) = tokio::io::duplex(4096);
    let (input, output) = split(server);
    let service_copy = service.clone();
    let task = tokio::spawn(async move { serve(service_copy, 16384, input, output).await });
    let (mut input, mut output) = split(client);
    write_message(&mut output, &request(0x61, object, Vec::new()), 16384)
        .await
        .unwrap();
    let mut actual = Vec::new();
    let mut batches = 0;
    while let Some(message) = read_message(&mut input, 16384).await.unwrap() {
        let body = wire::split(&message).unwrap().1;
        if let Some(batch) = body.get(&1) {
            actual.extend_from_slice(
                wire::field(batch.map().unwrap(), 4)
                    .unwrap()
                    .bytes()
                    .unwrap(),
            );
            batches += 1;
        }
    }
    task.await.unwrap().unwrap();
    assert_eq!(batches, 24);
    assert_eq!(actual, data);

    let (mut client, server) = tokio::io::duplex(64);
    let (input, output) = split(server);
    let task = tokio::spawn(async move { serve(service, 16384, input, output).await });
    // Length rejected from its prefix, without allocating or waiting for a body.
    client
        .write_all(&(0x80000000u32 | 16385).to_be_bytes())
        .await
        .unwrap();
    assert!(task.await.unwrap().is_err());
}

#[test]
fn directory_grant_cannot_escape_to_warm_sibling_and_revocation_stops_download() {
    use uxp_store::dir;
    struct SubtreePolicy {
        root: Object,
        generation: Generation,
        revoked: AtomicBool,
    }
    impl Authorizer for SubtreePolicy {
        fn authorize(&self, handle: u64, _: Operation, _: Object, _: u64) -> Result<Grant, Error> {
            if self.revoked.load(Ordering::SeqCst) {
                return Err(Error::Revoked);
            }
            if handle != 7 {
                return Err(Error::Denied);
            }
            Ok(Grant {
                root: self.root,
                generation: Some(self.generation.clone()),
                namespace: "readonly".into(),
                immutable: true,
            })
        }
    }
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let stage = store.stage().unwrap();
    let mut data = vec![0; 170_000];
    blake3::Hasher::new()
        .update(b"directory scope")
        .finalize_xof()
        .fill(&mut data);
    let allowed = stage
        .ingest(Profile::Fixed64k, std::io::Cursor::new(&data))
        .unwrap();
    let outside = stage
        .ingest(Profile::Cdc, std::io::Cursor::new(b"private sibling"))
        .unwrap();
    let tree = dir::build(vec![dir::Entry {
        name: "visible".into(),
        mtime: 1,
        kind: dir::Kind::File {
            cid: allowed.cid,
            size: data.len() as u64,
            executable: false,
        },
    }])
    .unwrap();
    for node in &tree.nodes {
        stage
            .put(distd_store::Scheme::UxpDirNodeV1, &node.bytes)
            .unwrap();
    }
    let directory = Object {
        cid: tree.root,
        directory: true,
    };
    // The same generation contains the outside payload, so only graph reachability
    // (not physical possession or broad generation membership) protects it.
    let policy = Arc::new(SubtreePolicy {
        root: directory,
        generation: stage.publish("combined", Vec::new()).unwrap(),
        revoked: AtomicBool::new(false),
    });
    let service = Service::new(store, policy.clone());
    let mut have = service.exchange(16384).unwrap();
    assert_eq!(
        deliver(&mut have, &request(0x60, directory, vec![(4, V::Uint(3))])).len(),
        1
    );
    let outsider = Object {
        cid: outside.cid,
        directory: false,
    };
    let mut get = service.exchange(16384).unwrap();
    assert_eq!(
        get.receive(&request(0x61, outsider, Vec::new()).encode())
            .unwrap_err(),
        Error::NotFound
    );
    let allowed = Object {
        cid: allowed.cid,
        directory: false,
    };
    let mut get = service.exchange(16384).unwrap();
    assert!(get
        .receive(&request(0x61, allowed, Vec::new()).encode())
        .unwrap()
        .is_empty());
    assert!(get.next_response().unwrap().is_some());
    policy.revoked.store(true, Ordering::SeqCst);
    assert_eq!(get.next_response().unwrap_err(), Error::Revoked);
}
