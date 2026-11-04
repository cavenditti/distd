//! The crate against `uxp-proto/vectors/store-v2.json`, and its castore-v1 export against the
//! directory vectors of `store-v1.json`.

use std::collections::HashMap;

use serde_json::Value;
use uxp_store::castore;
use uxp_store::chunker::{self, Profile};
use uxp_store::dir::{self, DirNode, Entry, Kind};
use uxp_store::file::{self, Child, FileNode};
use uxp_store::{hash, Digest, EncodedNode};

fn load(name: &str) -> Value {
    let path = format!(
        "{}/vectors/{name}",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(&path).expect("read vectors")).unwrap()
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

fn digest(v: &Value) -> Digest {
    unhex(v.as_str().unwrap()).try_into().unwrap()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn input(v: &Value) -> Vec<u8> {
    if let Some(text) = v.get("hex") {
        return unhex(text.as_str().unwrap());
    }
    let len = v["length"].as_u64().unwrap() as usize;
    if let Some(seed) = v.get("blake3_xof") {
        let mut out = vec![0u8; len];
        blake3::Hasher::new()
            .update(seed.as_str().unwrap().as_bytes())
            .finalize_xof()
            .fill(&mut out);
        return out;
    }
    assert_eq!(v["byte_at_i"], "i % 251");
    (0..len).map(|i| (i % 251) as u8).collect()
}

fn profile(v: &Value) -> Profile {
    Profile::from_code(v.as_u64().unwrap()).unwrap()
}

fn leaves(v: &Value) -> Vec<Child> {
    let (count, size) = (v["count"].as_u64().unwrap(), v["size"].as_u64().unwrap());
    match v["id"].as_str().unwrap() {
        "H(u64le(i))" => (0..count)
            .map(|i| Child {
                id: hash(&i.to_le_bytes()),
                size,
            })
            .collect(),
        "H(64 KiB of zeros)" => vec![
            Child {
                id: hash(&[0u8; 65536]),
                size
            };
            count as usize
        ],
        other => panic!("unknown leaf rule {other}"),
    }
}

/// Children per node, level by level from the root; repeated nodes count each time they occur.
fn shape(nodes: &[EncodedNode], children: impl Fn(&[u8]) -> (usize, Vec<Digest>)) -> Value {
    let by_id = lookup(nodes);
    let mut level = vec![nodes[0].id];
    let mut out = Vec::new();
    while !level.is_empty() {
        let (counts, next): (Vec<usize>, Vec<Vec<Digest>>) =
            level.iter().map(|id| children(&by_id[id])).unzip();
        out.push(counts);
        level = next.into_iter().flatten().collect();
    }
    out.into()
}

fn lookup(nodes: &[EncodedNode]) -> HashMap<Digest, Vec<u8>> {
    nodes.iter().map(|n| (n.id, n.bytes.clone())).collect()
}

fn entry(v: &Value) -> Entry {
    let name = v["name"].as_str().unwrap().to_string();
    let kind = match v["kind"].as_str().unwrap() {
        "file" => Kind::File {
            cid: digest(&v["cid"]),
            size: v["size"].as_u64().unwrap(),
            executable: v["executable"].as_bool().unwrap(),
        },
        "directory" => Kind::Directory {
            cid: digest(&v["cid"]),
        },
        "symlink" => Kind::Symlink {
            target: v["target"].as_str().unwrap().to_string(),
        },
        other => panic!("unknown entry kind {other}"),
    };
    Entry {
        name,
        mtime: v["mtime"].as_u64().unwrap(),
        kind,
    }
}

#[test]
fn chunking_follows_the_profiles() {
    for case in load("store-v2.json")["chunking"].as_array().unwrap() {
        let got = chunker::chunks(profile(&case["profile"]), &input(&case["input"]));
        let want: Vec<Child> = case["chunks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| Child {
                id: digest(&c[0]),
                size: c[1].as_u64().unwrap(),
            })
            .collect();
        assert_eq!(got, want, "{}", case["name"]);
    }
}

#[test]
fn receivers_check_every_cut() {
    for case in load("store-v2.json")["cuts"].as_array().unwrap() {
        let data = input(&case["input"]);
        let p = profile(&case["profile"]);
        let mut offset = 0usize;
        let mut valid = true;
        for size in case["sizes"].as_array().unwrap() {
            let size = size.as_u64().unwrap() as usize;
            valid &= chunker::is_canonical_cut(
                p,
                &data[offset..offset + size],
                (data.len() - offset) as u64,
            );
            offset += size;
        }
        assert_eq!(offset, data.len());
        assert_eq!(valid, case["valid"].as_bool().unwrap(), "{}", case["name"]);
    }
}

#[test]
fn files_have_their_cids_and_nodes() {
    for case in load("store-v2.json")["files"].as_array().unwrap() {
        let data = input(&case["input"]);
        let tree = file::build_from_bytes(profile(&case["profile"]), &data);
        assert_eq!(hex(&tree.root), case["cid"], "{}", case["name"]);
        assert_eq!(tree.size, case["size"].as_u64().unwrap());
        assert_eq!(tree.height, case["height"].as_u64().unwrap());
        let nodes: Vec<String> = tree.nodes.iter().map(|n| hex(&n.bytes)).collect();
        assert_eq!(Value::from(nodes), case["nodes_hex"]);

        // A receiver verifies the tree top down, then each chunk against its leaf.
        let store = lookup(&tree.nodes);
        let got = file::verify_tree(tree.root, Some(tree.size), |id| {
            store.get(id).map(Vec::as_slice)
        })
        .unwrap();
        assert_eq!(got, chunker::chunks(tree.profile, &data));
        let leaf = FileNode::verify(
            &tree.nodes.last().unwrap().bytes,
            &file::Expected {
                id: tree.nodes.last().unwrap().id,
                height: if tree.height == 0 { None } else { Some(0) },
                profile: Some(tree.profile),
                size: None,
                rightmost: true,
            },
        );
        if tree.height == 0 {
            let leaf = leaf.unwrap();
            let mut offset = 0usize;
            for (i, c) in leaf.children.iter().enumerate() {
                let end = offset + c.size as usize;
                leaf.verify_chunk(i, &data[offset..end], (data.len() - offset) as u64)
                    .unwrap();
                offset = end;
            }
        }
    }
}

#[test]
fn trees_split_where_the_rule_says() {
    for case in load("store-v2.json")["trees"].as_array().unwrap() {
        let leaves = leaves(&case["leaves"]);
        let tree = file::build(profile(&case["profile"]), &leaves).unwrap();
        let name = &case["leaves"];
        assert_eq!(hex(&tree.root), case["cid"], "{name}");
        assert_eq!(tree.size, case["size"].as_u64().unwrap());
        assert_eq!(tree.height, case["height"].as_u64().unwrap());
        let children = |b: &[u8]| {
            let node = FileNode::decode(b).unwrap();
            let ids = if node.height > 0 {
                node.children.iter().map(|c| c.id).collect()
            } else {
                Vec::new()
            };
            (node.children.len(), ids)
        };
        assert_eq!(shape(&tree.nodes, children), case["shape"], "{name}");
        if let Some(root) = case.get("root_hex") {
            assert_eq!(&Value::from(hex(&tree.nodes[0].bytes)), root);
        }
        let store = lookup(&tree.nodes);
        assert_eq!(
            file::verify_tree(tree.root, None, |id| store.get(id).map(Vec::as_slice)).unwrap(),
            leaves
        );
    }
}

#[test]
fn directories_have_their_cids_and_nodes() {
    for case in load("store-v2.json")["directories"].as_array().unwrap() {
        let entries: Vec<Entry> = match case.get("entries") {
            Some(list) => list.as_array().unwrap().iter().map(entry).collect(),
            None => {
                let rule = &case["entries_rule"];
                assert_eq!(rule["name"], "e%06d");
                let mut template = rule.clone();
                let mut entries: Vec<Entry> = (0..rule["count"].as_u64().unwrap())
                    .map(|i| {
                        template["name"] = format!("e{i:06}").into();
                        entry(&template)
                    })
                    .collect();
                if let Some(touched) = case.get("touched") {
                    let i = touched["index"].as_u64().unwrap() as usize;
                    entries[i].mtime = touched["mtime"].as_u64().unwrap();
                }
                entries
            }
        };
        let tree = dir::build(entries.clone()).unwrap();
        assert_eq!(hex(&tree.root), case["cid"], "{}", case["name"]);
        assert_eq!(tree.height, case["height"].as_u64().unwrap());
        if let Some(nodes) = case.get("nodes_hex") {
            let got: Vec<String> = tree.nodes.iter().map(|n| hex(&n.bytes)).collect();
            assert_eq!(&Value::from(got), nodes);
        }
        if let Some(want) = case.get("shape") {
            let children = |b: &[u8]| match DirNode::decode(b).unwrap().items {
                dir::Items::Entries(e) => (e.len(), Vec::new()),
                dir::Items::Children(c) => (c.len(), c.iter().map(|c| c.id).collect()),
            };
            assert_eq!(&shape(&tree.nodes, children), want);
        }
        let store = lookup(&tree.nodes);
        assert_eq!(
            dir::verify_tree(tree.root, |id| store.get(id).map(Vec::as_slice)).unwrap(),
            entries
        );
    }
}

#[test]
fn castore_exports_match_snix_and_store_v1() {
    let v2 = load("store-v2.json");
    let v1 = load("store-v1.json");
    let flat: HashMap<Digest, Digest> = v2["flat_aliases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| (digest(&a["cid"]), digest(&a["flat"])))
        .collect();
    let dirs: HashMap<&str, &Value> = v2["directories"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| (d["name"].as_str().unwrap(), d))
        .collect();
    let mut exported: HashMap<Digest, (Digest, u64)> = HashMap::new();
    for case in v2["castore"].as_array().unwrap() {
        let d = dirs[case["directory"].as_str().unwrap()];
        let entries: Vec<Entry> = d["entries"].as_array().unwrap().iter().map(entry).collect();
        let out = castore::export(
            &entries,
            |cid| flat.get(cid).copied(),
            |cid| exported.get(cid).copied(),
        )
        .unwrap();
        assert_eq!(
            hex(&out.bytes),
            case["protobuf_hex"],
            "{}",
            case["directory"]
        );
        assert_eq!(hex(&out.digest), case["digest"]);
        assert_eq!(out.size, case["size"].as_u64().unwrap());
        exported.insert(digest(&d["cid"]), (out.digest, out.size));
        if let Some(name) = case.get("store_v1") {
            let old = v1["directories"]
                .as_array()
                .unwrap()
                .iter()
                .find(|o| &o["name"] == name)
                .unwrap();
            assert_eq!(hex(&out.bytes), old["protobuf_hex"], "store-v1 {name}");
            assert_eq!(hex(&out.digest), old["cid"], "store-v1 {name}");
        }
    }
}

#[test]
fn invalid_nodes_are_rejected() {
    for case in load("store-v2.json")["semantic_invalid_nodes"]
        .as_array()
        .unwrap()
    {
        let bytes = unhex(case["hex"].as_str().unwrap());
        let e = &case["expected"];
        let result = match case["type"].as_str().unwrap() {
            "file-node" => FileNode::verify(
                &bytes,
                &file::Expected {
                    id: digest(&e["id"]),
                    height: e["height"].as_u64(),
                    profile: None,
                    size: e["size"].as_u64(),
                    rightmost: e["rightmost"].as_bool().unwrap(),
                },
            )
            .map(drop),
            "dir-node" => DirNode::verify(
                &bytes,
                &dir::Expected {
                    id: digest(&e["id"]),
                    height: e["height"].as_u64(),
                    first_name: e["first_name"].as_str(),
                    upper: e["upper"].as_str(),
                    rightmost: e["rightmost"].as_bool().unwrap(),
                },
            )
            .map(drop),
            other => panic!("unknown node type {other}"),
        };
        assert!(result.is_err(), "{} was accepted", case["name"]);
    }
}

#[test]
fn beacon_mac_is_keyed_blake3() {
    let mac = &load("store-v2.json")["mac"];
    let key: [u8; 32] = unhex(mac["key_hex"].as_str().unwrap()).try_into().unwrap();
    let out = blake3::keyed_hash(&key, &unhex(mac["input_hex"].as_str().unwrap()));
    assert_eq!(hex(out.as_bytes()), mac["digest"]);
}
