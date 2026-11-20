//! Disposable Nix integration-test fixture. The fixed signing key is PUBLIC test data.
use distd_core::{
    chunk_storage::{hashmap_storage::HashMapStorage, ChunkStorage},
    chunks::ChunkAlgorithm,
    signature::{PublisherReleaseSequence, PublisherReleaseStatement},
};
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::path::PathBuf;

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn main() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[0x42; 32]).unwrap();
    println!("{}", hex(key.public_key().as_ref()));
    let payload = b"Packaged distd authenticated QUIC transfer\n".repeat(20_000);
    let item = HashMapStorage::default()
        .prepare_revision(
            "nix-fixture".into(),
            "nix-fixture".into(),
            PathBuf::from("fixture.bin"),
            0,
            None,
            payload.clone().into(),
            ChunkAlgorithm::Fixed256K,
        )
        .unwrap();
    let statement =
        PublisherReleaseStatement::from_item(&item, PublisherReleaseSequence::new(1)).unwrap();
    println!("{}", hex(key.sign(statement.as_bytes()).as_ref()));
    std::fs::write("fixture.bin", payload).unwrap();
}
