use blake3::hazmat::{
    merge_subtrees_non_root, merge_subtrees_root, ChainingValue, HasherExt, Mode,
};
use blake3::{Hasher, CHUNK_LEN};

/// Chaining value of the chunk at `index`, computed independently of its neighbours.
fn chunk_cv(index: u64, input: &[u8]) -> ChainingValue {
    Hasher::new()
        .set_input_offset(index * CHUNK_LEN as u64)
        .update(input)
        .finalize_non_root()
}

#[test]
fn parents() {
    let mut hasher = Hasher::new();
    let mut buf = [0; CHUNK_LEN];

    buf[0] = b'a';
    hasher.update(&buf);
    let chunk0_cv = chunk_cv(0, &buf);

    buf[0] = b'b';
    hasher.update(&buf);
    let chunk1_cv = chunk_cv(1, &buf);

    hasher.update(b"c");
    let chunk2_cv = chunk_cv(2, b"c");

    let parent = merge_subtrees_non_root(&chunk0_cv, &chunk1_cv, Mode::Hash);
    let root = merge_subtrees_root(&parent, &chunk2_cv, Mode::Hash);
    assert_eq!(hasher.finalize(), root);
}
