//! Digests that LiteBucket stored in the past must still match, whatever SHA-256 code this CPU runs.
//! `fixtures/stored_digests` was written by v0.8.0 (`a72247a`) on x86_64.
use litebucket_vfs::{LogicalChangeset, PageMerkleIndex, stream_sha256_file};
use std::path::Path;

#[test]
fn a_changeset_and_its_snapshot_written_by_v0_8_0_still_verify() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/stored_digests");
    let json = std::fs::read_to_string(dir.join("changeset.json")).unwrap();
    let changeset: LogicalChangeset = serde_json::from_str(&json).unwrap();
    assert_eq!(changeset.changeset_sha256, "23150437168e91e0d5828b3a6648d26c497f35c00e2ac0e825e754379d6f9cc2");
    assert!(changeset.verify_digest());

    let snapshot = dir.join("snapshot.bin");
    assert_eq!(stream_sha256_file(&snapshot).unwrap(), changeset.source_sha256);
    let (pages, _) = PageMerkleIndex::compute_full(&snapshot).unwrap();
    assert_eq!(pages.root_sha256, "6a968776b85094107bcf637f6583a6818f6b0f4dfeee92e3a46decdb39810343");
}
