//! Two servers begin at the same moment, as in a deploy. Amazon says 409 to whoever writes `lease.json` while somebody else does.

use std::process::{Command, Stdio};

#[path = "support/small_s3.rs"]
mod small_s3;

#[test]
fn both_get_their_turn_although_the_bucket_says_409() {
    let (objects, bucket) = small_s3::start();
    // First while both want to be the first one. Then while one has it and renews it, and the other one asks for it.
    for (when, times) in [("409", 2), ("409 later", 3)] {
        objects.lock().unwrap().insert(format!("{when} bucket/app/lease.json"), (vec![0; times], String::new()));
    }
    let start = |server| {
        let mut run = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        run.args(["run", "--", "sleep", "1.5"]).envs(bucket.clone()).envs([("NODE_ID", server), ("LITEBUCKET_PREFIX", "app"), ("RUST_LOG", "info"), ("NO_COLOR", "1")]);
        run.stderr(Stdio::piped()).spawn().unwrap()
    };
    // What the app prints says nothing: the other server may ask before it gets that far.
    let mut turns = ["one", "two"].map(start).map(|server| {
        let out = server.wait_with_output().unwrap();
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(out.status.success() && !said.contains("FENCED"), "{}: {said}", out.status);
        let turns: Vec<_> = said.lines().filter_map(|line| line.split_once("acquired S3/R2 fenced lease")?.1.split_once(" epoch=")).map(|(_, turn)| turn.to_string()).collect();
        assert_eq!(turns.len(), 1, "{said}");
        turns[0].clone()
    });
    turns.sort();
    // Each turn has a number, and before the second one began, the first one was given back.
    assert_eq!(turns, ["1 given_back=true", "2 given_back=true"]);
    let left: Vec<_> = objects.lock().unwrap().iter().filter(|(key, (left, _))| key.starts_with("409") && !left.is_empty()).map(|(key, _)| key.clone()).collect();
    assert!(left.is_empty(), "{left:?}");
}
