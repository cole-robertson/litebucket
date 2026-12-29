//! Two servers begin at the same moment, as in a deploy. Amazon says 409 to whoever writes `lease.json` while somebody else does.

use std::process::{Command, Stdio};

#[path = "support/small_s3.rs"]
mod small_s3;

#[test]
fn both_get_their_turn_although_the_bucket_says_409() {
    let (objects, bucket) = small_s3::start();
    let refuse = |times| objects.lock().unwrap().insert("409 bucket/app/lease.json".into(), (vec![0; times], String::new()));
    refuse(2);
    let start = |server| {
        let mut run = Command::new(env!("CARGO_BIN_EXE_litebucket"));
        run.args(["run", "--", "sh", "-c", "echo my turn; sleep 1.5"]).envs(bucket.clone()).envs([("NODE_ID", server), ("LITEBUCKET_PREFIX", "app")]);
        run.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap()
    };
    let servers = ["one", "two"].map(start);
    for _ in 0..1000 {
        if objects.lock().unwrap().contains_key("bucket/app/lease.json") {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    // Now one of them has it and renews it, and the other one asks for it.
    refuse(3);
    for server in servers {
        let out = server.wait_with_output().unwrap();
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(out.stdout == b"my turn\n", "{}: {said}", out.status);
        assert!(!said.contains("FENCED"), "{said}");
    }
    assert!(objects.lock().unwrap()["409 bucket/app/lease.json"].0.is_empty());
}
