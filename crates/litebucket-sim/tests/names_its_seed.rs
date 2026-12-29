//! A panic that came once in thousands of runs was lost, because nobody could say in which world and with which seed it was.

use std::process::Command;

#[test]
fn a_panic_names_its_world_and_seed() {
    let run = |args: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_litebucket-sim")).args(args).output().unwrap();
        (out.status.code(), String::from_utf8_lossy(&out.stderr).into_owned())
    };
    let (code, said) = run(&["run", "--world", "panic", "--seeds", "7..9", "--steps", "5"]);
    assert_eq!(code, Some(101), "{said}");
    let (message, seed) = (said.find("this world does nothing else"), said.find("PANIC in --world panic --seed 7 --steps 5"));
    assert!(message.is_some() && seed > message, "{said}");
    // What it says can be typed.
    let (code, said) = run(&["replay", "--world", "panic", "--seed", "7", "--steps", "5", "--trace"]);
    assert!(code == Some(101) && said.contains("--seed 7"), "{said}");
    let (code, said) = run(&["run", "--world", "vfs", "--seeds", "1..1"]);
    assert!(code == Some(0) && !said.contains("PANIC"), "{said}");
}
