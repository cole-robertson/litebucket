//! Point-in-time restore keeps working after the first commits have left the retention window.
//!
//! Every restored point is compared with a digest of every row the writer had at that txid. Time
//! passes by moving the timestamps in the bucket back, so a 7-day window needs no sleeping.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};

use common::*;
use litebucket_vfs::{
    EncryptionKey, S3SqliteDb, S3VfsOptions, WalReplicator, WalReplicatorConfig,
    branch_sqlite_prefix_with_store_keys, clone_sqlite_prefix_with_store_keys,
    inspect_prefix_with_store, list_ltx_history_with_store, promote_branch_with_store,
    push_sqlite_file_with_store_opts, rekey_envelope_with_store, rekey_prefix_with_store,
    repair_prefix_with_store, resolve_txid_at_timestamp_with_store, restore_in_place_with_store,
    shred_prefix_with_store, verify_prefix_streaming_with_store,
};
use rusqlite::Connection;

/// The default replicator promises 7 days. Commit about once an hour for 12 days.
#[test]
fn replicator_restores_every_point_after_the_first_commits_expired() {
    let s = Bucket::new();
    let path = tmp("app");
    let c = Connection::open(&path).unwrap();
    c.execute_batch(&format!("PRAGMA journal_mode = WAL; {SCHEMA}")).unwrap();
    let mut cfg = WalReplicatorConfig::production();
    cfg.async_compact = false;
    let mut r = WalReplicator::with_config(s.clone(), &path, "app", None, cfg);
    let mut wrote = BTreeMap::new();
    for step in 0..12 * 24 {
        write(&c, step);
        r.sync_once().unwrap();
        wrote.insert(r.current_txid(), digest(&c));
        // Two close together, so that some are merged into 1-hour restore points.
        s.age(if step % 2 == 0 { 10 * MINUTE } else { 110 * MINUTE });
    }
    let frames = s.frames("app");
    let first = *frames.first().unwrap();
    assert!(first > 1, "the first commit should have expired");
    assert!(first <= 5 * 24, "7 days must be kept, history starts at {first}");
    assert_restores(&s, "app", None, &wrote, frames);
    let _ = std::fs::remove_file(&path);
}

/// The Cloud VFS keeps 32 transactions by default and compacts every 16.
#[test]
fn cloud_vfs_restores_every_point_after_the_first_commits_expired() {
    let s = Bucket::new();
    let mut opts = S3VfsOptions::new("app");
    opts.compact_every_txids = 16;
    opts.snapshot_chunk_pages = 16;
    let db = S3SqliteDb::open_with_store(s.clone(), opts).unwrap();
    db.conn().execute_batch(SCHEMA).unwrap();
    let mut wrote = BTreeMap::new();
    for step in 0..150 {
        write(db.conn(), step);
        wrote.insert(db.current_txid(), digest(db.conn()));
    }
    let head = db.current_txid();
    let frames = s.frames("app");
    assert!(*frames.first().unwrap() > 1, "the first commit should have expired");
    assert!((head - 32..=head).all(|t| frames.contains(&t)), "32 transactions must be kept");
    assert_restores(&s, "app", None, &wrote, frames);
}

/// 16-page chunks, so that a small database has many and `churn` commits some chunks directly.
fn small_chunks(prefix: &str) -> S3VfsOptions {
    let mut opts = S3VfsOptions::new(prefix);
    opts.snapshot_chunk_pages = 16;
    opts.compact_every_txids = 16;
    opts
}

/// Keep a day, and few enough transactions that only time decides.
fn one_day(prefix: &str) -> S3VfsOptions {
    let mut opts = small_chunks(prefix);
    opts.retain_txids = 4;
    opts.retain_duration_secs = (DAY / 1000) as u64;
    opts
}

fn key(byte: u8) -> EncryptionKey {
    EncryptionKey::from_bytes([byte; 32])
}

/// Every point history offers: commits, rollup boundaries and saved snapshots.
fn points(s: &Bucket, prefix: &str) -> impl Iterator<Item = u64> {
    let mut all = s.frames(prefix);
    all.extend(s.bases(prefix));
    all.into_iter()
}

/// Check while history grows, so points right after a compaction, with no later commit, count too.
fn check_as_it_grows(opts: S3VfsOptions, key: Option<EncryptionKey>) {
    let s = Bucket::new();
    let mut w = Writer::open(&s, opts);
    for round in 0..6 {
        w.commits(if round < 3 { 80 } else { 16 }, 10 * MINUTE);
        assert_restores(&s, "app", key.as_ref(), &w.wrote, points(&s, "app"));
    }
    assert!(*s.frames("app").first().unwrap() > 1, "the first commit should have expired");
}

#[test]
fn window_by_count_with_huge_commits_and_vacuum() {
    check_as_it_grows(small_chunks("app"), None);
}

#[test]
fn window_by_time_with_huge_commits_and_vacuum() {
    check_as_it_grows(one_day("app"), None);
}

#[test]
fn window_of_an_encrypted_database() {
    let mut opts = one_day("app");
    opts.encryption_key = Some(key(7));
    check_as_it_grows(opts, Some(key(7)));
}

#[test]
fn window_of_an_envelope_encrypted_database() {
    let mut opts = one_day("app");
    opts.encryption_key = Some(key(7));
    opts.envelope_encryption = true;
    check_as_it_grows(opts, Some(key(7)));
}

/// A time inside the window can fall between two commits, the first of them long expired.
#[test]
fn a_time_before_the_first_commit_in_the_window_restores_the_commit_before_it() {
    let s = Bucket::new();
    let mut w = Writer::open(&s, one_day("app"));
    w.commits(100, 0);
    let quiet = w.db.current_txid();
    s.age(30 * DAY);
    for _ in 0..6 {
        w.commits(16, 5 * MINUTE);
        let day_ago = chrono::Utc::now().timestamp_millis() - DAY + MINUTE;
        let at = resolve_txid_at_timestamp_with_store(s.clone(), "app", day_ago).unwrap().unwrap();
        assert_eq!(at.txid, quiet);
        assert_restores(&s, "app", None, &w.wrote, [quiet]);
    }
}

#[test]
fn points_outside_the_window_say_what_can_be_restored() {
    let s = Bucket::new();
    let mut w = Writer::open(&s, one_day("app"));
    w.commits(400, 10 * MINUTE);
    let offered: Vec<u64> = points(&s, "app").collect();
    let oldest = offered[0];
    let (mut expired, mut merged) = (0, 0);
    for t in 1..w.db.current_txid() {
        let got = restore(&s, "app", t, None);
        if offered.contains(&t) {
            assert_eq!(got.unwrap(), w.wrote[&t]);
            continue;
        }
        let e = got.unwrap_err();
        assert!(e.contains(&format!("txid {t} can't be restored")), "{e}");
        if t < oldest {
            expired += 1;
            assert!(e.contains(&format!("oldest point that can be restored is txid {oldest} (")), "{e}");
        } else {
            merged += 1;
            let after = s.frames("app").into_iter().find(|f| *f > t).unwrap();
            assert!(e.contains("merged") && e.ends_with(&format!(" and {after}")), "{e}");
        }
    }
    assert!(expired > 100 && merged > 50, "{expired} expired, {merged} merged");
    // By time.
    let long_ago = chrono::Utc::now().timestamp_millis() - 30 * DAY;
    let e = resolve_txid_at_timestamp_with_store(s.clone(), "app", long_ago).unwrap_err();
    assert!(e.to_string().contains(&format!("oldest point that can be restored is txid {oldest} (")));
    // And the reports agree.
    let history = list_ltx_history_with_store(s.clone(), "app").unwrap();
    assert_eq!(history[0].txid, oldest);
    let inspect = inspect_prefix_with_store(s.clone(), "app").unwrap();
    assert_eq!(inspect.oldest_pitr_iso.as_ref(), Some(&history[0].timestamp_iso));
}

/// Cross the window many times and look at what stays behind.
#[test]
fn storage_stays_bounded() {
    for opts in [small_chunks("app"), one_day("app")] {
        let s = Bucket::new();
        let mut w = Writer::open(&s, opts);
        let kinds = ["/ltx/", "/snapshots/c", "/snapshots/boot-", "/snapshots/base-", ""];
        // About 145 commits are inside the time window. 450 is one full round of `churn`.
        w.commits(450, 10 * MINUTE);
        let mut most = [[(0, 0); 5]; 2];
        for round in &mut most {
            for _ in 0..45 {
                w.commits(10, 10 * MINUTE);
                for (max, kind) in round.iter_mut().zip(kinds) {
                    let now = s.usage("app", kind);
                    *max = (now.0.max(max.0), now.1.max(max.1));
                }
            }
        }
        for (i, kind) in kinds.iter().enumerate() {
            let (early, late) = (most[0][i], most[1][i]);
            println!("{kind:>17}: {early:?}, later {late:?}");
            assert!(late.0 <= early.0 * 5 / 4 + 2 && late.1 <= early.1 * 5 / 4, "{kind} grows");
        }
        assert!(s.bases("app").len() < 40, "{:?}", s.bases("app"));
        assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
    }
}

/// Stop a compaction before each of its writes in turn. Whatever is left must restore, and the next
/// compaction must finish the job.
fn crash_between_any_two_steps(mut opts: S3VfsOptions) {
    opts.compact_every_txids = 0;
    let s = Bucket::new();
    let mut w = Writer::open(&s, opts.clone());
    for _ in 0..16 {
        w.commits(15, 10 * MINUTE);
        w.db.compact_and_gc().unwrap();
    }
    w.commits(15, 10 * MINUTE);
    // The last commits before this compaction and the ones its window must still hold after it.
    let head = w.db.current_txid();
    let needed: Vec<u64> = if opts.retain_duration_secs == 0 {
        // The start of the window one by one, then a sample.
        (head - 31..head - 26).chain((head - 26..=head).step_by(5)).collect()
    } else {
        let day_ago = chrono::Utc::now().timestamp_millis() - DAY;
        let start = resolve_txid_at_timestamp_with_store(s.clone(), "app", day_ago);
        vec![start.unwrap().unwrap().txid, head - 40, head - 15, head - 4, head - 1, head]
    };
    let mut crashes = 0;
    for survive in 0.. {
        let s = s.fork();
        let budget = AtomicI64::new(survive);
        let dead = Arc::new(AtomicBool::new(false));
        let was_dead = dead.clone();
        let db = S3SqliteDb::open_with_store(s.clone(), opts.clone()).unwrap();
        s.on_request(move |op, key| {
            if op != Op::Read && budget.fetch_sub(1, Relaxed) <= 0 {
                dead.store(true, Relaxed);
            }
            if dead.load(Relaxed) { Err(unavailable(key)) } else { Ok(()) }
        });
        let _ = db.compact_and_gc();
        drop(db);
        *s.hook.lock() = None;
        println!("stopped after {survive} writes");
        let kept: Vec<u64> = s.frames("app").into_iter().collect();
        let still = |t: &u64| kept.contains(t);
        assert!(still(&needed[0]) && still(&head), "crash {survive} deleted needed frames");
        assert_restores(&s, "app", None, &w.wrote, needed.iter().copied().filter(still));
        let db = S3SqliteDb::open_with_store(s.clone(), opts.clone()).unwrap();
        db.compact_and_gc().unwrap();
        let some = points(&s, "app").enumerate().filter(|(i, _)| i % 14 == 0).map(|(_, t)| t);
        assert_restores(&s, "app", None, &w.wrote, some);
        if !was_dead.load(Relaxed) {
            break;
        }
        crashes += 1;
    }
    println!("stopped at {crashes} different steps");
    assert!(crashes > 15, "only {crashes} steps");
}

#[test]
fn a_crash_between_any_two_steps_loses_nothing_by_count() {
    crash_between_any_two_steps(small_chunks("app"));
}

#[test]
fn a_crash_between_any_two_steps_loses_nothing_by_time() {
    crash_between_any_two_steps(one_day("app"));
}

/// Another node compacts and cleans up right before this node's save, and right before its swap.
#[test]
fn a_lost_race_on_the_manifest_loses_nothing() {
    for at in ["/snapshots/base-", "/manifest.json"] {
        let s = Bucket::new();
        let mut opts = small_chunks("app");
        opts.compact_every_txids = 0;
        let mut w = Writer::open(&s, opts.clone());
        let mut races = 0;
        for _ in 0..12 {
            w.commits(11, 0);
            let slow = S3SqliteDb::open_with_store(s.clone(), opts.clone()).unwrap();
            w.commits(5, 0);
            let peer = Arc::new(parking_lot::Mutex::new(Some(
                S3SqliteDb::open_with_store(s.clone(), opts.clone()).unwrap(),
            )));
            let raced = peer.clone();
            s.on_request(move |op, key| {
                if op == Op::Put && key.contains(at) {
                    // Let go of the lock first: the peer's own requests come through here too.
                    let peer = raced.lock().take();
                    if let Some(peer) = peer {
                        peer.compact_and_gc().unwrap();
                    }
                }
                Ok(())
            });
            let _ = slow.compact_and_gc();
            *s.hook.lock() = None;
            races += u64::from(peer.lock().is_none());
            assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
        }
        // Sometimes a large commit already published a newer snapshot, and there is nothing to swap.
        assert!(races > 6, "only {races} races");
    }
}

#[test]
fn failing_requests_never_cost_a_point_inside_the_window() {
    let s = Bucket::new();
    let mut opts = one_day("app");
    opts.compact_every_txids = 0;
    let mut w = Writer::open(&s, opts);
    let n = AtomicU64::new(0);
    for round in 0..40 {
        w.commits(12, 10 * MINUTE);
        let start = n.load(Relaxed) + round;
        let count = AtomicU64::new(start);
        s.on_request(move |_, key| {
            let i = count.fetch_add(1, Relaxed).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
            if i.is_multiple_of(12) { Err(unavailable(key)) } else { Ok(()) }
        });
        let _ = w.db.compact_and_gc();
        *s.hook.lock() = None;
        n.fetch_add(1000, Relaxed);
        if round % 8 == 7 {
            let day_ago = chrono::Utc::now().timestamp_millis() - DAY;
            let start = resolve_txid_at_timestamp_with_store(s.clone(), "app", day_ago);
            // An error while history is still shorter than a day.
            let start = start.map_or(1, |f| f.unwrap().txid);
            assert_restores(&s, "app", None, &w.wrote, s.frames("app").range(start..).copied());
        }
    }
    w.db.compact_and_gc().unwrap();
    assert!(*s.frames("app").first().unwrap() > 1, "the first commit should have expired");
    assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
}

/// Nodes whose clocks are up to two hours apart take turns writing.
#[test]
fn clock_skew_between_nodes_never_leaves_a_hole() {
    let s = Bucket::new();
    let mut w = Writer::open(&s, one_day("app"));
    for round in 0..45_i64 {
        let before = s.keys("app/");
        w.commits(10, 10 * MINUTE);
        for k in s.keys("app/").iter().filter(|k| k.ends_with(".ltx") && !before.contains(k)) {
            s.skew(k, (round % 3 - 1) * 2 * HOUR);
        }
    }
    assert!(*s.frames("app").first().unwrap() > 1, "the first commit should have expired");
    assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
}

#[test]
fn every_way_to_restore_reads_an_old_point() {
    let s = Bucket::new();
    let mut w = Writer::open(&s, one_day("app"));
    w.commits(300, 10 * MINUTE);
    let old = *s.frames("app").iter().nth(5).unwrap();
    let copy = |to: &str, branch: bool| {
        if branch {
            branch_sqlite_prefix_with_store_keys(
                s.clone(), "app", to, Some(old), false, None, None, true,
            )
            .unwrap();
        } else {
            clone_sqlite_prefix_with_store_keys(
                s.clone(), "app", to, Some(old), None, false, None, None, true,
            )
            .unwrap();
        }
        let copy = S3SqliteDb::open_with_store(s.clone(), S3VfsOptions::new(to)).unwrap();
        assert_eq!(digest(copy.conn()), w.wrote[&old], "{to}");
    };
    copy("clone", false);
    copy("branch", true);
    // `sql --at`
    let mut opts = S3VfsOptions::new("app");
    opts.pin_txid = Some(old);
    let pinned = S3SqliteDb::open_with_store(s.clone(), opts).unwrap();
    assert_eq!(digest(pinned.conn()), w.wrote[&old]);
    // `restore` adds a commit, and can be undone.
    let before = w.db.current_txid();
    let rep = restore_in_place_with_store(s.clone(), "app", old, None).unwrap();
    assert_eq!(rep.dest_txid, before + 1);
    let mut w = Writer { db: S3SqliteDb::open_with_store(s.clone(), one_day("app")).unwrap(), ..w };
    w.note();
    assert_eq!(w.wrote[&rep.dest_txid], w.wrote[&old]);
    w.commits(60, 10 * MINUTE);
    assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
    assert!(points(&s, "app").any(|t| t == before));
}

/// Above 16 MB, `restore` writes snapshot chunks. It must not reuse old ones that are about to go.
#[test]
fn restoring_a_large_database_stands_on_its_own() {
    let s = Bucket::new();
    let mut opts = S3VfsOptions::new("app");
    opts.retain_txids = 2;
    let mut w = Writer::open(&s, opts.clone());
    let fill = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 4700)
        INSERT INTO items SELECT 5000 + i, 0, hex(zeroblob(1900)) FROM n";
    w.db.conn().execute_batch(fill).unwrap();
    w.note();
    for _ in 0..3 {
        w.commits(3, 0);
        w.db.compact_and_gc().unwrap();
    }
    let old = *s.frames("app").first().unwrap();
    let live = w.db.current_txid();
    assert!(old < live && old > 1);
    let seen = s.keys("app/snapshots/c");
    let rep = restore_in_place_with_store(s.clone(), "app", old, None).unwrap();
    let frame = s.objects.lock()[&format!("app/ltx/{:016x}.ltx", rep.dest_txid)].0.clone();
    let frame = String::from_utf8_lossy(&frame).into_owned();
    assert!(seen.iter().all(|k| !frame.contains(k)), "reuses an old chunk");
    let db = S3SqliteDb::open_with_store(s.clone(), opts).unwrap();
    let mut w = Writer { db, ..w };
    w.note();
    assert_eq!(w.wrote[&rep.dest_txid], w.wrote[&old]);
    for _ in 0..3 {
        w.commits(3, 0);
        w.db.compact_and_gc().unwrap();
        assert_restores(&s, "app", None, &w.wrote, points(&s, "app"));
    }
}

#[test]
fn points_from_before_a_rekey_still_restore_with_the_old_key_attached() {
    let s = Bucket::new();
    let mut opts = one_day("app");
    opts.encryption_key = Some(key(1));
    let mut w = Writer::open(&s, opts.clone());
    w.commits(200, 10 * MINUTE);
    rekey_prefix_with_store(s.clone(), "app", key(2), Some(key(1))).unwrap();
    let both = key(2).with_previous(key(1));
    opts.encryption_key = Some(both.clone());
    let mut w = Writer { db: S3SqliteDb::open_with_store(s.clone(), opts).unwrap(), ..w };
    w.note();
    for _ in 0..3 {
        w.commits(16, 10 * MINUTE);
        assert_restores(&s, "app", Some(&both), &w.wrote, points(&s, "app"));
    }
}

/// The first `rekey --envelope` of a database with a plain key rewrites it under a new inner key.
#[test]
fn points_from_before_the_move_to_an_envelope_key_still_restore() {
    let s = Bucket::new();
    let mut opts = one_day("app");
    opts.encryption_key = Some(key(1));
    let mut w = Writer::open(&s, opts.clone());
    w.commits(200, 10 * MINUTE);
    rekey_envelope_with_store(s.clone(), "app", key(1), key(2), None).unwrap();
    let both = key(2).with_previous(key(1));
    opts.encryption_key = Some(both.clone());
    let mut w = Writer { db: S3SqliteDb::open_with_store(s.clone(), opts).unwrap(), ..w };
    w.note();
    w.commits(20, 10 * MINUTE);
    assert_restores(&s, "app", Some(&both), &w.wrote, points(&s, "app"));
}

/// `rekey --envelope` swaps the outer key with one write. Saved snapshots must not keep a copy that the
/// retired key still opens.
#[test]
fn rotating_an_envelope_key_covers_old_points() {
    let s = Bucket::new();
    let mut opts = one_day("app");
    opts.encryption_key = Some(key(1));
    opts.envelope_encryption = true;
    let mut w = Writer::open(&s, opts.clone());
    w.commits(200, 10 * MINUTE);
    rekey_envelope_with_store(s.clone(), "app", key(1), key(2), None).unwrap();
    opts.encryption_key = Some(key(2));
    let mut w = Writer { db: S3SqliteDb::open_with_store(s.clone(), opts).unwrap(), ..w };
    w.commits(40, 10 * MINUTE);
    assert_restores(&s, "app", Some(&key(2)), &w.wrote, points(&s, "app"));
    let old = *s.frames("app").first().unwrap();
    assert!(restore(&s, "app", old, Some(&key(1))).is_err(), "the retired key still works");
    for k in s.keys("app/snapshots/base-") {
        let body = String::from_utf8(s.objects.lock()[&k].0.clone()).unwrap();
        assert!(!body.contains("wrapped_dek"), "{k} holds a wrapped key");
    }
}

#[test]
fn shred_and_forced_overwrites_leave_no_old_snapshot() {
    let s = Bucket::new();
    let mut w = Writer::open(&s, one_day("app"));
    w.commits(200, 10 * MINUTE);
    assert!(verify_prefix_streaming_with_store(s.clone(), "app", None, None).unwrap().ok);
    assert!(repair_prefix_with_store(s.clone(), "app").unwrap().ok);
    let history = s.fork();
    // `push --force` starts over at txid 1. An old snapshot must not answer for the new history.
    let path = tmp("other");
    let other = Connection::open(&path).unwrap();
    other.execute_batch("CREATE TABLE other (a); INSERT INTO other VALUES (1)").unwrap();
    push_sqlite_file_with_store_opts(s.clone(), "app", &path, true, None).unwrap();
    assert_eq!(s.keys("app/"), ["app/ltx/0000000000000001.ltx"]);
    let _ = std::fs::remove_file(&path);

    let rep = shred_prefix_with_store(history.clone(), "app").unwrap();
    assert_eq!((rep.remaining_objects, history.keys("app").len()), (0, 0));
}

/// A branch shares its parent's chunks. Both keep their own windows, and the branch doesn't keep the
/// parent's old snapshots alive.
#[test]
fn branches_and_their_parent_both_keep_their_windows() {
    let s = Bucket::new();
    let mut parent = Writer::open(&s, small_chunks("app"));
    parent.small_commits(130);
    let branch = |from: &str, to: &str| {
        branch_sqlite_prefix_with_store_keys(s.clone(), from, to, None, false, None, None, true)
            .unwrap()
    };
    let rep = branch("app", "pr");
    assert!(rep.virtual_branch);
    let mut child = Writer::open(&s, small_chunks("pr"));
    child.wrote.extend(parent.wrote.clone());
    let mut sizes = Vec::new();
    for _ in 0..12 {
        // One row at a time: chunks of large commits stay as long as their frames, and those stay as
        // long as the branch.
        parent.small_commits(23);
        child.commits(23, 0);
        assert_restores(&s, "pr", None, &child.wrote, points(&s, "pr"));
        let head = parent.db.current_txid();
        let kept = points(&s, "app").filter(|t| *t + 32 > head);
        assert_restores(&s, "app", None, &parent.wrote, kept);
        sizes.push((s.usage("app/", "/snapshots/c").1, s.bases("app").len()));
    }
    let (early, late) = (sizes[..6].iter().max().unwrap(), sizes[6..].iter().max().unwrap());
    assert!(late.0 <= early.0 * 5 / 4 && late.1 <= early.1 + 1, "the branch pins history: {sizes:?}");

    // Back to the parent as one commit, on top of its history.
    promote_branch_with_store(s.clone(), "pr", "app", None, true, None, None).unwrap();
    let db = S3SqliteDb::open_with_store(s.clone(), small_chunks("app")).unwrap();
    let mut parent = Writer { db, ..parent };
    parent.note();
    assert_eq!(digest(parent.db.conn()), digest(child.db.conn()));
    for _ in 0..5 {
        parent.commits(11, 0);
        let head = parent.db.current_txid();
        let kept = points(&s, "app").filter(|t| *t + 32 > head);
        assert_restores(&s, "app", None, &parent.wrote, kept);
    }
}

/// The first snapshots of a branch of a branch use chunks of its grandparent. Those go once the branch
/// in between is gone and no live snapshot needs them. Then a point is refused, never half restored.
#[test]
fn a_branch_of_a_branch_restores_exactly_or_not_at_all() {
    let s = Bucket::new();
    let mut top = Writer::open(&s, small_chunks("app"));
    top.commits(130, 0);
    for (from, to) in [("app", "pr"), ("pr", "pr2")] {
        branch_sqlite_prefix_with_store_keys(s.clone(), from, to, None, false, None, None, true)
            .unwrap();
    }
    let mut branch = Writer::open(&s, small_chunks("pr2"));
    branch.wrote.extend(top.wrote.clone());
    let (mut ok, mut refused) = (0, 0);
    for round in 0..12 {
        top.commits(48, 0);
        branch.commits(16, 0);
        if round == 0 {
            // The branch has compacted once, so its live snapshot has chunks of its own.
            shred_prefix_with_store(s.clone(), "pr").unwrap();
        }
        for t in points(&s, "pr2") {
            match restore(&s, "pr2", t, None) {
                Ok(d) => {
                    assert_eq!(d, branch.wrote[&t], "txid {t} is wrong");
                    ok += 1;
                }
                Err(e) => {
                    assert!(e.contains("can't be restored"), "{e}");
                    refused += 1;
                }
            }
        }
    }
    assert!(ok > 300 && refused > 0, "{ok} exact, {refused} refused");
    // By now its window only holds snapshots of its own.
    assert_restores(&s, "pr2", None, &branch.wrote, points(&s, "pr2"));
}
