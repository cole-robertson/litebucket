//! Databases whose first frames an older release already deleted.
//!
//! `gc_ignores_restore_bases` makes cleanup behave like those releases, and they save no bases.

mod common;

use std::sync::Arc;

use common::*;
use litebucket_vfs::{
    EncryptionKey, S3SqliteDb, S3VfsOptions, branch_sqlite_prefix_with_store_keys,
    recover_history_with_store,
};

const LIVE: &str = "app/manifest.json";

fn opts(chunk_pages: u32) -> S3VfsOptions {
    let mut opts = S3VfsOptions::new("app");
    opts.snapshot_chunk_pages = chunk_pages;
    opts.compact_every_txids = 16;
    opts.retain_txids = 4;
    opts.retain_duration_secs = (DAY / 1000) as u64;
    opts
}

/// Commit under a release without bases until its history has lost its start.
fn cut(s: &Arc<Bucket>, opts: &S3VfsOptions, write: impl Fn(&mut Writer)) -> Writer {
    let mut old = opts.clone();
    old.mutant_hooks.gc_ignores_restore_bases = true;
    let mut w = Writer::open(s, old);
    for _ in 0..25 {
        write(&mut w);
        s.objects.lock().retain(|k, _| !k.contains("/snapshots/base-"));
    }
    assert!(*s.frames("app").first().unwrap() > 1, "the first commit should have expired");
    w
}

/// The same database under this release.
fn upgrade(w: Writer, opts: &S3VfsOptions) -> Writer {
    let db = S3SqliteDb::open_with_store(w.s.clone(), opts.clone()).unwrap();
    Writer { db, ..w }
}

fn live_txid(s: &Bucket) -> u64 {
    let live: serde_json::Value = serde_json::from_slice(&s.objects.lock()[LIVE].0).unwrap();
    live["snapshot_txid"].as_u64().unwrap()
}

fn updates(w: &mut Writer) {
    for _ in 0..16 {
        write(w.db.conn(), w.step);
        w.note();
        w.step += 1;
        w.s.age(10 * MINUTE);
    }
}

/// After an upgrade, restore works from the snapshot that was live at that moment, without waiting for a
/// compaction. From then on nothing more is lost.
#[test]
fn an_upgrade_keeps_everything_from_the_live_snapshot_on() {
    let s = Bucket::new();
    let o = opts(16);
    let mut w = upgrade(cut(&s, &o, updates), &o);
    let from = live_txid(&s);
    for _ in 0..3 {
        write(w.db.conn(), w.step);
        w.note();
        w.step += 1;
    }
    let restorable = |s: &Bucket| s.frames("app").into_iter().filter(move |t| *t >= from);
    assert_restores(&s, "app", None, &w.wrote, restorable(&s));
    let e = restore(&s, "app", from - 1, None).unwrap_err();
    assert!(e.contains(&format!("oldest point that can be restored is txid {from} (")), "{e}");
    assert!(e.contains("recover-history"), "{e}");
    for _ in 0..25 {
        updates(&mut w);
        assert_restores(&s, "app", None, &w.wrote, restorable(&s));
    }
    // The window has moved past the upgrade: every point works again, and the old frames are gone.
    assert!(*s.frames("app").first().unwrap() > from);
    assert_restores(&s, "app", None, &w.wrote, s.frames("app"));
}

/// One chunk holds the whole database, so every old compaction left a complete snapshot behind.
#[test]
fn a_database_of_one_chunk_gets_its_whole_window_back() {
    for key in [None, Some(EncryptionKey::from_bytes([3; 32]))] {
        let s = Bucket::new();
        let mut o = opts(4096);
        o.encryption_key = key.clone();
        let w = cut(&s, &o, updates);
        let (first, live) = (*s.frames("app").first().unwrap(), live_txid(&s));
        assert!(restore(&s, "app", live - 1, key.as_ref()).is_err());
        let rep = recover_history_with_store(s.clone(), "app", key.clone()).unwrap();
        assert!(rep.recovered && rep.rejected.is_empty(), "{rep:?}");
        // The first compaction inside the window, so at most one interval is missing.
        assert!(rep.restorable_from_txid < first + 16, "{first} {rep:?}");
        let back = s.frames("app").range(rep.restorable_from_txid..).copied().collect::<Vec<_>>();
        assert!(back.len() > 20);
        assert_restores(&s, "app", key.as_ref(), &w.wrote, back);
        // Running it again changes nothing, and the upgraded writer keeps what came back.
        let again = recover_history_with_store(s.clone(), "app", key.clone()).unwrap();
        assert!(!again.recovered && again.restorable_from_txid == rep.restorable_from_txid);
        let mut w = upgrade(w, &o);
        for _ in 0..4 {
            updates(&mut w);
            let day_ago = chrono::Utc::now().timestamp_millis() - DAY + MINUTE;
            let start = litebucket_vfs::resolve_txid_at_timestamp_with_store(s.clone(), "app", day_ago);
            // An error while what came back is still shorter than a day.
            let start = start.map_or(0, |f| f.unwrap().txid).max(rep.restorable_from_txid);
            let kept = s.frames("app").range(start..).copied().collect::<Vec<_>>();
            assert_restores(&s, "app", key.as_ref(), &w.wrote, kept);
        }
    }
}

/// A chunk nobody changed for longer than the window was deleted as soon as it was replaced. Snapshots
/// from before that moment stay lost; later ones come back.
#[test]
fn a_cold_chunk_that_changed_recently_limits_what_comes_back() {
    let s = Bucket::new();
    let o = opts(16);
    let warm = |w: &mut Writer| {
        for _ in 0..16 {
            let sql = "UPDATE items SET step = ?1 WHERE id < 3";
            w.db.conn().execute(sql, [w.step as i64]).unwrap();
            w.note();
            w.step += 1;
            w.s.age(10 * MINUTE);
        }
    };
    let mut seeded = Writer::open(&s, {
        let mut old = o.clone();
        old.mutant_hooks.gc_ignores_restore_bases = true;
        old
    });
    let fill = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300)
        INSERT INTO items SELECT i, 0, hex(zeroblob(400)) FROM n";
    seeded.db.conn().execute_batch(fill).unwrap();
    seeded.note();
    for _ in 0..25 {
        warm(&mut seeded);
    }
    seeded.db.conn().execute("UPDATE items SET body = 'thawed' WHERE id = 290", []).unwrap();
    seeded.note();
    let thawed = seeded.db.current_txid();
    for _ in 0..4 {
        warm(&mut seeded);
    }
    s.objects.lock().retain(|k, _| !k.contains("/snapshots/base-"));
    let first = *s.frames("app").first().unwrap();
    let rep = recover_history_with_store(s.clone(), "app", None).unwrap();
    assert!(rep.recovered && first < thawed - 20, "{first} {thawed} {rep:?}");
    assert!((thawed..thawed + 32).contains(&rep.restorable_from_txid), "{thawed} {rep:?}");
    assert!(rep.rejected.iter().any(|r| r.contains("was deleted")), "{rep:?}");
    let back = s.frames("app").range(rep.restorable_from_txid..).copied().collect::<Vec<_>>();
    assert_restores(&s, "app", None, &seeded.wrote, back);
}

/// With every kind of commit, whatever comes back is exact, and what doesn't is refused.
#[test]
fn what_comes_back_is_exact() {
    for chunk_pages in [16, 40, 4096] {
        let s = Bucket::new();
        let o = opts(chunk_pages);
        let w = cut(&s, &o, |w| w.commits(16, 10 * MINUTE));
        let rep = recover_history_with_store(s.clone(), "app", None).unwrap();
        println!("{chunk_pages} pages: from {:?}, {rep:?}", s.frames("app").first());
        let mut ok = 0;
        for t in s.frames("app") {
            match restore(&s, "app", t, None) {
                Ok(d) => {
                    assert_eq!(d, w.wrote[&t], "txid {t} is wrong");
                    ok += 1;
                }
                Err(e) => assert!(t < rep.restorable_from_txid, "txid {t}: {e}"),
            }
        }
        assert!(ok > 0);
    }
}

/// A large commit that lost its race leaves chunks of a transaction that never happened.
#[test]
fn chunks_of_a_rejected_commit_are_never_used() {
    let s = Bucket::new();
    let o = opts(4096);
    let w = cut(&s, &o, updates);
    // Take the oldest old snapshot and change a row that no later commit touched.
    let chunks = s.keys("app/snapshots/c");
    let folds: Vec<&String> = chunks.iter().collect();
    let good = s.objects.lock()[folds[0]].0.clone();
    let rejected = {
        let (hdr, pages) = litebucket_vfs::ltx::decode_ltx_pages_with_key(&good, None).unwrap();
        let last = pages.len() as u32;
        let mut pages: std::collections::BTreeMap<u32, Vec<u8>> = pages.into_iter().collect();
        pages.get_mut(&last).unwrap().fill(0xAB);
        litebucket_vfs::ltx::encode_ltx(
            hdr.flags, hdr.page_size, hdr.commit_pages, hdr.min_txid, hdr.max_txid,
            hdr.timestamp_ms, &pages,
        )
        .unwrap()
    };
    // Next to the real one: ambiguous.
    let twin = format!("{}zz.ltx", folds[0].strip_suffix(".ltx").unwrap());
    s.objects.lock().insert(twin.clone(), (rejected.clone(), "\"twin\"".into()));
    let rep = recover_history_with_store(s.fork(), "app", None).unwrap();
    assert!(rep.rejected[0].contains("more than once"), "{rep:?}");
    // Instead of the real one.
    s.objects.lock().remove(&twin);
    s.objects.lock().insert(folds[0].clone(), (rejected, "\"other\"".into()));
    let rep = recover_history_with_store(s.clone(), "app", None).unwrap();
    assert!(rep.recovered && !rep.rejected.is_empty(), "{rep:?}");
    let back = s.frames("app").range(rep.restorable_from_txid..).copied().collect::<Vec<_>>();
    assert_restores(&s, "app", None, &w.wrote, back);
}

/// A branch can keep an old chunk alive after a newer version of it was deleted.
#[test]
fn chunks_held_by_a_branch_prove_nothing() {
    let s = Bucket::new();
    let o = opts(16);
    let mut old = o.clone();
    old.mutant_hooks.gc_ignores_restore_bases = true;
    let mut w = Writer::open(&s, old);
    w.commits(120, 10 * MINUTE);
    branch_sqlite_prefix_with_store_keys(s.clone(), "app", "pr", None, false, None, None, true)
        .unwrap();
    for _ in 0..25 {
        w.commits(16, 10 * MINUTE);
        s.objects.lock().retain(|k, _| !k.contains("/snapshots/base-"));
    }
    let _ = recover_history_with_store(s.clone(), "app", None).unwrap();
    for t in s.frames("app") {
        if let Ok(d) = restore(&s, "app", t, None) {
            assert_eq!(d, w.wrote[&t], "txid {t} is wrong");
        }
    }
}
