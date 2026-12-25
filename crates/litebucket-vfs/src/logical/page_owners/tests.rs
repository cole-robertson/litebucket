//! The owner lookup against two oracles: a diff that reads every row, and the walk of every table.

use std::cell::RefCell;
use std::path::PathBuf;

use rusqlite::MAIN_DB;

use super::super::*;
use super::dirty_scope;

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: i64) -> i64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as i64
    }
}

struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("lb-owners-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A database being written to, and its state one step earlier.
struct Pair {
    dir: Dir,
    db: Connection,
    page_size: usize,
}

struct Compared {
    owners: Option<DirtyScopeHint>,
    walk: Option<DirtyScopeHint>,
    modified: usize,
    /// Distinct pages the owner lookup read, on both sides.
    read: usize,
    changed_rows: usize,
}

impl Pair {
    fn new(page_size: usize, pragmas: &str, schema: &str) -> Self {
        let dir = Dir::new();
        let db = Connection::open(dir.0.join("now.db")).unwrap();
        db.execute_batch(&format!(
            "PRAGMA page_size={page_size}; PRAGMA synchronous=OFF; PRAGMA journal_mode=MEMORY; {pragmas}; {schema}"
        ))
        .unwrap();
        let pair = Self { dir, db, page_size };
        pair.keep();
        pair
    }

    /// Make the current state the base of the next comparison.
    fn keep(&self) {
        std::fs::copy(self.dir.0.join("now.db"), self.dir.0.join("base.db")).unwrap();
    }

    fn step(&self, sql: &str) -> Compared {
        self.keep();
        self.db
            .execute_batch(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        self.compare(sql, &BTreeSet::new())
    }

    /// `extra` pages count as changed although they may not be, as after a write that put the same
    /// bytes back.
    fn compare(&self, what: &str, extra: &BTreeSet<u32>) -> Compared {
        let base = std::fs::read(self.dir.0.join("base.db")).unwrap();
        let now = std::fs::read(self.dir.0.join("now.db")).unwrap();
        let base_db = Connection::open(self.dir.0.join("base.db")).unwrap();
        compare(
            what,
            self.page_size,
            (&base_db, &base),
            (&self.db, &now),
            extra,
        )
    }
}

fn page(file: &[u8], page_size: usize, pgno: u32) -> Option<&[u8]> {
    let at = (pgno as usize).checked_sub(1)? * page_size;
    file.get(at..at + page_size)
}

fn scoped_diff(
    base: &Connection,
    now: &Connection,
    scope: Option<&DirtyScopeHint>,
) -> Vec<TableRowDiff> {
    let before = read_table_snapshots_from_conn_scoped(
        base,
        scope.map(|s| &s.dirty_tables),
        scope.map(|s| &s.row_scopes),
    )
    .unwrap();
    let after = read_table_snapshots_from_conn_scoped(
        now,
        scope.map(|s| &s.dirty_tables),
        scope.map(|s| &s.row_scopes),
    )
    .unwrap();
    diff_table_snapshots(&before, &after, None, usize::MAX, None)
        .unwrap()
        .1
}

fn compare(
    what: &str,
    page_size: usize,
    (base_db, base): (&Connection, &[u8]),
    (now_db, now): (&Connection, &[u8]),
    extra: &BTreeSet<u32>,
) -> Compared {
    let pages = base.len().max(now.len()).div_ceil(page_size) as u32;
    let modified: BTreeSet<u32> = (1..=pages)
        .filter(|&p| page(base, page_size, p) != page(now, page_size, p) || extra.contains(&p))
        .collect();
    let read = RefCell::new(BTreeSet::new());
    let reader = |file, side| {
        let read = &read;
        move |p| {
            read.borrow_mut().insert((side, p));
            page(file, page_size, p).map(<[u8]>::to_vec)
        }
    };
    let (read_base, read_now) = (reader(base, 0), reader(now, 1));
    let base_meta = list_user_tables_meta(base_db).unwrap();
    let now_meta = list_user_tables_meta(now_db).unwrap();
    let owners = dirty_scope(
        (base_db, &read_base),
        (now_db, &read_now),
        &base_meta,
        &now_meta,
        &modified,
        64,
    );
    let read_by_owners = read.borrow().len();
    let walk = walk_dirty_scope(
        (base_db, &base_meta),
        (now_db, &now_meta),
        &modified,
        read_base,
        read_now,
    );
    let truth = scoped_diff(base_db, now_db, None);
    for (name, scope) in [("owners", &owners), ("walk", &walk)] {
        if let Some(scope) = scope {
            let found = scoped_diff(base_db, now_db, Some(scope));
            assert!(
                found == truth,
                "{name} missed a change after {what}\n{scope:?}\n{modified:?}"
            );
        }
    }
    Compared {
        owners,
        walk,
        modified: modified.len(),
        read: read_by_owners,
        changed_rows: truth
            .iter()
            .map(|t| t.inserted + t.modified + t.deleted)
            .sum(),
    }
}

const RANDOM_SCHEMA: &str = "
    CREATE TABLE plain(id INTEGER PRIMARY KEY, n INTEGER, s TEXT);
    CREATE INDEX plain_n ON plain(n);
    CREATE INDEX plain_s ON plain(s);
    CREATE TABLE auto(id INTEGER PRIMARY KEY AUTOINCREMENT, n INTEGER, s TEXT, at INTEGER);
    CREATE TABLE no_key(n INTEGER, s TEXT);
    CREATE TABLE text_key(k TEXT PRIMARY KEY NOT NULL, n INTEGER, s TEXT);
    CREATE TABLE no_rowid(k INTEGER NOT NULL, n INTEGER, s TEXT, PRIMARY KEY(k, n)) WITHOUT ROWID;
    CREATE INDEX no_rowid_n ON no_rowid(n);
    CREATE TABLE same_shape(id INTEGER PRIMARY KEY, n INTEGER, s TEXT);
    CREATE TABLE untouched(id INTEGER PRIMARY KEY, n INTEGER, s TEXT);
    CREATE VIRTUAL TABLE search USING fts5(body);
    WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM g WHERE i<700)
      INSERT INTO untouched SELECT i, i, hex(randomblob(20)) FROM g;
    INSERT INTO plain SELECT * FROM untouched;
    INSERT INTO same_shape SELECT * FROM untouched;";

/// One random statement. Sizes run from a few bytes to several overflow pages.
fn random_sql(rng: &mut Rng, page_size: i64) -> String {
    let id = rng.below(900) - 50;
    let n = 1 + rng.below(40);
    let len = match rng.below(6) {
        0 => page_size / 2 + rng.below(page_size * 4),
        1 => page_size / 5,
        _ => 1 + rng.below(40),
    };
    let table = ["plain", "auto", "no_key", "same_shape", "text_key"][rng.below(5) as usize];
    let columns = if table == "text_key" {
        "k, n, s"
    } else {
        "n, s"
    };
    let key = if table == "text_key" {
        "hex(randomblob(6)), "
    } else {
        ""
    };
    let rows = |n: i64| {
        format!("WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM g WHERE i<{n})")
    };
    match rng.below(33) {
        0..=4 => format!(
            "{} INSERT INTO {table}({columns}) SELECT {key} i%7, hex(randomblob({len}/2+1)) FROM g",
            rows(n)
        ),
        5 => format!("INSERT OR REPLACE INTO plain VALUES({id}, {n}, hex(zeroblob({len})))"),
        6 => format!("INSERT INTO auto(n) VALUES({n})"),
        7 | 8 => format!("UPDATE {table} SET n=n+1 WHERE rowid={id}"),
        9 => format!(
            "UPDATE {table} SET s=hex(zeroblob({len})) WHERE rowid BETWEEN {id} AND {id}+{n}"
        ),
        // Same size: SQLite writes only the pages whose bytes differ.
        10 => {
            format!("UPDATE {table} SET s=substr(s,1,length(s)-1)||'z' WHERE length(s)>{page_size}")
        }
        11 => format!("UPDATE auto SET at={n} WHERE id={id}"),
        12 => format!("UPDATE OR REPLACE plain SET id=id+{n} WHERE id={id}"),
        13 => format!("DELETE FROM {table} WHERE rowid={id}"),
        14 | 15 => format!("DELETE FROM {table} WHERE rowid BETWEEN {id} AND {id}+{n}*4"),
        16 => format!("DELETE FROM {table} WHERE rowid%{}=0", 2 + n),
        17 if n < 8 => format!("DELETE FROM {table}"),
        18 => format!("UPDATE {table} SET n=n+1 WHERE rowid%{}=0", 2 + n),
        19 => format!(
            "{} INSERT OR REPLACE INTO no_rowid SELECT i*{n}, i, hex(zeroblob({len})) FROM g",
            rows(n)
        ),
        20 => format!(
            "UPDATE no_rowid SET s='{n}' WHERE k={id}; DELETE FROM no_rowid WHERE k%{}=0",
            n + 1
        ),
        21 => format!("INSERT INTO search VALUES('w{n} ' || hex(randomblob({len})))"),
        22 => "DELETE FROM search WHERE rowid IN (SELECT rowid FROM search LIMIT 3)".into(),
        23 => format!(
            "DROP TABLE IF EXISTS extra; CREATE TABLE extra AS SELECT * FROM {table};
             CREATE INDEX extra_s ON extra(s)"
        ),
        24 => "DROP TABLE IF EXISTS extra".into(),
        25 => "DROP INDEX IF EXISTS plain_n; CREATE INDEX plain_n ON plain(n, id)".into(),
        26 => "ANALYZE".into(),
        27 => "PRAGMA incremental_vacuum(3)".into(),
        28 if n < 6 => "VACUUM".into(),
        30 => format!("DELETE FROM {table} WHERE rowid=(SELECT max(rowid) FROM {table})"),
        // One row to a leaf.
        31 => format!(
            "{} INSERT INTO {table}({columns}) SELECT {key} i, hex(randomblob({page_size}/3)) FROM g",
            rows(n)
        ),
        29 => format!("PRAGMA secure_delete={}", n % 2),
        _ => format!("INSERT INTO same_shape(n, s) SELECT n, s FROM {table} WHERE rowid<{n}"),
    }
}

/// `LITEBUCKET_OWNERS_STEPS` and `LITEBUCKET_OWNERS_SEED` make this a soak.
#[test]
fn random_transactions_never_lose_a_row() {
    let env = |name: &str, default: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    };
    let steps = env("LITEBUCKET_OWNERS_STEPS", 240);
    let first_seed = env("LITEBUCKET_OWNERS_SEED", 1);
    let mut rng = Rng(first_seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let (mut found, mut walked, mut gave_up, mut rows, mut pages) = (0, 0, 0, 0, 0);
    let mut pair = None;
    for step in 0..steps {
        if step % 60 == 0 {
            let page_size = [512, 1024, 4096][(step / 60 + first_seed) as usize % 3];
            let vacuum = ["NONE", "NONE", "FULL", "INCREMENTAL"][rng.below(4) as usize];
            pair = Some(Pair::new(
                page_size,
                &format!("PRAGMA auto_vacuum={vacuum}"),
                RANDOM_SCHEMA,
            ));
        }
        let pair = pair.as_ref().unwrap();
        pair.keep();
        let mut done = String::new();
        for _ in 0..1 + rng.below(4) {
            if rng.below(12) == 0 {
                // In place, without touching the leaf.
                let row = pair.db.query_row(
                    "SELECT id, length(s) FROM auto WHERE length(s)>600 ORDER BY id LIMIT 1",
                    [],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
                );
                if let Ok((id, len)) = row {
                    let mut blob = pair.db.blob_open(MAIN_DB, "auto", "s", id, false).unwrap();
                    blob.write_at(b"!", (len - 1 - rng.below(500)) as usize)
                        .unwrap();
                    done += &format!("blob write in auto {id};\n");
                }
                continue;
            }
            let sql = random_sql(&mut rng, pair.page_size as i64);
            pair.db
                .execute_batch(&sql)
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            done += &sql;
            done += ";\n";
        }
        // Now and then, pages that were written but did not change.
        let mut extra = BTreeSet::new();
        for _ in 0..rng.below(8) / 5 * 10 {
            extra.insert(1 + rng.below(300) as u32);
        }
        let result = pair.compare(&format!("seed {first_seed} step {step}:\n{done}"), &extra);
        match (&result.owners, &result.walk) {
            (Some(_), _) => found += 1,
            (None, Some(_)) => walked += 1,
            (None, None) => gave_up += 1,
        }
        rows += result.changed_rows;
        pages += result.modified;
    }
    eprintln!(
        "OWNERS seed={first_seed} steps={steps} by_owner={found} by_walk={walked} read_all={gave_up} changed_rows={rows} changed_pages={pages}"
    );
    // The test proves nothing about a lookup that always gives up.
    assert!(found * 2 > steps, "only {found} of {steps} found by owner");
}

/// What the tables of an ordinary application look like, with several B-tree levels.
const APP_SCHEMA: &str = "
    CREATE TABLE schema_migrations(version varchar NOT NULL PRIMARY KEY);
    CREATE TABLE users(id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, email varchar NOT NULL, name varchar,
      sign_in_count integer DEFAULT 0 NOT NULL, created_at datetime(6) NOT NULL, updated_at datetime(6) NOT NULL);
    CREATE UNIQUE INDEX index_users_on_email ON users(email);
    CREATE TABLE posts(id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, user_id integer NOT NULL, title varchar,
      body text, state integer, created_at datetime(6) NOT NULL, updated_at datetime(6) NOT NULL);
    CREATE INDEX index_posts_on_user_id ON posts(user_id);
    CREATE INDEX index_posts_on_state_and_created_at ON posts(state, created_at);
    CREATE TABLE jobs(id integer primary key autoincrement not null, queue varchar not null, payload text not null,
      attempts integer not null, reserved_at integer, available_at integer not null, created_at integer not null);
    CREATE INDEX jobs_queue_index ON jobs(queue);
    CREATE TABLE sessions(id varchar not null, user_id integer, payload text not null, last_activity integer not null, primary key (id));
    CREATE INDEX sessions_last_activity_index ON sessions(last_activity);
    CREATE TABLE cache(key varchar not null, value text not null, expiration integer not null, primary key (key));
    CREATE TABLE taggings(id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, tag_id integer, post_id integer);
    CREATE INDEX index_taggings ON taggings(tag_id, post_id);
    WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM g WHERE i<6000)
      INSERT INTO posts SELECT i, i%997, 'Post '||i, hex(randomblob(150)), i%3, '2026-12-01 10:00:00', '2026-12-01 10:00:00' FROM g;
    INSERT INTO users SELECT id, 'u'||id||'@example.com', 'User '||id, 0, created_at, updated_at FROM posts WHERE id<=3000;
    INSERT INTO taggings SELECT id, id%50, id FROM posts;
    INSERT INTO jobs SELECT id, 'default', hex(randomblob(200)), 0, NULL, 1, 1 FROM posts WHERE id<=300;
    INSERT INTO sessions SELECT hex(randomblob(20)), id, hex(randomblob(150)), id FROM posts WHERE id<=2000;
    INSERT INTO cache SELECT 'key'||id, hex(randomblob(100)), 1 FROM posts WHERE id<=2000;";

/// The statements that Rails and Laravel send for everyday work, one transaction each.
const ORDINARY_WRITES: [&str; 16] = [
    "INSERT INTO posts(user_id,title,body,state,created_at,updated_at) VALUES(7,'New',hex(randomblob(150)),1,'2026-12-25 10:00:00','2026-12-25 10:00:00')",
    "UPDATE posts SET title='Edited '||abs(random()), updated_at='2026-12-25 11:00:00' WHERE id=(SELECT id FROM posts WHERE id>=1+abs(random())%6000 LIMIT 1)",
    "UPDATE posts SET state=(state+1)%3, updated_at='2026-12-25 12:00:00' WHERE id=(SELECT id FROM posts WHERE id>=1+abs(random())%6000 LIMIT 1)",
    "DELETE FROM posts WHERE id=(SELECT id FROM posts WHERE id>=1+abs(random())%6000 LIMIT 1)",
    "INSERT INTO posts(user_id,title,body,state,created_at,updated_at) VALUES(7,'Long',hex(randomblob(9000)),1,'2026-12-25 10:00:00','2026-12-25 10:00:00')",
    "INSERT INTO users(email,name,created_at,updated_at) VALUES(hex(randomblob(8)),'N','2026-12-25 10:00:00','2026-12-25 10:00:00')",
    "UPDATE users SET sign_in_count=sign_in_count+1, updated_at='2026-12-25 13:00:00' WHERE id=1+abs(random())%3000",
    "INSERT INTO jobs(queue,payload,attempts,available_at,created_at) VALUES('default',hex(randomblob(200)),0,1,1)",
    "UPDATE jobs SET reserved_at=5, attempts=attempts+1 WHERE id=(SELECT min(id) FROM jobs)",
    "DELETE FROM jobs WHERE id=(SELECT min(id) FROM jobs)",
    "INSERT INTO sessions VALUES(hex(randomblob(20)),NULL,hex(randomblob(150)),9000)",
    "UPDATE sessions SET payload=hex(randomblob(160)), last_activity=last_activity+1 WHERE rowid=(SELECT max(rowid) FROM sessions)-abs(random())%1000",
    "DELETE FROM sessions WHERE last_activity<=(SELECT min(last_activity)+20 FROM sessions)",
    "INSERT INTO cache VALUES('key'||(1+abs(random())%2100),hex(randomblob(100)),2) ON CONFLICT(key) DO UPDATE SET value=excluded.value, expiration=excluded.expiration",
    "UPDATE posts SET user_id=user_id+1 WHERE id%200=0",
    "BEGIN; INSERT INTO posts(user_id,title,state,created_at,updated_at) VALUES(3,'Tagged',0,'2026-12-25','2026-12-25');
     INSERT INTO taggings(tag_id,post_id) VALUES(1,last_insert_rowid()); UPDATE users SET updated_at='2026-12-25 14:00:00' WHERE id=3; COMMIT",
];

#[test]
fn ordinary_application_writes_need_no_walk() {
    let pair = Pair::new(4096, "", APP_SCHEMA);
    let pages = std::fs::metadata(pair.dir.0.join("now.db")).unwrap().len() / 4096;
    for round in 0..4 {
        for sql in ORDINARY_WRITES {
            let result = pair.step(sql);
            assert!(
                result.owners.is_some(),
                "round {round} walked every table after {sql}"
            );
            assert!(result.changed_rows > 0, "{sql} changed nothing");
            // Both sides, and `users` and `posts` alone have hundreds of pages each.
            assert!(
                result.read <= 2 * result.modified + 40,
                "{} pages read for {} changed of {pages}: {sql}",
                result.read,
                result.modified
            );
        }
    }
    // A migration, an ANALYZE and an index build are no different.
    for sql in [
        "CREATE TABLE comments(id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, post_id integer, body text);
         CREATE INDEX index_comments_on_post_id ON comments(post_id); INSERT INTO schema_migrations VALUES('20261225')",
        "CREATE INDEX index_posts_on_title ON posts(title)",
        "ALTER TABLE users ADD COLUMN admin boolean DEFAULT 0 NOT NULL",
        "DROP TABLE cache",
        "ANALYZE",
    ] {
        assert!(pair.step(sql).owners.is_some(), "{sql}");
    }
}

#[test]
fn bookkeeping_tables_have_an_owner_and_are_never_reported() {
    let pair = Pair::new(4096, "", APP_SCHEMA);
    let empty = |sql: &str| {
        let result = pair.step(sql);
        assert!(result.modified > 0, "{sql} wrote nothing");
        assert_eq!(result.owners, Some(DirtyScopeHint::default()), "{sql}");
    };
    empty("ANALYZE");
    empty("UPDATE sqlite_sequence SET seq=seq+100 WHERE name='jobs'");
    empty("UPDATE sqlite_stat1 SET stat='1 1' WHERE tbl='posts'");
    empty("REINDEX index_posts_on_user_id");
    empty("CREATE TABLE _litebucket_applied_changesets(id TEXT)");
    empty("INSERT INTO _litebucket_applied_changesets VALUES('cs-1')");
    let scope = pair.step(ORDINARY_WRITES[0]).owners.unwrap();
    assert_eq!(
        scope.dirty_tables.into_iter().collect::<Vec<_>>(),
        ["posts"]
    );
}

/// SQLite overwrites a value of unchanged size in place, and only the pages that differ. A long body
/// followed by `updated_at` changes nothing but an overflow page, which has no way back to its row.
#[test]
fn a_change_that_only_shows_in_an_overflow_page_is_never_dropped() {
    let pair = Pair::new(4096, "", APP_SCHEMA);
    pair.db.execute_batch(ORDINARY_WRITES[4]).unwrap();
    let result = pair.step(
        "UPDATE posts SET updated_at='2026-12-25 23:59:59' WHERE id=(SELECT max(id) FROM posts)",
    );
    assert_eq!(
        (result.modified, result.changed_rows),
        (2, 1),
        "page 1 and one overflow page"
    );
    assert_eq!(result.owners, None);
    assert_eq!(result.walk, None);
}

fn varint_leaf_cell(payload: u64, rowid: u8) -> Vec<u8> {
    // Two-byte varint for the size, one byte for the rowid.
    vec![0x80 | (payload >> 7) as u8, (payload & 0x7f) as u8, rowid]
}

/// Free pages that look like live pages of a table or an index, and that point at a live overflow
/// page. Trusting their looks would explain away a change that nothing else reveals.
#[test]
fn free_pages_that_look_live_prove_nothing() {
    let pair = Pair::new(
        1024,
        "",
        "CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT); CREATE INDEX t_s ON t(s);
         CREATE TABLE decoy(id INTEGER PRIMARY KEY, s TEXT);
         WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM g WHERE i<200)
           INSERT INTO decoy SELECT i, hex(randomblob(30)) FROM g;
         INSERT INTO t SELECT * FROM decoy;
         DROP INDEX t_s;
         INSERT INTO t VALUES(500, hex(zeroblob(1500)));",
    );
    let base_path = pair.dir.0.join("base.db");
    let mut base = std::fs::read(&base_path).unwrap();
    let layout = parse_sqlite_header_layout(&base).unwrap();
    let mut free = BTreeSet::new();
    let read = |p| page(&base, 1024, p).map(<[u8]>::to_vec);
    collect_freelist_pages(layout.first_freelist_trunk, &read, &mut free).unwrap();
    free.remove(&layout.first_freelist_trunk);
    let victim = *free.last().unwrap();

    // The second page of row 500's chain, and the leaf that holds the row.
    let last_leaf = (2..base.len() as u32 / 1024)
        .find(|&p| {
            overflow_heads(p, page(&base, 1024, p).unwrap(), 1024)
                .is_ok_and(|h| h.len() == 1 && !free.contains(&p))
        })
        .unwrap();
    let first = overflow_heads(last_leaf, page(&base, 1024, last_leaf).unwrap(), 1024).unwrap()[0];
    let at = |p: u32| (p as usize - 1) * 1024;
    let second = u32::from_be_bytes(base[at(first)..at(first) + 4].try_into().unwrap());

    // (type byte, payload size that leaves `local` bytes before the overflow pointer)
    let leaf_of_t = page(&base, 1024, last_leaf).unwrap().to_vec();
    let mut index_page = vec![0u8; 1024];
    index_page[0] = 0x0A;
    index_page[4] = 1;
    let (cell, payload) = (300usize, 1200u64);
    index_page[8..10].copy_from_slice(&(cell as u16).to_be_bytes());
    index_page[cell..cell + 2].copy_from_slice(&varint_leaf_cell(payload, 0)[..2]);
    // Aim every possible pointer position at the live page.
    for p in index_page[cell + 2..].as_chunks_mut::<4>().0 {
        *p = second.to_be_bytes();
    }
    let head = overflow_heads(victim, &index_page, 1024).unwrap()[0];
    let shift = head
        .to_be_bytes()
        .iter()
        .position(|&b| b == second.to_be_bytes()[3])
        .unwrap();
    index_page[cell + 2..].rotate_left((shift + 1) % 4);
    assert_eq!(overflow_heads(victim, &index_page, 1024).unwrap(), [second]);

    for decoy in [index_page, leaf_of_t] {
        base[at(victim)..at(victim) + 1024].copy_from_slice(&decoy);
        let mut now = base.clone();
        // The only real change: text in the middle of row 500. The free page changed too, in a byte
        // that belongs to no cell.
        now[at(second) + 100] ^= 1;
        now[at(victim) + 7] ^= 1;
        std::fs::write(&base_path, &base).unwrap();
        let now_path = pair.dir.0.join("forged.db");
        std::fs::write(&now_path, &now).unwrap();
        let base_db = Connection::open(&base_path).unwrap();
        let now_db = Connection::open(&now_path).unwrap();
        let result = compare(
            "a forged free page",
            1024,
            (&base_db, &base),
            (&now_db, &now),
            &BTreeSet::new(),
        );
        assert_eq!((result.modified, result.changed_rows), (2, 1));
        assert_eq!(result.owners, None);

        // Without the change in the row, the free page is all there is.
        now[at(second) + 100] ^= 1;
        std::fs::write(&now_path, &now).unwrap();
        let now_db = Connection::open(&now_path).unwrap();
        let result = compare(
            "a forged free page",
            1024,
            (&base_db, &base),
            (&now_db, &now),
            &BTreeSet::new(),
        );
        assert_eq!(result.owners, Some(DirtyScopeHint::default()));
    }
}

/// Deleting the only row of the last leaf frees that leaf. With a freelist to put it on, SQLite does
/// not write the freed page, and the leaf before it takes over its rowids without a changed byte.
/// Only the parent shows that a row is gone.
#[test]
fn a_leaf_that_was_only_unlinked_is_found() {
    let pair = Pair::new(
        4096,
        "",
        "CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT); CREATE TABLE junk(s TEXT);
         WITH RECURSIVE g(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM g WHERE i<900)
           INSERT INTO t SELECT i, hex(randomblob(1300)) FROM g;
         INSERT INTO junk SELECT s FROM t WHERE id<20; DROP TABLE junk;",
    );
    let result = pair.step("DELETE FROM t WHERE id=900");
    assert_eq!(result.changed_rows, 1);
    assert_eq!(
        result.modified, 3,
        "page 1, the freelist and one interior page"
    );
    let scope = result.owners.unwrap().row_scopes.remove("t").unwrap();
    assert_eq!(scope, TableRowScope::RowidRanges(vec![(899, i64::MAX)]));
}

#[test]
fn a_deleted_range_stays_narrow() {
    let pair = Pair::new(4096, "", APP_SCHEMA);
    let result = pair.step("DELETE FROM posts WHERE id BETWEEN 3000 AND 4000");
    assert_eq!(result.changed_rows, 1001);
    let scope = result.owners.unwrap().row_scopes.remove("posts").unwrap();
    let TableRowScope::RowidRanges(ranges) = scope else {
        panic!("not narrowed");
    };
    assert!(
        ranges.len() == 1 && ranges[0].0 <= 3000 && ranges[0].1 >= 4000,
        "{ranges:?}"
    );
    assert!(ranges[0].1 - ranges[0].0 < 1100, "{ranges:?}");
}
