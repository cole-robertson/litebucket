//! Databases and changes at random, for the tests that compare a merge with one that reads everything.

pub struct Rng(pub u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15))
    }

    pub fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// Every kind of key. In some, it looks like the rowid and isn't: `INT`, `BIGINT`, `INTEGER ... DESC`. There, the ids are far from the rowids.
/// With a `backfill`, there are many rows, and long ones, so that a change can be in a hundred places that don't touch each other.
pub fn tables(backfill: bool) -> String {
    let many: String = (0..60).map(|i| format!("CREATE TABLE one_of_many_tables_with_ids_of_its_own_{i} (id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT); INSERT INTO one_of_many_tables_with_ids_of_its_own_{i} (a) VALUES ('a'), ('b');")).collect();
    let many = many + &(0..9).map(|i| format!("CREATE TABLE one_to_drop_{i} (id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT); INSERT INTO one_to_drop_{i} (a) VALUES ('a');")).collect::<String>();
    format!(
        "{many}
         CREATE TABLE auto_a (id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT); CREATE INDEX auto_a_a ON auto_a (a);
         CREATE TABLE auto_b (id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT);
         CREATE TABLE no_key (a TEXT);
         CREATE TABLE types (id INTEGER PRIMARY KEY, x, y REAL);
         CREATE TABLE without_rowid (k TEXT PRIMARY KEY, a TEXT) WITHOUT ROWID;
         CREATE TABLE by_text (k TEXT PRIMARY KEY, a TEXT);
         CREATE TABLE by_int (id INT PRIMARY KEY, a TEXT);
         CREATE TABLE by_bigint (id BIGINT PRIMARY KEY, a TEXT);
         CREATE TABLE by_desc (id INTEGER PRIMARY KEY DESC, a TEXT);
         CREATE TABLE another_rowid (rowid TEXT, id INTEGER PRIMARY KEY, a TEXT);
         CREATE TABLE no_case (id TEXT PRIMARY KEY COLLATE NOCASE, a TEXT);
         CREATE TABLE two_keys (a TEXT, b INTEGER, v TEXT, PRIMARY KEY (a, b)); CREATE INDEX two_keys_v ON two_keys (v);
         CREATE TABLE two_keys_without_rowid (a TEXT, b INTEGER, v TEXT, PRIMARY KEY (b, a)) WITHOUT ROWID;
         WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {}) INSERT INTO auto_a (a) SELECT {} || i FROM s;
         INSERT INTO auto_b (a) SELECT a FROM auto_a; INSERT INTO no_key SELECT a FROM auto_a; INSERT INTO types SELECT id, id % 5, id / 3.0 FROM auto_a;
         INSERT INTO without_rowid SELECT id, a FROM auto_a; INSERT INTO by_text SELECT id, a FROM auto_a;
         INSERT INTO by_int SELECT 100000 - id * 7, a FROM auto_a; INSERT INTO by_bigint SELECT id * 7 % 10007, a FROM auto_a; INSERT INTO by_desc SELECT 90000 - id * 5, a FROM auto_a;
         INSERT INTO another_rowid SELECT 100000 - id, id, a FROM auto_a; INSERT INTO no_case SELECT 'Key' || id, a FROM auto_a;
         INSERT INTO two_keys SELECT id % 7, id, a FROM auto_a; INSERT INTO two_keys_without_rowid SELECT * FROM two_keys;",
        if backfill { 9_000 } else { 300 },
        if backfill { "printf('%0100d', i)" } else { "'a'" }
    )
}

/// The column that names a row of this table. A row with a key of its own can get another rowid when it's written again.
#[allow(dead_code)]
pub fn key_of(table: &str) -> &'static str {
    match table {
        "without_rowid" | "by_text" => "k",
        "by_int" | "by_bigint" | "by_desc" | "another_rowid" | "no_case" => "id",
        "two_keys" | "two_keys_without_rowid" => "a || b",
        _ => "_rowid_",
    }
}

/// What a backfill does: a change in a hundred places all over the table.
pub fn backfill(rng: &mut Rng) -> String {
    let t = ["no_key", "by_int", "by_bigint", "by_text", "by_desc", "auto_b"][rng.below(6)];
    format!("UPDATE {t} SET a = 'filled in' || substr(a, 1, 60) WHERE _rowid_ % 90 = 5")
}

/// Some changes, many of them next to `sqlite_sequence`.
pub fn change(rng: &mut Rng, side: &str) -> Vec<String> {
    let mut all = Vec::new();
    for _ in 0..1 + rng.below(12) {
        let auto = ["auto_a".to_string(), "auto_b".to_string(), format!("one_of_many_tables_with_ids_of_its_own_{}", rng.below(60))][rng.below(3)].clone();
        let (n, id) = (rng.below(1_000), 1 + rng.below(330));
        let own = ["by_int", "by_bigint", "by_desc", "another_rowid", "no_case"][n % 5];
        all.push(match rng.below(36) {
            0..=3 => format!("INSERT INTO {auto} (a) VALUES ('{side}{n}')"),
            4 => format!("DELETE FROM {auto} WHERE id = (SELECT max(id) FROM {auto})"),
            5 => format!("INSERT OR IGNORE INTO {auto} (id, a) VALUES ({}, '{side}')", id * 7),
            6 => format!("UPDATE {auto} SET a = '{side}{n}' WHERE id = {id}"),
            7 => format!("DELETE FROM {auto} WHERE id = {id}"),
            8 => format!("UPDATE sqlite_sequence SET seq = {} WHERE name = '{auto}'", n * 3),
            9 => format!("DELETE FROM sqlite_sequence WHERE name = '{auto}'"),
            10 => format!("INSERT INTO no_key VALUES ('{side}{n}'); UPDATE no_key SET a = '{side}' WHERE rowid = {id}"),
            11 => format!("DELETE FROM no_key WHERE rowid = {id}"),
            12 => format!("INSERT OR REPLACE INTO without_rowid VALUES ('{}', '{side}')", id * 2),
            13 => format!("DELETE FROM without_rowid WHERE k = '{id}'; UPDATE by_text SET a = '{side}{n}' WHERE k = '{id}'"),
            14 => format!("CREATE TABLE IF NOT EXISTS new_{} (id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT); INSERT INTO new_{0} (a) VALUES ('{side}')", if n % 2 == 0 { side } else { "both" }),
            15 => format!("DROP TABLE IF EXISTS one_to_drop_{}", n % 9),
            16 => format!("DELETE FROM {} WHERE rowid BETWEEN {id} AND {}", ["auto_a", "auto_b", "no_key", "by_text", "by_int"][n % 5], id + n / 5),
            // Changed, and changed back.
            17 => format!("UPDATE auto_b SET a = 'x' || a WHERE id = {id}; UPDATE auto_b SET a = substr(a, 2) WHERE id = {id}"),
            // Made again, often with the same root page.
            18 => "DROP TABLE auto_b; CREATE TABLE auto_b (id INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT); INSERT INTO auto_b (a) SELECT a FROM auto_a LIMIT 250".into(),
            19 | 20 => {
                let t = ["two_keys", "two_keys_without_rowid"][n % 2];
                format!("UPDATE {t} SET v = '{side}{n}' WHERE a = '{}' AND b = {id}; DELETE FROM {t} WHERE b = {}; INSERT OR REPLACE INTO {t} VALUES ('{side}', {n}, 'new')", id % 7, id / 2)
            }
            // Pages that belong only to an index, and pages that move.
            21 => "REINDEX".into(),
            22 => "PRAGMA incremental_vacuum".into(),
            // In more places than anybody would want to list, as a backfill does.
            23..=25 => format!("UPDATE {} SET a = '{side}{n}' || substr(a, 1, 40) WHERE _rowid_ % {} = {}", ["auto_a", "auto_b", "no_key", "by_text", own][n % 5], [2, 3, 7, 50, 90][n % 5], id % 2),
            // Another number. In `by_text` and `by_int`, the row still has its key.
            26 => format!("UPDATE OR REPLACE auto_a SET id = id + {} WHERE id % 40 = {}", 1_000 + n, id % 40),
            27 => format!("UPDATE OR REPLACE {} SET rowid = rowid + {} WHERE rowid % 30 = {}", ["by_text", "by_int"][n % 2], 5_000 + n, id % 30),
            // The same value to a person, and another one to SQLite: 1, 1.0 and '1', 0.0 and -0.0.
            28 => format!("UPDATE types SET x = CASE typeof(x) WHEN 'integer' THEN x * 1.0 WHEN 'real' THEN CAST(x AS TEXT) WHEN 'text' THEN CAST(x AS BLOB) ELSE id END WHERE id % 7 = {}", id % 7),
            29 => format!("UPDATE types SET x = CASE WHEN x IS -0.0 THEN 0.0 ELSE -0.0 END WHERE id % 9 = {}", id % 9),
            // Keys that look like the rowid, or are one under another name: changed, gone, new, and now and then new on both sides.
            30 => format!("UPDATE {own} SET a = '{side}{n}' WHERE _rowid_ = {id}"),
            31 => format!("DELETE FROM {own} WHERE _rowid_ = {id}"),
            32 | 33 => format!("INSERT OR IGNORE INTO {own} (id, a) VALUES ({}, '{}')", 200_000 + n % 40, if n % 3 == 0 { "the same" } else { side }),
            // The key in other capitals. To `NOCASE`, that's the same one.
            34 => format!("UPDATE no_case SET id = upper(id) WHERE id = 'key{id}'"),
            _ => format!("UPDATE auto_a SET a = '{}' WHERE id = {id}", side.repeat(n * 5)),
        });
    }
    all
}
