//! Foreign keys of the rows a merge writes.
//!
//! `PRAGMA foreign_key_check(t)` looks up one parent for every row of `t`, which on a database in
//! S3 is a request per row. A merge only has to look at its own rows, because a row can only become
//! a violation in one of two ways:
//!
//! 1. the merge inserted or updated it, and its parent does not exist;
//! 2. the merge deleted its parent, or gave the parent another key.
//!
//! That holds when the merge wrote nothing but the rows in its plan. A trigger or an `ON DELETE` /
//! `ON UPDATE` action that wrote more, and any created or dropped table, get the full check.
//!
//! SQLite's own check at `COMMIT` is not enough: it counts violations, so a merge that repairs an
//! old one can commit a new one.

use std::collections::btree_map::Entry;

use rusqlite::StatementStatus;

use super::*;

/// Children of deleted parents are found by reading the whole child table when no index helps.
/// After this many such reads for one merge, one full check is cheaper.
const MAX_CHILD_SCANS: usize = 8;

struct ForeignKey {
    child: String,
    /// The `id` in `PRAGMA foreign_key_list`, and `fkid` in `PRAGMA foreign_key_check`.
    id: i64,
    parent: String,
    from: Vec<String>,
    to: Vec<String>,
}

/// The columns that identify a row, and their values.
type RowId = (Vec<String>, Vec<SqlVal>);

struct ChildQuery {
    sql: String,
    /// The columns it returns, which identify a child.
    id: Vec<String>,
}

pub(super) struct ForeignKeyCheck<'c> {
    conn: &'c Connection,
    keys: Vec<ForeignKey>,
    /// `(index in keys, child)` for each child whose parent the merge deleted or re-keyed.
    left_behind: BTreeSet<(usize, RowId)>,
    /// For each key used so far: how to find the children of a parent row.
    children: BTreeMap<usize, ChildQuery>,
    child_scans: usize,
    /// Check the tables of the plan in full.
    full: bool,
}

struct Column {
    name: String,
    declared: String,
    pk: i64,
}

/// No columns if there is no such table.
fn columns_of(conn: &Connection, table: &str) -> Result<Vec<Column>, VfsError> {
    let mut stmt = conn.prepare_cached("SELECT name, type, pk FROM pragma_table_xinfo(?1)")?;
    let rows = stmt.query_map([table], |r| {
        Ok(Column { name: r.get(0)?, declared: r.get(1)?, pk: r.get(2)? })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

fn primary_key(columns: &[Column]) -> Vec<String> {
    let mut pk: Vec<_> = columns.iter().filter(|c| c.pk > 0).collect();
    pk.sort_by_key(|c| c.pk);
    pk.into_iter().map(|c| c.name.clone()).collect()
}

/// How a column converts what is compared with it. `None` for `ANY`, which depends on `STRICT`.
fn affinity(declared: &str) -> Option<&'static str> {
    let t = declared.to_ascii_uppercase();
    let has = |names: &[&str]| names.iter().any(|n| t.contains(n));
    match () {
        () if t.trim() == "ANY" => None,
        () if has(&["INT"]) => Some("number"),
        () if has(&["CHAR", "CLOB", "TEXT"]) => Some("text"),
        () if t.is_empty() || has(&["BLOB"]) => Some("as is"),
        () => Some("number"),
    }
}

/// `"a" = ?1 AND "b" = ?2`, with an optional table alias.
fn equals(alias: &str, columns: &[String]) -> String {
    let terms = columns.iter().enumerate();
    let terms: Vec<String> = terms
        .map(|(i, c)| format!("{alias}{} = ?{}", quote_sql_ident(c), i + 1))
        .collect();
    terms.join(" AND ")
}

fn list(alias: &str, columns: &[String]) -> String {
    let names: Vec<String> =
        columns.iter().map(|c| format!("{alias}{}", quote_sql_ident(c))).collect();
    names.join(", ")
}

fn bind(values: &[SqlVal]) -> impl rusqlite::Params + '_ {
    rusqlite::params_from_iter(values.iter().map(SqlVal::to_rusqlite))
}

fn row_values(row: &rusqlite::Row<'_>, n: usize) -> Result<Vec<SqlVal>, rusqlite::Error> {
    (0..n).map(|i| row.get(i).map(SqlVal::from_rusqlite)).collect()
}

impl ChildQuery {
    /// The parent row is still there when this runs, so SQLite compares exactly as a foreign key
    /// does, whatever the two columns are declared as.
    fn new(conn: &Connection, key: &ForeignKey, parent_pk: &[String]) -> Result<Self, VfsError> {
        // Reads no row, and reports a key that SQLite can't use at all.
        conn.prepare(&foreign_key_check_sql(&key.child))?;
        let (child, parent) = (columns_of(conn, &key.child)?, columns_of(conn, &key.parent)?);
        let table = quote_sql_ident(&key.child);
        // A WITHOUT ROWID table has no `_rowid_`, and a column of that name hides it.
        let hidden = child.iter().any(|c| c.name.eq_ignore_ascii_case("_rowid_"));
        let id = if hidden || conn.prepare(&format!("SELECT _rowid_ FROM {table}")).is_err() {
            primary_key(&child)
        } else {
            vec!["_rowid_".to_string()]
        };
        let declared = |columns: &[Column], name: &str| {
            let column = columns.iter().find(|c| c.name.eq_ignore_ascii_case(name));
            column.and_then(|c| affinity(&c.declared))
        };
        let mut terms = vec![equals("p.", parent_pk)];
        for (from, to) in key.from.iter().zip(&key.to) {
            // The parent's affinity and collation decide. The collation is that of the left side.
            // A `+` drops the child's affinity, but no index can serve it: only where they differ.
            let same = declared(&child, from).is_some_and(|a| Some(a) == declared(&parent, to));
            let (from, to) = (quote_sql_ident(from), quote_sql_ident(to));
            terms.push(format!("p.{to} = {}c.{from}", if same { "" } else { "+" }));
        }
        let sql = format!(
            "SELECT {} FROM {} p CROSS JOIN {table} c WHERE {}",
            list("c.", &id),
            quote_sql_ident(&key.parent),
            terms.join(" AND "),
        );
        Ok(Self { sql, id })
    }
}

impl<'c> ForeignKeyCheck<'c> {
    pub(super) fn new(conn: &'c Connection, plan: &LogicalMergePlan) -> Result<Self, VfsError> {
        let full = plan.check_all_foreign_keys
            || !plan.tables_to_create.is_empty()
            || !plan.tables_to_drop.is_empty();
        let mut keys: Vec<ForeignKey> = Vec::new();
        if !full {
            let mut stmt = conn.prepare(
                "SELECT m.name, f.id, f.\"table\", f.\"from\", f.\"to\"
                 FROM main.sqlite_master m, pragma_foreign_key_list(m.name) f
                 WHERE m.type = 'table' ORDER BY m.name, f.id, f.seq",
            )?;
            let mut rows = stmt.query([])?;
            while let Some(r) = rows.next()? {
                let (child, id): (String, i64) = (r.get(0)?, r.get(1)?);
                if keys.last().is_none_or(|k| k.child != child || k.id != id) {
                    keys.push(ForeignKey {
                        child,
                        id,
                        parent: r.get(2)?,
                        from: Vec::new(),
                        to: Vec::new(),
                    });
                }
                let key = keys.last_mut().expect("pushed above");
                key.from.push(r.get(3)?);
                key.to.extend(r.get::<_, Option<String>>(4)?);
            }
            for key in keys.iter_mut().filter(|k| k.to.is_empty()) {
                key.to = primary_key(&columns_of(conn, &key.parent)?);
            }
        }
        Ok(Self {
            conn,
            keys,
            left_behind: BTreeSet::new(),
            children: BTreeMap::new(),
            child_scans: 0,
            full,
        })
    }

    /// Call before each operation: finds the children of a parent that is about to go.
    pub(super) fn before(&mut self, op: &MergeRowOp) -> Result<(), VfsError> {
        let has = |list: &[String], c: &String| list.iter().any(|x| x.eq_ignore_ascii_case(c));
        let (table, set, pk_columns, pk_values) = match op {
            _ if self.full => return Ok(()),
            MergeRowOp::Insert { .. } => return Ok(()),
            MergeRowOp::Update { table, columns, pk_columns, pk_values, .. } => {
                (table, Some(columns), pk_columns, pk_values)
            }
            MergeRowOp::Delete { table, pk_columns, pk_values, .. } => {
                (table, None, pk_columns, pk_values)
            }
        };
        for (i, key) in self.keys.iter().enumerate() {
            // An update finds its row by primary key, and never sets those columns.
            let kept = |c: &String| set.is_some_and(|s| !has(s, c) || has(pk_columns, c));
            if !key.parent.eq_ignore_ascii_case(table)
                || !key.to.is_empty() && key.to.iter().all(kept)
            {
                continue;
            }
            let query = match self.children.entry(i) {
                Entry::Occupied(query) => query.into_mut(),
                Entry::Vacant(slot) => slot.insert(ChildQuery::new(self.conn, key, pk_columns)?),
            };
            let mut stmt = self.conn.prepare_cached(&query.sql)?;
            let mut rows = stmt.query(bind(pk_values))?;
            while let Some(row) = rows.next()? {
                let child = (query.id.clone(), row_values(row, query.id.len())?);
                self.left_behind.insert((i, child));
            }
            drop(rows);
            self.child_scans += usize::from(stmt.reset_status(StatementStatus::FullscanStep) > 1000);
        }
        self.full |= self.child_scans > MAX_CHILD_SCANS;
        Ok(())
    }

    /// Call after each operation with the rows it wrote, triggers and actions included.
    pub(super) fn after(&mut self, rows_written: u64) {
        self.full |= rows_written != 1;
    }

    /// Call after the last operation, before `COMMIT`.
    pub(super) fn finish(self, plan: &LogicalMergePlan) -> Result<(), VfsError> {
        if self.full || !self.check_rows(plan)? {
            return verify_foreign_keys_in_tx_scoped(self.conn, plan);
        }
        Ok(())
    }

    /// `false` if a row that the merge wrote can't be found again.
    fn check_rows(&self, plan: &LogicalMergePlan) -> Result<bool, VfsError> {
        let mut usable: BTreeSet<&str> = BTreeSet::new();
        let mut primary_keys: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        let mut found: BTreeSet<(usize, Vec<SqlVal>)> = BTreeSet::new();
        for op in &plan.ops {
            let (table, row): (_, RowId) = match op {
                MergeRowOp::Delete { .. } => continue,
                MergeRowOp::Update { table, pk_columns, pk_values, .. } => {
                    (table, (pk_columns.clone(), pk_values.clone()))
                }
                MergeRowOp::Insert { table, rowid: Some(rowid), uses_rowid: true, .. } => {
                    (table, (vec!["_rowid_".into()], vec![rowid.clone()]))
                }
                MergeRowOp::Insert { table, columns, values, .. } => {
                    let pk = match primary_keys.entry(table) {
                        Entry::Occupied(pk) => pk.get().clone(),
                        Entry::Vacant(slot) => {
                            slot.insert(primary_key(&columns_of(self.conn, table)?)).clone()
                        }
                    };
                    let value = |c: &String| {
                        let at = columns.iter().position(|x| x.eq_ignore_ascii_case(c))?;
                        values.get(at).cloned()
                    };
                    let Some(id) = pk.iter().map(value).collect() else {
                        return Ok(false);
                    };
                    (table, (pk, id))
                }
            };
            for (i, key) in self.keys.iter().enumerate() {
                if !key.child.eq_ignore_ascii_case(table) {
                    continue;
                }
                if usable.insert(&key.child) {
                    // Reads no row, and reports a key that SQLite can't use at all.
                    self.conn.prepare(&foreign_key_check_sql(&key.child))?;
                }
                if !self.check_row(i, &row, &mut found)? {
                    return Ok(false);
                }
            }
        }
        for (i, child) in &self.left_behind {
            // Gone as well, or it has a parent again, or it is a violation.
            self.check_row(*i, child, &mut found)?;
        }
        Ok(true)
    }

    /// Refuses a row without its parent. `false` if there is no such row.
    fn check_row(
        &self,
        i: usize,
        row: &RowId,
        found: &mut BTreeSet<(usize, Vec<SqlVal>)>,
    ) -> Result<bool, VfsError> {
        let key = &self.keys[i];
        let Some(value) = self.read(&key.child, &key.from, row)? else {
            return Ok(false);
        };
        if value.contains(&SqlVal::Null) || found.contains(&(i, value.clone())) {
            return Ok(true);
        }
        // The left side is the parent's column, so its affinity and collation apply, as they do in
        // `PRAGMA foreign_key_check`.
        let parent = quote_sql_ident(&key.parent);
        let sql = format!("SELECT 1 FROM {parent} WHERE {}", equals("", &key.to));
        if self.conn.prepare_cached(&sql)?.exists(bind(&value))? {
            found.insert((i, value));
            return Ok(true);
        }
        let rowid = match self.read(&key.child, &["_rowid_".into()], row) {
            Ok(Some(id)) => match id[..] {
                [SqlVal::Integer(rowid)] => Some(rowid),
                _ => None,
            },
            _ => None, // WITHOUT ROWID
        };
        Err(violation(&key.child, rowid, &key.parent, key.id))
    }

    fn read(
        &self,
        table: &str,
        columns: &[String],
        (id, id_values): &RowId,
    ) -> Result<Option<Vec<SqlVal>>, VfsError> {
        if id.is_empty() || id.len() != id_values.len() {
            return Ok(None);
        }
        let table = quote_sql_ident(table);
        let sql = format!("SELECT {} FROM {table} WHERE {}", list("", columns), equals("", id));
        let mut stmt = self.conn.prepare_cached(&sql)?;
        let mut rows = stmt.query(bind(id_values))?;
        match rows.next()? {
            Some(row) => Ok(Some(row_values(row, columns.len())?)),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests;
