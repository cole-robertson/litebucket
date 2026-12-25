//! Find the rows that changed by asking of each changed page who owns it, instead of walking every
//! table. The cost follows the number of changed pages, not the size of the database.
//!
//! The answer must never miss a row, because somebody approves the diff. Two facts carry that:
//!
//! 1. **Every changed page is proven to belong to something, on both sides**, by a pointer that
//!    leads to it: a B-tree page by descending from a root with the page's own first key, an
//!    overflow page by the chain of a cell on a live page, a free page by the freelist. What a page
//!    looks like proves nothing, since a free page keeps the bytes of the table it once was in.
//!    The one exception is an index page, see [`Side::classify`].
//! 2. **A row that differs has a changed page above it, or in its overflow chain.** Take the path
//!    from the table's root to the row on each side. If the two paths end in the same unchanged
//!    leaf, the cell is the same, and a change in its overflow chain is a changed page that no
//!    changed leaf leads to: fact 1 fails. If they end in the same changed leaf, that leaf's rows
//!    are in scope. If they end in different leaves, they part below a changed interior page, so
//!    comparing the children of changed interior pages finds the row, even when neither leaf was
//!    written (a leaf that was only unlinked, for instance).
//!
//! Anything that can't be proven returns `None`, and the caller walks the tables.

use std::collections::HashMap;
use std::rc::Rc;

use super::*;

/// Inclusive rowid interval.
type Span = (i64, i64);
const ALL_ROWS: Span = (i64::MIN, i64::MAX);

/// Child page and the largest rowid below it, in key order. The last child has no upper bound of
/// its own.
type Children = Rc<[(u32, i64)]>;

struct RowidTable {
    name: String,
    columns: i64,
}

/// A live page of a rowid table.
struct Owned {
    page: u32,
    root: u32,
    span: Span,
    interior: bool,
}

/// One version of the database.
struct Side<'a> {
    read: &'a dyn Fn(u32) -> Option<Vec<u8>>,
    layout: SqliteHeaderLayout,
    pages: u32,
    /// By root page. Includes `sqlite_schema`, `sqlite_sequence`, `sqlite_stat1` and shadow tables:
    /// their rows are never reported, but their pages need an owner too.
    rowid_tables: BTreeMap<u32, RowidTable>,
    without_rowid: BTreeMap<String, u32>,
    /// Interior pages read so far. `None` is a leaf.
    nodes: HashMap<u32, Option<Children>>,

    owned: Vec<Owned>,
    /// Changed pages with the type byte of an index B-tree.
    index_like: BTreeSet<u32>,
    /// Changed pages that nothing leads to yet.
    unproven: BTreeSet<u32>,
}

fn u32_at(page: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(page.get(at..at + 4)?.try_into().ok()?))
}

fn u16_at(page: &[u8], at: usize) -> Option<usize> {
    Some(usize::from(u16::from_be_bytes(
        page.get(at..at + 2)?.try_into().ok()?,
    )))
}

/// The rowid of the first cell on a table page, and the number of fields in its record (0 when
/// unknown). `None` if there is no cell.
fn first_cell(page: &[u8]) -> Option<(i64, i64)> {
    if u16_at(page, 3)? == 0 {
        return None;
    }
    if page[0] == 0x05 {
        let cell = page.get(u16_at(page, 12)?..)?;
        return Some((decode_sqlite_varint(cell.get(4..)?)?.0, 0));
    }
    let cell = page.get(u16_at(page, 8)?..)?;
    let (_, len) = decode_sqlite_varint(cell)?;
    let cell = &cell[len..];
    let (rowid, len) = decode_sqlite_varint(cell)?;
    let record = &cell[len..];
    let fields = || {
        let (header, mut at) = decode_sqlite_varint(record)?;
        let mut fields = 0;
        while (at as i64) < header {
            at += decode_sqlite_varint(record.get(at..)?)?.1;
            fields += 1;
        }
        Some(fields)
    };
    Some((rowid, fields().unwrap_or(0)))
}

impl<'a> Side<'a> {
    fn new(conn: &Connection, read: &'a dyn Fn(u32) -> Option<Vec<u8>>) -> Option<Self> {
        let header = read(1)?;
        let layout = parse_sqlite_header_layout(&header)?;
        let pages = u32_at(&header, 28)?;
        // The page count is only valid if the last writer kept it up to date.
        if pages == 0 || header.get(24..28)? != header.get(92..96)? {
            return None;
        }
        let mut side = Self {
            read,
            layout,
            pages,
            rowid_tables: BTreeMap::new(),
            without_rowid: BTreeMap::new(),
            nodes: HashMap::new(),
            owned: Vec::new(),
            index_like: BTreeSet::new(),
            unproven: BTreeSet::new(),
        };
        let schema = RowidTable {
            name: "sqlite_schema".into(),
            columns: 5,
        };
        side.rowid_tables.insert(1, schema);
        let mut stmt = conn
            .prepare(
                "SELECT m.name, m.rootpage, l.ncol, l.wr
                 FROM pragma_table_list l JOIN sqlite_schema m ON m.name = l.name
                 WHERE l.schema = 'main' AND m.type = 'table' AND m.rootpage > 0",
            )
            .ok()?;
        let mut rows = stmt.query([]).ok()?;
        while let Some(row) = rows.next().ok()? {
            let (name, root) = (row.get(0).ok()?, row.get(1).ok()?);
            if row.get(3).ok()? {
                side.without_rowid.insert(name, root);
            } else {
                let columns = row.get(2).ok()?;
                side.rowid_tables.insert(root, RowidTable { name, columns });
            }
        }
        Some(side)
    }

    /// The children of an interior table page. `Some(None)` for a leaf.
    fn children(&mut self, pgno: u32) -> Option<Option<Children>> {
        if let Some(node) = self.nodes.get(&pgno) {
            return Some(node.clone());
        }
        let page = (self.read)(pgno)?;
        let header = if pgno == 1 { 100 } else { 0 };
        let node = match *page.get(header)? {
            0x0D => None,
            0x05 => {
                let cells = u16_at(&page, header + 3)?;
                let mut children = Vec::with_capacity(cells + 1);
                for i in 0..cells {
                    let cell = page.get(u16_at(&page, header + 12 + 2 * i)?..)?;
                    children.push((u32_at(cell, 0)?, decode_sqlite_varint(cell.get(4..)?)?.0));
                }
                children.push((u32_at(&page, header + 8)?, i64::MAX));
                Some(children.into())
            }
            _ => return None,
        };
        self.nodes.insert(pgno, node.clone());
        Some(node)
    }

    /// Each child of an interior page with the rowids it holds, given those of the page itself.
    fn child_spans(&mut self, pgno: u32, (mut lo, hi): Span) -> Option<Vec<(u32, Span)>> {
        let children = self.children(pgno)??;
        let (&(last, _), rest) = children.split_last()?;
        let mut out = Vec::with_capacity(children.len());
        for &(child, max) in rest {
            out.push((child, (lo, max)));
            lo = max.checked_add(1)?;
        }
        out.push((last, (lo, hi)));
        Some(out)
    }

    /// Descend from `root` to where `rowid` belongs. `Some(Some(span))` if `target` is on the way.
    fn find(&mut self, root: u32, rowid: i64, target: u32) -> Option<Option<Span>> {
        let (mut page, mut span) = (root, ALL_ROWS);
        // SQLite's B-tree depth limit is 20. Bound even a malformed cycle.
        for _ in 0..=20 {
            if page == target {
                return Some(Some(span));
            }
            let Some(children) = self.children(page)? else {
                return Some(None);
            };
            let i = children.partition_point(|&(_, max)| max < rowid);
            if i > 0 {
                span.0 = children[i - 1].1.checked_add(1)?;
            }
            if i + 1 < children.len() {
                span.1 = children[i].1;
            }
            page = children.get(i)?.0;
        }
        None
    }

    /// Sort the changed pages by what they can be. Table pages still need an owner, so they come
    /// back with their first rowid and field count.
    ///
    /// An index page is settled by its type byte alone, without finding the index. Rows of a rowid
    /// table are only on pages of type 0x0D, 0x05 and in overflow pages, and an overflow page
    /// starts with a page number, so below 0x02000000 pages (128 GB at 4 KiB) its first byte is 0
    /// or 1. Whether such a page is a live index page or a free one, it holds none of those rows.
    /// WITHOUT ROWID tables do use these types and are handled in [`dirty_scope`].
    fn classify(&mut self, modified: &BTreeSet<u32>) -> Option<Vec<(u32, bool, i64, i64)>> {
        let mut tables = Vec::new();
        // A page past the end is no part of this version.
        for &pgno in modified.range(2..).take_while(|&&p| p <= self.pages) {
            if is_ptrmap_page(pgno, self.layout) {
                continue;
            }
            let page = (self.read)(pgno)?;
            match *page.first()? {
                0x0A | 0x02
                    if self.pages < 0x0200_0000 && !self.rowid_tables.contains_key(&pgno) =>
                {
                    self.index_like.insert(pgno);
                }
                kind @ (0x0D | 0x05) => {
                    let interior = kind == 0x05;
                    if self.rowid_tables.contains_key(&pgno) {
                        self.owned.push(Owned {
                            page: pgno,
                            root: pgno,
                            span: ALL_ROWS,
                            interior,
                        });
                    } else if let Some((rowid, fields)) = first_cell(&page) {
                        tables.push((pgno, interior, rowid, fields));
                    } else {
                        // SQLite leaves no empty page in a tree except its root.
                        self.unproven.insert(pgno);
                    }
                }
                _ => {
                    self.unproven.insert(pgno);
                }
            }
        }
        // Leaves first: they say which table they are likely from, and their parents follow.
        tables.sort_by_key(|t| t.1);
        Some(tables)
    }

    /// Look for the table that owns `pgno` among `roots`.
    fn claim(
        &mut self,
        (pgno, interior, rowid, _): (u32, bool, i64, i64),
        roots: &[u32],
    ) -> Option<Option<u32>> {
        for &root in roots {
            if self.rowid_tables.contains_key(&root)
                && let Some(span) = self.find(root, rowid, pgno)?
            {
                self.owned.push(Owned {
                    page: pgno,
                    root,
                    span,
                    interior,
                });
                return Some(Some(root));
            }
        }
        Some(None)
    }

    /// Give every changed table page its owner. `likely` holds the tables that changed so far, on
    /// either side, latest first. Each table tried costs a read or two, so the order matters.
    fn find_owners(&mut self, modified: &BTreeSet<u32>, likely: &mut Vec<u32>) -> Option<()> {
        let mut rest = Vec::new();
        let tables = self.classify(modified)?;
        for root in self.owned.iter().map(|o| o.root) {
            promote(likely, root);
        }
        for page in tables {
            match self.claim(page, likely)? {
                Some(root) => promote(likely, root),
                None => rest.push(page),
            }
        }
        // A page that was just freed, or is about to be used, is at the head of the freelist. Look
        // there before trying every table.
        self.unproven.extend(rest.iter().map(|p| p.0));
        self.prove_free(2)?;
        for page in rest {
            if !self.unproven.contains(&page.0) {
                continue;
            }
            let fields = page.3;
            let mut others: Vec<(bool, i64, u32)> = self
                .rowid_tables
                .iter()
                .filter(|(root, _)| !likely.contains(root))
                // A record has as many fields as its table has columns, or fewer if the table
                // gained columns since. This only sets the order.
                .map(|(&root, t)| (t.columns < fields, t.columns - fields, root))
                .collect();
            others.sort_unstable();
            let roots: Vec<u32> = likely
                .iter()
                .copied()
                .chain(others.into_iter().map(|o| o.2))
                .collect();
            if let Some(root) = self.claim(page, &roots)? {
                promote(likely, root);
                self.unproven.remove(&page.0);
            }
        }
        Some(())
    }

    /// Strike the pages on the freelist off `pages`. Reads at most `trunks` trunk pages, and stops
    /// when there is nothing left to look for.
    fn strike_free(&self, pages: &mut BTreeSet<u32>, trunks: u32) -> Option<()> {
        let mut trunk = self.layout.first_freelist_trunk;
        let mut read = 0;
        while trunk != 0 && read < trunks && !pages.is_empty() {
            // A list longer than the file is a cycle.
            if read > self.pages {
                return None;
            }
            read += 1;
            pages.remove(&trunk);
            let page = (self.read)(trunk)?;
            let leaves = u32_at(&page, 4)? as usize;
            for leaf in page.get(8..8 + leaves.checked_mul(4)?)?.as_chunks::<4>().0 {
                pages.remove(&u32::from_be_bytes(*leaf));
            }
            trunk = u32_at(&page, 0)?;
        }
        Some(())
    }

    fn prove_free(&mut self, trunks: u32) -> Option<()> {
        let mut unproven = std::mem::take(&mut self.unproven);
        let done = self.strike_free(&mut unproven, trunks);
        self.unproven = unproven;
        done
    }

    /// First page of each overflow chain that starts on one of `pages`.
    fn chains(&self, pages: impl Iterator<Item = u32>) -> Option<Vec<u32>> {
        let mut heads = Vec::new();
        for pgno in pages {
            let page = (self.read)(pgno)?;
            heads.extend(overflow_heads(pgno, &page, self.layout.usable_size).ok()?);
        }
        Some(heads)
    }

    fn follow(&mut self, chains: &[u32]) -> Option<()> {
        for &head in chains {
            let (mut pgno, mut left) = (head, self.pages);
            while pgno != 0 {
                self.unproven.remove(&pgno);
                if self.unproven.is_empty() {
                    return Some(());
                }
                left = left.checked_sub(1)?;
                pgno = u32_at(&(self.read)(pgno)?, 0)?;
            }
        }
        Some(())
    }

    /// Prove the pages that are in no B-tree, cheapest proof first. Every proof starts from a page
    /// that is known to be live: the chains of a page that merely looks like a leaf could lead
    /// anywhere.
    fn prove_the_rest(&mut self, modified: &BTreeSet<u32>) -> Option<()> {
        if self.unproven.is_empty() {
            return Some(());
        }
        let leaves: Vec<u32> = self
            .owned
            .iter()
            .filter(|o| !o.interior)
            .map(|o| o.page)
            // Page 1 is the root of sqlite_schema. Long CREATE statements overflow.
            .chain(modified.contains(&1).then_some(1))
            .collect();
        let (changed, unchanged): (Vec<u32>, Vec<u32>) = self
            .chains(leaves.into_iter())?
            .into_iter()
            .partition(|p| self.unproven.contains(p));
        self.follow(&changed)?;
        self.prove_free(u32::MAX)?;
        if !self.unproven.is_empty() {
            self.follow(&unchanged)?;
        }
        if !self.unproven.is_empty() {
            // What looks like an index page and isn't free is one.
            let mut live = self.index_like.clone();
            self.strike_free(&mut live, u32::MAX)?;
            let chains = self.chains(live.into_iter())?;
            self.follow(&chains)?;
        }
        // An overflow page whose leaf did not change is left over: SQLite overwrites a value in
        // place when its size stays the same.
        self.unproven.is_empty().then_some(())
    }

    /// The children of changed interior pages, unless they are changed interior pages themselves:
    /// where the paths into the table leave the changed part of the tree.
    fn exits(&mut self) -> Option<BTreeSet<(u32, u32, Span)>> {
        let interiors: Vec<(u32, u32, Span)> = self
            .owned
            .iter()
            .filter(|o| o.interior)
            .map(|o| (o.page, o.root, o.span))
            .collect();
        let changed: BTreeSet<u32> = interiors.iter().map(|i| i.0).collect();
        let mut out = BTreeSet::new();
        for (page, root, span) in interiors {
            for (child, span) in self.child_spans(page, span)? {
                if !changed.contains(&child) {
                    out.insert((root, child, span));
                }
            }
        }
        Some(out)
    }
}

fn promote(likely: &mut Vec<u32>, root: u32) {
    if likely.first() != Some(&root) {
        likely.retain(|&r| r != root);
        likely.insert(0, root);
    }
}

/// The tables and rowid ranges that can differ between two versions of a database, given every page
/// that does. `None` when the owner of a page can't be proven.
///
/// `max_ranges` is the most ranges to report for one table before asking for all of it.
pub(super) fn dirty_scope(
    base: (&Connection, &dyn Fn(u32) -> Option<Vec<u8>>),
    other: (&Connection, &dyn Fn(u32) -> Option<Vec<u8>>),
    base_meta: &BTreeMap<String, (String, u32)>,
    other_meta: &BTreeMap<String, (String, u32)>,
    modified: &BTreeSet<u32>,
    max_ranges: usize,
) -> Option<DirtyScopeHint> {
    let mut sides = [Side::new(base.0, base.1)?, Side::new(other.0, other.1)?];
    let [b, o] = &sides;
    if b.layout.page_size != o.layout.page_size
        || b.layout.usable_size != o.layout.usable_size
        || b.layout.has_ptrmap != o.layout.has_ptrmap
    {
        return None;
    }
    // After a VACUUM or a bulk rewrite the walk reads fewer pages than this would.
    if modified.len() > 1024 && modified.len() > b.pages.max(o.pages) as usize / 4 {
        return None;
    }

    let mut likely = Vec::new();
    for side in &mut sides {
        side.find_owners(modified, &mut likely)?;
        side.prove_the_rest(modified)?;
    }

    let mut hint = DirtyScopeHint::default();
    let mut read_whole = |name: &str| {
        hint.dirty_tables.insert(name.into());
        hint.row_scopes.insert(name.into(), TableRowScope::Full);
    };
    // Tables that exist in both versions, with the same definition and root. Read the others whole.
    let mut same: BTreeSet<&str> = BTreeSet::new();
    for name in base_meta.keys().chain(other_meta.keys()) {
        match (base_meta.get(name), other_meta.get(name)) {
            (Some(b), Some(o)) if b == o && b.1 != 0 => {
                same.insert(name);
            }
            _ => read_whole(name),
        }
    }
    let [b, o] = &mut sides;
    for name in &same {
        let root = base_meta[*name].1;
        if b.rowid_tables.get(&root).is_some_and(|t| t.name == *name) {
            continue;
        }
        if b.without_rowid.get(*name) != Some(&root) {
            return None;
        }
        // The keys of this table are records, in a collation we may not know, so there is no key to
        // descend by. Look at every interior page, but only if the change could be here.
        if (!b.index_like.is_empty() || !o.index_like.is_empty())
            && (table_btree_intersects_modified(root, modified, &b.read)?
                || table_btree_intersects_modified(root, modified, &o.read)?)
        {
            read_whole(name);
        }
    }

    let mut ranges: BTreeMap<u32, Vec<Span>> = BTreeMap::new();
    for leaf in b.owned.iter().chain(&o.owned).filter(|p| !p.interior) {
        ranges.entry(leaf.root).or_default().push(leaf.span);
    }
    for &(root, _, span) in b.exits()?.symmetric_difference(&o.exits()?) {
        ranges.entry(root).or_default().push(span);
    }
    for (root, spans) in ranges {
        let Some(table) = b
            .rowid_tables
            .get(&root)
            .filter(|t| same.contains(t.name.as_str()))
        else {
            continue;
        };
        let spans = merge_rowid_ranges(spans);
        let scope = if spans.len() > max_ranges || spans == [ALL_ROWS] {
            TableRowScope::Full
        } else {
            TableRowScope::RowidRanges(spans)
        };
        hint.dirty_tables.insert(table.name.clone());
        hint.row_scopes.insert(table.name.clone(), scope);
    }
    Some(hint)
}

#[cfg(test)]
mod tests;
