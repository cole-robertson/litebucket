//! Fetch the pages a b-tree points to before SQLite asks for them.
//!
//! SQLite asks for one page at a time, so on a database that is not in memory every row found through
//! an index costs a round trip. Pages that are already in memory say what comes next: an index leaf
//! lists rowids, the table's interior pages say which leaf holds each rowid, and an interior page
//! lists its leaves in key order. `on_miss` follows two patterns, each only after SQLite has taken two
//! steps of it:
//!
//! - rows: the table leaves that the next entries of an index leaf lead to
//! - leaves: the next leaves of a table scan or an index-only scan
//!
//! Everything here is a guess about the future. A wrong guess costs a GET and never changes an answer:
//! a page enters the cache only if its location is still current, under the lock, as in `main_read`.
//! A page that makes no sense ends the guess, and a failed GET is dropped, so SQLite's own read runs.
//! Only reads that miss come through here. The lock-free path for warm reads is not involved.
use super::*;
use crate::logical::decode_sqlite_varint;
use std::sync::LazyLock;

/// One thread per GET, so this also bounds the threads. They start on demand and exit when idle.
const MAX_GETS: usize = 64;
/// One database never takes every thread.
const MAX_GETS_PER_DB: usize = 48;
const IDLE_EXIT: Duration = Duration::from_secs(10);
/// How far to look ahead: a multiple of the pages the scan has used, so a short query wastes little.
const AHEAD_FACTOR: usize = 4;
const MIN_AHEAD: usize = 8;
/// Rows are mostly one GET per page. More than this only adds waste when the query stops.
const MAX_ROW_PAGES: usize = 256;
const MAX_LEAF_PAGES: usize = 1024;
/// Index entries looked at per call, whatever they lead to.
const MAX_ENTRIES: usize = 4096;
/// One GET spans at most 1 MB of 4 KB pages, and skips over at most this many unwanted pages.
const MAX_RUN_PAGES: usize = 256;
const MAX_GAP_PAGES: usize = 4;
const MAX_DEPTH: usize = 20;
/// Interior pages looked at to find the parent of an index leaf.
const MAX_INTERIOR: usize = 4096;
/// Index leaves in the RAM cache compared with the rows SQLite reads, to find the one it is using.
const MAX_LEAVES: usize = 512;
const MAX_SCANS: usize = 4;
const MAX_RECENT: usize = 8;

/// Handles that are scanning a database in the shared RAM cache. They divide the part of it that
/// prefetching may fill. A database with a cache of its own has its own count.
static SHARED_SCANS: LazyLock<Arc<AtomicUsize>> = LazyLock::new(Arc::default);

/// Counts one handle for as long as it scans.
struct Scanning(Arc<AtomicUsize>);

impl Drop for Scanning {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Per-database part, a field of `DbInner`.
pub(super) struct Prefetch {
    pub on: bool,
    pub gets: u64,
    pub pages: u64,
    scans: Arc<AtomicUsize>,
    gauge: Arc<Gauge>,
}

impl Prefetch {
    pub(super) fn new(on: bool) -> Self {
        let gauge = Gauge { running: AtomicUsize::new(0), limit: AtomicUsize::new(MAX_GETS_PER_DB) };
        Self { on, gets: 0, pages: 0, scans: Arc::default(), gauge: Arc::new(gauge) }
    }
}

/// GETs one database has out, and may have: halved when its store pushes back, then back up one by one.
struct Gauge {
    running: AtomicUsize,
    limit: AtomicUsize,
}

// ---------------------------------------------------------------- reading b-tree pages

fn be16(b: &[u8], at: usize) -> Option<usize> {
    Some(u16::from_be_bytes(b.get(at..at + 2)?.try_into().ok()?) as usize)
}

fn be32(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(b.get(at..at + 4)?.try_into().ok()?))
}

fn varint(b: &[u8], at: &mut usize) -> Option<u64> {
    let (v, n) = decode_sqlite_varint(b.get(*at..)?)?;
    *at += n;
    Some(v as u64)
}

/// A column of a record.
#[derive(Clone, Copy)]
struct Column<'a> {
    kind: u64,
    data: &'a [u8],
}

impl Column<'_> {
    fn integer(&self) -> Option<i64> {
        match self.kind {
            1..=6 => Some(self.data.iter().fold(-((self.data[0] >> 7) as i64), |v, &x| (v << 8) | x as i64)),
            8 | 9 => Some(self.kind as i64 - 8),
            _ => None,
        }
    }
}

/// The columns of a record, as far as they are in `b`.
fn columns(b: &[u8]) -> Option<Vec<Column<'_>>> {
    let mut at = 0;
    let mut body = usize::try_from(varint(b, &mut at)?).ok()?;
    let (header, mut out) = (body, Vec::new());
    while at < header {
        let kind = varint(b, &mut at)?;
        let len = match kind {
            0..=4 => kind,
            5 => 6,
            6 | 7 => 8,
            8..=11 => 0,
            n => (n - 12) / 2,
        };
        let end = body.checked_add(usize::try_from(len).ok()?)?;
        let Some(data) = b.get(body..end) else { break };
        out.push(Column { kind, data });
        body = end;
    }
    Some(out)
}

/// One entry of an index.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Entry {
    rowid: i64,
    /// Equal for entries whose first column is equal (longer keys: whose first 64 bytes are).
    group: u64,
}

#[derive(Clone, Copy)]
struct Page<'a> {
    b: &'a [u8],
    h: usize,
    cells: usize,
    interior: bool,
    table: bool,
}

impl<'a> Page<'a> {
    fn new(pgno: u32, b: &'a [u8]) -> Option<Self> {
        let h = if pgno == 1 { 100 } else { 0 };
        let (interior, table) = match *b.get(h)? {
            2 => (true, false),
            5 => (true, true),
            10 => (false, false),
            13 => (false, true),
            _ => return None,
        };
        let cells = be16(b, h + 3)?;
        (h + 12 + 2 * cells <= b.len()).then_some(Self { b, h, cells, interior, table })
    }

    fn cell(&self, i: usize) -> Option<usize> {
        let first = self.h + if self.interior { 12 } else { 8 };
        if i < self.cells { be16(self.b, first + 2 * i) } else { None }
    }

    /// Child `i` of an interior page; there is one more child than there are cells.
    fn child(&self, i: usize) -> Option<u32> {
        be32(self.b, if i == self.cells { self.h + 8 } else { self.cell(i)? })
    }

    /// The rowid of cell `i` in a table. On an interior page: the largest rowid under child `i`.
    fn rowid(&self, i: usize) -> Option<i64> {
        let mut at = self.cell(i)?;
        if self.interior {
            at += 4;
        } else {
            varint(self.b, &mut at)?;
        }
        Some(varint(self.b, &mut at)? as i64)
    }

    /// Entry `i` of an index page. `None` when it spills to another page or does not end in a rowid.
    fn entry(&self, i: usize, usable: usize) -> Option<Entry> {
        let mut at = self.cell(i)? + if self.interior { 4 } else { 0 };
        let len = usize::try_from(varint(self.b, &mut at)?).ok()?;
        if len > (usable - 12) * 64 / 255 - 23 {
            return None;
        }
        let columns = columns(self.b.get(at..at + len)?)?;
        let (first, last) = (columns.first()?, columns.last()?);
        let key = first.data.iter().take(64);
        let group = key.fold(first.kind ^ 0xcbf2_9ce4_8422_2325, |h, &x| (h ^ x as u64).wrapping_mul(0x100_0000_01b3));
        Some(Entry { rowid: last.integer()?, group })
    }

    /// (is an index, table name, root page) of row `i` of `sqlite_schema`.
    fn schema_row(&self, i: usize) -> Option<(bool, Vec<u8>, u32)> {
        let mut at = self.cell(i)?;
        varint(self.b, &mut at)?;
        varint(self.b, &mut at)?;
        let columns = columns(self.b.get(at..)?)?;
        let root = u32::try_from(columns.get(3)?.integer()?).ok()?;
        (root > 1).then(|| (columns[0].data == b"index", columns[2].data.to_vec(), root))
    }
}

/// Why looking ahead stopped.
#[derive(Debug, PartialEq)]
enum Stop {
    /// This page is needed first, and it is not in memory.
    Missing(u32),
    /// The end of the tree or range, or a page that makes no sense.
    End,
}

/// The interior pages from the root down to a leaf, each with the child taken.
type Path = Vec<(u32, usize)>;

/// The database as far as it is in memory. Nothing here fetches.
struct View<'a> {
    g: &'a mut DbInner,
    /// Page size without the bytes reserved at the end of each page.
    usable: usize,
}

impl View<'_> {
    fn has(&self, pgno: u32) -> bool {
        self.g.cache.contains(pgno)
    }

    /// Look at a page in the RAM cache or on the disk cache.
    fn look<R>(&mut self, pgno: u32, f: impl Fn(Page) -> Option<R>) -> Result<R, Stop> {
        let read = |b: &[u8]| Page::new(pgno, b).and_then(&f).ok_or(Stop::End);
        if let Some(r) = self.g.cache.peek_with(pgno, read) {
            return r;
        }
        let g = &mut *self.g;
        if let (Some(l2), Some(loc)) = (g.disk_cache.clone(), g.page_index.get(pgno)) {
            let key = l2_scoped_key(&g.s3_bucket, &loc.key, &g.object_tags);
            let page = l2.lock().get_with_key(&key, loc.start, g.encryption_key.as_ref());
            if let Some(page) = page {
                let r = read(&page);
                insert_prefetched(g, pgno, page);
                return r;
            }
        }
        Err(Stop::Missing(pgno))
    }

    /// Walk down a table towards `rowid`, to a leaf or to the first page that is not in memory. With
    /// `depth` known the leaf itself is not looked at.
    fn seek(&mut self, root: u32, rowid: i64, depth: usize) -> Option<(Path, u32)> {
        let (mut path, mut at) = (Path::new(), root);
        while path.len() < depth {
            let step = self.look(at, |p| {
                if !p.table || !p.interior {
                    return p.table.then_some(None);
                }
                let (mut lo, mut hi) = (0, p.cells);
                while lo < hi {
                    let mid = (lo + hi) / 2;
                    if p.rowid(mid)? < rowid { lo = mid + 1 } else { hi = mid }
                }
                Some(Some((lo, p.child(lo)?)))
            });
            match step {
                Ok(Some((slot, child))) => {
                    path.push((at, slot));
                    at = child;
                }
                Ok(None) | Err(Stop::Missing(_)) => break,
                Err(Stop::End) => return None,
            }
        }
        Some((path, at))
    }

    /// The leaf next to the one at the end of `path`, and the cell that sits between the two.
    fn step(&mut self, path: &Path, dir: isize) -> Result<(Path, u32, (u32, usize)), Stop> {
        let mut next = path.clone();
        let (between, mut leaf) = loop {
            let (page, slot) = next.pop().ok_or(Stop::End)?;
            let cells = self.look(page, |p| p.interior.then_some(p.cells))?;
            if let Some(to) = slot.checked_add_signed(dir).filter(|&to| to <= cells) {
                next.push((page, to));
                break ((page, slot.min(to)), self.look(page, |p| p.child(to))?);
            }
        };
        while next.len() < path.len() {
            let (slot, child) = self.look(leaf, |p| {
                let slot = if dir > 0 { 0 } else { p.cells };
                p.interior.then_some((slot, p.child(slot)?))
            })?;
            next.push((leaf, slot));
            leaf = child;
        }
        Ok((next, leaf, between))
    }

    /// Visit the leaves of an index, as listed by its interior pages, until `f` returns something. This
    /// is how a leaf is found, because keys cannot be compared here (collations).
    fn find_leaf<R>(&mut self, root: u32, mut f: impl FnMut(&mut Self, u32, &Path) -> Option<R>) -> Option<R> {
        let children = |p: Page| (p.interior && !p.table).then(|| (0..=p.cells).filter_map(|i| p.child(i)).collect());
        if self.look(root, |p| Some(p.interior || p.table)) == Ok(false) {
            return f(self, root, &Path::new());
        }
        let mut level: Vec<(Path, u32)> = vec![(Path::new(), root)];
        while level.first()?.0.len() < MAX_DEPTH {
            let mut below = Vec::new();
            let mut is_last = None;
            for (mut path, page) in level {
                let Ok(kids) = self.look::<Vec<u32>>(page, children) else { continue };
                // All leaves are at one depth, so a few children say whether this is the last interior level.
                let last = *is_last.get_or_insert_with(|| !kids.iter().take(8).any(|&k| self.look(k, children).is_ok()));
                let depth = path.len();
                path.push((page, 0));
                for (slot, kid) in kids.into_iter().enumerate() {
                    path[depth].1 = slot;
                    if !last {
                        if below.len() == MAX_INTERIOR {
                            return None;
                        }
                        below.push((path.clone(), kid));
                    } else if let Some(r) = f(self, kid, &path) {
                        return Some(r);
                    }
                }
            }
            level = below;
        }
        None
    }

    fn index_entries(&mut self, leaf: u32) -> Result<Vec<Option<Entry>>, Stop> {
        let usable = self.usable;
        self.look(leaf, |p| (!p.interior && !p.table).then(|| (0..p.cells).map(|i| p.entry(i, usable)).collect()))
    }
}

/// Every page fetched ahead of its read enters the RAM cache here.
fn insert_prefetched(g: &mut DbInner, pgno: u32, page: Vec<u8>) {
    if is_sqlite_btree_structural_page(pgno, &page, g.commit_pages) {
        g.cache.insert_main(pgno, page);
    } else {
        g.cache.insert(pgno, page);
    }
}

// ---------------------------------------------------------------- following SQLite

/// A leaf SQLite read, and where it hangs.
#[derive(Default)]
struct Leaf {
    pgno: u32,
    path: Path,
    is_index: bool,
    /// The root of the table, or for an index of the table it is on. 0 until the page has arrived.
    table: u32,
}

/// Index entries still to be turned into table pages.
struct Rows {
    entries: VecDeque<Entry>,
    /// Set while every row had the same first column (`WHERE account_id = ?`): stop where it changes.
    group: Option<u64>,
    table: u32,
    depth: usize,
}

struct Scan {
    /// The leaf that planning has reached.
    path: Path,
    dir: isize,
    rows: Option<Rows>,
    /// The missing pages SQLite should ask for next, in order.
    ahead: VecDeque<u32>,
    used: usize,
    /// Misses since it began that were not part of any scan.
    strays: usize,
    /// The missing page after those, which is not being fetched yet.
    beyond: Option<u32>,
    /// Planning goes on once this page is in memory.
    blocked: Option<u32>,
}

impl Scan {
    fn new(path: Path, dir: isize, rows: Option<Rows>, now: u32) -> Self {
        Self { path, dir, rows, ahead: VecDeque::from([now]), used: 0, strays: 0, beyond: None, blocked: None }
    }

    /// The next page SQLite should ask for.
    fn next(&mut self, v: &mut View) -> Result<u32, Stop> {
        let Some(rows) = &mut self.rows else {
            let (path, leaf, _) = v.step(&self.path, self.dir)?;
            self.path = path;
            return Ok(leaf);
        };
        for _ in 0..64 {
            while let Some(e) = rows.entries.front() {
                if rows.group.is_some_and(|x| x != e.group) {
                    return Err(Stop::End);
                }
                let found = v.seek(rows.table, e.rowid, rows.depth);
                if let Some((_, page)) = found.as_ref().filter(|x| x.0.len() < rows.depth) {
                    return Err(Stop::Missing(*page));
                }
                rows.entries.pop_front();
                if let Some((_, page)) = found {
                    return Ok(page);
                }
            }
            let (path, leaf, between) = v.step(&self.path, self.dir)?;
            let mut entries = v.index_entries(leaf)?;
            if self.dir < 0 {
                entries.reverse();
            }
            // Interior pages of an index hold entries too.
            let usable = v.usable;
            rows.entries.extend(v.look(between.0, |p| p.entry(between.1, usable)));
            rows.entries.extend(entries.into_iter().flatten());
            self.path = path;
        }
        Err(Stop::End)
    }

    /// Plan until `target` missing pages are ahead.
    fn plan(&mut self, v: &mut View, target: usize, want: &mut Vec<u32>) {
        self.blocked = None;
        if let Some(p) = self.beyond.take() {
            self.ahead.push_back(p);
            want.push(p);
        }
        for _ in 0..MAX_ENTRIES {
            match self.next(v) {
                Ok(p) if self.ahead.back() == Some(&p) || v.has(p) => {}
                Ok(p) if self.ahead.len() >= target => {
                    self.beyond = Some(p);
                    break;
                }
                Ok(p) => {
                    self.ahead.push_back(p);
                    want.push(p);
                }
                Err(Stop::Missing(p)) => {
                    self.blocked = Some(p);
                    want.push(p);
                    break;
                }
                Err(Stop::End) => break,
            }
        }
        // The pages above the leaves that follow, so that planning does not have to stop at each of them.
        let mut above = self.path[..self.path.len().saturating_sub(1)].to_vec();
        for _ in 0..=target / 256 {
            let Ok((next, parent, _)) = v.step(&above, self.dir) else { break };
            above = next;
            if !v.has(parent) {
                want.push(parent);
            }
        }
    }

    /// Is this the page the scan expected next? Then look further ahead.
    fn follow(&mut self, v: &mut View, pgno: u32, share: usize, want: &mut Vec<u32>) -> bool {
        if self.blocked == Some(pgno) {
            return true;
        }
        // Pages that have arrived are read without a miss, so all of `ahead` may be behind SQLite by now.
        // When SQLite waits for other pages in between (a join), it does not get far in the time a GET takes.
        let pace = MIN_AHEAD * (1 + self.used / (1 + self.strays));
        let most = if self.rows.is_some() { MAX_ROW_PAGES } else { MAX_LEAF_PAGES }.min(share).min(pace);
        if self.beyond == Some(pgno) {
            self.beyond = None;
            self.ahead.push_back(pgno);
        } else if !self.ahead.contains(&pgno) && self.blocked.is_some_and(|b| v.has(b)) {
            self.plan(v, self.ahead.len() + most.min(MIN_AHEAD * AHEAD_FACTOR), want);
        }
        let Some(at) = self.ahead.iter().position(|&p| p == pgno) else { return false };
        self.ahead.drain(..=at);
        self.used += at + 1;
        let target = (AHEAD_FACTOR * self.used).max(MIN_AHEAD).min(most);
        if self.ahead.len() <= target / 2 {
            self.plan(v, target, want);
        }
        true
    }
}

/// B-tree roots, each with the root of its table. The most recently used come first.
struct Schema {
    cookie: u32,
    trees: Vec<(u32, u32)>,
}

impl Schema {
    fn read(v: &mut View, cookie: u32) -> Option<Self> {
        let (mut todo, mut rows) = (vec![1u32], Vec::new());
        for _ in 0..MAX_INTERIOR {
            let Some(page) = todo.pop() else { break };
            let found = v.look(page, |p| {
                let kids: Vec<u32> = (0..=p.cells).filter(|_| p.interior).filter_map(|i| p.child(i)).collect();
                let rows: Vec<_> = (0..p.cells).filter(|_| !p.interior).filter_map(|i| p.schema_row(i)).collect();
                p.table.then_some((kids, rows))
            });
            let (kids, found) = found.ok()?;
            todo.extend(kids);
            rows.extend(found);
        }
        let tables: HashMap<&[u8], u32> = rows.iter().filter(|r| !r.0).map(|r| (&r.1[..], r.2)).collect();
        let trees = rows.iter().filter_map(|r| Some((r.2, *tables.get(&r.1[..])?))).collect();
        Some(Self { cookie, trees })
    }

    /// Where a leaf hangs. `None` for any other page, or if the pages above it are not in memory.
    fn place(&mut self, v: &mut View, pgno: u32) -> Option<Leaf> {
        let first = v.look(pgno, |p| (!p.interior).then(|| p.table.then(|| p.rowid(0)))).ok()?;
        let (i, path) = self.trees.iter().enumerate().find_map(|(i, &(root, table))| match first {
            Some(_) if root != table => None,
            Some(rowid) => v.seek(root, rowid?, MAX_DEPTH).filter(|x| x.1 == pgno).map(|x| (i, x.0)),
            None => v.find_leaf(root, |_, leaf, path| (leaf == pgno).then(|| (i, path.clone()))),
        })?;
        self.trees[..=i].rotate_right(1);
        Some(Leaf { pgno, path, is_index: first.is_none(), table: self.trees[0].1 })
    }
}

/// What one SQLite file handle is doing. Freed on close, emptied when the lock is released.
#[derive(Default)]
pub(super) struct Predictor {
    /// Queued GETs hold a weak reference, so they die with the statement.
    live: Arc<()>,
    scanning: Option<Scanning>,
    last: u32,
    recent: VecDeque<Leaf>,
    /// Misses in this statement that were not part of any scan.
    strays: usize,
    scans: VecDeque<Scan>,
    schema: Option<Schema>,
}

impl Predictor {
    /// The lock was released: forget the cursors, and drop the GETs that have not started.
    pub(super) fn statement_done(&mut self) {
        if self.last == 0 {
            return; // Nothing was missed.
        }
        (self.last, self.strays) = (0, 0);
        self.recent.clear();
        self.scans.clear();
        if self.scanning.take().is_some() {
            self.live = Arc::default();
        }
    }

    /// Does this page confirm a pattern together with a page read shortly before?
    fn begin(&mut self, v: &mut View, pgno: u32) -> Option<Scan> {
        let cookie = v.g.cache.peek_with(1, |b| be32(b, 40)).flatten()?;
        if self.schema.as_ref().is_none_or(|s| s.cookie != cookie) {
            self.schema = Some(Schema::read(v, cookie)?);
        }
        let schema = self.schema.as_mut()?;
        self.recent.retain_mut(|leaf| {
            if leaf.table != 0 || !v.has(leaf.pgno) {
                return true;
            }
            schema.place(v, leaf.pgno).map(|found| *leaf = found).is_some()
        });
        let leaves = || self.recent.iter().rev().filter(|l| l.table != 0);
        let rows = leaves().filter(|l| !l.is_index).find_map(|row| {
            leaves().filter(|x| x.is_index && x.table == row.table).find_map(|x| rows_from(v, x.pgno, &x.path, row, pgno))
        });
        if let Some(scan) = rows.or_else(|| leaves().find_map(|leaf| leaves_from(v, leaf, pgno))) {
            return Some(scan);
        }
        // The index leaf may have been in memory already, so that nothing was missed there. Look for it in the
        // RAM cache, less and less often.
        let row = leaves().next().filter(|l| !l.is_index && self.strays.is_power_of_two())?;
        let mut budget = MAX_LEAVES;
        schema.trees.iter().filter(|x| x.1 == row.table).find_map(|x| {
            v.find_leaf(x.0, |v, leaf, path| {
                budget -= (budget > 0 && v.has(leaf)) as usize;
                if budget > 0 && v.has(leaf) { rows_from(v, leaf, path, row, pgno) } else { None }
            })
        })
    }

    /// The pages to fetch now, nearest first, if `pgno` is part of a known pattern.
    fn look_ahead(&mut self, v: &mut View, pgno: u32, share: usize) -> Option<Vec<u32>> {
        let mut want = vec![pgno];
        if let Some(i) = (0..self.scans.len()).find(|&i| self.scans[i].follow(v, pgno, share, &mut want)) {
            self.scans.swap(0, i);
            return Some(want);
        }
        let Some(mut scan) = self.begin(v, pgno) else {
            self.strays += 1;
            self.scans.iter_mut().for_each(|s| s.strays += 1);
            self.recent.push_back(Leaf { pgno, ..Default::default() });
            if self.recent.len() > MAX_RECENT {
                self.recent.pop_front();
            }
            return None;
        };
        scan.follow(v, pgno, share, &mut want);
        self.scanning.get_or_insert_with(|| {
            let count = scan_count(v.g);
            count.fetch_add(1, Ordering::Relaxed);
            Scanning(Arc::clone(count))
        });
        self.scans.push_front(scan);
        self.scans.truncate(MAX_SCANS);
        Some(want)
    }
}

/// A scan of the rows that an index leaf lists, if `pgno` is the next one after `row` that was missing.
fn rows_from(v: &mut View, index_leaf: u32, path: &Path, row: &Leaf, pgno: u32) -> Option<Scan> {
    let rowids = v.look(row.pgno, |p| Some(p.rowid(0)?..=p.rowid(p.cells.checked_sub(1)?)?)).ok()?;
    let entries = v.index_entries(index_leaf).ok()?;
    let from = entries.iter().position(|e| e.is_some_and(|e| rowids.contains(&e.rowid)))?;
    let depth = row.path.len();
    let leads_to = |v: &mut View, i: usize| {
        v.seek(row.table, entries[i]?.rowid, depth).filter(|x| x.0.len() == depth).map(|x| x.1)
    };
    // Nearest first, because a cursor moves to a neighbour.
    let mut near = (1..entries.len()).flat_map(|d| [from + d, from.wrapping_sub(d)]).filter(|&i| i < entries.len());
    let to = near.find(|&i| leads_to(v, i) == Some(pgno))?;
    // Rows that were skipped must have been in memory already. Otherwise this is another lookup.
    let mut skipped = from.min(to) + 1..from.max(to);
    if !skipped.all(|i| leads_to(v, i).is_none_or(|p| p == pgno || v.has(p))) {
        return None;
    }
    let (dir, rest) = if to > from {
        (1, entries[to + 1..].iter().flatten().copied().collect())
    } else {
        (-1, entries[..to].iter().rev().flatten().copied().collect())
    };
    let group = entries[from]?.group;
    let group = (entries[to]?.group == group).then_some(group);
    Some(Scan::new(path.clone(), dir, Some(Rows { entries: rest, group, table: row.table, depth }), pgno))
}

/// A scan of leaves in key order, if `pgno` is the next one after `leaf` that was not in memory.
fn leaves_from(v: &mut View, leaf: &Leaf, pgno: u32) -> Option<Scan> {
    for dir in [1, -1] {
        let mut path = leaf.path.clone();
        for _ in 0..16 {
            let Ok((next, page, _)) = v.step(&path, dir) else { break };
            path = next;
            if page == pgno {
                return Some(Scan::new(path, dir, None, pgno));
            }
            if !v.has(page) {
                break;
            }
        }
    }
    None
}

fn scan_count(g: &DbInner) -> &Arc<AtomicUsize> {
    if matches!(g.cache, DbPageCache::Shared(_)) { &SHARED_SCANS } else { &g.prefetch.scans }
}

/// Pages a scan may have ahead of it: a sixteenth of the RAM cache, or a quarter of what is still
/// free in it, shared between the handles that are scanning. New pages push unread ones out of a
/// tenth of the cache, so more would evict its own pages before SQLite gets to them.
fn share_of_cache(g: &DbInner) -> usize {
    let bytes = match &g.cache {
        DbPageCache::Shared(c) => c.capacity() * 4096,
        DbPageCache::Local(c) => c.capacity() * g.page_size,
    };
    (bytes / 16).max(g.cache.available_bytes(g.page_size) / 4) / g.page_size / scan_count(g).load(Ordering::Relaxed).max(1)
}

/// SQLite asked for a page that is not in memory. Fetch what should come next in the background, and
/// return the GET to make for this page when it is part of a known pattern. Read-ahead by page number
/// is for the rest.
pub(super) fn on_miss(g: &mut DbInner, me: &mut Predictor, pgno: u32) -> Option<Box<ColdPageFetchPlan>> {
    let can_fetch = g.s3.supports_parallel_io() && g.self_weak.strong_count() > 0;
    if !g.prefetch.on || g.readahead_pages <= 1 || g.page_size < 512 || pgno <= 1 || !can_fetch {
        return None;
    }
    let share = share_of_cache(g);
    if share < MIN_AHEAD {
        return None;
    }
    // The same page again: the GET for it failed or was overtaken. Leave it to the plain path.
    if std::mem::replace(&mut me.last, pgno) == pgno {
        return None;
    }
    let reserved = g.cache.peek_with(1, |b| b.get(20).copied()).flatten().unwrap_or(0) as usize;
    let usable = g.page_size.saturating_sub(reserved).max(480);
    let want = me.look_ahead(&mut View { g: &mut *g, usable }, pgno, share)?;
    issue(g, &me.live, pgno, want)
}

/// An overlay reads its cloud base with the base's lock held, which would keep the threads that fetch
/// ahead out. So when the page is part of a known pattern, do the GET here first, without the lock.
pub(super) fn before_base_read(base: &Arc<Mutex<DbInner>>, me: &mut Predictor, pgno: u32) {
    let mut g = base.lock();
    let flight = g.in_flight_pages.get(&pgno).cloned();
    if flight.is_none() && !is_absent(&g, pgno) {
        return;
    }
    let plan = on_miss(&mut g, me, pgno);
    if let Some(flight) = flight {
        drop(g);
        flight.wait();
    } else if let Some((job, flight)) = plan.and_then(|plan| Job::new(&g, plan, &Arc::default()).start(&mut g)) {
        drop(g);
        job.fetch(flight);
    }
}

// ---------------------------------------------------------------- fetching

/// Queue GETs for `want` in the order given, except the one that holds `now`, which is returned.
fn issue(g: &mut DbInner, live: &Arc<()>, now: u32, mut want: Vec<u32>) -> Option<Box<ColdPageFetchPlan>> {
    let order: HashMap<u32, usize> = want.iter().enumerate().rev().map(|(i, &p)| (p, i)).collect();
    want.retain(|&p| p > 1 && p <= g.commit_pages && is_absent(g, p));
    want.sort_unstable();
    want.dedup();
    let mut mine = if want.binary_search(&now).is_ok() { take_over(g, now) } else { None };
    if mine.is_some() {
        want.retain(|&p| p != now);
    }
    let mut jobs = Vec::new();
    for (_, start, end, loc, slot_len, mut batch) in
        coalesce_selected_page_runs(&g.page_index, &want, &HashSet::new(), g.page_size, MAX_RUN_PAGES, MAX_GAP_PAGES)
    {
        let at = batch.iter().position(|b| b.0 == now);
        if let Some(at) = at {
            batch.swap(0, at);
        }
        let first = batch.iter().filter_map(|b| order.get(&b.0)).min().copied();
        let plan = Box::new(ColdPageFetchPlan {
            s3: Arc::clone(&g.s3),
            loc_l2_key: l2_scoped_key(&g.s3_bucket, &loc.key, &g.object_tags),
            loc,
            batch,
            batch_start: start,
            batch_end: end,
            slot_len,
            page_size: g.page_size,
            encryption_key: g.encryption_key.clone(),
            allow_plaintext_read: g.allow_plaintext_read,
            disk_cache: g.disk_cache.clone(),
        });
        if at.is_some() {
            mine = Some(plan);
        } else {
            jobs.push((first, Job::new(g, plan, live)));
        }
    }
    jobs.sort_by_key(|j| j.0);
    submit(jobs.into_iter().map(|j| j.1));
    mine
}

/// The GET that was to fetch this page but has not started. Without this a scan would go on page by page
/// while the threads are busy with other databases.
fn take_over(g: &DbInner, now: u32) -> Option<Box<ColdPageFetchPlan>> {
    let mut p = POOL.lock();
    let mine = |j: &Job| Arc::ptr_eq(&j.gauge, &g.prefetch.gauge) && j.reset_gen == g.pager_reset_gen;
    let at = p.queue.iter().position(|j| mine(j) && j.plan.batch.iter().any(|b| b.0 == now))?;
    let mut plan = p.queue.remove(at)?.plan;
    let first = plan.batch.iter().position(|b| b.0 == now)?;
    plan.batch.swap(0, first);
    Some(plan)
}

fn is_absent(g: &DbInner, pgno: u32) -> bool {
    !g.cache.contains(pgno)
        && !g.in_flight_pages.contains_key(&pgno)
        && !is_overridden(g, pgno)
        && !g.disk_cache.as_ref().is_some_and(|l2| {
            g.page_index
                .get(pgno)
                .is_some_and(|loc| l2.lock().contains(&l2_scoped_key(&g.s3_bucket, &loc.key, &g.object_tags), loc.start))
        })
}

/// A newer copy of the page is waiting to be written.
fn is_overridden(g: &DbInner, pgno: u32) -> bool {
    g.dirty_pages.contains_key(pgno) || g.staged_pages.contains_key(&pgno) || g.flushing_pages.contains_key(&pgno)
}

struct Job {
    id: u64,
    /// A thread is about to start it.
    picked: bool,
    plan: Box<ColdPageFetchPlan>,
    db: Weak<Mutex<DbInner>>,
    /// Gone when the statement is.
    live: Weak<()>,
    reset_gen: u64,
    gauge: Arc<Gauge>,
}

/// Like `PageFlightGuard`, but it does not keep the database open while the GET runs.
struct Flight {
    db: Weak<Mutex<DbInner>>,
    pages: Vec<u32>,
    flight: Arc<PageFlight>,
}

impl Drop for Flight {
    fn drop(&mut self) {
        if let Some(db) = self.db.upgrade() {
            let mut g = db.lock();
            for p in &self.pages {
                if g.in_flight_pages.get(p).is_some_and(|f| Arc::ptr_eq(f, &self.flight)) {
                    g.in_flight_pages.remove(p);
                }
            }
        }
        self.flight.finish();
    }
}

impl Job {
    fn new(g: &DbInner, plan: Box<ColdPageFetchPlan>, live: &Arc<()>) -> Self {
        static ID: AtomicU64 = AtomicU64::new(0);
        Self {
            id: ID.fetch_add(1, Ordering::Relaxed),
            picked: false,
            plan,
            db: g.self_weak.clone(),
            live: Arc::downgrade(live),
            reset_gen: g.pager_reset_gen,
            gauge: Arc::clone(&g.prefetch.gauge),
        }
    }

    /// The statement it was for is over.
    fn is_finished(&self) -> bool {
        self.live.strong_count() == 0
    }

    /// The page has not moved since the GET was planned: no commit, refresh, compaction or truncation.
    fn is_current(&self, g: &DbInner, pgno: u32, start: u64) -> bool {
        g.pager_reset_gen == self.reset_gen
            && pgno <= g.commit_pages
            && !is_overridden(g, pgno)
            && g.page_index.get(pgno).is_some_and(|loc| loc.key == self.plan.loc.key && loc.start == start)
    }

    /// Mark the pages that are still wanted as in flight. Readers wait for a page only from here on.
    fn start(mut self, g: &mut DbInner) -> Option<(Self, Flight)> {
        let batch = std::mem::take(&mut self.plan.batch);
        let batch: Vec<_> = batch.into_iter().filter(|&(p, at)| self.is_current(g, p, at) && is_absent(g, p)).collect();
        self.plan.batch_start = batch.iter().map(|b| b.1).min()?;
        self.plan.batch_end = batch.iter().map(|b| b.1).max()? + self.plan.slot_len as u64 - 1;
        let flight = Arc::new(PageFlight::new());
        g.in_flight_pages.extend(batch.iter().map(|b| (b.0, Arc::clone(&flight))));
        g.prefetch.gets += 1;
        let flight = Flight { db: self.db.clone(), pages: batch.iter().map(|b| b.0).collect(), flight };
        self.plan.batch = batch;
        Some((self, flight))
    }

    /// Returns false when the store asked for less.
    fn fetch(self, flight: Flight) -> bool {
        let retries = self.plan.s3.metrics_snapshot().retries;
        let started = Instant::now();
        let got = self.plan.s3.get_range(&self.plan.loc.key, self.plan.batch_start, self.plan.batch_end);
        let elapsed = started.elapsed();
        let calm = !matches!(&got, Err(e) if !matches!(e, S3Error::NotFound(_)))
            && self.plan.s3.metrics_snapshot().retries == retries;
        let pages = got.ok().and_then(|bytes| decode_cold_page_batch(&self.plan, &bytes).ok()).unwrap_or_default();
        if let Some(db) = self.db.upgrade() {
            let mut g = db.lock();
            g.range_latency.record(elapsed);
            for (pgno, start, page) in pages {
                if self.is_current(&g, pgno, start) && !g.cache.contains(pgno) {
                    g.prefetch.pages += 1;
                    insert_prefetched(&mut g, pgno, page);
                }
            }
        }
        drop(flight);
        calm
    }
}

struct Pool {
    queue: VecDeque<Job>,
    threads: usize,
    idle: usize,
}

static POOL: Mutex<Pool> = Mutex::new(Pool { queue: VecDeque::new(), threads: 0, idle: 0 });
static WAKE: Condvar = Condvar::new();

fn submit(jobs: impl ExactSizeIterator<Item = Job>) {
    let mut p = POOL.lock();
    // Here too, because a forked child has a queue but no threads.
    p.drop_finished();
    for _ in 0..jobs.len().min(p.idle) {
        WAKE.notify_one();
    }
    if jobs.len() > p.idle {
        p.add_thread();
    }
    p.queue.extend(jobs);
}

impl Pool {
    fn add_thread(&mut self) {
        if self.threads < MAX_GETS {
            let spawned = std::thread::Builder::new().name("litebucket-prefetch".into()).spawn(worker);
            self.threads += spawned.is_ok() as usize;
        }
    }

    fn drop_finished(&mut self) {
        while self.queue.front().is_some_and(Job::is_finished) {
            self.queue.pop_front();
        }
    }

    /// Pick the oldest job of a database that may have another GET out. It stays in the queue until its pages
    /// are in flight, so that a reader who needs one before that finds it.
    fn pick(&mut self) -> Option<(u64, Weak<Mutex<DbInner>>, Arc<Gauge>)> {
        self.drop_finished();
        let is_free = |j: &Job| j.gauge.running.load(Ordering::Relaxed) < j.gauge.limit.load(Ordering::Relaxed);
        let job = self.queue.iter_mut().find(|j| !j.picked && !j.is_finished() && is_free(j))?;
        job.picked = true;
        job.gauge.running.fetch_add(1, Ordering::Relaxed);
        Some((job.id, job.db.clone(), Arc::clone(&job.gauge)))
    }
}

/// `None` when a reader has taken the job over, or nobody needs it any more.
fn start(id: u64, db: Weak<Mutex<DbInner>>) -> Option<(Job, Flight)> {
    let db = db.upgrade()?;
    let mut g = db.lock();
    let job = {
        let mut p = POOL.lock();
        let at = p.queue.iter().position(|j| j.id == id)?;
        p.queue.remove(at)?
    };
    job.start(&mut g)
}

fn worker() {
    let mut p = POOL.lock();
    loop {
        if let Some((id, db, gauge)) = p.pick() {
            // Each thread that leaves work behind brings in the next one.
            if p.idle == 0 && p.queue.iter().any(|j| !j.picked) {
                p.add_thread();
            }
            drop(p);
            let work = std::panic::AssertUnwindSafe(|| start(id, db).is_none_or(|(job, flight)| job.fetch(flight)));
            let calm = std::panic::catch_unwind(work).unwrap_or(false);
            p = POOL.lock();
            let limit = gauge.limit.load(Ordering::Relaxed);
            let limit = if calm { (limit + 1).min(MAX_GETS_PER_DB) } else { (limit / 2).max(2) };
            gauge.limit.store(limit, Ordering::Relaxed);
            gauge.running.fetch_sub(1, Ordering::Relaxed);
            continue;
        }
        p.idle += 1;
        let slept = WAKE.wait_for(&mut p, IDLE_EXIT);
        p.idle -= 1;
        if slept.timed_out() && p.queue.is_empty() {
            p.threads -= 1;
            return;
        }
    }
}

#[cfg(test)]
#[path = "btree_prefetch_tests.rs"]
mod tests;
