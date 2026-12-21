use crate::category::{author_majority, classify, TAXONOMY_VERSION};
use crate::model::{type_name, UpstreamVideo, Video};
use std::collections::HashMap;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

/// Read/write separated SQLite access.
///
/// One writer connection (sync, aggregates) plus a small pool of read-only
/// connections. With WAL, readers never block behind the writer, so a full
/// sync (thousands of upserts + aggregate rebuild) cannot starve feed /
/// summary / authors requests the way a single shared Mutex did (first-login
/// requests waited ~27s behind sync writes on the NAS).
pub struct Db {
    writer: Mutex<Connection>,
    readers: Vec<Mutex<Connection>>,
    next_reader: AtomicUsize,
}

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS videos (
  id TEXT PRIMARY KEY,
  aweme_id TEXT, title TEXT, author_id TEXT, author_name TEXT,
  type INTEGER NOT NULL DEFAULT 0, cate_id TEXT,
  tag1 TEXT, tag2 TEXT, tag3 TEXT,
  cover_url TEXT, avatar_url TEXT, avatar_path TEXT,
  file_size INTEGER NOT NULL DEFAULT 0, file_hash TEXT, resolution TEXT,
  duration_ms INTEGER, width INTEGER, height INTEGER,
  create_time INTEGER NOT NULL DEFAULT 0, sync_time INTEGER NOT NULL DEFAULT 0,
  playable INTEGER NOT NULL DEFAULT 1, deleted_at INTEGER, raw_json TEXT,
  rand_key INTEGER NOT NULL DEFAULT 0,
  category TEXT, category_source TEXT
);
CREATE TABLE IF NOT EXISTS authors (
  author_id TEXT PRIMARY KEY, name TEXT, avatar_url TEXT, avatar_path TEXT,
  video_count INTEGER NOT NULL DEFAULT 0, last_sync_time INTEGER NOT NULL DEFAULT 0,
  sample_video_id TEXT
);
CREATE TABLE IF NOT EXISTS collections (
  id TEXT PRIMARY KEY, x_id TEXT, name TEXT, type INTEGER NOT NULL DEFAULT 5,
  cover_url TEXT, video_count INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS sync_state (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS thumb_state (
  id TEXT PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL DEFAULT 0,
  last_error TEXT
);
CREATE TABLE IF NOT EXISTS avatar_state (
  author_id TEXT PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL DEFAULT 0,
  last_error TEXT
);
CREATE TABLE IF NOT EXISTS summary_cache (key TEXT PRIMARY KEY, value INTEGER NOT NULL DEFAULT 0);
CREATE VIRTUAL TABLE IF NOT EXISTS videos_fts USING fts5(
  title, author_name, tag1, tag2, tag3,
  content='videos', content_rowid='rowid', tokenize='trigram'
);
CREATE TRIGGER IF NOT EXISTS videos_ai AFTER INSERT ON videos BEGIN
  INSERT INTO videos_fts(rowid,title,author_name,tag1,tag2,tag3)
  VALUES(new.rowid,new.title,new.author_name,new.tag1,new.tag2,new.tag3);
END;
CREATE TRIGGER IF NOT EXISTS videos_ad AFTER DELETE ON videos BEGIN
  INSERT INTO videos_fts(videos_fts,rowid,title,author_name,tag1,tag2,tag3)
  VALUES('delete',old.rowid,old.title,old.author_name,old.tag1,old.tag2,old.tag3);
END;
CREATE TRIGGER IF NOT EXISTS videos_au AFTER UPDATE OF title,author_name,tag1,tag2,tag3 ON videos BEGIN
  INSERT INTO videos_fts(videos_fts,rowid,title,author_name,tag1,tag2,tag3)
  VALUES('delete',old.rowid,old.title,old.author_name,old.tag1,old.tag2,old.tag3);
  INSERT INTO videos_fts(rowid,title,author_name,tag1,tag2,tag3)
  VALUES(new.rowid,new.title,new.author_name,new.tag1,new.tag2,new.tag3);
END;
"#;

/// Indexes created after the rand_key migration so old DBs upgrade cleanly.
const INDEXES: &str = r#"
CREATE INDEX IF NOT EXISTS idx_videos_type_sync ON videos(type, sync_time DESC) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_videos_author ON videos(author_id, sync_time DESC) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_videos_cate ON videos(cate_id, sync_time DESC) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_videos_sync ON videos(sync_time DESC) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_videos_hash ON videos(file_hash) WHERE file_hash IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_videos_rand ON videos(rand_key) WHERE deleted_at IS NULL AND playable=1;
CREATE INDEX IF NOT EXISTS idx_videos_type_rand ON videos(type, rand_key) WHERE deleted_at IS NULL AND playable=1;
CREATE INDEX IF NOT EXISTS idx_videos_author_rand ON videos(author_id, rand_key) WHERE deleted_at IS NULL AND playable=1;
CREATE INDEX IF NOT EXISTS idx_videos_cate_rand ON videos(cate_id, rand_key) WHERE deleted_at IS NULL AND playable=1;
CREATE INDEX IF NOT EXISTS idx_videos_type_playable ON videos(type) WHERE deleted_at IS NULL AND playable=1;
CREATE INDEX IF NOT EXISTS idx_videos_no_cover ON videos(id)
  WHERE deleted_at IS NULL AND playable=1 AND (cover_url IS NULL OR cover_url='');
CREATE INDEX IF NOT EXISTS idx_videos_category_sync ON videos(category, sync_time DESC) WHERE deleted_at IS NULL AND playable=1;
CREATE INDEX IF NOT EXISTS idx_videos_category_rand ON videos(category, rand_key) WHERE deleted_at IS NULL AND playable=1;
CREATE INDEX IF NOT EXISTS idx_videos_type_category_rand ON videos(type, category, rand_key) WHERE deleted_at IS NULL AND playable=1;
CREATE INDEX IF NOT EXISTS idx_videos_category_stats ON videos(category,
  ((tag1 IS NOT NULL AND tag1<>'') OR (tag2 IS NOT NULL AND tag2<>'') OR (tag3 IS NOT NULL AND tag3<>'')))
  WHERE deleted_at IS NULL AND playable=1;
CREATE INDEX IF NOT EXISTS idx_thumb_state_status ON thumb_state(status, id);
CREATE INDEX IF NOT EXISTS idx_avatar_state_status ON avatar_state(status, author_id);
CREATE INDEX IF NOT EXISTS idx_authors_count ON authors(video_count DESC);
CREATE INDEX IF NOT EXISTS idx_authors_recent ON authors(last_sync_time DESC);
"#;

fn pragmas(conn: &Connection) {
    let _ = conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA synchronous=NORMAL;
         PRAGMA busy_timeout=5000;
         PRAGMA cache_size=-16000;
         PRAGMA temp_store=MEMORY;",
    );
}

/// Deterministic per-video random key (splitmix64 of FNV-1a(id)).
/// Random feed = rotation over the rand_key index: seed picks a start key,
/// pages walk the index and wrap around. O(page) instead of sorting 56k rows.
pub fn rand_key_for(id: &str) -> i64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in id.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    splitmix64(h) as i64
}

pub fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

/// Start key for a random-feed seed.
pub fn seed_start_key(seed: i64) -> i64 {
    splitmix64(seed as u64 ^ 0x51_7c_c1_b7_27_22_0a_95) as i64
}

impl Db {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        pragmas(&conn);
        conn.execute_batch(SCHEMA)?;
        migrate(&conn)?;
        conn.execute_batch(INDEXES)?;
        backfill_rand_keys(&conn)?;
        // Materialize style categories for pre-existing DBs (and after a
        // taxonomy change) so /api/categories works before the next sync.
        let cat_version: i64 = conn
            .query_row("SELECT value FROM sync_state WHERE key='category_taxonomy_version'", [], |r| {
                r.get::<_, String>(0)
            })
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        if cat_version != TAXONOMY_VERSION {
            recompute_categories_conn(&conn)?;
            conn.execute(
                "INSERT INTO sync_state(key,value) VALUES('category_taxonomy_version',?1)
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                params![TAXONOMY_VERSION.to_string()],
            )?;
        }
        let mut readers = Vec::new();
        for _ in 0..4 {
            let r = Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            pragmas(&r);
            readers.push(Mutex::new(r));
        }
        Ok(Self { writer: Mutex::new(conn), readers, next_reader: AtomicUsize::new(0) })
    }

    #[cfg(test)]
    pub fn memory() -> Self {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        migrate(&conn).unwrap();
        conn.execute_batch(INDEXES).unwrap();
        Self { writer: Mutex::new(conn), readers: Vec::new(), next_reader: AtomicUsize::new(0) }
    }

    /// A read connection (never blocks behind sync writes under WAL).
    pub fn read(&self) -> MutexGuard<'_, Connection> {
        if self.readers.is_empty() {
            return self.writer.lock().unwrap();
        }
        let i = self.next_reader.fetch_add(1, Ordering::Relaxed) % self.readers.len();
        // Prefer a free reader; fall back to round-robin blocking.
        for k in 0..self.readers.len() {
            if let Ok(g) = self.readers[(i + k) % self.readers.len()].try_lock() {
                return g;
            }
        }
        self.readers[i].lock().unwrap()
    }

    pub fn write(&self) -> MutexGuard<'_, Connection> {
        self.writer.lock().unwrap()
    }

    /// Upsert one upstream page. Returns rows actually inserted/changed;
    /// unchanged rows are skipped entirely (no write, no FTS trigger churn),
    /// which makes full reconciliation cheap after the first pass.
    pub fn upsert_page(&self, items: &[UpstreamVideo]) -> anyhow::Result<usize> {
        let mut conn = self.writer.lock().unwrap();
        let tx = conn.transaction()?;
        let mut changed = 0usize;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO videos(id,aweme_id,title,author_id,author_name,type,cate_id,tag1,tag2,tag3,
                 cover_url,avatar_url,avatar_path,file_size,file_hash,resolution,create_time,sync_time,playable,deleted_at,raw_json,rand_key,
                 category,category_source)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,NULL,?20,?21,?22,?23)
                 ON CONFLICT(id) DO UPDATE SET aweme_id=excluded.aweme_id,title=excluded.title,
                 author_id=excluded.author_id,author_name=excluded.author_name,type=excluded.type,
                 cate_id=excluded.cate_id,tag1=excluded.tag1,tag2=excluded.tag2,tag3=excluded.tag3,
                 cover_url=excluded.cover_url,avatar_url=excluded.avatar_url,avatar_path=excluded.avatar_path,file_size=excluded.file_size,
                 file_hash=excluded.file_hash,resolution=excluded.resolution,create_time=excluded.create_time,
                 sync_time=excluded.sync_time,playable=excluded.playable,deleted_at=NULL,raw_json=excluded.raw_json,
                 category=CASE WHEN videos.title IS excluded.title AND videos.tag1 IS excluded.tag1
                                AND videos.tag2 IS excluded.tag2 AND videos.tag3 IS excluded.tag3
                               THEN videos.category ELSE excluded.category END,
                 category_source=CASE WHEN videos.title IS excluded.title AND videos.tag1 IS excluded.tag1
                                AND videos.tag2 IS excluded.tag2 AND videos.tag3 IS excluded.tag3
                               THEN videos.category_source ELSE excluded.category_source END
                 WHERE videos.title IS NOT excluded.title OR videos.author_id IS NOT excluded.author_id
                    OR videos.author_name IS NOT excluded.author_name OR videos.type IS NOT excluded.type
                    OR videos.cate_id IS NOT excluded.cate_id OR videos.sync_time IS NOT excluded.sync_time
                    OR videos.playable IS NOT excluded.playable OR videos.deleted_at IS NOT NULL
                    OR videos.file_size IS NOT excluded.file_size OR videos.cover_url IS NOT excluded.cover_url
                    OR videos.avatar_url IS NOT excluded.avatar_url OR videos.avatar_path IS NOT excluded.avatar_path
                    OR videos.tag1 IS NOT excluded.tag1 OR videos.tag2 IS NOT excluded.tag2
                    OR videos.tag3 IS NOT excluded.tag3",
            )?;
            for v in items {
                let tag = |i: usize| v.tags.get(i).cloned();
                // Direct style classification for new/changed rows; the
                // author-majority fill runs in recompute_categories().
                let tag_refs: Vec<&str> = v.tags.iter().map(|t| t.as_str()).collect();
                let category = classify(&v.title, &tag_refs);
                changed += stmt.execute(params![
                    v.id, v.aweme_id, v.title, v.author_id, v.author, v.type_code, v.cate_id,
                    tag(0), tag(1), tag(2), v.cover_url, v.avatar_url, v.avatar_path, v.file_size, v.file_hash,
                    v.resolution, v.create_time, v.sync_time, v.playable as i64, v.raw_json,
                    rand_key_for(&v.id), category, category.map(|_| "direct")
                ])?;
            }
        }
        tx.commit()?;
        Ok(changed)
    }

    pub fn upsert_collections(&self, items: &[(String, Option<String>, String, i64, String)]) {
        let mut conn = self.writer.lock().unwrap();
        let tx = match conn.transaction() {
            Ok(tx) => tx,
            Err(_) => return,
        };
        {
            if let Ok(mut stmt) = tx.prepare(
                "INSERT INTO collections(id,x_id,name,type,cover_url) VALUES(?1,?2,?3,?4,?5)
                 ON CONFLICT(id) DO UPDATE SET x_id=excluded.x_id,name=excluded.name,type=excluded.type,cover_url=excluded.cover_url",
            ) {
                for (id, x_id, name, ty, cover) in items {
                    let _ = stmt.execute(params![id, x_id, name, ty, cover]);
                }
            }
        }
        let _ = tx.commit();
    }

    /// Rebuild authors + collection counts + summary cache in one transaction.
    /// Runs on the writer connection; readers keep serving the previous
    /// snapshot under WAL meanwhile.
    pub fn rebuild_aggregates(&self) -> anyhow::Result<()> {
        let started = std::time::Instant::now();
        let conn = self.writer.lock().unwrap();
        conn.execute_batch(
            "BEGIN;
             DELETE FROM authors;
             INSERT INTO authors(author_id,name,avatar_url,avatar_path,video_count,last_sync_time,sample_video_id)
             SELECT author_id, MAX(author_name), MAX(avatar_url), MAX(avatar_path), COUNT(*), MAX(sync_time), MAX(id)
             FROM videos WHERE deleted_at IS NULL AND author_id IS NOT NULL AND author_id<>''
             GROUP BY author_id;
             INSERT OR IGNORE INTO collections(id,name,type)
             SELECT DISTINCT cate_id, '', type FROM videos
             WHERE deleted_at IS NULL AND cate_id IS NOT NULL AND cate_id<>'' AND type IN (5,6,7);
             UPDATE collections SET video_count=COALESCE((
               SELECT cnt FROM (SELECT cate_id, COUNT(*) AS cnt FROM videos
                                WHERE deleted_at IS NULL AND cate_id IS NOT NULL GROUP BY cate_id) g
               WHERE g.cate_id=collections.id), 0);
             DELETE FROM summary_cache;
             INSERT INTO summary_cache(key,value)
               SELECT 'total', COUNT(*) FROM videos WHERE deleted_at IS NULL AND playable=1;
             INSERT INTO summary_cache(key,value)
               SELECT 'type_' || type, COUNT(*) FROM videos
               WHERE deleted_at IS NULL AND playable=1 GROUP BY type;
             INSERT INTO summary_cache(key,value) SELECT 'authors', COUNT(*) FROM authors;
             COMMIT;",
        )?;
        let ms = started.elapsed().as_millis();
        if ms > 200 {
            tracing::warn!(elapsed_ms = ms as u64, "slow rebuild_aggregates");
        }
        Ok(())
    }

    /// Recompute materialized style categories: direct classification from
    /// tags/title, then author-majority fill for the rest. Full scan is
    /// cheap at 56k rows; only differing rows are written. Called after
    /// sync passes that changed anything (and once on taxonomy upgrade).
    pub fn recompute_categories(&self) -> anyhow::Result<CategoryStats> {
        let conn = self.writer.lock().unwrap();
        recompute_categories_conn(&conn)
    }

    pub fn category_stats(&self) -> CategoryStats {
        let conn = self.read();
        category_stats_conn(&conn)
    }

    /// Per-style counts (count desc, uncategorized excluded — the caller
    /// reports those as 其他) plus aggregate stats, in ONE index-only pass.
    ///
    /// The old shape ran two queries, and the stats one
    /// (COUNT + SUM(category/tag flags) with no GROUP BY) made the planner
    /// scan idx_videos_type_playable and do 56k random row lookups into the
    /// wide videos table (raw_json) for the tag columns — ~1.7s on the NAS.
    /// GROUP BY category over the covering idx_videos_category_stats index
    /// (category + has-tag expression) never touches the table: ~7ms at
    /// 56k rows in local simulation, no server-side cache involved.
    pub fn category_counts_and_stats(&self) -> (Vec<(String, i64)>, CategoryStats) {
        let conn = self.read();
        category_groups_conn(&conn)
    }

    pub fn summary_cache(&self) -> std::collections::HashMap<String, i64> {
        let conn = self.read();
        let mut out = std::collections::HashMap::new();
        if let Ok(mut stmt) = conn.prepare("SELECT key,value FROM summary_cache") {
            if let Ok(rows) = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))) {
                for row in rows.flatten() {
                    out.insert(row.0, row.1);
                }
            }
        }
        out
    }

    /// Soft-delete rows not seen in a full reconciliation pass.
    pub fn mark_missing_deleted(&self, seen: &std::collections::HashSet<String>, now_ms: i64) -> anyhow::Result<i64> {
        let started = std::time::Instant::now();
        let mut conn = self.writer.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute("CREATE TEMP TABLE IF NOT EXISTS seen_ids(id TEXT PRIMARY KEY)", [])?;
        tx.execute("DELETE FROM seen_ids", [])?;
        {
            let mut stmt = tx.prepare("INSERT OR IGNORE INTO seen_ids(id) VALUES(?1)")?;
            for id in seen {
                stmt.execute(params![id])?;
            }
        }
        let n = tx.execute(
            "UPDATE videos SET deleted_at=?1 WHERE deleted_at IS NULL AND id NOT IN (SELECT id FROM seen_ids)",
            params![now_ms],
        )?;
        tx.commit()?;
        let ms = started.elapsed().as_millis();
        if ms > 200 {
            tracing::warn!(elapsed_ms = ms as u64, seen = seen.len(), "slow mark_missing_deleted");
        }
        Ok(n as i64)
    }

    pub fn get_state(&self, key: &str) -> Option<String> {
        let conn = self.read();
        conn.query_row("SELECT value FROM sync_state WHERE key=?1", params![key], |r| r.get(0))
            .optional()
            .ok()
            .flatten()
    }

    pub fn set_state(&self, key: &str, value: &str) {
        let conn = self.writer.lock().unwrap();
        let _ = conn.execute(
            "INSERT INTO sync_state(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![key, value],
        );
    }

    pub fn video_count(&self) -> i64 {
        // Cached total first (health is probed often); fall back to COUNT.
        let conn = self.read();
        if let Ok(Some(n)) = conn
            .query_row("SELECT value FROM summary_cache WHERE key='total'", [], |r| r.get::<_, i64>(0))
            .optional()
        {
            return n;
        }
        conn.query_row("SELECT COUNT(*) FROM videos WHERE deleted_at IS NULL", [], |r| r.get(0))
            .unwrap_or(0)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct CategoryStats {
    /// Playable, non-deleted videos (matches feed total).
    pub total: i64,
    /// Of those, with a materialized style category (direct or author vote).
    pub categorized: i64,
    /// Of those, carrying at least one official Douyin tag (tag1/2/3).
    pub tag_covered: i64,
}

/// Must match the expression in idx_videos_category_stats verbatim so the
/// planner can answer from the index alone.
const HAS_TAG_EXPR: &str = "((tag1 IS NOT NULL AND tag1<>'') OR (tag2 IS NOT NULL AND tag2<>'') \
                            OR (tag3 IS NOT NULL AND tag3<>''))";

/// One GROUP BY category pass over the covering index; returns per-style
/// counts (count desc, NULL category excluded) and the aggregate stats
/// derived from the same rows. See category_counts_and_stats.
fn category_groups_sql() -> String {
    format!(
        "SELECT category, COUNT(*), COALESCE(SUM({HAS_TAG_EXPR}), 0) FROM videos \
         WHERE deleted_at IS NULL AND playable=1 GROUP BY category"
    )
}

fn category_groups_conn(conn: &Connection) -> (Vec<(String, i64)>, CategoryStats) {
    let sql = category_groups_sql();
    let mut counts: Vec<(String, i64)> = Vec::new();
    let mut stats = CategoryStats::default();
    if let Ok(mut stmt) = conn.prepare(&sql) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok((
                r.get::<_, Option<String>>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        }) {
            for (category, n, tagged) in rows.flatten() {
                stats.total += n;
                stats.tag_covered += tagged;
                if let Some(category) = category.filter(|c| !c.is_empty()) {
                    stats.categorized += n;
                    counts.push((category, n));
                }
            }
        }
    }
    counts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    (counts, stats)
}

fn category_stats_conn(conn: &Connection) -> CategoryStats {
    category_groups_conn(conn).1
}

fn recompute_categories_conn(conn: &Connection) -> anyhow::Result<CategoryStats> {
    let started = std::time::Instant::now();
    struct Row {
        id: String,
        author_id: String,
        direct: Option<&'static str>,
        current: Option<String>,
        current_source: Option<String>,
    }
    let rows: Vec<Row> = {
        let mut stmt = conn.prepare(
            "SELECT id, author_id, title, tag1, tag2, tag3, category, category_source
             FROM videos WHERE deleted_at IS NULL",
        )?;
        let mapped = stmt.query_map([], |r| {
            let title: String = r.get::<_, Option<String>>(2)?.unwrap_or_default();
            let tags: Vec<String> = [3usize, 4, 5]
                .iter()
                .filter_map(|i| r.get::<_, Option<String>>(*i).ok().flatten())
                .filter(|t| !t.is_empty())
                .collect();
            let tag_refs: Vec<&str> = tags.iter().map(|t| t.as_str()).collect();
            Ok(Row {
                id: r.get(0)?,
                author_id: r.get::<_, Option<String>>(1)?.unwrap_or_default(),
                direct: classify(&title, &tag_refs),
                current: r.get(6)?,
                current_source: r.get(7)?,
            })
        })?;
        mapped.flatten().collect()
    };
    // Author-majority vote from directly-categorized videos only.
    let mut per_author: HashMap<&str, HashMap<&'static str, i64>> = HashMap::new();
    for row in &rows {
        if let (Some(style), false) = (row.direct, row.author_id.is_empty()) {
            *per_author.entry(row.author_id.as_str()).or_default().entry(style).or_default() += 1;
        }
    }
    let author_style: HashMap<&str, &'static str> = per_author
        .iter()
        .filter_map(|(author, counts)| {
            author_majority(counts.iter().map(|(s, n)| (*s, *n))).map(|s| (*author, s))
        })
        .collect();

    let tx = conn.unchecked_transaction()?;
    let mut updated = 0usize;
    {
        let mut stmt = tx.prepare("UPDATE videos SET category=?1, category_source=?2 WHERE id=?3")?;
        for row in &rows {
            let (category, source): (Option<&str>, Option<&str>) = match row.direct {
                Some(style) => (Some(style), Some("direct")),
                None => match author_style.get(row.author_id.as_str()) {
                    Some(style) => (Some(style), Some("author")),
                    None => (None, None),
                },
            };
            if row.current.as_deref() != category || row.current_source.as_deref() != source {
                updated += stmt.execute(params![category, source, row.id])?;
            }
        }
    }
    tx.commit()?;
    let stats = category_stats_conn(conn);
    tracing::info!(
        updated,
        total = stats.total,
        categorized = stats.categorized,
        tag_covered = stats.tag_covered,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "recomputed style categories"
    );
    Ok(stats)
}

fn migrate(conn: &Connection) -> anyhow::Result<()> {
    let has_col = |table: &str, col: &str| -> anyhow::Result<bool> {
        let n: i64 = conn.query_row(
            &format!("SELECT COUNT(*) FROM pragma_table_info('{table}') WHERE name='{col}'"),
            [],
            |r| r.get(0),
        )?;
        Ok(n > 0)
    };
    if !has_col("videos", "rand_key")? {
        conn.execute("ALTER TABLE videos ADD COLUMN rand_key INTEGER NOT NULL DEFAULT 0", [])?;
    }
    // Avatar local path (entity AuthorAvatar), added for avatar scheme A.
    if !has_col("videos", "avatar_path")? {
        conn.execute("ALTER TABLE videos ADD COLUMN avatar_path TEXT", [])?;
    }
    if !has_col("authors", "avatar_path")? {
        conn.execute("ALTER TABLE authors ADD COLUMN avatar_path TEXT", [])?;
    }
    // Materialized style category (see category.rs).
    if !has_col("videos", "category")? {
        conn.execute("ALTER TABLE videos ADD COLUMN category TEXT", [])?;
    }
    if !has_col("videos", "category_source")? {
        conn.execute("ALTER TABLE videos ADD COLUMN category_source TEXT", [])?;
    }
    Ok(())
}

fn backfill_rand_keys(conn: &Connection) -> anyhow::Result<()> {
    let ids: Vec<String> = {
        let mut stmt = conn.prepare("SELECT id FROM videos WHERE rand_key=0")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        rows.flatten().collect()
    };
    if ids.is_empty() {
        return Ok(());
    }
    tracing::info!(rows = ids.len(), "backfilling rand_key");
    for chunk in ids.chunks(1000) {
        let tx = conn.unchecked_transaction()?;
        {
            let mut stmt = tx.prepare("UPDATE videos SET rand_key=?1 WHERE id=?2")?;
            for id in chunk {
                stmt.execute(params![rand_key_for(id), id])?;
            }
        }
        tx.commit()?;
    }
    Ok(())
}

pub fn row_to_video(row: &rusqlite::Row) -> rusqlite::Result<Video> {
    let id: String = row.get("id")?;
    let code: i64 = row.get("type")?;
    let (ty, ty_name) = type_name(code);
    let tags: Vec<String> = ["tag1", "tag2", "tag3"]
        .iter()
        .filter_map(|c| row.get::<_, Option<String>>(*c).ok().flatten())
        .filter(|x| !x.is_empty())
        .collect();
    Ok(Video {
        cover_url: format!("/api/video/{id}/cover"),
        avatar_url: format!("/api/video/{id}/avatar"),
        play_url: format!("/api/video/{id}/play"),
        id,
        aweme_id: row.get("aweme_id")?,
        title: row.get::<_, Option<String>>("title")?.unwrap_or_default(),
        author_id: row.get::<_, Option<String>>("author_id")?.unwrap_or_default(),
        author: row.get::<_, Option<String>>("author_name")?.unwrap_or_default(),
        type_: ty.to_string(),
        type_name: ty_name.to_string(),
        type_code: code,
        cate_id: row.get("cate_id")?,
        cate_name: row.get("cate_name").unwrap_or(None),
        category: row
            .get::<_, Option<String>>("category")
            .ok()
            .flatten()
            .filter(|c| !c.is_empty())
            .unwrap_or_else(|| crate::category::OTHER.to_string()),
        tags,
        file_size: row.get("file_size")?,
        file_hash: row.get("file_hash")?,
        resolution: row.get::<_, Option<String>>("resolution")?.unwrap_or_default(),
        duration_ms: row.get("duration_ms")?,
        width: row.get("width")?,
        height: row.get("height")?,
        create_time: row.get("create_time")?,
        sync_time: row.get("sync_time")?,
        playable: row.get::<_, i64>("playable")? != 0,
    })
}

pub const VIDEO_COLS: &str = "v.*, c.name AS cate_name";
pub const VIDEO_FROM: &str = "FROM videos v LEFT JOIN collections c ON c.id=v.cate_id";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn category_groups_query_is_index_only() {
        // Regression guard: the stats aggregation must stay on the covering
        // idx_videos_category_stats index, not fall back to scanning the
        // wide videos table (the ~1.7s /api/categories on the NAS).
        let db = Db::memory();
        let conn = db.read();
        let mut stmt = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {}", category_groups_sql()))
            .unwrap();
        let plan: Vec<String> = stmt
            .query_map([], |r| r.get::<_, String>(3))
            .unwrap()
            .flatten()
            .collect();
        assert!(
            plan.iter().any(|p| p.contains("USING INDEX idx_videos_category_stats")),
            "plan should use covering index, got {plan:?}"
        );
    }
}
