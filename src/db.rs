use crate::model::{type_name, UpstreamVideo, Video};
use rusqlite::{params, Connection, OptionalExtension};
use std::path::Path;
use std::sync::Mutex;

pub struct Db(pub Mutex<Connection>);

const SCHEMA: &str = r#"
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS videos (
  id TEXT PRIMARY KEY,
  aweme_id TEXT, title TEXT, author_id TEXT, author_name TEXT,
  type INTEGER NOT NULL DEFAULT 0, cate_id TEXT,
  tag1 TEXT, tag2 TEXT, tag3 TEXT,
  cover_url TEXT, avatar_url TEXT,
  file_size INTEGER NOT NULL DEFAULT 0, file_hash TEXT, resolution TEXT,
  duration_ms INTEGER, width INTEGER, height INTEGER,
  create_time INTEGER NOT NULL DEFAULT 0, sync_time INTEGER NOT NULL DEFAULT 0,
  playable INTEGER NOT NULL DEFAULT 1, deleted_at INTEGER, raw_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_videos_type_sync ON videos(type, sync_time DESC) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_videos_author ON videos(author_id, sync_time DESC) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_videos_cate ON videos(cate_id, sync_time DESC) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_videos_sync ON videos(sync_time DESC) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_videos_hash ON videos(file_hash) WHERE file_hash IS NOT NULL;
CREATE TABLE IF NOT EXISTS authors (
  author_id TEXT PRIMARY KEY, name TEXT, avatar_url TEXT,
  video_count INTEGER NOT NULL DEFAULT 0, last_sync_time INTEGER NOT NULL DEFAULT 0,
  sample_video_id TEXT
);
CREATE TABLE IF NOT EXISTS collections (
  id TEXT PRIMARY KEY, x_id TEXT, name TEXT, type INTEGER NOT NULL DEFAULT 5,
  cover_url TEXT, video_count INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS sync_state (key TEXT PRIMARY KEY, value TEXT);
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

impl Db {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self(Mutex::new(conn)))
    }

    #[cfg(test)]
    pub fn memory() -> Self {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        Self(Mutex::new(conn))
    }

    pub fn upsert_page(&self, items: &[UpstreamVideo]) -> anyhow::Result<()> {
        let mut conn = self.0.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO videos(id,aweme_id,title,author_id,author_name,type,cate_id,tag1,tag2,tag3,
                 cover_url,avatar_url,file_size,file_hash,resolution,create_time,sync_time,playable,deleted_at,raw_json)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,NULL,?19)
                 ON CONFLICT(id) DO UPDATE SET aweme_id=excluded.aweme_id,title=excluded.title,
                 author_id=excluded.author_id,author_name=excluded.author_name,type=excluded.type,
                 cate_id=excluded.cate_id,tag1=excluded.tag1,tag2=excluded.tag2,tag3=excluded.tag3,
                 cover_url=excluded.cover_url,avatar_url=excluded.avatar_url,file_size=excluded.file_size,
                 file_hash=excluded.file_hash,resolution=excluded.resolution,create_time=excluded.create_time,
                 sync_time=excluded.sync_time,playable=excluded.playable,deleted_at=NULL,raw_json=excluded.raw_json",
            )?;
            for v in items {
                let tag = |i: usize| v.tags.get(i).cloned();
                stmt.execute(params![
                    v.id, v.aweme_id, v.title, v.author_id, v.author, v.type_code, v.cate_id,
                    tag(0), tag(1), tag(2), v.cover_url, v.avatar_url, v.file_size, v.file_hash,
                    v.resolution, v.create_time, v.sync_time, v.playable as i64, v.raw_json
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn upsert_collection(&self, id: &str, x_id: Option<&str>, name: &str, ty: i64, cover: &str) {
        let conn = self.0.lock().unwrap();
        let _ = conn.execute(
            "INSERT INTO collections(id,x_id,name,type,cover_url) VALUES(?1,?2,?3,?4,?5)
             ON CONFLICT(id) DO UPDATE SET x_id=excluded.x_id,name=excluded.name,type=excluded.type,cover_url=excluded.cover_url",
            params![id, x_id, name, ty, cover],
        );
    }

    /// Rebuild authors + collection counts; derive collections from videos when
    /// upstream cate list is unavailable (name unknown -> placeholder).
    pub fn rebuild_aggregates(&self) -> anyhow::Result<()> {
        let conn = self.0.lock().unwrap();
        conn.execute_batch(
            "DELETE FROM authors;
             INSERT INTO authors(author_id,name,avatar_url,video_count,last_sync_time,sample_video_id)
             SELECT author_id, MAX(author_name), MAX(avatar_url), COUNT(*), MAX(sync_time), MAX(id)
             FROM videos WHERE deleted_at IS NULL AND author_id IS NOT NULL AND author_id<>''
             GROUP BY author_id;
             INSERT OR IGNORE INTO collections(id,name,type)
             SELECT DISTINCT cate_id, '', type FROM videos
             WHERE deleted_at IS NULL AND cate_id IS NOT NULL AND cate_id<>'' AND type IN (5,6,7);
             UPDATE collections SET video_count=(
               SELECT COUNT(*) FROM videos WHERE videos.cate_id=collections.id AND deleted_at IS NULL);",
        )?;
        Ok(())
    }

    /// Soft-delete rows not seen in a full reconciliation pass.
    pub fn mark_missing_deleted(&self, seen: &std::collections::HashSet<String>, now_ms: i64) -> anyhow::Result<i64> {
        let mut conn = self.0.lock().unwrap();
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
        Ok(n as i64)
    }

    pub fn get_state(&self, key: &str) -> Option<String> {
        let conn = self.0.lock().unwrap();
        conn.query_row("SELECT value FROM sync_state WHERE key=?1", params![key], |r| r.get(0))
            .optional()
            .ok()
            .flatten()
    }

    pub fn set_state(&self, key: &str, value: &str) {
        let conn = self.0.lock().unwrap();
        let _ = conn.execute(
            "INSERT INTO sync_state(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![key, value],
        );
    }

    pub fn video_count(&self) -> i64 {
        let conn = self.0.lock().unwrap();
        conn.query_row("SELECT COUNT(*) FROM videos WHERE deleted_at IS NULL", [], |r| r.get(0))
            .unwrap_or(0)
    }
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
