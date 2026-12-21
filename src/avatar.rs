//! Author avatar resolution (方案A).
//!
//! 抖小云 downloads author avatars to NAS-local `.avatars/{uid}.jpg` and
//! exposes two entity fields: `AuthorAvatar` (local path) and
//! `AuthorAvatarUrl` (Douyin CDN). The legacy server has no
//! `/api/video/avatar/{vid}` endpoint (SPA HTML), and bare CDN fetches get
//! blocked by hotlink protection. Resolution order:
//!   1. local cache by author id (`cache/avatar-author/{authorId}.img`)
//!   2. CDN URL with Douyin Referer + browser UA, validated, cached forever
//!   3. upstream static-path variants derived from the local avatar path
//!   4. upstream `/api/video/avatar/{sampleVideoId}` (newer servers)
//!
//! Every candidate is image-magic validated before caching/serving.
//! Background backfill walks all authors rate-limited with failure backoff.

use crate::api::{resolve_entity_url, sniff_image, validate_image};
use crate::config::Config;
use crate::db::Db;
use crate::sync::{now_ms, Syncer};
use crate::upstream::Upstream;
use rusqlite::params;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;

pub const DOUYIN_REFERER: &str = "https://www.douyin.com/";
pub const BROWSER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 \
    (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36";
const MAX_ATTEMPTS: i64 = 3;
const BACKOFF_SECS: [i64; 3] = [3600, 6 * 3600, 7 * 24 * 3600];

pub struct AvatarService {
    cfg: Arc<Config>,
    db: Arc<Db>,
    upstream: Arc<Upstream>,
    syncer: Option<Arc<Syncer>>,
    semaphore: Arc<Semaphore>,
    inflight: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

#[derive(Clone)]
struct AuthorInfo {
    avatar_url: String,
    avatar_path: String,
    sample_video_id: Option<String>,
}

impl AvatarService {
    pub fn new(
        cfg: Arc<Config>,
        db: Arc<Db>,
        upstream: Arc<Upstream>,
        syncer: Option<Arc<Syncer>>,
    ) -> Self {
        Self {
            cfg,
            db,
            upstream,
            syncer,
            semaphore: Arc::new(Semaphore::new(4)),
            inflight: Mutex::new(HashMap::new()),
        }
    }

    fn cache_file(&self, author_id: &str) -> PathBuf {
        self.cfg
            .data_dir
            .join("cache")
            .join("avatar-author")
            .join(format!("{}.img", author_id.replace(['/', '\\'], "_")))
    }

    async fn cached(&self, author_id: &str) -> Option<(Vec<u8>, &'static str)> {
        let bytes = tokio::fs::read(self.cache_file(author_id)).await.ok()?;
        sniff_image(&bytes).map(|ct| (bytes, ct))
    }

    fn author_info(&self, author_id: &str) -> Option<AuthorInfo> {
        let conn = self.db.read();
        let from_authors = conn
            .query_row(
                "SELECT COALESCE(avatar_url,''), COALESCE(avatar_path,''), sample_video_id
                 FROM authors WHERE author_id=?1",
                params![author_id],
                |r| {
                    Ok(AuthorInfo {
                        avatar_url: r.get(0)?,
                        avatar_path: r.get(1)?,
                        sample_video_id: r.get(2)?,
                    })
                },
            )
            .ok();
        if let Some(info) = &from_authors {
            if !info.avatar_url.is_empty() || !info.avatar_path.is_empty() {
                return Some(info.clone());
            }
        }
        // Authors aggregate may lag a fresh sync; fall back to videos.
        conn.query_row(
            "SELECT COALESCE(MAX(avatar_url),''), COALESCE(MAX(avatar_path),''), MAX(id)
             FROM videos WHERE author_id=?1 AND deleted_at IS NULL",
            params![author_id],
            |r| {
                Ok(AuthorInfo {
                    avatar_url: r.get(0)?,
                    avatar_path: r.get(1)?,
                    sample_video_id: r.get(2)?,
                })
            },
        )
        .ok()
        .or(from_authors)
    }

    fn in_backoff(&self, author_id: &str) -> bool {
        let conn = self.db.read();
        let row: Option<(String, i64, i64)> = conn
            .query_row(
                "SELECT status, attempts, updated_at FROM avatar_state WHERE author_id=?1",
                params![author_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .ok();
        match row {
            Some((status, attempts, updated)) if status == "failed" && attempts > 0 => {
                let idx = ((attempts - 1).max(0) as usize).min(BACKOFF_SECS.len() - 1);
                now_ms() - updated < BACKOFF_SECS[idx] * 1000
            }
            _ => false,
        }
    }

    fn mark_ok(&self, author_id: &str) {
        let conn = self.db.write();
        let _ = conn.execute(
            "INSERT INTO avatar_state(author_id,status,attempts,updated_at,last_error)
             VALUES(?1,'ok',0,?2,NULL)
             ON CONFLICT(author_id) DO UPDATE SET status='ok',attempts=0,updated_at=?2,last_error=NULL",
            params![author_id, now_ms()],
        );
    }

    fn mark_failed(&self, author_id: &str, error: &str) {
        let conn = self.db.write();
        let _ = conn.execute(
            "INSERT INTO avatar_state(author_id,status,attempts,updated_at,last_error)
             VALUES(?1,'failed',1,?2,?3)
             ON CONFLICT(author_id) DO UPDATE SET status='failed',
               attempts=avatar_state.attempts+1, updated_at=?2, last_error=?3",
            params![author_id, now_ms(), error],
        );
    }

    /// Avatar for a video id (app's existing `/api/video/{id}/avatar`).
    pub async fn ensure_for_video(&self, video_id: &str) -> Option<(Vec<u8>, &'static str)> {
        let author_id: Option<String> = {
            let conn = self.db.read();
            conn.query_row(
                "SELECT author_id FROM videos WHERE id=?1",
                params![video_id],
                |r| r.get(0),
            )
            .ok()
            .flatten()
        };
        match author_id.filter(|a| !a.is_empty()) {
            Some(author_id) => self.ensure_avatar(&author_id).await,
            // Unknown video/author: still try the upstream endpoint directly.
            None => {
                let resp = self
                    .upstream
                    .get_raw(&format!("/api/video/avatar/{video_id}"), None)
                    .await
                    .ok();
                fetch_valid(resp).await
            }
        }
    }

    /// Ensure a cached avatar for `author_id`, fetching if needed.
    /// Concurrent calls for the same author share one fetch.
    pub async fn ensure_avatar(&self, author_id: &str) -> Option<(Vec<u8>, &'static str)> {
        if let Some(hit) = self.cached(author_id).await {
            return Some(hit);
        }
        if self.in_backoff(author_id) {
            return None;
        }
        let lock = {
            let mut map = self.inflight.lock().unwrap();
            map.entry(author_id.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };
        let result = {
            let _guard = lock.lock().await;
            if let Some(hit) = self.cached(author_id).await {
                Some(hit)
            } else if self.in_backoff(author_id) {
                None
            } else {
                self.fetch_and_cache(author_id).await
            }
        };
        let mut map = self.inflight.lock().unwrap();
        if map.get(author_id).map(|l| Arc::ptr_eq(l, &lock)).unwrap_or(false) {
            map.remove(author_id);
        }
        result
    }

    async fn fetch_and_cache(&self, author_id: &str) -> Option<(Vec<u8>, &'static str)> {
        let _permit = self.semaphore.acquire().await.ok()?;
        let Some(info) = self.author_info(author_id) else {
            self.mark_failed(author_id, "author not found");
            return None;
        };
        // 1) Douyin CDN with Referer + browser UA (hotlink protection).
        if let Some(url) = resolve_entity_url(&self.cfg.upstream_url, &info.avatar_url) {
            let resp = self
                .upstream
                .get_url_with_headers(&url, Some(DOUYIN_REFERER), Some(BROWSER_UA))
                .await
                .ok();
            if let Some(hit) = fetch_valid(resp).await {
                return Some(self.store(author_id, hit).await);
            }
        }
        // 2) Upstream static-path variants from the local avatar path.
        for path in static_path_candidates(&info.avatar_path, author_id) {
            let resp = self.upstream.get_raw(&path, None).await.ok();
            if let Some(hit) = fetch_valid(resp).await {
                return Some(self.store(author_id, hit).await);
            }
        }
        // 3) Upstream avatar endpoint (newer dysync servers only).
        if let Some(vid) = &info.sample_video_id {
            let resp = self
                .upstream
                .get_raw(&format!("/api/video/avatar/{vid}"), None)
                .await
                .ok();
            if let Some(hit) = fetch_valid(resp).await {
                return Some(self.store(author_id, hit).await);
            }
        }
        tracing::debug!(author_id, "avatar fetch failed from all sources");
        self.mark_failed(author_id, "all avatar sources failed");
        None
    }

    async fn store(
        &self,
        author_id: &str,
        hit: (Vec<u8>, &'static str),
    ) -> (Vec<u8>, &'static str) {
        let file = self.cache_file(author_id);
        if let Some(dir) = file.parent() {
            let _ = tokio::fs::create_dir_all(dir).await;
        }
        let tmp = file.with_extension(format!("tmp{}", std::process::id()));
        if tokio::fs::write(&tmp, &hit.0).await.is_ok() {
            let _ = tokio::fs::rename(&tmp, &file).await;
        }
        self.mark_ok(author_id);
        hit
    }

    pub fn stats(&self) -> Value {
        let conn = self.db.read();
        let count = |sql: &str| -> i64 { conn.query_row(sql, [], |r| r.get(0)).unwrap_or(0) };
        json!({
            "cached": count("SELECT COUNT(*) FROM avatar_state WHERE status='ok'"),
            "failed": count("SELECT COUNT(*) FROM avatar_state WHERE status='failed'"),
            "pending": count(
                "SELECT COUNT(*) FROM authors a
                 LEFT JOIN avatar_state s ON s.author_id=a.author_id
                 WHERE s.status IS NULL OR s.status<>'ok'"
            ),
            "backfillEnabled": self.cfg.avatar_backfill,
        })
    }

    fn next_candidate(&self) -> Option<String> {
        let cutoff = now_ms() - BACKOFF_SECS[0] * 1000;
        let conn = self.db.read();
        conn.query_row(
            "SELECT a.author_id FROM authors a
             LEFT JOIN avatar_state s ON s.author_id=a.author_id
             WHERE s.status IS NULL
                OR (s.status='failed' AND s.attempts < ?1 AND s.updated_at < ?2)
             ORDER BY a.video_count DESC LIMIT 1",
            params![MAX_ATTEMPTS, cutoff],
            |r| r.get(0),
        )
        .ok()
    }

    /// Background backfill: sequential, rate-limited, pauses during sync.
    pub async fn backfill_loop(self: Arc<Self>) {
        if !self.cfg.avatar_backfill {
            tracing::info!("avatar backfill disabled (AVATAR_BACKFILL=off)");
            return;
        }
        let per_min = self.cfg.avatar_backfill_per_min.clamp(1, 600);
        let interval = Duration::from_millis(60_000 / per_min as u64);
        tracing::info!(per_min, "avatar backfill started");
        tokio::time::sleep(Duration::from_secs(30)).await;
        loop {
            if let Some(syncer) = &self.syncer {
                if syncer.status().running {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    continue;
                }
            }
            match self.next_candidate() {
                Some(author_id) => {
                    // Already-cached files (e.g. state table lost) just mark ok.
                    if self.cached(&author_id).await.is_some() {
                        self.mark_ok(&author_id);
                    } else {
                        let _ = self.ensure_avatar(&author_id).await;
                    }
                    tokio::time::sleep(interval).await;
                }
                None => tokio::time::sleep(Duration::from_secs(600)).await,
            }
        }
    }
}

async fn fetch_valid(resp: Option<reqwest::Response>) -> Option<(Vec<u8>, &'static str)> {
    let r = resp?;
    if !r.status().is_success() {
        return None;
    }
    let ct = r
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let bytes = r.bytes().await.ok()?;
    if bytes.len() > 5 * 1024 * 1024 {
        return None;
    }
    let kind = validate_image(ct.as_deref(), &bytes)?;
    Some((bytes.to_vec(), kind))
}

/// Static URL path guesses on the upstream server for a local avatar path
/// like `D:\downloads\follow\.avatars\123.jpg` or `/data/.avatars/123.jpg`.
/// All guesses are image-validated by the caller, so wrong ones are harmless.
pub fn static_path_candidates(avatar_path: &str, author_id: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut push = |p: String| {
        if !p.is_empty() && !out.contains(&p) {
            out.push(p);
        }
    };
    let norm = avatar_path.trim().replace('\\', "/");
    if !norm.is_empty() && !norm.starts_with("http://") && !norm.starts_with("https://") {
        if let Some(pos) = norm.find(".avatars/") {
            push(format!("/{}", &norm[pos..]));
        }
        let basename = norm.rsplit('/').next().unwrap_or("");
        if !basename.is_empty() {
            push(format!("/.avatars/{basename}"));
            push(format!("/avatars/{basename}"));
        }
        // Relative path as-is (e.g. ".avatars/123.jpg", "avatars/123.jpg").
        let is_absolute = norm.starts_with('/') || norm.as_bytes().get(1) == Some(&b':');
        if !is_absolute {
            push(format!("/{}", norm.trim_start_matches('/')));
        }
    }
    if !author_id.is_empty() {
        push(format!("/.avatars/{author_id}.jpg"));
        push(format!("/avatars/{author_id}.jpg"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::UpstreamVideo;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn test_cfg(data_dir: PathBuf, upstream_url: String) -> Arc<Config> {
        Arc::new(Config {
            upstream_url,
            upstream_user: "douyin".into(),
            upstream_pass: String::new(),
            listen: "127.0.0.1:0".into(),
            data_dir,
            admin_user: "admin".into(),
            admin_pass: "x".into(),
            jwt_secret: "x".repeat(32),
            sync_interval_secs: 600,
            full_sync_hour: None,
            thumb_concurrency: 2,
            thumb_backfill: false,
            thumb_backfill_per_min: 30,
            thumb_cache_max_mb: 300,
            ffmpeg_path: "ffmpeg".into(),
            avatar_backfill: false,
            avatar_backfill_per_min: 60,
        })
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("bridge-avatar-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn seed_author(db: &Db, author_id: &str, avatar_url: &str, avatar_path: &str) {
        db.upsert_page(&[UpstreamVideo {
            id: format!("v-{author_id}"),
            aweme_id: None,
            title: "t".into(),
            author_id: author_id.into(),
            author: "博主".into(),
            avatar_url: avatar_url.into(),
            avatar_path: avatar_path.into(),
            cover_url: String::new(),
            type_code: 3,
            cate_id: None,
            tags: vec![],
            file_size: 100,
            file_hash: None,
            resolution: String::new(),
            create_time: 1000,
            sync_time: 1000,
            playable: true,
            raw_json: "{}".into(),
        }])
        .unwrap();
        db.rebuild_aggregates().unwrap();
    }

    const JPEG: &[u8] = &[0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, b'J', b'F', b'I', b'F'];

    /// Mock HTTP server: handler(request_head) -> (status, content_type, body).
    async fn mock_server<F>(handler: F) -> (String, Arc<AtomicUsize>)
    where
        F: Fn(&str) -> (u16, &'static str, Vec<u8>) + Send + Sync + 'static,
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits2 = hits.clone();
        let handler = Arc::new(handler);
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            while let Ok((mut sock, _)) = listener.accept().await {
                let handler = handler.clone();
                let hits = hits2.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let head = String::from_utf8_lossy(&buf[..n]).to_string();
                    hits.fetch_add(1, Ordering::SeqCst);
                    let (status, ct, body) = handler(&head);
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.write_all(&body).await;
                });
            }
        });
        (format!("http://{addr}"), hits)
    }

    fn svc(dir: PathBuf, upstream: String, db: Arc<Db>) -> AvatarService {
        let cfg = test_cfg(dir, upstream.clone());
        let up = Arc::new(Upstream::new(upstream, "douyin".into(), String::new()));
        AvatarService::new(cfg, db, up, None)
    }

    #[tokio::test]
    async fn cdn_requires_referer_and_caches() {
        // CDN mock: 403 without Douyin Referer, JPEG with it.
        let (base, hits) = mock_server(|head| {
            if head.to_ascii_lowercase().contains("referer: https://www.douyin.com/") {
                (200, "image/jpeg", JPEG.to_vec())
            } else {
                (403, "text/html", b"<html>hotlink blocked</html>".to_vec())
            }
        })
        .await;
        let dir = temp_dir("cdn");
        let db = Arc::new(Db::memory());
        seed_author(&db, "u1", &format!("{base}/cdn/u1.jpg"), "");
        let svc = svc(dir.clone(), base, db.clone());
        let (bytes, ct) = svc.ensure_avatar("u1").await.expect("avatar via CDN");
        assert_eq!(ct, "image/jpeg");
        assert_eq!(bytes, JPEG);
        let after_first = hits.load(Ordering::SeqCst);
        assert!(after_first >= 1);
        // Second call: local cache, no new HTTP request.
        let again = svc.ensure_avatar("u1").await.expect("cached avatar");
        assert_eq!(again.0, JPEG);
        assert_eq!(hits.load(Ordering::SeqCst), after_first, "cache hit must not refetch");
        let stats = svc.stats();
        assert_eq!(stats["cached"], 1);
        assert_eq!(stats["pending"], 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn static_path_fallback_from_local_avatar_path() {
        // Upstream mock: only /.avatars/u2.jpg exists; everything else SPA HTML.
        let (base, _hits) = mock_server(|head| {
            if head.starts_with("GET /.avatars/u2.jpg") {
                (200, "image/jpeg", JPEG.to_vec())
            } else {
                (200, "text/html", b"<!DOCTYPE html><html>spa</html>".to_vec())
            }
        })
        .await;
        let dir = temp_dir("static");
        let db = Arc::new(Db::memory());
        // No CDN URL; local Windows-style path from the entity.
        seed_author(&db, "u2", "", r"D:\downloads\follow\.avatars\u2.jpg");
        let svc = svc(dir.clone(), base, db);
        let (bytes, ct) = svc.ensure_avatar("u2").await.expect("avatar via static path");
        assert_eq!(ct, "image/jpeg");
        assert_eq!(bytes, JPEG);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn failure_backoff() {
        let (base, hits) = mock_server(|_head| {
            (200, "text/html", b"<!DOCTYPE html><html>spa</html>".to_vec())
        })
        .await;
        let dir = temp_dir("fail");
        let db = Arc::new(Db::memory());
        seed_author(&db, "u3", &format!("{base}/cdn/dead.jpg"), "");
        let svc = svc(dir.clone(), base, db.clone());
        assert!(svc.ensure_avatar("u3").await.is_none());
        let attempts: i64 = db
            .read()
            .query_row("SELECT attempts FROM avatar_state WHERE author_id='u3'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(attempts, 1);
        let after_first = hits.load(Ordering::SeqCst);
        // Immediate retry suppressed by backoff: no HTTP, attempts unchanged.
        assert!(svc.ensure_avatar("u3").await.is_none());
        assert_eq!(hits.load(Ordering::SeqCst), after_first);
        let attempts2: i64 = db
            .read()
            .query_row("SELECT attempts FROM avatar_state WHERE author_id='u3'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(attempts2, 1);
        assert_eq!(svc.stats()["failed"], 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn static_candidates() {
        let c = static_path_candidates(r"D:\dl\follow\.avatars\123.jpg", "123");
        assert_eq!(c[0], "/.avatars/123.jpg");
        assert!(c.contains(&"/avatars/123.jpg".to_string()));
        let c = static_path_candidates("/data/downloads/.avatars/9.jpg", "9");
        assert_eq!(c[0], "/.avatars/9.jpg");
        let c = static_path_candidates("", "42");
        assert_eq!(c, vec!["/.avatars/42.jpg", "/avatars/42.jpg"]);
        let c = static_path_candidates("https://cdn.example/a.jpg", "");
        assert!(c.is_empty());
    }
}
