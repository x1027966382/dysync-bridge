//! Thumbnail frame extraction (方案B).
//!
//! Cover resolution order: local cache -> upstream cover endpoint -> entity
//! coverUrl -> ffmpeg frame extraction from the upstream play URL. Extracted
//! frames are cached as `cache/cover/{id}.img` (same slot as entity covers),
//! so the grid works even when the Douyin CDN cover is missing/dead.
//!
//! Guard rails: global concurrency semaphore, per-id dedup lock, 15s ffmpeg
//! timeout, failure tracking in `thumb_state` with backoff (max 3 attempts,
//! then a 7-day cooldown).
//!
//! Disk policy: extraction is on-demand only by default (`THUMB_BACKFILL`
//! opt-in) and the whole cover cache dir (entity covers + extracted frames)
//! is capped at `THUMB_CACHE_MAX_MB` (default 300 MiB, 0 = unlimited) with
//! LRU eviction by mtime; cache hits touch mtime (throttled to hourly) so
//! frequently viewed covers survive. Eviction runs after inserts that push
//! the cache over the cap and periodically every 10 minutes.

use crate::api::sniff_image;
use crate::config::Config;
use crate::db::Db;
use crate::sync::{now_ms, Syncer};
use rusqlite::params;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::Semaphore;

const FFMPEG_TIMEOUT: Duration = Duration::from_secs(15);
/// How long an on-demand cover request waits for extraction before giving up
/// (extraction keeps running in the background and caches for next time).
pub const ON_DEMAND_WAIT: Duration = Duration::from_secs(10);
const MAX_ATTEMPTS: i64 = 3;
/// Backoff after attempt 1/2/3+ (seconds): 1h, 6h, then 7d cooldown.
const BACKOFF_SECS: [i64; 3] = [3600, 6 * 3600, 7 * 24 * 3600];

pub struct ThumbService {
    cfg: Arc<Config>,
    db: Arc<Db>,
    syncer: Option<Arc<Syncer>>,
    semaphore: Arc<Semaphore>,
    inflight: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Approximate cover-cache size; `None` until first scan/eviction.
    /// Only used to decide when an insert should trigger an eviction scan;
    /// `stats()` always reports a freshly scanned value.
    approx_bytes: Mutex<Option<u64>>,
}

impl ThumbService {
    pub fn new(cfg: Arc<Config>, db: Arc<Db>, syncer: Option<Arc<Syncer>>) -> Self {
        let permits = cfg.thumb_concurrency.clamp(1, 8);
        Self {
            cfg,
            db,
            syncer,
            semaphore: Arc::new(Semaphore::new(permits)),
            inflight: Mutex::new(HashMap::new()),
            approx_bytes: Mutex::new(None),
        }
    }

    fn cache_dir(&self) -> PathBuf {
        self.cfg.data_dir.join("cache").join("cover")
    }

    fn cache_file(&self, id: &str) -> PathBuf {
        self.cache_dir()
            .join(format!("{}.img", id.replace(['/', '\\'], "_")))
    }

    /// Cache cap in bytes; 0 means unlimited.
    fn cache_max_bytes(&self) -> u64 {
        self.cfg.thumb_cache_max_mb.saturating_mul(1024 * 1024)
    }

    fn play_url(&self, id: &str) -> String {
        format!("{}/api/video/play/{}", self.cfg.upstream_url, id)
    }

    async fn cached(&self, id: &str) -> Option<Vec<u8>> {
        let file = self.cache_file(id);
        let bytes = tokio::fs::read(&file).await.ok()?;
        let valid = sniff_image(&bytes).is_some();
        if valid {
            touch_lru(&file);
        }
        valid.then_some(bytes)
    }

    /// Record a cache hit from the API layer (entity-cover path) so LRU
    /// eviction keeps frequently viewed covers.
    pub fn note_hit(&self, id: &str) {
        touch_lru(&self.cache_file(id));
    }

    /// True if this id failed recently enough that we should not retry yet.
    fn in_backoff(&self, id: &str) -> bool {
        let conn = self.db.read();
        let row: Option<(String, i64, i64)> = conn
            .query_row(
                "SELECT status, attempts, updated_at FROM thumb_state WHERE id=?1",
                params![id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .ok();
        match row {
            Some((status, attempts, updated)) if status == "failed" && attempts > 0 => {
                let idx = ((attempts - 1).max(0) as usize).min(BACKOFF_SECS.len() - 1);
                let wait_ms = BACKOFF_SECS[idx] * 1000;
                now_ms() - updated < wait_ms
            }
            _ => false,
        }
    }

    /// A cover image was just written to the cache for this id (entity
    /// cover fetched by the API layer). Marks state and enforces the cap.
    pub async fn note_cached(&self, id: &str, bytes_len: u64) {
        self.mark_ok(id);
        self.after_insert(bytes_len).await;
    }

    /// Track an inserted file; run an eviction scan if the (approximate)
    /// cache size now exceeds the cap.
    async fn after_insert(&self, bytes_len: u64) {
        let max = self.cache_max_bytes();
        if max == 0 {
            return;
        }
        let over = {
            let mut approx = self.approx_bytes.lock().unwrap();
            match &mut *approx {
                Some(total) => {
                    *total = total.saturating_add(bytes_len);
                    *total > max
                }
                // Unknown size (fresh start): scan once via eviction pass,
                // which also initializes the counter.
                None => true,
            }
        };
        if over {
            self.evict_if_over_cap().await;
        }
    }

    /// Scan the cover cache and evict least-recently-used files until it
    /// fits the cap. Evicted ids lose their `thumb_state` row so pending
    /// counts and on-demand re-extraction stay accurate.
    pub async fn evict_if_over_cap(&self) {
        let max = self.cache_max_bytes();
        if max == 0 {
            return;
        }
        let dir = self.cache_dir();
        let result = tokio::task::spawn_blocking(move || evict_lru(&dir, max)).await;
        match result {
            Ok((evicted_ids, remaining)) => {
                if !evicted_ids.is_empty() {
                    let conn = self.db.write();
                    for id in &evicted_ids {
                        let _ = conn.execute("DELETE FROM thumb_state WHERE id=?1", params![id]);
                    }
                    tracing::info!(
                        evicted = evicted_ids.len(),
                        cache_bytes = remaining,
                        cache_max_bytes = max,
                        "thumbnail cache LRU eviction"
                    );
                }
                *self.approx_bytes.lock().unwrap() = Some(remaining);
            }
            Err(e) => tracing::warn!(error = %e, "thumbnail cache eviction task failed"),
        }
    }

    fn mark_ok(&self, id: &str) {
        let conn = self.db.write();
        let _ = conn.execute(
            "INSERT INTO thumb_state(id,status,attempts,updated_at,last_error)
             VALUES(?1,'ok',0,?2,NULL)
             ON CONFLICT(id) DO UPDATE SET status='ok',attempts=0,updated_at=?2,last_error=NULL",
            params![id, now_ms()],
        );
    }

    /// Entity/upstream cover fetch failed; backfill may pick this id up.
    pub fn mark_cover_failed(&self, id: &str) {
        let conn = self.db.write();
        let _ = conn.execute(
            "INSERT INTO thumb_state(id,status,attempts,updated_at) VALUES(?1,'cover_failed',0,?2)
             ON CONFLICT(id) DO UPDATE SET status='cover_failed',updated_at=?2
             WHERE thumb_state.status NOT IN ('ok','failed')",
            params![id, now_ms()],
        );
    }

    fn mark_failed(&self, id: &str, error: &str) {
        let conn = self.db.write();
        let _ = conn.execute(
            "INSERT INTO thumb_state(id,status,attempts,updated_at,last_error)
             VALUES(?1,'failed',1,?2,?3)
             ON CONFLICT(id) DO UPDATE SET status='failed',
               attempts=thumb_state.attempts+1, updated_at=?2, last_error=?3",
            params![id, now_ms(), error],
        );
    }

    /// Ensure a cached thumbnail exists for `id`, extracting a frame if
    /// needed. Concurrent calls for the same id share one extraction.
    pub async fn ensure_thumb(&self, id: &str) -> Option<Vec<u8>> {
        if let Some(bytes) = self.cached(id).await {
            return Some(bytes);
        }
        if self.in_backoff(id) {
            return None;
        }
        // Per-id dedup lock: waiters re-check the cache after the first
        // extraction finishes instead of running ffmpeg again.
        let lock = {
            let mut map = self.inflight.lock().unwrap();
            map.entry(id.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };
        let result = {
            let _guard = lock.lock().await;
            if let Some(bytes) = self.cached(id).await {
                Some(bytes)
            } else if self.in_backoff(id) {
                None
            } else {
                self.extract_and_cache(id).await
            }
        };
        let mut map = self.inflight.lock().unwrap();
        if map.get(id).map(|l| Arc::ptr_eq(l, &lock)).unwrap_or(false) {
            map.remove(id);
        }
        result
    }

    async fn extract_and_cache(&self, id: &str) -> Option<Vec<u8>> {
        let _permit = self.semaphore.acquire().await.ok()?;
        let duration_ms: Option<i64> = {
            let conn = self.db.read();
            conn.query_row("SELECT duration_ms FROM videos WHERE id=?1", params![id], |r| r.get(0))
                .ok()
                .flatten()
        };
        let url = self.play_url(id);
        match extract_frame(&self.cfg.ffmpeg_path, &url, duration_ms).await {
            Ok(bytes) => {
                let file = self.cache_file(id);
                if let Some(dir) = file.parent() {
                    let _ = tokio::fs::create_dir_all(dir).await;
                }
                // Atomic-ish publish: write temp then rename.
                let tmp = file.with_extension(format!("tmp{}", std::process::id()));
                if tokio::fs::write(&tmp, &bytes).await.is_ok() {
                    let _ = tokio::fs::rename(&tmp, &file).await;
                }
                self.mark_ok(id);
                tracing::debug!(id, bytes = bytes.len(), "thumbnail extracted");
                self.after_insert(bytes.len() as u64).await;
                Some(bytes)
            }
            Err(e) => {
                tracing::warn!(id, error = %e, "thumbnail extraction failed");
                self.mark_failed(id, &e.to_string());
                None
            }
        }
    }

    pub fn stats(&self) -> Value {
        let conn = self.db.read();
        let count = |sql: &str| -> i64 { conn.query_row(sql, [], |r| r.get(0)).unwrap_or(0) };
        json!({
            "cached": count("SELECT COUNT(*) FROM thumb_state WHERE status='ok'"),
            "failed": count("SELECT COUNT(*) FROM thumb_state WHERE status='failed'"),
            // Split so both halves are index-only: no-cover videos via the
            // partial idx_videos_no_cover, cover_failed via thumb_state
            // status index. The single LEFT JOIN form full-scanned the wide
            // videos table on every /api/health probe (~130ms at 56k rows
            // in simulation, worse cold on the NAS).
            "pending": count(
                "SELECT
                   (SELECT COUNT(*) FROM videos v LEFT JOIN thumb_state t ON t.id=v.id
                     WHERE v.deleted_at IS NULL AND v.playable=1
                       AND (v.cover_url IS NULL OR v.cover_url='')
                       AND (t.status IS NULL OR t.status='cover_failed'))
                   + (SELECT COUNT(*) FROM thumb_state t CROSS JOIN videos v ON v.id=t.id
                     WHERE t.status='cover_failed' AND v.deleted_at IS NULL AND v.playable=1
                       AND v.cover_url IS NOT NULL AND v.cover_url<>'')"
            ),
            "backfillEnabled": self.cfg.thumb_backfill,
            "cacheBytes": cache_bytes(&self.cache_dir()),
            "cacheMaxBytes": self.cache_max_bytes(),
        })
    }

    /// Next backfill candidate: playable, no cover_url (or cover fetch
    /// failed), not already ok, not in failure backoff.
    fn next_candidate(&self) -> Option<String> {
        let cutoff = now_ms() - BACKOFF_SECS[0] * 1000;
        let conn = self.db.read();
        conn.query_row(
            "SELECT v.id FROM videos v
             LEFT JOIN thumb_state t ON t.id=v.id
             WHERE v.deleted_at IS NULL AND v.playable=1
               AND (v.cover_url IS NULL OR v.cover_url='' OR t.status='cover_failed')
               AND (t.status IS NULL OR t.status='cover_failed'
                    OR (t.status='failed' AND t.attempts < ?1 AND t.updated_at < ?2))
             ORDER BY v.sync_time DESC LIMIT 1",
            params![MAX_ATTEMPTS, cutoff],
            |r| r.get(0),
        )
        .ok()
    }

    /// Background loop. Always runs periodic LRU eviction (every 10 min,
    /// plus once at startup so an over-cap cache from a previous config
    /// shrinks immediately). Backfill extraction only runs when opted in
    /// via THUMB_BACKFILL=on: sequential, rate-limited, pauses during
    /// metadata sync so it never competes with the initial full sync.
    pub async fn backfill_loop(self: Arc<Self>) {
        // Let startup (and the initial sync) get going first.
        tokio::time::sleep(Duration::from_secs(30)).await;
        self.evict_if_over_cap().await;
        if !self.cfg.thumb_backfill {
            tracing::info!(
                cache_max_mb = self.cfg.thumb_cache_max_mb,
                "thumbnail backfill off (on-demand only); periodic LRU eviction active"
            );
            loop {
                tokio::time::sleep(Duration::from_secs(600)).await;
                self.evict_if_over_cap().await;
            }
        }
        let per_min = self.cfg.thumb_backfill_per_min.clamp(1, 600);
        let interval = Duration::from_millis(60_000 / per_min as u64);
        tracing::info!(per_min, "thumbnail backfill started");
        let mut last_evict = std::time::Instant::now();
        loop {
            if last_evict.elapsed() >= Duration::from_secs(600) {
                self.evict_if_over_cap().await;
                last_evict = std::time::Instant::now();
            }
            if let Some(syncer) = &self.syncer {
                if syncer.status().running {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    continue;
                }
            }
            match self.next_candidate() {
                Some(id) => {
                    let _ = self.ensure_thumb(&id).await;
                    tokio::time::sleep(interval).await;
                }
                None => {
                    // Nothing pending; re-check periodically for new videos.
                    tokio::time::sleep(Duration::from_secs(600)).await;
                }
            }
        }
    }
}

/// Bump a cache file's mtime for LRU, throttled: skip if touched within
/// the last hour so hot covers don't cause a write syscall per hit.
fn touch_lru(file: &Path) {
    let stale = std::fs::metadata(file)
        .and_then(|m| m.modified())
        .map(|mtime| mtime.elapsed().map(|d| d > Duration::from_secs(3600)).unwrap_or(true))
        .unwrap_or(false);
    if stale {
        if let Ok(f) = std::fs::OpenOptions::new().write(true).open(file) {
            let _ = f.set_modified(SystemTime::now());
        }
    }
}

/// Total size of `*.img` files in the cover cache dir.
fn cache_bytes(dir: &Path) -> u64 {
    scan_cache(dir).iter().map(|(_, size, _)| *size).sum()
}

/// List cache entries as (path, size, mtime).
fn scan_cache(dir: &Path) -> Vec<(PathBuf, u64, SystemTime)> {
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("img") {
                continue;
            }
            if let Ok(meta) = entry.metadata() {
                if meta.is_file() {
                    out.push((path, meta.len(), meta.modified().unwrap_or(SystemTime::UNIX_EPOCH)));
                }
            }
        }
    }
    out
}

/// Evict least-recently-used (oldest mtime first) cache files until the
/// total fits `max_bytes`. The single newest file is never evicted, so a
/// just-inserted cover survives even if it alone exceeds the cap.
/// Returns (evicted ids, remaining bytes).
fn evict_lru(dir: &Path, max_bytes: u64) -> (Vec<String>, u64) {
    let mut entries = scan_cache(dir);
    let mut total: u64 = entries.iter().map(|(_, size, _)| *size).sum();
    if total <= max_bytes {
        return (Vec::new(), total);
    }
    entries.sort_by_key(|(_, _, mtime)| *mtime);
    let mut evicted = Vec::new();
    // Keep at least the newest entry.
    let evictable = entries.len().saturating_sub(1);
    for (path, size, _) in entries.into_iter().take(evictable) {
        if total <= max_bytes {
            break;
        }
        if std::fs::remove_file(&path).is_ok() {
            total = total.saturating_sub(size);
            if let Some(id) = path.file_stem().and_then(|s| s.to_str()) {
                evicted.push(id.to_string());
            }
        }
    }
    (evicted, total)
}

/// Seek offsets to try, in order. Long videos: 10% in (skips intros/black
/// frames); otherwise 1s; always fall back to 0 for very short clips.
fn seek_offsets(duration_ms: Option<i64>) -> Vec<f64> {
    let mut out: Vec<f64> = Vec::new();
    if let Some(d) = duration_ms.filter(|d| *d > 10_000) {
        out.push((d as f64 / 1000.0 * 0.1).min(30.0));
    }
    for s in [1.0, 0.0] {
        if !out.iter().any(|x| (x - s).abs() < 0.01) {
            out.push(s);
        }
    }
    out
}

/// Extract one JPEG frame (width 360) from `input` (URL or path) via ffmpeg.
pub async fn extract_frame(
    ffmpeg_path: &str,
    input: &str,
    duration_ms: Option<i64>,
) -> anyhow::Result<Vec<u8>> {
    let mut last_err = String::new();
    for offset in seek_offsets(duration_ms) {
        match extract_at(ffmpeg_path, input, offset).await {
            Ok(bytes) => return Ok(bytes),
            Err(e) => last_err = e.to_string(),
        }
    }
    anyhow::bail!("ffmpeg extract failed: {last_err}")
}

async fn extract_at(ffmpeg_path: &str, input: &str, offset_secs: f64) -> anyhow::Result<Vec<u8>> {
    let mut cmd = tokio::process::Command::new(ffmpeg_path);
    cmd.args([
        "-nostdin",
        "-v",
        "error",
        "-ss",
        &format!("{offset_secs:.3}"),
        "-i",
        input,
        "-frames:v",
        "1",
        "-vf",
        "scale=360:-2",
        "-q:v",
        "4",
        "-f",
        "image2pipe",
        "-vcodec",
        "mjpeg",
        "pipe:1",
    ])
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::piped())
    .kill_on_drop(true);
    let output = tokio::time::timeout(FFMPEG_TIMEOUT, cmd.output())
        .await
        .map_err(|_| anyhow::anyhow!("ffmpeg timeout after {}s", FFMPEG_TIMEOUT.as_secs()))??;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::bail!(
            "ffmpeg exit {}: {}",
            output.status,
            stderr.trim().chars().take(300).collect::<String>()
        );
    }
    if sniff_image(&output.stdout) != Some("image/jpeg") {
        anyhow::bail!("ffmpeg output is not a JPEG ({} bytes)", output.stdout.len());
    }
    Ok(output.stdout)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::UpstreamVideo;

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
        let dir = std::env::temp_dir().join(format!("bridge-thumb-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn seed_video(db: &Db, id: &str, cover_url: &str) {
        db.upsert_page(&[UpstreamVideo {
            id: id.into(),
            aweme_id: None,
            title: "t".into(),
            author_id: "u1".into(),
            author: "a".into(),
            avatar_url: String::new(),
            avatar_path: String::new(),
            cover_url: cover_url.into(),
            type_code: 3,
            cate_id: None,
            tags: vec![],
            file_size: 100,
            file_hash: None,
            resolution: "320x568".into(),
            create_time: 1000,
            sync_time: 1000,
            playable: true,
            raw_json: "{}".into(),
        }])
        .unwrap();
    }

    /// Generate a tiny mp4 fixture with ffmpeg lavfi (skips if unavailable).
    fn make_mp4(path: &PathBuf) -> bool {
        std::process::Command::new("ffmpeg")
            .args([
                "-nostdin", "-v", "error", "-y",
                "-f", "lavfi", "-i", "testsrc=duration=3:size=320x568:rate=10",
                "-c:v", "libx264", "-pix_fmt", "yuv420p",
            ])
            .arg(path)
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    #[tokio::test]
    async fn extract_frame_from_file_and_http() {
        let dir = temp_dir("extract");
        let mp4 = dir.join("v.mp4");
        if !make_mp4(&mp4) {
            eprintln!("ffmpeg unavailable, skipping");
            return;
        }
        // Direct file input.
        let bytes = extract_frame("ffmpeg", mp4.to_str().unwrap(), Some(3000))
            .await
            .unwrap();
        assert_eq!(sniff_image(&bytes), Some("image/jpeg"));

        // HTTP input, like the upstream play URL (full-body 200 server).
        let data = Arc::new(std::fs::read(&mp4).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            while let Ok((mut sock, _)) = listener.accept().await {
                let data = data.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: video/mp4\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\n\r\n",
                        data.len()
                    );
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(&data).await;
                });
            }
        });
        let url = format!("http://{addr}/api/video/play/v1");
        let bytes = extract_frame("ffmpeg", &url, None).await.unwrap();
        assert_eq!(sniff_image(&bytes), Some("image/jpeg"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn failure_marking_and_backoff() {
        let dir = temp_dir("fail");
        let db = Arc::new(Db::memory());
        seed_video(&db, "vbad", "");
        // Upstream unreachable -> extraction fails and is recorded.
        let svc = ThumbService::new(
            test_cfg(dir.clone(), "http://127.0.0.1:1".into()),
            db.clone(),
            None,
        );
        assert!(svc.ensure_thumb("vbad").await.is_none());
        let (status, attempts): (String, i64) = db
            .read()
            .query_row("SELECT status,attempts FROM thumb_state WHERE id='vbad'", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(status, "failed");
        assert_eq!(attempts, 1);
        // Immediate retry is suppressed by backoff (attempts unchanged).
        assert!(svc.ensure_thumb("vbad").await.is_none());
        let attempts2: i64 = db
            .read()
            .query_row("SELECT attempts FROM thumb_state WHERE id='vbad'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(attempts2, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn concurrent_same_id_dedup() {
        let dir = temp_dir("dedup");
        // Fake ffmpeg: counts invocations, sleeps, emits JPEG magic bytes.
        let counter = dir.join("count");
        let script = dir.join("fake-ffmpeg.sh");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho x >> {}\nsleep 0.3\nprintf '\\377\\330\\377\\340fakejpeg'\n",
                counter.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let db = Arc::new(Db::memory());
        seed_video(&db, "v1", "");
        let mut cfg = (*test_cfg(dir.clone(), "http://127.0.0.1:1".into())).clone();
        cfg.ffmpeg_path = script.to_str().unwrap().to_string();
        let svc = Arc::new(ThumbService::new(Arc::new(cfg), db, None));
        let mut handles = Vec::new();
        for _ in 0..5 {
            let svc = svc.clone();
            handles.push(tokio::spawn(async move { svc.ensure_thumb("v1").await }));
        }
        for h in handles {
            let bytes = h.await.unwrap().expect("thumb bytes");
            assert_eq!(sniff_image(&bytes), Some("image/jpeg"));
        }
        let runs = std::fs::read_to_string(&counter).unwrap().lines().count();
        assert_eq!(runs, 1, "same-id concurrent requests share one extraction");
        // Cached now: further calls don't extract again.
        assert!(svc.ensure_thumb("v1").await.is_some());
        let runs = std::fs::read_to_string(&counter).unwrap().lines().count();
        assert_eq!(runs, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn write_cache_file(dir: &Path, id: &str, size: usize, age_secs: u64) -> PathBuf {
        std::fs::create_dir_all(dir).unwrap();
        let file = dir.join(format!("{id}.img"));
        std::fs::write(&file, vec![0xFFu8; size]).unwrap();
        let mtime = SystemTime::now() - Duration::from_secs(age_secs);
        std::fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        file
    }

    #[test]
    fn evict_lru_oldest_first_until_under_cap() {
        let dir = temp_dir("lru").join("cover");
        write_cache_file(&dir, "old", 100, 300);
        write_cache_file(&dir, "mid", 100, 200);
        write_cache_file(&dir, "new", 100, 100);
        // Non-cache files are ignored and untouched.
        std::fs::write(dir.join("x.tmp123"), vec![0u8; 999]).unwrap();

        // Under cap: nothing evicted.
        let (evicted, total) = evict_lru(&dir, 300);
        assert!(evicted.is_empty());
        assert_eq!(total, 300);

        // Cap 150: evict old+mid, keep newest.
        let (evicted, total) = evict_lru(&dir, 150);
        assert_eq!(evicted, vec!["old".to_string(), "mid".to_string()]);
        assert_eq!(total, 100);
        assert!(!dir.join("old.img").exists());
        assert!(dir.join("new.img").exists());
        assert!(dir.join("x.tmp123").exists());
        assert_eq!(cache_bytes(&dir), 100);
    }

    #[test]
    fn evict_lru_keeps_newest_even_if_alone_over_cap() {
        let dir = temp_dir("lru-keep").join("cover");
        write_cache_file(&dir, "only", 500, 10);
        let (evicted, total) = evict_lru(&dir, 100);
        assert!(evicted.is_empty());
        assert_eq!(total, 500);
        assert!(dir.join("only.img").exists());
    }

    #[test]
    fn touch_lru_refreshes_stale_mtime_only() {
        let dir = temp_dir("touch").join("cover");
        let stale = write_cache_file(&dir, "stale", 10, 7200);
        touch_lru(&stale);
        let age = std::fs::metadata(&stale).unwrap().modified().unwrap().elapsed().unwrap();
        assert!(age < Duration::from_secs(60), "stale file touched: {age:?}");

        let fresh = write_cache_file(&dir, "fresh", 10, 1800);
        let before = std::fs::metadata(&fresh).unwrap().modified().unwrap();
        touch_lru(&fresh);
        let after = std::fs::metadata(&fresh).unwrap().modified().unwrap();
        assert_eq!(before, after, "recently used file not re-touched");
    }

    #[tokio::test]
    async fn eviction_clears_thumb_state_and_stats_report_cap() {
        let dir = temp_dir("evict-svc");
        let db = Arc::new(Db::memory());
        seed_video(&db, "vold", "");
        seed_video(&db, "vnew", "");
        let mut cfg = (*test_cfg(dir.clone(), "http://127.0.0.1:1".into())).clone();
        cfg.thumb_cache_max_mb = 1; // 1 MiB cap
        let svc = ThumbService::new(Arc::new(cfg), db.clone(), None);
        let cover = dir.join("cache/cover");
        write_cache_file(&cover, "vold", 600_000, 300);
        write_cache_file(&cover, "vnew", 600_000, 100);
        svc.mark_ok("vold");
        svc.mark_ok("vnew");

        let stats = svc.stats();
        assert_eq!(stats["cacheBytes"], 1_200_000);
        assert_eq!(stats["cacheMaxBytes"], 1024 * 1024);
        assert_eq!(stats["backfillEnabled"], false);

        svc.evict_if_over_cap().await;
        assert!(!cover.join("vold.img").exists());
        assert!(cover.join("vnew.img").exists());
        let stats = svc.stats();
        assert_eq!(stats["cacheBytes"], 600_000);
        assert_eq!(stats["cached"], 1, "evicted id's thumb_state row removed");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn seek_offset_choices() {
        assert_eq!(seek_offsets(None), vec![1.0, 0.0]);
        assert_eq!(seek_offsets(Some(3000)), vec![1.0, 0.0]);
        assert_eq!(seek_offsets(Some(60_000)), vec![6.0, 1.0, 0.0]);
        assert_eq!(seek_offsets(Some(3_600_000)), vec![30.0, 1.0, 0.0]);
    }

    #[test]
    fn backfill_candidate_selection() {
        let dir = temp_dir("cand");
        let db = Arc::new(Db::memory());
        seed_video(&db, "nocover", "");
        seed_video(&db, "hascover", "https://cdn.example/c.jpg");
        let svc = ThumbService::new(test_cfg(dir.clone(), "http://127.0.0.1:1".into()), db, None);
        assert_eq!(svc.next_candidate().as_deref(), Some("nocover"));
        svc.mark_ok("nocover");
        assert_eq!(svc.next_candidate(), None);
        let stats = svc.stats();
        assert_eq!(stats["cached"], 1);
        assert_eq!(stats["pending"], 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
