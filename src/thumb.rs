//! Thumbnail frame extraction (方案B).
//!
//! Cover resolution order: local cache -> upstream cover endpoint -> entity
//! coverUrl -> ffmpeg frame extraction from the upstream play URL. Extracted
//! frames are cached as `cache/cover/{id}.img` (same slot as entity covers),
//! so the grid works even when the Douyin CDN cover is missing/dead.
//!
//! Guard rails: global concurrency semaphore, per-id dedup lock, 15s ffmpeg
//! timeout, failure tracking in `thumb_state` with backoff (max 3 attempts,
//! then a 7-day cooldown), and a rate-limited background backfill that only
//! touches videos without a cover_url (or whose cover fetch already failed)
//! and pauses while a metadata sync is running.

use crate::api::sniff_image;
use crate::config::Config;
use crate::db::Db;
use crate::sync::{now_ms, Syncer};
use rusqlite::params;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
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
        }
    }

    fn cache_file(&self, id: &str) -> PathBuf {
        self.cfg
            .data_dir
            .join("cache")
            .join("cover")
            .join(format!("{}.img", id.replace(['/', '\\'], "_")))
    }

    fn play_url(&self, id: &str) -> String {
        format!("{}/api/video/play/{}", self.cfg.upstream_url, id)
    }

    async fn cached(&self, id: &str) -> Option<Vec<u8>> {
        let bytes = tokio::fs::read(self.cache_file(id)).await.ok()?;
        sniff_image(&bytes).map(|_| bytes)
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

    /// A cover image is cached for this id (entity cover or extracted).
    pub fn mark_cached(&self, id: &str) {
        self.mark_ok(id);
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
            "pending": count(
                "SELECT COUNT(*) FROM videos v
                 LEFT JOIN thumb_state t ON t.id=v.id
                 WHERE v.deleted_at IS NULL AND v.playable=1
                   AND (v.cover_url IS NULL OR v.cover_url='' OR t.status='cover_failed')
                   AND (t.status IS NULL OR t.status='cover_failed')"
            ),
            "backfillEnabled": self.cfg.thumb_backfill,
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

    /// Background backfill loop: sequential, rate-limited, pauses during
    /// metadata sync so it never competes with the initial full sync.
    pub async fn backfill_loop(self: Arc<Self>) {
        if !self.cfg.thumb_backfill {
            tracing::info!("thumbnail backfill disabled (THUMB_BACKFILL=off)");
            return;
        }
        let per_min = self.cfg.thumb_backfill_per_min.clamp(1, 600);
        let interval = Duration::from_millis(60_000 / per_min as u64);
        tracing::info!(per_min, "thumbnail backfill started");
        // Let the initial sync get going first.
        tokio::time::sleep(Duration::from_secs(30)).await;
        loop {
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
