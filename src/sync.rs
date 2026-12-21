use crate::db::Db;
use crate::upstream::Upstream;
use serde::Serialize;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncStatus {
    pub running: bool,
    pub mode: String,
    pub upstream: String, // ok | auth_failed | unreachable | unknown
    pub last_started_at: i64,
    pub last_finished_at: i64,
    pub last_result: String,
    pub pages_fetched: i64,
    pub items_upserted: i64,
    pub total_videos: i64,
    pub watermark_sync_time: i64,
}

impl Default for SyncStatus {
    fn default() -> Self {
        Self {
            running: false,
            mode: String::new(),
            upstream: "unknown".into(),
            last_started_at: 0,
            last_finished_at: 0,
            last_result: String::new(),
            pages_fetched: 0,
            items_upserted: 0,
            total_videos: 0,
            watermark_sync_time: 0,
        }
    }
}

pub struct Syncer {
    pub db: Arc<Db>,
    pub upstream: Arc<Upstream>,
    pub status: RwLock<SyncStatus>,
    running: AtomicBool,
}

const PAGE_SIZE: i64 = 200;

impl Syncer {
    pub fn new(db: Arc<Db>, upstream: Arc<Upstream>) -> Self {
        let watermark = db
            .get_state("watermark_sync_time")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let total = db.video_count();
        Self {
            db,
            upstream,
            status: RwLock::new(SyncStatus {
                watermark_sync_time: watermark,
                total_videos: total,
                ..Default::default()
            }),
            running: AtomicBool::new(false),
        }
    }

    pub fn status(&self) -> SyncStatus {
        self.status.read().unwrap().clone()
    }

    /// Run one sync pass. `full=true` walks every page and soft-deletes missing
    /// rows; otherwise stops once a page is entirely at/below the watermark.
    /// Returns false if a sync is already running.
    pub async fn run(self: &Arc<Self>, full: bool) -> bool {
        if self.running.swap(true, Ordering::SeqCst) {
            return false;
        }
        let result = self.run_inner(full).await;
        self.running.store(false, Ordering::SeqCst);
        let mut st = self.status.write().unwrap();
        st.running = false;
        st.last_finished_at = now_ms();
        st.total_videos = self.db.video_count();
        match result {
            Ok(msg) => {
                st.upstream = "ok".into();
                st.last_result = msg;
            }
            Err(e) => {
                let m = e.to_string();
                st.upstream = if m.contains("login") || m.contains("unauthorized") {
                    "auth_failed".into()
                } else {
                    "unreachable".into()
                };
                st.last_result = format!("error: {m}");
                tracing::warn!("sync failed: {m}");
            }
        }
        true
    }

    async fn run_inner(&self, full: bool) -> anyhow::Result<String> {
        {
            let mut st = self.status.write().unwrap();
            st.running = true;
            st.mode = if full { "full".into() } else { "incremental".into() };
            st.last_started_at = now_ms();
            st.pages_fetched = 0;
            st.items_upserted = 0;
        }
        let watermark: i64 = self
            .db
            .get_state("watermark_sync_time")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let mut seen: HashSet<String> = HashSet::new();
        let mut total_changed = 0usize;
        let mut max_sync = watermark;
        let mut page = 1i64;
        loop {
            let p = self.upstream.paged(page, PAGE_SIZE).await?;
            let fetched = p.items.len() as i64;
            let page_oldest = p.items.iter().map(|v| v.sync_time).min().unwrap_or(0);
            for v in &p.items {
                max_sync = max_sync.max(v.sync_time);
                if full {
                    seen.insert(v.id.clone());
                }
            }
            // Write off the async runtime; readers use separate WAL
            // connections and are not blocked by this.
            let db = self.db.clone();
            let items = p.items.clone();
            total_changed += tokio::task::spawn_blocking(move || db.upsert_page(&items))
                .await
                .map_err(|e| anyhow::anyhow!(e))??;
            tokio::task::yield_now().await;
            {
                let mut st = self.status.write().unwrap();
                st.pages_fetched += 1;
                st.items_upserted += fetched;
            }
            let done_all = fetched == 0 || page * PAGE_SIZE >= p.total;
            if done_all {
                break;
            }
            if !full && watermark > 0 && page_oldest <= watermark {
                break;
            }
            page += 1;
            if full {
                // gentle rate limit during full reconciliation
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
        // collections (best effort; derived from videos in rebuild if absent)
        let collections = self.upstream.collections().await;
        {
            let db = self.db.clone();
            tokio::task::spawn_blocking(move || db.upsert_collections(&collections))
                .await
                .map_err(|e| anyhow::anyhow!(e))?;
        }
        let mut deleted = 0i64;
        if full && !seen.is_empty() {
            let db = self.db.clone();
            deleted = tokio::task::spawn_blocking(move || db.mark_missing_deleted(&seen, now_ms()))
                .await
                .map_err(|e| anyhow::anyhow!(e))??;
            self.db.set_state("last_full_at", &now_ms().to_string());
        }
        // Skip the aggregate rebuild when nothing changed (steady-state
        // incremental syncs); it is the most expensive write-side step.
        if total_changed > 0 || deleted > 0 || full {
            let db = self.db.clone();
            tokio::task::spawn_blocking(move || {
                // Style categories first (author vote may shift with new
                // rows), then authors/summary aggregates.
                db.recompute_categories()?;
                db.rebuild_aggregates()
            })
            .await
            .map_err(|e| anyhow::anyhow!(e))??;
        }
        self.db.set_state("watermark_sync_time", &max_sync.to_string());
        self.status.write().unwrap().watermark_sync_time = max_sync;
        Ok(format!(
            "ok mode={} pages={} deleted={}",
            if full { "full" } else { "incremental" },
            page,
            deleted
        ))
    }
}
