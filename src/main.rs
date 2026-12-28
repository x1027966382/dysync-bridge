mod api;
mod avatar;
mod category;
mod auth;
mod config;
mod db;
mod model;
mod sync;
mod thumb;
mod upstream;

use api::AppState;
use config::Config;
use db::Db;
use std::sync::Arc;
use sync::Syncer;
use upstream::Upstream;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "dysync_bridge=info,tower_http=warn".into()),
        )
        .init();
    let cfg = Arc::new(Config::from_env()?);
    std::fs::create_dir_all(&cfg.data_dir)?;
    let db = Arc::new(Db::open(&cfg.data_dir.join("bridge.db"))?);
    let upstream = Arc::new(Upstream::new(
        cfg.upstream_url.clone(),
        cfg.upstream_user.clone(),
        cfg.upstream_pass.clone(),
    ));
    let syncer = Arc::new(Syncer::new(db.clone(), upstream.clone()));

    // background sync: initial pass (full if DB empty), then periodic incremental,
    // plus optional daily full reconciliation at FULL_SYNC_HOUR (local time approx UTC).
    {
        let syncer = syncer.clone();
        let interval = cfg.sync_interval_secs.max(60);
        let full_hour = cfg.full_sync_hour;
        tokio::spawn(async move {
            let first_full = syncer.db.video_count() == 0;
            syncer.run(first_full).await;
            let mut last_full_day = -1i64;
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(interval)).await;
                let now = sync::now_ms() / 1000;
                let hour = ((now / 3600) % 24) as u32;
                let day = now / 86400;
                if full_hour == Some(hour) && last_full_day != day {
                    last_full_day = day;
                    syncer.run(true).await;
                } else {
                    syncer.run(false).await;
                }
            }
        });
    }

    let thumbs = Arc::new(thumb::ThumbService::new(
        cfg.clone(),
        db.clone(),
        Some(syncer.clone()),
    ));
    tokio::spawn(thumbs.clone().backfill_loop());
    let avatars = Arc::new(avatar::AvatarService::new(
        cfg.clone(),
        db.clone(),
        upstream.clone(),
        Some(syncer.clone()),
    ));
    tokio::spawn(avatars.clone().backfill_loop());

    api::purge_poisoned_image_cache(&cfg.data_dir).await;
    let state = AppState { cfg: cfg.clone(), db, upstream, syncer, thumbs, avatars, login_guard: Arc::new(api::LoginGuard::default()) };
    let app = api::router(state);
    let listener = tokio::net::TcpListener::bind(&cfg.listen).await?;
    tracing::info!("dysync-bridge listening on {} upstream={}", cfg.listen, cfg.upstream_url);
    axum::serve(listener, app.into_make_service_with_connect_info::<std::net::SocketAddr>()).await?;
    Ok(())
}
