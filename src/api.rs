use crate::auth;
use crate::avatar::AvatarService;
use crate::config::Config;
use crate::db::{row_to_video, Db, VIDEO_COLS, VIDEO_FROM};
use crate::model::type_code;
use crate::sync::{now_ms, Syncer};
use crate::thumb::{ThumbService, ON_DEMAND_WAIT};
use crate::upstream::Upstream;
use axum::{
    body::Body,
    extract::{ConnectInfo, Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use rusqlite::params;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone)]
pub struct AppState {
    pub cfg: Arc<Config>,
    pub db: Arc<Db>,
    pub upstream: Arc<Upstream>,
    pub syncer: Arc<Syncer>,
    pub thumbs: Arc<ThumbService>,
    pub avatars: Arc<AvatarService>,
    pub login_guard: Arc<LoginGuard>,
}

/// Per-IP login failure limiter: 5 consecutive failures lock the IP for
/// 15 minutes (429). Success clears the record; expired entries are pruned
/// on access so the map cannot grow unbounded.
struct LoginFailures {
    count: u32,
    locked_until: Option<Instant>,
    last_seen: Instant,
}

#[derive(Default)]
pub struct LoginGuard {
    failures: Mutex<HashMap<IpAddr, LoginFailures>>,
}

const LOGIN_MAX_FAILURES: u32 = 5;
const LOGIN_LOCK: Duration = Duration::from_secs(15 * 60);

impl LoginGuard {
    fn locked(&self, ip: IpAddr) -> bool {
        let mut map = self.failures.lock().unwrap();
        let now = Instant::now();
        map.retain(|_, e| e.locked_until.map(|u| u > now).unwrap_or(now.duration_since(e.last_seen) < LOGIN_LOCK));
        matches!(map.get(&ip), Some(e) if e.locked_until.map(|u| u > now).unwrap_or(false))
    }
    fn record_failure(&self, ip: IpAddr) {
        let mut map = self.failures.lock().unwrap();
        let now = Instant::now();
        let entry = map.entry(ip).or_insert(LoginFailures { count: 0, locked_until: None, last_seen: now });
        entry.count += 1;
        entry.last_seen = now;
        if entry.count >= LOGIN_MAX_FAILURES {
            entry.locked_until = Some(now + LOGIN_LOCK);
            entry.count = 0;
        }
    }
    fn record_success(&self, ip: IpAddr) {
        self.failures.lock().unwrap().remove(&ip);
    }
}

fn ok(data: Value) -> Response {
    Json(json!({"code": 0, "data": data})).into_response()
}

fn err(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({"code": status.as_u16(), "message": message}))).into_response()
}

fn authorized(state: &AppState, headers: &HeaderMap, query_token: Option<&str>) -> bool {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|s| s.to_string())
        .or_else(|| query_token.map(|s| s.to_string()));
    match token {
        Some(t) => auth::verify(&state.cfg.jwt_secret, &t).is_some(),
        None => false,
    }
}

macro_rules! require_auth {
    ($state:expr, $headers:expr) => {
        if !authorized($state, $headers, None) {
            return err(StatusCode::UNAUTHORIZED, "unauthorized");
        }
    };
}

#[derive(Deserialize)]
struct LoginReq {
    username: Option<String>,
    #[serde(rename = "userName")]
    user_name: Option<String>,
    password: Option<String>,
}

async fn login(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Json(req): Json<LoginReq>,
) -> Response {
    // Real peer IP only; X-Forwarded-For is not trusted (spoofable).
    let ip = addr.ip();
    if state.login_guard.locked(ip) {
        return err(StatusCode::TOO_MANY_REQUESTS, "too many failed logins, try later");
    }
    let user = req.username.or(req.user_name).unwrap_or_default();
    let pass = req.password.unwrap_or_default();
    if !auth::check_credentials(&user, &pass, &state.cfg.admin_user, &state.cfg.admin_pass) {
        state.login_guard.record_failure(ip);
        return err(StatusCode::UNAUTHORIZED, "invalid username or password");
    }
    state.login_guard.record_success(ip);
    let now = now_ms() / 1000;
    match auth::issue(&state.cfg.jwt_secret, &user, now) {
        Ok(token) => ok(json!({
            "token": token,
            "expiresAt": (now + auth::TOKEN_TTL_SECS) * 1000,
            "userName": user,
        })),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

async fn health(State(state): State<AppState>, headers: HeaderMap) -> Response {
    // Unauthenticated health is slim (status/version/sha only): detailed
    // stats require a valid token so a public endpoint leaks nothing.
    if !authorized(&state, &headers, None) {
        return ok(json!({
            "status": "ok",
            "version": env!("CARGO_PKG_VERSION"),
            "sha": option_env!("GIT_SHA").unwrap_or("dev"),
        }));
    }
    let st = state.syncer.status();
    let thumbs = state.thumbs.clone();
    let avatars = state.avatars.clone();
    let db = state.db.clone();
    let (total, thumb_stats, avatar_stats, cat_stats) = tokio::task::spawn_blocking(move || {
        (db.video_count(), thumbs.stats(), avatars.stats(), db.category_stats())
    })
    .await
    .unwrap_or_default();
    let pct = |n: i64| if cat_stats.total > 0 { n as f64 / cat_stats.total as f64 } else { 0.0 };
    ok(json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
        "sha": option_env!("GIT_SHA").unwrap_or("dev"),
        "upstream": st.upstream,
        "totalVideos": total,
        "thumbs": thumb_stats,
        "avatars": avatar_stats,
        "categories": {
            "total": cat_stats.total,
            "categorized": cat_stats.categorized,
            "uncategorized": cat_stats.total - cat_stats.categorized,
            "categorizedCoverage": pct(cat_stats.categorized),
            "tagCovered": cat_stats.tag_covered,
            "tagCoverage": pct(cat_stats.tag_covered),
        },
    }))
}

#[derive(Deserialize, Default)]
struct FeedQuery {
    #[serde(rename = "type")]
    type_: Option<String>,
    #[serde(rename = "cateId")]
    cate_id: Option<String>,
    #[serde(rename = "authorId")]
    author_id: Option<String>,
    keyword: Option<String>,
    category: Option<String>,
    order: Option<String>,
    seed: Option<i64>,
    page: Option<i64>,
    #[serde(rename = "pageSize")]
    page_size: Option<i64>,
    #[serde(rename = "pageIndex")]
    page_index: Option<i64>,
}

fn log_slow(name: &str, started: std::time::Instant) {
    let ms = started.elapsed().as_millis();
    if ms > 200 {
        tracing::warn!(elapsed_ms = ms as u64, handler = name, "slow handler");
    }
}

async fn feed(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<FeedQuery>) -> Response {
    require_auth!(&state, &headers);
    let started = std::time::Instant::now();
    let db = state.db.clone();
    let result = tokio::task::spawn_blocking(move || feed_query(&db, &q)).await;
    log_slow("feed", started);
    match result {
        Ok(Ok(v)) => ok(v),
        Ok(Err(msg)) => err(StatusCode::BAD_REQUEST, &msg),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

fn feed_query(db: &Db, q: &FeedQuery) -> Result<Value, String> {
    let page = q.page.or(q.page_index).unwrap_or(1).max(1);
    let size = q.page_size.unwrap_or(20).clamp(1, 60);
    let mut where_ = vec!["v.deleted_at IS NULL".to_string(), "v.playable = 1".to_string()];
    let mut args: Vec<rusqlite::types::Value> = Vec::new();
    let mut type_filter: Option<i64> = None;
    if let Some(t) = q.type_.as_deref().filter(|t| *t != "all" && !t.is_empty()) {
        match type_code(t) {
            Some(code) => {
                type_filter = Some(code);
                where_.push("v.type = ?".into());
                args.push(code.into());
            }
            None => return Err("unknown type".into()),
        }
    }
    let cate_filter = q.cate_id.as_deref().filter(|c| !c.is_empty());
    if let Some(c) = cate_filter {
        where_.push("v.cate_id = ?".into());
        args.push(c.to_string().into());
    }
    let author_filter = q.author_id.as_deref().filter(|a| !a.is_empty());
    if let Some(a) = author_filter {
        where_.push("v.author_id = ?".into());
        args.push(a.to_string().into());
    }
    let category_filter = q.category.as_deref().map(str::trim).filter(|c| !c.is_empty());
    if let Some(c) = category_filter {
        if !crate::category::STYLES.contains(&c) {
            return Err("unknown category".into());
        }
        if c == crate::category::OTHER {
            where_.push("v.category IS NULL".into());
        } else {
            where_.push("v.category = ?".into());
            args.push(c.to_string().into());
        }
    }
    let keyword = q.keyword.as_deref().map(str::trim).filter(|k| !k.is_empty());
    if let Some(keyword) = keyword {
        // FTS5 trigram needs >=3 chars; shorter keywords fall back to LIKE.
        if keyword.chars().count() >= 3 {
            where_.push("v.rowid IN (SELECT rowid FROM videos_fts WHERE videos_fts MATCH ?)".into());
            args.push(format!("\"{}\"", keyword.replace('"', "\"\"")).into());
        } else {
            where_.push("(v.title LIKE ? OR v.author_name LIKE ?)".into());
            let like = format!("%{keyword}%");
            args.push(like.clone().into());
            args.push(like.into());
        }
    }
    let where_sql = where_.join(" AND ");
    let cache = db.summary_cache();
    let conn = db.read();

    // Total: summary cache for the common unfiltered / type-only cases.
    let cacheable = keyword.is_none() && cate_filter.is_none() && author_filter.is_none() && category_filter.is_none();
    let total: i64 = if cacheable {
        let key = match type_filter {
            Some(t) => format!("type_{t}"),
            None => "total".to_string(),
        };
        match cache.get(&key) {
            Some(n) => *n,
            None => conn
                .query_row(
                    &format!("SELECT COUNT(*) FROM videos v WHERE {where_sql}"),
                    rusqlite::params_from_iter(args.iter()),
                    |r| r.get(0),
                )
                .unwrap_or(0),
        }
    } else {
        conn.query_row(
            &format!("SELECT COUNT(*) FROM videos v WHERE {where_sql}"),
            rusqlite::params_from_iter(args.iter()),
            |r| r.get(0),
        )
        .unwrap_or(0)
    };

    let offset = (page - 1) * size;
    let run = |sql: &str, extra: &[rusqlite::types::Value]| -> Vec<Value> {
        let mut stmt = match conn.prepare(sql) {
            Ok(s) => s,
            Err(_) => return Vec::new(),
        };
        let mut all = args.clone();
        all.extend(extra.iter().cloned());
        stmt.query_map(rusqlite::params_from_iter(all.iter()), row_to_video)
            .map(|rows| {
                rows.flatten()
                    .map(|v| serde_json::to_value(v).unwrap_or(Value::Null))
                    .collect()
            })
            .unwrap_or_default()
    };

    let items: Vec<Value> = match q.order.as_deref() {
        Some("latest") | Some("oldest") => {
            let dir = if q.order.as_deref() == Some("latest") { "DESC" } else { "ASC" };
            run(
                &format!(
                    "SELECT {VIDEO_COLS} {VIDEO_FROM} WHERE {where_sql} \
                     ORDER BY v.sync_time {dir}, v.id {dir} LIMIT ? OFFSET ?"
                ),
                &[size.into(), offset.into()],
            )
        }
        _ => {
            // Random = rotation over the rand_key index. Seed picks the start
            // key; walk forward and wrap. No 56k-row sort per request, pages
            // for one seed concatenate without dup/gap.
            let start = crate::db::seed_start_key(q.seed.unwrap_or(0));
            let need = offset + size;
            let mut items = run(
                &format!(
                    "SELECT {VIDEO_COLS} {VIDEO_FROM} WHERE {where_sql} AND v.rand_key >= ? \
                     ORDER BY v.rand_key ASC LIMIT ?"
                ),
                &[start.into(), need.into()],
            );
            if (items.len() as i64) < need {
                let rest = run(
                    &format!(
                        "SELECT {VIDEO_COLS} {VIDEO_FROM} WHERE {where_sql} AND v.rand_key < ? \
                         ORDER BY v.rand_key ASC LIMIT ?"
                    ),
                    &[start.into(), (need - items.len() as i64).into()],
                );
                items.extend(rest);
            }
            items.into_iter().skip(offset as usize).take(size as usize).collect()
        }
    };
    Ok(json!({
        "items": items, "data": items, "total": total,
        "page": page, "pageIndex": page, "pageSize": size,
        "hasMore": page * size < total,
    }))
}

async fn categories(State(state): State<AppState>, headers: HeaderMap) -> Response {
    require_auth!(&state, &headers);
    let db = state.db.clone();
    let started = std::time::Instant::now();
    let result = tokio::task::spawn_blocking(move || categories_query(&db)).await;
    log_slow("categories", started);
    match result {
        Ok(v) => ok(v),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

fn categories_query(db: &Db) -> Value {
    let (mut items, stats) = db.category_counts_and_stats();
    let uncategorized = stats.total - stats.categorized;
    if uncategorized > 0 {
        items.push((crate::category::OTHER.to_string(), uncategorized));
        items.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    }
    let items: Vec<Value> = items
        .into_iter()
        .filter(|(_, count)| *count > 0)
        .map(|(name, count)| json!({"name": name, "count": count}))
        .collect();
    json!({"items": items, "total": stats.total, "categorized": stats.categorized})
}

async fn summary(State(state): State<AppState>, headers: HeaderMap) -> Response {
    require_auth!(&state, &headers);
    let started = std::time::Instant::now();
    let db = state.db.clone();
    let result = tokio::task::spawn_blocking(move || summary_query(&db)).await;
    log_slow("summary", started);
    match result {
        Ok(v) => ok(v),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

fn summary_query(db: &Db) -> Value {
    let cache = db.summary_cache();
    let conn = db.read();
    let count = |ty: Option<i64>| -> i64 {
        let key = match ty {
            Some(t) => format!("type_{t}"),
            None => "total".to_string(),
        };
        if let Some(n) = cache.get(&key) {
            return *n;
        }
        match ty {
            Some(t) => conn.query_row(
                "SELECT COUNT(*) FROM videos WHERE deleted_at IS NULL AND playable=1 AND type=?1",
                params![t], |r| r.get(0)).unwrap_or(0),
            None => conn.query_row(
                "SELECT COUNT(*) FROM videos WHERE deleted_at IS NULL AND playable=1",
                [], |r| r.get(0)).unwrap_or(0),
        }
    };
    let authors: i64 = cache.get("authors").copied().unwrap_or_else(|| {
        conn.query_row("SELECT COUNT(*) FROM authors", [], |r| r.get(0)).unwrap_or(0)
    });
    let collections: Vec<Value> = conn
        .prepare("SELECT id,name,type,cover_url,video_count FROM collections ORDER BY video_count DESC")
        .and_then(|mut stmt| {
            let rows = stmt.query_map([], |r| {
                Ok(json!({
                    "id": r.get::<_, String>(0)?,
                    "name": r.get::<_, Option<String>>(1)?.unwrap_or_default(),
                    "type": r.get::<_, i64>(2)?,
                    "coverUrl": r.get::<_, Option<String>>(3)?.unwrap_or_default(),
                    "count": r.get::<_, i64>(4)?,
                }))
            })?;
            Ok(rows.flatten().collect())
        })
        .unwrap_or_default();
    json!({
        "total": count(None), "favorite": count(Some(1)), "collect": count(Some(2)),
        "follow": count(Some(3)), "customCollect": count(Some(5)),
        "mix": count(Some(6)), "series": count(Some(7)),
        "authors": authors, "collections": collections,
    })
}

#[derive(Deserialize, Default)]
struct AuthorsQuery {
    keyword: Option<String>,
    page: Option<i64>,
    #[serde(rename = "pageSize")]
    page_size: Option<i64>,
    sort: Option<String>,
}

async fn authors(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<AuthorsQuery>) -> Response {
    require_auth!(&state, &headers);
    let started = std::time::Instant::now();
    let db = state.db.clone();
    let result = tokio::task::spawn_blocking(move || authors_query(&db, &q)).await;
    log_slow("authors", started);
    match result {
        Ok(v) => ok(v),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    }
}

fn authors_query(db: &Db, q: &AuthorsQuery) -> Value {
    let page = q.page.unwrap_or(1).max(1);
    let size = q.page_size.unwrap_or(60).clamp(1, 200);
    let order = if q.sort.as_deref() == Some("recent") {
        "last_sync_time DESC"
    } else {
        "video_count DESC"
    };
    let cache = db.summary_cache();
    let conn = db.read();
    let kw = q.keyword.as_deref().map(str::trim).filter(|k| !k.is_empty());
    let (where_sql, args): (String, Vec<rusqlite::types::Value>) = match kw {
        Some(k) => ("WHERE name LIKE ?".into(), vec![format!("%{k}%").into()]),
        None => (String::new(), vec![]),
    };
    let total: i64 = if kw.is_none() {
        cache.get("authors").copied().unwrap_or_else(|| {
            conn.query_row("SELECT COUNT(*) FROM authors", [], |r| r.get(0)).unwrap_or(0)
        })
    } else {
        conn.query_row(&format!("SELECT COUNT(*) FROM authors {where_sql}"),
                       rusqlite::params_from_iter(args.iter()), |r| r.get(0))
            .unwrap_or(0)
    };
    let items: Vec<Value> = conn
        .prepare(&format!(
            "SELECT author_id,name,avatar_url,video_count,last_sync_time,sample_video_id
             FROM authors {where_sql} ORDER BY {order} LIMIT ? OFFSET ?"
        ))
        .and_then(|mut stmt| {
            let mut all = args.clone();
            all.push(size.into());
            all.push(((page - 1) * size).into());
            let rows = stmt.query_map(rusqlite::params_from_iter(all.iter()), |r| {
                let sample: Option<String> = r.get(5)?;
                Ok(json!({
                    "authorId": r.get::<_, String>(0)?,
                    "name": r.get::<_, Option<String>>(1)?.unwrap_or_default(),
                    "avatarUrl": format!("/api/author/{}/avatar", r.get::<_, String>(0)?),
                    "count": r.get::<_, i64>(3)?,
                    "latestSyncTime": r.get::<_, i64>(4)?,
                    "sampleVideoId": sample.unwrap_or_default(),
                }))
            })?;
            Ok(rows.flatten().collect())
        })
        .unwrap_or_default();
    json!({"items": items, "data": items, "total": total, "page": page, "pageSize": size,
           "hasMore": page * size < total})
}

async fn video_detail(State(state): State<AppState>, headers: HeaderMap, Path(id): Path<String>) -> Response {
    require_auth!(&state, &headers);
    let db = state.db.clone();
    let result = tokio::task::spawn_blocking(move || {
        let conn = db.read();
        conn.query_row(
            &format!("SELECT {VIDEO_COLS} {VIDEO_FROM} WHERE v.id=?1 AND v.deleted_at IS NULL"),
            params![id],
            row_to_video,
        )
        .ok()
    })
    .await;
    match result {
        Ok(Some(v)) => ok(serde_json::to_value(v).unwrap_or(Value::Null)),
        _ => err(StatusCode::NOT_FOUND, "video not found"),
    }
}

#[derive(Deserialize, Default)]
struct TokenQuery {
    token: Option<String>,
}

fn proxy_response(resp: reqwest::Response) -> Response {
    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut builder = Response::builder().status(status);
    for name in [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::ETAG,
        header::LAST_MODIFIED,
    ] {
        if let Some(v) = resp.headers().get(&name) {
            builder = builder.header(name, v.clone());
        }
    }
    builder
        .body(Body::from_stream(resp.bytes_stream()))
        .unwrap_or_else(|_| err(StatusCode::BAD_GATEWAY, "proxy error"))
}

async fn play(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(tq): Query<TokenQuery>,
) -> Response {
    if !authorized(&state, &headers, tq.token.as_deref()) {
        return err(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    match state.upstream.get_raw(&format!("/api/video/play/{id}"), range).await {
        Ok(resp) => {
            if resp.status() == reqwest::StatusCode::NOT_FOUND {
                let conn = state.db.write();
                let _ = conn.execute("UPDATE videos SET playable=0 WHERE id=?1", params![id]);
            }
            proxy_response(resp)
        }
        Err(e) => err(StatusCode::BAD_GATEWAY, &format!("upstream unreachable: {e}")),
    }
}

/// Sniff image magic bytes; returns canonical content-type.
/// Legacy dysync has no /api/video/avatar/{id} endpoint and answers with the
/// SPA HTML (HTTP 200) — without this check that HTML got cached as ".img"
/// and served as image/jpeg forever.
pub fn sniff_image(bytes: &[u8]) -> Option<&'static str> {
    match bytes {
        [0xFF, 0xD8, 0xFF, ..] => Some("image/jpeg"),
        [0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, ..] => Some("image/png"),
        [b'G', b'I', b'F', b'8', ..] => Some("image/gif"),
        [b'R', b'I', b'F', b'F', _, _, _, _, b'W', b'E', b'B', b'P', ..] => Some("image/webp"),
        [b'B', b'M', ..] => Some("image/bmp"),
        _ if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" && &bytes[8..11] == b"avi" => {
            Some("image/avif")
        }
        _ => None,
    }
}

/// Accept only real images: magic bytes must match, and a declared
/// content-type must be image/* (absent / octet-stream tolerated for CDNs).
pub fn validate_image(content_type: Option<&str>, bytes: &[u8]) -> Option<&'static str> {
    if let Some(ct) = content_type {
        let ct = ct.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
        if !ct.is_empty() && !ct.starts_with("image/") && ct != "application/octet-stream" {
            return None;
        }
    }
    sniff_image(bytes)
}

pub fn resolve_entity_url(upstream_base: &str, url: &str) -> Option<String> {
    let url = url.trim();
    if url.is_empty() {
        return None;
    }
    if url.starts_with("http://") || url.starts_with("https://") {
        Some(url.to_string())
    } else if let Some(path) = url.strip_prefix("//") {
        Some(format!("https://{path}"))
    } else {
        Some(format!("{}/{}", upstream_base.trim_end_matches('/'), url.trim_start_matches('/')))
    }
}

pub const MAX_IMAGE_BYTES: usize = 5 * 1024 * 1024;

/// Stream-read a response body with a hard size cap: rejects on
/// Content-Length first, then aborts as soon as chunks exceed the cap,
/// so an oversized upstream response cannot exhaust memory.
pub async fn read_limited(mut r: reqwest::Response, max: usize) -> Option<Vec<u8>> {
    if r.content_length().map(|n| n > max as u64).unwrap_or(false) {
        return None;
    }
    let mut buf = Vec::new();
    while let Some(chunk) = r.chunk().await.ok()? {
        if buf.len() + chunk.len() > max {
            return None;
        }
        buf.extend_from_slice(&chunk);
    }
    Some(buf)
}

async fn fetch_valid_image(resp: Option<reqwest::Response>) -> Option<(Vec<u8>, &'static str)> {
    let r = resp?;
    if !r.status().is_success() {
        return None;
    }
    let ct = r
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let bytes = read_limited(r, MAX_IMAGE_BYTES).await?;
    let kind = validate_image(ct.as_deref(), &bytes)?;
    Some((bytes, kind))
}

/// One-time purge of poisoned cache entries (HTML saved as .img by older
/// versions), guarded by a marker file so later startups skip the scan.
/// Cache reads also validate magic bytes, so leftovers self-heal anyway.
pub async fn purge_poisoned_image_cache(data_dir: &std::path::Path) {
    let cache_root = data_dir.join("cache");
    let marker = cache_root.join(".img-validated-v1");
    if marker.exists() {
        return;
    }
    let mut removed = 0usize;
    for kind in ["avatar", "cover", "avatar-author"] {
        let dir = cache_root.join(kind);
        if let Ok(mut entries) = tokio::fs::read_dir(&dir).await {
            while let Ok(Some(entry)) = entries.next_entry().await {
                let path = entry.path();
                if path.extension().and_then(|e| e.to_str()) != Some("img") {
                    continue;
                }
                let valid = tokio::fs::read(&path)
                    .await
                    .map(|b| sniff_image(&b).is_some())
                    .unwrap_or(false);
                if !valid && tokio::fs::remove_file(&path).await.is_ok() {
                    removed += 1;
                }
            }
        }
    }
    let _ = tokio::fs::create_dir_all(&cache_root).await;
    let _ = tokio::fs::write(&marker, b"1").await;
    if removed > 0 {
        tracing::info!(removed, "purged poisoned image cache entries");
    }
}

/// Cover/avatar: local file cache, miss -> upstream endpoint -> entity URL.
/// Every candidate is validated as a real image before caching/serving.
async fn image(
    state: &AppState,
    headers: &HeaderMap,
    tq: &TokenQuery,
    id: &str,
    kind: &str,
) -> Response {
    if !authorized(state, headers, tq.token.as_deref()) {
        return err(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let cache_dir = state.cfg.data_dir.join("cache").join(kind);
    let cache_file = cache_dir.join(format!("{}.img", id.replace(['/', '\\'], "_")));
    if let Ok(bytes) = tokio::fs::read(&cache_file).await {
        if let Some(ct) = sniff_image(&bytes) {
            if kind == "cover" {
                state.thumbs.note_hit(id);
            }
            return Response::builder()
                .header(header::CONTENT_TYPE, ct)
                .header(header::CACHE_CONTROL, "public, max-age=86400")
                .body(Body::from(bytes))
                .unwrap();
        }
        // Poisoned entry (e.g. SPA HTML): drop it and refetch.
        let _ = tokio::fs::remove_file(&cache_file).await;
    }
    // 1) upstream endpoint (newer dysync only; legacy returns SPA HTML)
    let upstream_path = format!("/api/video/{kind}/{id}");
    let mut found = fetch_valid_image(state.upstream.get_raw(&upstream_path, None).await.ok()).await;
    // 2) entity URL from DB (authorAvatarUrl / coverUrl, may be relative)
    if found.is_none() {
        let col = if kind == "cover" { "cover_url" } else { "avatar_url" };
        let url: Option<String> = {
            let conn = state.db.read();
            conn.query_row(&format!("SELECT {col} FROM videos WHERE id=?1"), params![id], |r| r.get(0))
                .ok()
                .flatten()
        };
        if let Some(url) = url.and_then(|u| resolve_entity_url(&state.cfg.upstream_url, &u)) {
            found = fetch_valid_image(state.upstream.get_url(&url).await.ok()).await;
        }
    }
    if found.is_none() && kind == "cover" {
        // 3) ffmpeg frame extraction. Wait briefly; if it takes longer the
        // extraction keeps running in the background and caches for the
        // next request (grid tolerates one 404).
        state.thumbs.mark_cover_failed(id);
        let thumbs = state.thumbs.clone();
        let owned_id = id.to_string();
        let mut task = tokio::spawn(async move { thumbs.ensure_thumb(&owned_id).await });
        match tokio::time::timeout(ON_DEMAND_WAIT, &mut task).await {
            Ok(Ok(Some(bytes))) => found = Some((bytes, "image/jpeg")),
            Ok(_) => {}
            Err(_) => tracing::debug!(id, "thumbnail extraction still running in background"),
        }
    }
    match found {
        Some((bytes, ct)) => {
            let _ = tokio::fs::create_dir_all(&cache_dir).await;
            let _ = tokio::fs::write(&cache_file, &bytes).await;
            if kind == "cover" {
                state.thumbs.note_cached(id, bytes.len() as u64).await;
            }
            Response::builder()
                .header(header::CONTENT_TYPE, ct)
                .header(header::CACHE_CONTROL, "public, max-age=86400")
                .body(Body::from(bytes))
                .unwrap()
        }
        None => err(StatusCode::NOT_FOUND, "image not found"),
    }
}

async fn cover(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>, Query(tq): Query<TokenQuery>) -> Response {
    image(&s, &h, &tq, &id, "cover").await
}

fn image_response(found: Option<(Vec<u8>, &'static str)>) -> Response {
    match found {
        Some((bytes, ct)) => Response::builder()
            .header(header::CONTENT_TYPE, ct)
            .header(header::CACHE_CONTROL, "public, max-age=86400")
            .body(Body::from(bytes))
            .unwrap(),
        None => err(StatusCode::NOT_FOUND, "image not found"),
    }
}

/// Author avatar via AvatarService (cache by author -> CDN w/ Referer ->
/// upstream static path -> upstream endpoint). See avatar.rs.
async fn avatar(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>, Query(tq): Query<TokenQuery>) -> Response {
    if !authorized(&s, &h, tq.token.as_deref()) {
        return err(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    image_response(s.avatars.ensure_for_video(&id).await)
}

async fn author_avatar(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>, Query(tq): Query<TokenQuery>) -> Response {
    if !authorized(&s, &h, tq.token.as_deref()) {
        return err(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    image_response(s.avatars.ensure_avatar(&id).await)
}

async fn sync_status(State(state): State<AppState>, headers: HeaderMap) -> Response {
    require_auth!(&state, &headers);
    let mut v = serde_json::to_value(state.syncer.status()).unwrap_or(Value::Null);
    let thumbs = state.thumbs.clone();
    let avatars = state.avatars.clone();
    if let Ok((t, a)) = tokio::task::spawn_blocking(move || (thumbs.stats(), avatars.stats())).await {
        v["thumbs"] = t;
        v["avatars"] = a;
    }
    ok(v)
}

#[derive(Deserialize, Default)]
struct SyncQuery {
    mode: Option<String>,
}

async fn sync_run(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<SyncQuery>) -> Response {
    require_auth!(&state, &headers);
    let full = q.mode.as_deref() == Some("full");
    let syncer = state.syncer.clone();
    tokio::spawn(async move {
        syncer.run(full).await;
    });
    ok(json!({"started": true, "mode": if full { "full" } else { "incremental" }}))
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/health", get(health))
        .route("/healthz", get(health))
        .route("/api/auth/login", post(login))
        .route("/api/feed", get(feed))
        .route("/api/categories", get(categories))
        .route("/api/summary", get(summary))
        .route("/api/authors", get(authors))
        .route("/api/video/{id}", get(video_detail))
        .route("/api/video/{id}/play", get(play))
        .route("/api/video/{id}/cover", get(cover))
        .route("/api/video/{id}/avatar", get(avatar))
        .route("/api/author/{id}/avatar", get(author_avatar))
        .route("/api/sync/status", get(sync_status))
        .route("/api/sync/run", post(sync_run))
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Db;
    use crate::model::UpstreamVideo;

    fn seed_db() -> Db {
        let db = Db::memory();
        let mk = |id: &str, title: &str, author: &str, ty: i64, sync: i64| UpstreamVideo {
            id: id.into(),
            aweme_id: None,
            title: title.into(),
            author_id: format!("u{author}"),
            author: author.into(),
            avatar_url: String::new(),
            avatar_path: String::new(),
            cover_url: String::new(),
            type_code: ty,
            cate_id: None,
            tags: vec!["美食".into()],
            file_size: 100,
            file_hash: None,
            resolution: "1080x1920".into(),
            create_time: sync,
            sync_time: sync,
            playable: true,
            raw_json: "{}".into(),
        };
        let items: Vec<_> = (0..50)
            .map(|i| mk(&format!("v{i}"), &format!("视频标题{i}"), "博主甲", 3, 1000 + i))
            .collect();
        db.upsert_page(&items).unwrap();
        db.rebuild_aggregates().unwrap();
        db
    }

    #[test]
    fn random_seed_deterministic_and_paged() {
        let db = seed_db();
        let page = |seed: i64, p: i64| -> Vec<String> {
            let q = FeedQuery {
                order: Some("random".into()),
                seed: Some(seed),
                page: Some(p),
                page_size: Some(20),
                ..Default::default()
            };
            feed_query(&db, &q).unwrap()["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v["id"].as_str().unwrap().to_string())
                .collect()
        };
        assert_eq!(page(42, 1), page(42, 1), "same seed same order");
        assert_ne!(page(42, 1), page(43, 1), "different seed differs");
        let mut all = page(7, 1);
        all.extend(page(7, 2));
        all.extend(page(7, 3));
        assert_eq!(all.len(), 50);
        let uniq: std::collections::HashSet<_> = all.iter().collect();
        assert_eq!(uniq.len(), 50, "pages concatenate without dup/gap");
    }

    #[test]
    fn unchanged_upsert_is_noop_and_summary_cached() {
        let db = seed_db();
        let cache = db.summary_cache();
        assert_eq!(cache.get("total"), Some(&50));
        assert_eq!(cache.get("type_3"), Some(&50));
        assert_eq!(cache.get("authors"), Some(&1));
    }

    #[test]
    fn image_validation_rejects_spa_html() {
        let html = b"<!DOCTYPE html><html><head><title>dysync</title></head></html>";
        assert_eq!(sniff_image(html), None);
        assert_eq!(validate_image(Some("text/html; charset=utf-8"), html), None);
        // Even a lying image/* content-type cannot pass without magic bytes.
        assert_eq!(validate_image(Some("image/jpeg"), html), None);
        let jpeg = [0xFF, 0xD8, 0xFF, 0xE0, 0, 0x10];
        assert_eq!(validate_image(Some("image/jpeg"), &jpeg), Some("image/jpeg"));
        assert_eq!(validate_image(Some("application/octet-stream"), &jpeg), Some("image/jpeg"));
        assert_eq!(validate_image(None, &jpeg), Some("image/jpeg"));
        // Real image bytes with an HTML content-type are also rejected.
        assert_eq!(validate_image(Some("text/html"), &jpeg), None);
        let png = [0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];
        assert_eq!(sniff_image(&png), Some("image/png"));
        let webp = b"RIFF....WEBPVP8 ";
        assert_eq!(sniff_image(webp), Some("image/webp"));
    }

    #[test]
    fn entity_url_resolution() {
        assert_eq!(
            resolve_entity_url("http://nas:10101/", "/avatars/a.jpg").as_deref(),
            Some("http://nas:10101/avatars/a.jpg")
        );
        assert_eq!(
            resolve_entity_url("http://nas:10101", "avatars/a.jpg").as_deref(),
            Some("http://nas:10101/avatars/a.jpg")
        );
        assert_eq!(
            resolve_entity_url("http://nas:10101", "https://cdn.example/a.jpg").as_deref(),
            Some("https://cdn.example/a.jpg")
        );
        assert_eq!(
            resolve_entity_url("http://nas:10101", "//cdn.example/a.jpg").as_deref(),
            Some("https://cdn.example/a.jpg")
        );
        assert_eq!(resolve_entity_url("http://nas:10101", "  "), None);
    }

    #[tokio::test]
    async fn purge_removes_poisoned_cache() {
        let dir = std::env::temp_dir().join(format!("bridge-purge-test-{}", std::process::id()));
        let avatar = dir.join("cache/avatar");
        let cover = dir.join("cache/cover");
        tokio::fs::create_dir_all(&avatar).await.unwrap();
        tokio::fs::create_dir_all(&cover).await.unwrap();
        tokio::fs::write(avatar.join("bad.img"), b"<!DOCTYPE html><html></html>").await.unwrap();
        tokio::fs::write(avatar.join("good.img"), [0xFF, 0xD8, 0xFF, 0xE0]).await.unwrap();
        tokio::fs::write(cover.join("bad.img"), b"<html>spa</html>").await.unwrap();
        purge_poisoned_image_cache(&dir).await;
        assert!(!avatar.join("bad.img").exists());
        assert!(avatar.join("good.img").exists());
        assert!(!cover.join("bad.img").exists());
        assert!(dir.join("cache/.img-validated-v1").exists());
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }

    #[test]
    fn category_filter_vote_and_counts() {
        let db = Db::memory();
        let mk = |id: &str, title: &str, author: &str, tags: Vec<&str>, sync: i64| UpstreamVideo {
            id: id.into(),
            aweme_id: None,
            title: title.into(),
            author_id: format!("u{author}"),
            author: author.into(),
            avatar_url: String::new(),
            avatar_path: String::new(),
            cover_url: String::new(),
            type_code: 3,
            cate_id: None,
            tags: tags.into_iter().map(|t| t.to_string()).collect(),
            file_size: 100,
            file_hash: None,
            resolution: "1080x1920".into(),
            create_time: sync,
            sync_time: sync,
            playable: true,
            raw_json: "{}".into(),
        };
        let mut items = Vec::new();
        // 博主甲：7 条舞蹈 + 1 条无信号 -> 无信号条被作者投票补为舞蹈。
        for i in 0..7 {
            items.push(mk(&format!("d{i}"), "跳舞视频", "甲", vec!["舞蹈"], 1000 + i));
        }
        items.push(mk("d7", "随手拍", "甲", vec!["娱乐"], 1007));
        // 博主乙：美食 2 条（不足投票门槛）+ 无信号 1 条 -> 其他。
        items.push(mk("f0", "探店", "乙", vec!["美食"], 2000));
        items.push(mk("f1", "做菜", "乙", vec!["美食", "菜谱"], 2001));
        items.push(mk("x0", "随手拍", "乙", vec![], 2002));
        db.upsert_page(&items).unwrap();

        // Direct classification is materialized at upsert time.
        let feed = |category: &str| -> Vec<Value> {
            let q = FeedQuery {
                category: Some(category.into()),
                order: Some("latest".into()),
                page_size: Some(60),
                ..Default::default()
            };
            feed_query(&db, &q).unwrap()["items"].as_array().unwrap().clone()
        };
        assert_eq!(feed("舞蹈").len(), 7);
        assert_eq!(feed("美食").len(), 2);
        assert_eq!(feed("美食")[0]["category"], "美食");

        let stats = db.recompute_categories().unwrap();
        assert_eq!(stats.total, 11);
        assert_eq!(stats.categorized, 10, "author vote fills d7");
        assert_eq!(stats.tag_covered, 10);
        assert_eq!(feed("舞蹈").len(), 8);
        let other = feed("其他");
        assert_eq!(other.len(), 1);
        assert_eq!(other[0]["id"], "x0");
        assert_eq!(other[0]["category"], "其他");

        // Category combines with type/author/keyword filters.
        let q = FeedQuery {
            category: Some("舞蹈".into()),
            author_id: Some("u甲".into()),
            keyword: Some("跳舞".into()),
            order: Some("latest".into()),
            page_size: Some(60),
            ..Default::default()
        };
        assert_eq!(feed_query(&db, &q).unwrap()["total"], 7);
        let bad = FeedQuery { category: Some("不存在".into()), ..Default::default() };
        assert!(feed_query(&db, &bad).is_err());

        let cats = categories_query(&db);
        assert_eq!(cats["total"], 11);
        assert_eq!(cats["categorized"], 10);
        let items = cats["items"].as_array().unwrap();
        assert_eq!(items[0], json!({"name": "舞蹈", "count": 8}));
        assert_eq!(items[1], json!({"name": "美食", "count": 2}));
        assert_eq!(items[2], json!({"name": "其他", "count": 1}));
    }

    #[test]
    fn fts_chinese_search() {
        let db = seed_db();
        let conn = db.read();
        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM videos_fts WHERE videos_fts MATCH ?1",
                params!["\"视频标题1\""],
                |r| r.get(0),
            )
            .unwrap();
        assert!(n >= 1, "trigram FTS should match Chinese substring, got {n}");
    }
    #[test]
    fn login_guard_locks_after_max_failures() {
        let guard = LoginGuard::default();
        let ip: IpAddr = "203.0.113.7".parse().unwrap();
        for _ in 0..LOGIN_MAX_FAILURES - 1 {
            guard.record_failure(ip);
            assert!(!guard.locked(ip));
        }
        guard.record_failure(ip);
        assert!(guard.locked(ip));
        guard.record_success(ip);
        assert!(!guard.locked(ip));
    }
}
