use crate::auth;
use crate::config::Config;
use crate::db::{row_to_video, Db, VIDEO_COLS, VIDEO_FROM};
use crate::model::type_code;
use crate::sync::{now_ms, Syncer};
use crate::upstream::Upstream;
use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use rusqlite::params;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub cfg: Arc<Config>,
    pub db: Arc<Db>,
    pub upstream: Arc<Upstream>,
    pub syncer: Arc<Syncer>,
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

async fn login(State(state): State<AppState>, Json(req): Json<LoginReq>) -> Response {
    let user = req.username.or(req.user_name).unwrap_or_default();
    let pass = req.password.unwrap_or_default();
    if !auth::check_credentials(&user, &pass, &state.cfg.admin_user, &state.cfg.admin_pass) {
        return err(StatusCode::UNAUTHORIZED, "invalid username or password");
    }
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

async fn health(State(state): State<AppState>) -> Response {
    let st = state.syncer.status();
    ok(json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
        "upstream": st.upstream,
        "totalVideos": state.db.video_count(),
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
    order: Option<String>,
    seed: Option<i64>,
    page: Option<i64>,
    #[serde(rename = "pageSize")]
    page_size: Option<i64>,
    #[serde(rename = "pageIndex")]
    page_index: Option<i64>,
}

/// Deterministic seeded shuffle expression (stable across pages for one seed).
pub fn random_order_expr(seed: i64) -> String {
    let s = seed.unsigned_abs() % 1_000_000;
    // xor via (a|b)-(a&b): SQLite has no ^ operator. Multiplicative hash after
    // xor makes different seeds produce genuinely different orders.
    format!("(((v.rowid | {s}) - (v.rowid & {s})) * 2654435761 % 4294967296)")
}

async fn feed(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<FeedQuery>) -> Response {
    require_auth!(&state, &headers);
    let page = q.page.or(q.page_index).unwrap_or(1).max(1);
    let size = q.page_size.unwrap_or(20).clamp(1, 60);
    let mut where_ = vec!["v.deleted_at IS NULL".to_string(), "v.playable = 1".to_string()];
    let mut args: Vec<rusqlite::types::Value> = Vec::new();
    if let Some(t) = q.type_.as_deref().filter(|t| *t != "all" && !t.is_empty()) {
        match type_code(t) {
            Some(code) => {
                where_.push("v.type = ?".into());
                args.push(code.into());
            }
            None => return err(StatusCode::BAD_REQUEST, "unknown type"),
        }
    }
    if let Some(c) = q.cate_id.as_deref().filter(|c| !c.is_empty()) {
        where_.push("v.cate_id = ?".into());
        args.push(c.to_string().into());
    }
    if let Some(a) = q.author_id.as_deref().filter(|a| !a.is_empty()) {
        where_.push("v.author_id = ?".into());
        args.push(a.to_string().into());
    }
    let keyword = q.keyword.as_deref().map(str::trim).filter(|k| !k.is_empty());
    let from = if keyword.is_some() {
        // FTS5 trigram needs >=3 chars; shorter keywords fall back to LIKE.
        if keyword.unwrap().chars().count() >= 3 {
            where_.push("v.rowid IN (SELECT rowid FROM videos_fts WHERE videos_fts MATCH ?)".into());
            args.push(format!("\"{}\"", keyword.unwrap().replace('"', "\"\"")).into());
            VIDEO_FROM.to_string()
        } else {
            where_.push("(v.title LIKE ? OR v.author_name LIKE ?)".into());
            let like = format!("%{}%", keyword.unwrap());
            args.push(like.clone().into());
            args.push(like.into());
            VIDEO_FROM.to_string()
        }
    } else {
        VIDEO_FROM.to_string()
    };
    let order = match q.order.as_deref() {
        Some("latest") => "v.sync_time DESC, v.id DESC".to_string(),
        Some("oldest") => "v.sync_time ASC, v.id ASC".to_string(),
        _ => format!("{} ASC", random_order_expr(q.seed.unwrap_or(0))),
    };
    let where_sql = where_.join(" AND ");
    let conn = state.db.0.lock().unwrap();
    let total: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*) {from} WHERE {where_sql}"),
            rusqlite::params_from_iter(args.iter()),
            |r| r.get(0),
        )
        .unwrap_or(0);
    let sql = format!(
        "SELECT {VIDEO_COLS} {from} WHERE {where_sql} ORDER BY {order} LIMIT ? OFFSET ?"
    );
    let mut stmt = match conn.prepare(&sql) {
        Ok(s) => s,
        Err(e) => return err(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
    };
    let mut all_args = args.clone();
    all_args.push(size.into());
    all_args.push(((page - 1) * size).into());
    let items: Vec<Value> = stmt
        .query_map(rusqlite::params_from_iter(all_args.iter()), row_to_video)
        .map(|rows| {
            rows.filter_map(|r| r.ok())
                .map(|v| serde_json::to_value(v).unwrap_or(Value::Null))
                .collect()
        })
        .unwrap_or_default();
    ok(json!({
        "items": items, "data": items, "total": total,
        "page": page, "pageIndex": page, "pageSize": size,
        "hasMore": page * size < total,
    }))
}

async fn summary(State(state): State<AppState>, headers: HeaderMap) -> Response {
    require_auth!(&state, &headers);
    let conn = state.db.0.lock().unwrap();
    let count = |ty: Option<i64>| -> i64 {
        match ty {
            Some(t) => conn.query_row(
                "SELECT COUNT(*) FROM videos WHERE deleted_at IS NULL AND playable=1 AND type=?1",
                params![t], |r| r.get(0)).unwrap_or(0),
            None => conn.query_row(
                "SELECT COUNT(*) FROM videos WHERE deleted_at IS NULL AND playable=1",
                [], |r| r.get(0)).unwrap_or(0),
        }
    };
    let authors: i64 = conn
        .query_row("SELECT COUNT(*) FROM authors", [], |r| r.get(0))
        .unwrap_or(0);
    let mut stmt = conn
        .prepare("SELECT id,name,type,cover_url,video_count FROM collections ORDER BY video_count DESC")
        .unwrap();
    let collections: Vec<Value> = stmt
        .query_map([], |r| {
            Ok(json!({
                "id": r.get::<_, String>(0)?,
                "name": r.get::<_, Option<String>>(1)?.unwrap_or_default(),
                "type": r.get::<_, i64>(2)?,
                "coverUrl": r.get::<_, Option<String>>(3)?.unwrap_or_default(),
                "count": r.get::<_, i64>(4)?,
            }))
        })
        .map(|rows| rows.filter_map(|r| r.ok()).collect())
        .unwrap_or_default();
    ok(json!({
        "total": count(None), "favorite": count(Some(1)), "collect": count(Some(2)),
        "follow": count(Some(3)), "customCollect": count(Some(5)),
        "mix": count(Some(6)), "series": count(Some(7)),
        "authors": authors, "collections": collections,
    }))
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
    let page = q.page.unwrap_or(1).max(1);
    let size = q.page_size.unwrap_or(60).clamp(1, 200);
    let order = if q.sort.as_deref() == Some("recent") {
        "last_sync_time DESC"
    } else {
        "video_count DESC"
    };
    let conn = state.db.0.lock().unwrap();
    let kw = q.keyword.as_deref().map(str::trim).filter(|k| !k.is_empty());
    let (where_sql, args): (String, Vec<rusqlite::types::Value>) = match kw {
        Some(k) => ("WHERE name LIKE ?".into(), vec![format!("%{k}%").into()]),
        None => (String::new(), vec![]),
    };
    let total: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM authors {where_sql}"),
                   rusqlite::params_from_iter(args.iter()), |r| r.get(0))
        .unwrap_or(0);
    let mut stmt = conn
        .prepare(&format!(
            "SELECT author_id,name,avatar_url,video_count,last_sync_time,sample_video_id
             FROM authors {where_sql} ORDER BY {order} LIMIT ? OFFSET ?"
        ))
        .unwrap();
    let mut all = args.clone();
    all.push(size.into());
    all.push(((page - 1) * size).into());
    let items: Vec<Value> = stmt
        .query_map(rusqlite::params_from_iter(all.iter()), |r| {
            let sample: Option<String> = r.get(5)?;
            Ok(json!({
                "authorId": r.get::<_, String>(0)?,
                "name": r.get::<_, Option<String>>(1)?.unwrap_or_default(),
                "avatarUrl": sample.as_ref().map(|id| format!("/api/video/{id}/avatar")).unwrap_or_default(),
                "count": r.get::<_, i64>(3)?,
                "latestSyncTime": r.get::<_, i64>(4)?,
                "sampleVideoId": sample.unwrap_or_default(),
            }))
        })
        .map(|rows| rows.filter_map(|r| r.ok()).collect())
        .unwrap_or_default();
    ok(json!({"items": items, "data": items, "total": total, "page": page, "pageSize": size,
              "hasMore": page * size < total}))
}

async fn video_detail(State(state): State<AppState>, headers: HeaderMap, Path(id): Path<String>) -> Response {
    require_auth!(&state, &headers);
    let conn = state.db.0.lock().unwrap();
    let v = conn.query_row(
        &format!("SELECT {VIDEO_COLS} {VIDEO_FROM} WHERE v.id=?1 AND v.deleted_at IS NULL"),
        params![id],
        row_to_video,
    );
    match v {
        Ok(v) => ok(serde_json::to_value(v).unwrap_or(Value::Null)),
        Err(_) => err(StatusCode::NOT_FOUND, "video not found"),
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
                let conn = state.db.0.lock().unwrap();
                let _ = conn.execute("UPDATE videos SET playable=0 WHERE id=?1", params![id]);
            }
            proxy_response(resp)
        }
        Err(e) => err(StatusCode::BAD_GATEWAY, &format!("upstream unreachable: {e}")),
    }
}

/// Cover/avatar: local file cache, miss -> upstream endpoint -> entity URL.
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
        if !bytes.is_empty() {
            return Response::builder()
                .header(header::CONTENT_TYPE, "image/jpeg")
                .header(header::CACHE_CONTROL, "public, max-age=86400")
                .body(Body::from(bytes))
                .unwrap();
        }
    }
    // upstream endpoint first, then entity URL from DB
    let upstream_path = format!("/api/video/{kind}/{id}");
    let mut resp = state.upstream.get_raw(&upstream_path, None).await.ok();
    if resp.as_ref().map(|r| !r.status().is_success()).unwrap_or(true) {
        let col = if kind == "cover" { "cover_url" } else { "avatar_url" };
        let url: Option<String> = {
            let conn = state.db.0.lock().unwrap();
            conn.query_row(&format!("SELECT {col} FROM videos WHERE id=?1"), params![id], |r| r.get(0))
                .ok()
                .flatten()
        };
        if let Some(url) = url.filter(|u| u.starts_with("http")) {
            resp = state.upstream.get_url(&url).await.ok();
        }
    }
    match resp {
        Some(r) if r.status().is_success() => {
            let ct = r
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("image/jpeg")
                .to_string();
            match r.bytes().await {
                Ok(bytes) if !bytes.is_empty() => {
                    let _ = tokio::fs::create_dir_all(&cache_dir).await;
                    let _ = tokio::fs::write(&cache_file, &bytes).await;
                    Response::builder()
                        .header(header::CONTENT_TYPE, ct)
                        .header(header::CACHE_CONTROL, "public, max-age=86400")
                        .body(Body::from(bytes))
                        .unwrap()
                }
                _ => err(StatusCode::NOT_FOUND, "image not found"),
            }
        }
        _ => err(StatusCode::NOT_FOUND, "image not found"),
    }
}

async fn cover(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>, Query(tq): Query<TokenQuery>) -> Response {
    image(&s, &h, &tq, &id, "cover").await
}

async fn avatar(State(s): State<AppState>, h: HeaderMap, Path(id): Path<String>, Query(tq): Query<TokenQuery>) -> Response {
    image(&s, &h, &tq, &id, "avatar").await
}

async fn sync_status(State(state): State<AppState>, headers: HeaderMap) -> Response {
    require_auth!(&state, &headers);
    ok(serde_json::to_value(state.syncer.status()).unwrap_or(Value::Null))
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
        .route("/api/summary", get(summary))
        .route("/api/authors", get(authors))
        .route("/api/video/{id}", get(video_detail))
        .route("/api/video/{id}/play", get(play))
        .route("/api/video/{id}/cover", get(cover))
        .route("/api/video/{id}/avatar", get(avatar))
        .route("/api/sync/status", get(sync_status))
        .route("/api/sync/run", post(sync_run))
        .layer(tower_http::cors::CorsLayer::permissive())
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
        let conn = db.0.lock().unwrap();
        let query = |seed: i64, limit: i64, offset: i64| -> Vec<String> {
            let sql = format!(
                "SELECT v.id FROM videos v WHERE v.deleted_at IS NULL ORDER BY {} LIMIT ? OFFSET ?",
                random_order_expr(seed)
            );
            let mut stmt = conn.prepare(&sql).unwrap();
            stmt.query_map(params![limit, offset], |r| r.get::<_, String>(0))
                .unwrap()
                .filter_map(|r| r.ok())
                .collect()
        };
        assert_eq!(query(42, 50, 0), query(42, 50, 0), "same seed same order");
        assert_ne!(query(42, 50, 0), query(43, 50, 0), "different seed differs");
        let mut paged = query(7, 20, 0);
        paged.extend(query(7, 20, 20));
        paged.extend(query(7, 20, 40));
        assert_eq!(paged, query(7, 50, 0), "pages concatenate without dup/gap");
    }

    #[test]
    fn fts_chinese_search() {
        let db = seed_db();
        let conn = db.0.lock().unwrap();
        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM videos_fts WHERE videos_fts MATCH ?1",
                params!["\"视频标题1\""],
                |r| r.get(0),
            )
            .unwrap();
        assert!(n >= 1, "trigram FTS should match Chinese substring, got {n}");
    }
}
