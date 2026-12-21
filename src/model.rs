use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One video row as stored locally / returned by feed & detail APIs.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Video {
    pub id: String,
    pub aweme_id: Option<String>,
    pub title: String,
    pub author_id: String,
    pub author: String,
    #[serde(rename = "type")]
    pub type_: String,
    pub type_name: String,
    pub type_code: i64,
    pub cate_id: Option<String>,
    pub cate_name: Option<String>,
    /// Materialized style category (舞蹈/美食/.../其他). See category.rs.
    pub category: String,
    pub tags: Vec<String>,
    pub cover_url: String,
    pub avatar_url: String,
    pub play_url: String,
    pub file_size: i64,
    pub file_hash: Option<String>,
    pub resolution: String,
    pub duration_ms: Option<i64>,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub create_time: i64,
    pub sync_time: i64,
    pub playable: bool,
}

pub fn type_name(code: i64) -> (&'static str, &'static str) {
    match code {
        1 => ("favorite", "喜欢"),
        2 => ("collect", "收藏"),
        3 => ("follow", "关注"),
        4 => ("image", "图文"),
        5 => ("custom", "收藏夹"),
        6 => ("mix", "合集"),
        7 => ("series", "短剧"),
        _ => ("video", "视频"),
    }
}

pub fn type_code(name: &str) -> Option<i64> {
    match name {
        "favorite" => Some(1),
        "collect" => Some(2),
        "follow" => Some(3),
        "image" => Some(4),
        "custom" => Some(5),
        "mix" => Some(6),
        "series" => Some(7),
        _ => None,
    }
}

/// Parsed upstream DouyinVideo entity (legacy paged response item).
#[derive(Clone, Debug)]
pub struct UpstreamVideo {
    pub id: String,
    pub aweme_id: Option<String>,
    pub title: String,
    pub author_id: String,
    pub author: String,
    pub avatar_url: String,
    /// Local avatar file path on the upstream NAS (entity `AuthorAvatar`).
    pub avatar_path: String,
    pub cover_url: String,
    pub type_code: i64,
    pub cate_id: Option<String>,
    pub tags: Vec<String>,
    pub file_size: i64,
    pub file_hash: Option<String>,
    pub resolution: String,
    pub create_time: i64,
    pub sync_time: i64,
    pub playable: bool,
    pub raw_json: String,
}

fn s(v: &Value, key: &str) -> String {
    match v.get(key) {
        Some(Value::String(x)) => x.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

fn opt_s(v: &Value, key: &str) -> Option<String> {
    let x = s(v, key);
    if x.is_empty() { None } else { Some(x) }
}

/// Parse an upstream time value: epoch ms number, epoch s, or ISO-like string
/// ("2026-12-21T11:54:18", "2026-12-21 11:54:18.123", optional Z/offset ignored
/// beyond sign handling for +HH:MM). Returns epoch ms, 0 if unparseable.
pub fn parse_time_ms(v: &Value) -> i64 {
    match v {
        Value::Number(n) => {
            let x = n.as_i64().unwrap_or(0);
            if x > 10_000_000_000 { x } else if x > 0 { x * 1000 } else { 0 }
        }
        Value::String(t) => parse_time_str(t),
        _ => 0,
    }
}

pub fn parse_time_str(t: &str) -> i64 {
    let t = t.trim();
    if t.is_empty() {
        return 0;
    }
    if let Ok(x) = t.parse::<i64>() {
        return if x > 10_000_000_000 { x } else if x > 0 { x * 1000 } else { 0 };
    }
    // Split date and time.
    let (date, time) = match t.split_once(['T', ' ']) {
        Some((d, tm)) => (d, tm),
        None => (t, ""),
    };
    let mut dp = date.split('-');
    let (y, mo, d) = match (dp.next(), dp.next(), dp.next()) {
        (Some(a), Some(b), Some(c)) => match (a.parse::<i64>(), b.parse::<i64>(), c.parse::<i64>()) {
            (Ok(y), Ok(m), Ok(d)) => (y, m, d),
            _ => return 0,
        },
        _ => return 0,
    };
    let (mut hh, mut mm, mut ss, mut ms) = (0i64, 0i64, 0i64, 0i64);
    let mut offset_min = 0i64;
    if !time.is_empty() {
        let mut tm = time.trim_end_matches('Z').to_string();
        // timezone offset +HH:MM / -HH:MM at the end
        if let Some(pos) = tm.rfind(['+', '-']) {
            if pos > 0 {
                let (main, off) = tm.split_at(pos);
                let sign = if off.starts_with('-') { -1 } else { 1 };
                let mut op = off[1..].split(':');
                if let (Some(h), Some(m)) = (op.next(), op.next()) {
                    if let (Ok(h), Ok(m)) = (h.parse::<i64>(), m.parse::<i64>()) {
                        offset_min = sign * (h * 60 + m);
                        tm = main.to_string();
                    }
                }
            }
        }
        let mut tp = tm.split(':');
        hh = tp.next().and_then(|x| x.parse().ok()).unwrap_or(0);
        mm = tp.next().and_then(|x| x.parse().ok()).unwrap_or(0);
        if let Some(sec) = tp.next() {
            let mut sp = sec.split('.');
            ss = sp.next().and_then(|x| x.parse().ok()).unwrap_or(0);
            if let Some(frac) = sp.next() {
                let f: String = frac.chars().take(3).collect();
                ms = f.parse::<i64>().unwrap_or(0) * 10i64.pow(3 - f.len() as u32);
            }
        }
    }
    // days since epoch (Howard Hinnant's algorithm), treat naive time as UTC.
    let yy = if mo <= 2 { y - 1 } else { y };
    let era = if yy >= 0 { yy } else { yy - 399 } / 400;
    let yoe = yy - era * 400;
    let mp = (mo + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    ((days * 24 + hh) * 60 + mm - offset_min) * 60_000 + ss * 1000 + ms
}

impl UpstreamVideo {
    pub fn from_json(v: &Value) -> Option<Self> {
        let id = s(v, "id");
        if id.is_empty() {
            return None;
        }
        let save_path = s(v, "videoSavePath");
        let playable = save_path.to_lowercase().ends_with(".mp4");
        let tags = ["tag1", "tag2", "tag3"]
            .iter()
            .map(|k| s(v, k))
            .filter(|x| !x.is_empty())
            .collect();
        Some(Self {
            id,
            aweme_id: opt_s(v, "awemeId"),
            title: s(v, "videoTitle"),
            author_id: s(v, "authorId"),
            author: s(v, "author"),
            avatar_url: s(v, "authorAvatarUrl"),
            avatar_path: s(v, "authorAvatar"),
            cover_url: s(v, "videoCoverUrl"),
            type_code: v.get("viedoType").and_then(|x| x.as_i64()).unwrap_or(0),
            cate_id: opt_s(v, "cateId").or_else(|| opt_s(v, "cateXId")),
            tags,
            file_size: v.get("fileSize").and_then(|x| x.as_i64()).unwrap_or(0),
            file_hash: opt_s(v, "fileHash"),
            resolution: s(v, "resolution"),
            create_time: v.get("createTime").map(parse_time_ms).unwrap_or(0),
            sync_time: v.get("syncTime").map(parse_time_ms).unwrap_or(0),
            playable,
            raw_json: v.to_string(),
        })
    }
}
