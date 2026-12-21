use std::env;
use std::path::PathBuf;

#[derive(Clone, Debug)]
pub struct Config {
    pub upstream_url: String,
    pub upstream_user: String,
    pub upstream_pass: String,
    pub listen: String,
    pub data_dir: PathBuf,
    pub admin_user: String,
    pub admin_pass: String,
    pub jwt_secret: String,
    pub sync_interval_secs: u64,
    pub full_sync_hour: Option<u32>,
    /// Max concurrent ffmpeg thumbnail extractions.
    pub thumb_concurrency: usize,
    /// Background thumbnail backfill on/off (default off: on-demand only,
    /// so a 55k library does not fill the NAS disk with thumbnails).
    pub thumb_backfill: bool,
    /// Backfill rate limit (videos per minute).
    pub thumb_backfill_per_min: u32,
    /// Cover/thumbnail cache size cap in MiB (LRU eviction); 0 = unlimited.
    pub thumb_cache_max_mb: u64,
    pub ffmpeg_path: String,
    /// Background avatar backfill on/off.
    pub avatar_backfill: bool,
    /// Avatar backfill rate limit (authors per minute).
    pub avatar_backfill_per_min: u32,
}

fn var(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

/// Opt-in boolean: only on/true/1/yes enable (default off).
fn parse_opt_in(raw: &str) -> bool {
    matches!(raw.trim().to_ascii_lowercase().as_str(), "on" | "true" | "1" | "yes")
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        let upstream_url = var("UPSTREAM_URL", "http://127.0.0.1:10101")
            .trim_end_matches('/')
            .to_string();
        let admin_pass = var("ADMIN_PASS", "");
        let jwt_secret = var("JWT_SECRET", "");
        if admin_pass.is_empty() {
            anyhow::bail!("ADMIN_PASS is required");
        }
        if jwt_secret.len() < 32 {
            anyhow::bail!("JWT_SECRET is required and must be at least 32 characters");
        }
        Ok(Self {
            upstream_url,
            upstream_user: var("UPSTREAM_USER", "douyin"),
            upstream_pass: var("UPSTREAM_PASS", ""),
            listen: var("LISTEN", "0.0.0.0:10202"),
            data_dir: PathBuf::from(var("DATA_DIR", "/data")),
            admin_user: var("ADMIN_USER", "admin"),
            admin_pass,
            jwt_secret,
            sync_interval_secs: var("SYNC_INTERVAL_SECS", "600").parse().unwrap_or(600),
            full_sync_hour: env::var("FULL_SYNC_HOUR").ok().and_then(|v| v.parse().ok()),
            thumb_concurrency: var("THUMB_CONCURRENCY", "2").parse().unwrap_or(2),
            thumb_backfill: parse_opt_in(&var("THUMB_BACKFILL", "off")),
            thumb_backfill_per_min: var("THUMB_BACKFILL_PER_MIN", "30").parse().unwrap_or(30),
            thumb_cache_max_mb: var("THUMB_CACHE_MAX_MB", "300").parse().unwrap_or(300),
            ffmpeg_path: var("FFMPEG_PATH", "ffmpeg"),
            avatar_backfill: !matches!(
                var("AVATAR_BACKFILL", "on").trim().to_ascii_lowercase().as_str(),
                "off" | "false" | "0" | "no"
            ),
            avatar_backfill_per_min: var("AVATAR_BACKFILL_PER_MIN", "60").parse().unwrap_or(60),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::parse_opt_in;

    #[test]
    fn thumb_backfill_defaults_off_opt_in_only() {
        for on in ["on", "ON", "true", "1", "yes", " on "] {
            assert!(parse_opt_in(on), "{on}");
        }
        for off in ["off", "false", "0", "no", "", "anything"] {
            assert!(!parse_opt_in(off), "{off}");
        }
    }
}
