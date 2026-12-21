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
}

fn var(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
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
        })
    }
}
