use crate::model::UpstreamVideo;
use serde_json::{json, Value};
use std::sync::Mutex;
use std::time::Duration;

pub struct Upstream {
    base: String,
    user: String,
    pass: String,
    http: reqwest::Client,
    stream: reqwest::Client,
    token: Mutex<Option<String>>,
}

pub struct Page {
    pub items: Vec<UpstreamVideo>,
    pub total: i64,
}

/// Extract token from legacy (`{"code":0,"token":...}`) or new
/// (`{"code":0,"data":{"token":...}}`) login responses.
pub fn parse_login_token(body: &Value) -> Option<String> {
    body.get("token")
        .and_then(|v| v.as_str())
        .or_else(|| body.pointer("/data/token").and_then(|v| v.as_str()))
        .filter(|t| !t.is_empty())
        .map(|t| t.to_string())
}

/// Parse a paged envelope: `{code,data:{data:[...],total}}` or `{code,data:[...]}`.
pub fn parse_paged(body: &Value) -> anyhow::Result<Page> {
    let code = body.get("code").and_then(|v| v.as_i64()).unwrap_or(-1);
    if code != 0 {
        let msg = body.get("message").and_then(|v| v.as_str()).unwrap_or("upstream error");
        anyhow::bail!("upstream code={code}: {msg}");
    }
    let data = body.get("data").cloned().unwrap_or(Value::Null);
    let (arr, total) = if let Some(a) = data.as_array() {
        (a.clone(), a.len() as i64)
    } else {
        let a = data.get("data").and_then(|v| v.as_array()).cloned().unwrap_or_default();
        let total = data.get("total").and_then(|v| v.as_i64()).unwrap_or(a.len() as i64);
        (a, total)
    };
    let items = arr.iter().filter_map(UpstreamVideo::from_json).collect();
    Ok(Page { items, total })
}

impl Upstream {
    pub fn new(base: String, user: String, pass: String) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()
            .expect("http client");
        // Stream proxy: no total timeout (long playback / paused connections
        // would be cut at 30s); only fail when no data arrives for a while.
        let stream = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(30))
            .build()
            .expect("stream client");
        Self { base, user, pass, http, stream, token: Mutex::new(None) }
    }

    pub async fn login(&self) -> anyhow::Result<String> {
        let resp = self
            .http
            .post(format!("{}/api/auth/login", self.base))
            .json(&json!({"username": self.user, "password": self.pass,
                          "userName": self.user, "passWord": self.pass}))
            .send()
            .await?;
        let body: Value = resp.json().await?;
        let token = parse_login_token(&body)
            .ok_or_else(|| anyhow::anyhow!("upstream login failed: {}", body))?;
        *self.token.lock().unwrap() = Some(token.clone());
        Ok(token)
    }

    async fn token(&self) -> anyhow::Result<String> {
        if let Some(t) = self.token.lock().unwrap().clone() {
            return Ok(t);
        }
        self.login().await
    }

    pub async fn paged(&self, page: i64, size: i64) -> anyhow::Result<Page> {
        for attempt in 0..2 {
            let token = self.token().await?;
            let resp = self
                .http
                .post(format!("{}/api/video/paged", self.base))
                .bearer_auth(&token)
                .json(&json!({
                    "pageIndex": page, "pageSize": size,
                    "sortField": "syncTime", "sortOrder": "desc"
                }))
                .send()
                .await?;
            if resp.status() == reqwest::StatusCode::UNAUTHORIZED && attempt == 0 {
                *self.token.lock().unwrap() = None;
                continue;
            }
            let body: Value = resp.json().await?;
            return parse_paged(&body);
        }
        anyhow::bail!("upstream paged unauthorized")
    }

    /// Best-effort collection list; legacy server may not implement it.
    pub async fn collections(&self) -> Vec<(String, Option<String>, String, i64, String)> {
        let Ok(token) = self.token().await else { return vec![] };
        let mut out = Vec::new();
        for cate_type in [5i64, 6, 7] {
            let resp = self
                .http
                .post(format!("{}/api/cate/paged", self.base))
                .bearer_auth(&token)
                .json(&json!({"pageIndex": 1, "pageSize": 500, "cateType": cate_type}))
                .send()
                .await;
            let Ok(resp) = resp else { continue };
            let Ok(body) = resp.json::<Value>().await else { continue };
            let arr = body
                .pointer("/data/data")
                .and_then(|v| v.as_array())
                .or_else(|| body.get("data").and_then(|v| v.as_array()))
                .cloned()
                .unwrap_or_default();
            for c in arr {
                let id = c.get("id").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default();
                if id.is_empty() {
                    continue;
                }
                if let Some(t) = c.get("cateType").and_then(|v| v.as_i64()) {
                    if t != cate_type { continue; }
                }
                let name = c.get("name").and_then(|v| v.as_str()).unwrap_or("").to_string();
                let x_id = c.get("xId").and_then(|v| v.as_str()).map(|x| x.to_string());
                let cover = c.get("coverUrl").and_then(|v| v.as_str()).unwrap_or("").to_string();
                out.push((id, x_id, name, cate_type, cover));
            }
        }
        out
    }

    /// Raw GET for stream/cover proxying, forwarding Range if present.
    pub async fn get_raw(&self, path: &str, range: Option<&str>) -> anyhow::Result<reqwest::Response> {
        let mut req = self.stream.get(format!("{}{}", self.base, path));
        if let Some(r) = range {
            req = req.header(reqwest::header::RANGE, r);
        }
        Ok(req.send().await?)
    }

    pub async fn get_url(&self, url: &str) -> anyhow::Result<reqwest::Response> {
        Ok(self.stream.get(url).send().await?)
    }

    /// GET an absolute URL with optional Referer / User-Agent (Douyin CDN
    /// hotlink protection rejects bare avatar/cover fetches).
    pub async fn get_url_with_headers(
        &self,
        url: &str,
        referer: Option<&str>,
        user_agent: Option<&str>,
    ) -> anyhow::Result<reqwest::Response> {
        let mut req = self.stream.get(url);
        if let Some(r) = referer {
            req = req.header(reqwest::header::REFERER, r);
        }
        if let Some(ua) = user_agent {
            req = req.header(reqwest::header::USER_AGENT, ua);
        }
        Ok(req.send().await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_login_token() {
        assert_eq!(parse_login_token(&json!({"code":0,"token":"abc"})).as_deref(), Some("abc"));
        assert_eq!(
            parse_login_token(&json!({"code":0,"data":{"token":"xyz"}})).as_deref(),
            Some("xyz")
        );
        assert_eq!(parse_login_token(&json!({"code":1,"message":"bad"})), None);
    }

    #[test]
    fn paged_envelope() {
        let body = json!({"code":0,"data":{"total":2,"pageIndex":1,"pageSize":200,"data":[
            {"id":"111","videoTitle":"t1","author":"a","authorId":"u1","viedoType":3,
             "videoSavePath":"/x/1.mp4","syncTime":"2026-12-21T11:54:18","fileSize":10},
            {"id":"222","videoTitle":"t2","viedoType":5,"cateId":"c9",
             "videoSavePath":"/x/2.jpg","syncTime":1735689600000i64}
        ]}});
        let page = parse_paged(&body).unwrap();
        assert_eq!(page.total, 2);
        assert_eq!(page.items.len(), 2);
        assert!(page.items[0].playable);
        assert!(!page.items[1].playable);
        assert_eq!(page.items[1].cate_id.as_deref(), Some("c9"));
        assert!(page.items[0].sync_time > 0);
    }
}
