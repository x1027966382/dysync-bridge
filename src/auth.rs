use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct Claims {
    pub sub: String,
    pub exp: i64,
    pub iat: i64,
}

pub const TOKEN_TTL_SECS: i64 = 30 * 24 * 3600;

pub fn issue(secret: &str, user: &str, now: i64) -> anyhow::Result<String> {
    let claims = Claims { sub: user.to_string(), iat: now, exp: now + TOKEN_TTL_SECS };
    Ok(encode(&Header::default(), &claims, &EncodingKey::from_secret(secret.as_bytes()))?)
}

pub fn verify(secret: &str, token: &str) -> Option<Claims> {
    decode::<Claims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &Validation::default(),
    )
    .ok()
    .map(|d| d.claims)
}

/// Constant-time-ish comparison for the single admin credential.
pub fn check_credentials(user: &str, pass: &str, want_user: &str, want_pass: &str) -> bool {
    fn eq(a: &str, b: &str) -> bool {
        let (a, b) = (a.as_bytes(), b.as_bytes());
        if a.len() != b.len() {
            return false;
        }
        a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
    }
    eq(user, want_user) & eq(pass, want_pass)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jwt_roundtrip() {
        let now = crate::sync::now_ms() / 1000;
        let t = issue("01234567890123456789012345678901", "admin", now).unwrap();
        let c = verify("01234567890123456789012345678901", &t).unwrap();
        assert_eq!(c.sub, "admin");
        assert!(verify("wrong-secret-wrong-secret-wrong!", &t).is_none());
    }

    #[test]
    fn credentials() {
        assert!(check_credentials("a", "b", "a", "b"));
        assert!(!check_credentials("a", "x", "a", "b"));
    }
}
