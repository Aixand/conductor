use reqwest::{Client, Url};
use serde::de::DeserializeOwned;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub use reqwest::Method;

const MAX_RESPONSE: usize = 1024 * 1024;

pub struct SentinelClient {
    client: Client,
    origin: Url,
    token: String,
    successor: Option<String>,
    switched: AtomicBool,
}

pub enum RouteResponse<T> {
    Reply(T),
    NotFound,
}

impl SentinelClient {
    pub fn new(url: &str, token: String) -> Option<Self> {
        let origin = Url::parse(url).ok()?;
        let loopback = matches!(origin.host_str(), Some("127.0.0.1" | "[::1]" | "localhost"));
        if origin.host_str().is_none()
            || !origin.username().is_empty()
            || origin.password().is_some()
            || origin.query().is_some()
            || origin.fragment().is_some()
            || origin.path() != "/"
            || !(origin.scheme() == "https" || (origin.scheme() == "http" && loopback))
            || token.is_empty()
            || !token.bytes().all(|byte| (b'!'..=b'~').contains(&byte))
        {
            return None;
        }
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .ok()?;
        Some(Self {
            client,
            origin,
            token,
            successor: None,
            switched: AtomicBool::new(false),
        })
    }

    /// The service must verify this is the exact scheduled replacement.
    /// Dispatch grants never opt into credential rotation.
    pub fn with_successor(mut self, next: String) -> Option<Self> {
        if next == self.token
            || next.len() != 43
            || !next
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return None;
        }
        let previous = Sha256::digest(self.token.as_bytes());
        self.successor = Some(format!("scr1.{previous:x}.{next}"));
        Some(self)
    }

    pub fn origin(&self) -> String {
        self.origin.origin().ascii_serialization()
    }

    pub async fn send<Reply: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Option<Reply> {
        match self.send_optional_route(method, path, body).await? {
            RouteResponse::Reply(reply) => Some(reply),
            RouteResponse::NotFound => None,
        }
    }

    pub async fn send_optional_route<Reply: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Option<RouteResponse<Reply>> {
        let url = self.origin.join(path).ok()?;
        if url.origin() != self.origin.origin() {
            return None;
        }
        let send = |token: &str| {
            let request = self
                .client
                .request(method.clone(), url.clone())
                .bearer_auth(token);
            match &body {
                Some(value) => request.json(value),
                None => request,
            }
            .send()
        };
        let mut response = match self.successor.as_deref() {
            Some(next) if self.switched.load(Ordering::Relaxed) => send(next).await.ok()?,
            Some(next) => {
                let first = send(&self.token).await.ok()?;
                if first.status() == reqwest::StatusCode::UNAUTHORIZED {
                    drop(first);
                    let replacement = send(next).await.ok()?;
                    if replacement.status().is_success() {
                        self.switched.store(true, Ordering::Relaxed);
                    }
                    replacement
                } else {
                    first
                }
            }
            None => send(&self.token).await.ok()?,
        };
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Some(RouteResponse::NotFound);
        }
        if !response.status().is_success() {
            return None;
        }
        let mut data = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if data.len() + chunk.len() > MAX_RESPONSE {
                return None;
            }
            data.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&data).ok().map(RouteResponse::Reply)
    }
}

pub fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphanumeric())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.:-".contains(&byte))
}

pub fn usage_estimate(source: &str) -> Option<Value> {
    let value: Value = serde_json::from_str(source).ok()?;
    let fields = value.as_object()?;
    let integer = |value: &Value, max| {
        value
            .as_u64()
            .is_some_and(|number| (1..=max).contains(&number))
    };
    (fields.keys().any(|name| name != "source")
        && fields.iter().all(|(name, value)| match &**name {
            "runtime_seconds" => integer(value, i64::MAX as u64 / 1_000_000),
            "tokens" => integer(value, i64::MAX as u64),
            "cost" => valid_estimated_cost(value),
            "source" => value.as_str().is_some_and(valid_id),
            _ => false,
        }))
    .then_some(value)
}

fn valid_estimated_cost(value: &Value) -> bool {
    let Some(fields) = value.as_object() else {
        return false;
    };
    if fields.len() != 2
        || !value["currency"].as_str().is_some_and(|currency| {
            currency.len() == 3 && currency.bytes().all(|byte| byte.is_ascii_uppercase())
        })
    {
        return false;
    }
    let Some(amount) = value["amount"].as_str() else {
        return false;
    };
    let digits = |text: &str, max| {
        (1..=max).contains(&text.len()) && text.bytes().all(|byte| byte.is_ascii_digit())
    };
    let whole = amount.split_once('.').map_or(amount, |(whole, _)| whole);
    if !digits(whole, 13) {
        return false;
    }
    let fraction = match amount.split_once('.') {
        None => 0,
        Some((_, fraction)) if digits(fraction, 6) => {
            fraction.parse::<u64>().unwrap_or_default() * 10_u64.pow((6 - fraction.len()) as u32)
        }
        _ => return false,
    };
    let micros = whole.parse::<u64>().unwrap_or_default() * 1_000_000 + fraction;
    (1..=i64::MAX as u64).contains(&micros)
}
