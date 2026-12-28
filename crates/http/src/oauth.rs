//! The HTTP plugin of OAuth 2.0 access tokens that are JWTs (RFC 9068), signed by the keys of their issuer: OAuth

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http::{HeaderValue, StatusCode, Uri, header};
use http_body_util::{BodyExt, Empty, Limited};
use hyper_util::rt::TokioIo;
use nodenative_config::{ConfigError, Value, duration};
use nodenative_engine::NodeResult;
use parking_lot::Mutex;
use rustls::pki_types::ServerName;
use serde_json::Value as Json;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_rustls::TlsConnector;

use crate::auth::{credentials_of, quoted, split_roles, unauthorized, users_of};
use crate::json::entry;
use crate::jwt::{JwkSet, JwtError, verify_jwt};
use crate::plugin::{HttpPlugin, PluginContext};
use crate::request::{Outcome, Principal, Request, text};
use crate::routes::Routes;
use crate::tls;

/// The tokens remembered at most: then they are forgotten, and checked again
const MAX_CACHED: usize = 10_000;
/// The keys of the URL are read again at most this often for each reason, old keys or an unknown key: an issuer that is
/// down, or tokens of random keys, cost little
const MIN_FETCH_INTERVAL: Duration = Duration::from_secs(10);
/// A reading of the keys that takes longer fails
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);
/// The most bytes of a key set
const MAX_KEYS_SIZE: usize = 1 << 20;

/// OAuth 2.0 access tokens that are JWTs (RFC 9068), in `Authorization: Bearer`, signed by the keys of their issuer: a
/// URL that it reads at the start, and again when they are old or a token has an unknown key, or a file. See
/// `doc/http.md`.
///
/// A wrong or expired token gets 401; a request without one, or with a token that is not a JWT, goes on to the next
/// plugins (a [`TokenAuth`](crate::TokenAuth) after this one). The tokens checked are remembered until they expire:
/// the next requests with one cost a lookup.
pub struct OAuth {
    issuer: String,
    audience: Option<String>,
    /// Of the keys; `None` for a file
    url: Option<KeysUrl>,
    refresh: Duration,
    /// For the clocks of `exp` and `nbf`, in seconds
    leeway: i64,
    /// The claim of the user's name
    name: String,
    roles_claim: Option<String>,
    /// With `users`: those of the table, by name, with their roles
    users: Option<HashMap<String, Principal>>,
    state: Mutex<State>,
    /// The tokens checked, by their text
    tokens: Mutex<HashMap<String, Remembered>>,
}

/// Where the keys are read
struct KeysUrl {
    uri: Uri,
    host: String,
    port: u16,
    /// For https
    tls: Option<(TlsConnector, ServerName<'static>)>,
}

#[derive(Default)]
struct State {
    keys: Option<Arc<JwkSet>>,
    /// While the keys of the URL are read: its number, and what closes when they are
    fetching: Option<(u64, watch::Receiver<()>)>,
    fetches: u64,
    loaded_at: Option<Instant>,
    tried_at: Option<Instant>,
    /// Of the last reading for an unknown key
    unknown_at: Option<Instant>,
}

struct Remembered {
    principal: Principal,
    /// Seconds since the epoch, with the leeway
    expires: i64,
}

impl fmt::Debug for OAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuth")
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("url", &self.url.as_ref().map(|url| &url.uri))
            .finish_non_exhaustive()
    }
}

impl HttpPlugin for OAuth {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        const KEYS: [&str; 9] =
            ["issuer", "audience", "jwks", "jwksCa", "refresh", "leeway", "name", "rolesClaim", "users"];
        let entry = entry(ctx, "OAuth", &KEYS)?;
        let text = |key: &str| entry.get(key).map(Value::to::<String>).transpose();
        let Some(issuer) = text("issuer")? else {
            let error = "OAuth needs issuer: the iss of the tokens, e.g. https://login.example.com";
            return Err(entry.error(error).into());
        };
        let Some(jwks) = entry.get("jwks") else {
            return Err(entry.error("OAuth needs jwks: the keys of the issuer, a URL or a file").into());
        };
        let location: String = jwks.to()?;
        let mut state = State::default();
        let url = match location.starts_with("https://") || location.starts_with("http://") {
            true => Some(KeysUrl::new(jwks, &location, entry.get("jwksCa"))?),
            false => {
                if let Some(ca) = entry.get("jwksCa") {
                    return Err(ca.error("jwksCa is for a jwks of https: the file is read as it is").into());
                }
                state.keys = Some(Arc::new(keys_of_file(jwks)?));
                None
            }
        };
        let duration_of = |key: &str| -> Result<Option<Duration>, ConfigError> {
            let Some(value) = entry.get(key) else { return Ok(None) };
            duration::parse(&value.to::<String>()?).map(Some).map_err(|e| value.error(format!("{key}: {e}")))
        };
        let refresh = duration_of("refresh")?.unwrap_or(Duration::from_secs(3600));
        let leeway =
            duration_of("leeway")?.map_or(60, |leeway| i64::try_from(leeway.as_secs()).unwrap_or(i64::MAX));
        let users = match entry.get("users") {
            Some(value) => Some(
                users_of(ctx, Some(value), &entry)?
                    .users()
                    .iter()
                    .map(|user| (user.name.clone(), principal(user.name.clone(), user.roles.clone())))
                    .collect(),
            ),
            None => None,
        };
        Ok(Self {
            issuer,
            audience: text("audience")?,
            url,
            refresh,
            leeway,
            name: text("name")?.unwrap_or_else(|| "sub".into()),
            roles_claim: text("rolesClaim")?,
            users,
            state: Mutex::new(state),
            tokens: Mutex::default(),
        })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.any("/", move |request| self.clone().authenticate(request))?;
        Ok(())
    }

    fn challenge(&self) -> Option<String> {
        Some("Bearer".into())
    }

    /// Reads the keys of the URL
    fn start(self: Arc<Self>) {
        self.fetch(&mut self.state.lock());
    }
}

impl OAuth {
    /// A request with a JWT gets its user, or 401; the others go on
    async fn authenticate(self: Arc<Self>, mut request: Request) -> Outcome {
        let Some(token) = self.token_of(&request) else { return Outcome::Next(request) };
        let now = seconds_since_epoch();
        if let Some(principal) = self.remembered(&token, now) {
            request.set_principal(principal);
            return Outcome::Next(request);
        }
        // A request waits once for the keys of the URL: when there are none yet, or the token has a new key
        let mut may_wait = true;
        let payload = loop {
            let clock = Instant::now();
            let (keys, fetching) = {
                let mut state = self.state.lock();
                if self.may_fetch(&state, clock) {
                    self.fetch(&mut state);
                }
                (state.keys.clone(), state.fetching.as_ref().map(|(_, done)| done.clone()))
            };
            let Some(keys) = keys else {
                if let Some(mut done) = fetching.filter(|_| may_wait) {
                    may_wait = false;
                    let _ = done.changed().await; // closed when the keys are read
                    continue;
                }
                let why = "The keys of the issuer of the tokens are not available\n";
                return Outcome::Respond(text(StatusCode::SERVICE_UNAVAILABLE, why));
            };
            match verify_jwt(&token, &keys) {
                Ok(payload) => break payload,
                Err(error @ JwtError::UnknownKey { .. }) if may_wait && self.url.is_some() => {
                    // New keys of the issuer
                    let fetching = {
                        let mut state = self.state.lock();
                        if state.unknown_at.is_none_or(|at| clock - at >= MIN_FETCH_INTERVAL) {
                            state.unknown_at = Some(clock);
                            self.fetch(&mut state);
                        }
                        state.fetching.as_ref().map(|(_, done)| done.clone())
                    };
                    let Some(mut done) = fetching else { return reject(&error.to_string()) };
                    may_wait = false;
                    let _ = done.changed().await;
                }
                Err(error) => return reject(&error.to_string()),
            }
        };
        match self.check(&payload, now) {
            Ok((principal, expires)) => {
                self.remember(token, principal.clone(), expires);
                request.set_principal(principal);
                Outcome::Next(request)
            }
            Err(why) => reject(&why),
        }
    }

    /// The JWT of `Authorization: Bearer`, unless another plugin found the user: header.payload.signature
    fn token_of(&self, request: &Request) -> Option<String> {
        if request.principal().is_some() {
            return None;
        }
        let authorization = request.headers().get(header::AUTHORIZATION)?.to_str().ok()?;
        let token = credentials_of(authorization, "Bearer")?;
        (token.bytes().filter(|&byte| byte == b'.').count() == 2).then(|| token.to_owned())
    }

    /// The user of a token checked before, until it expires
    fn remembered(&self, token: &str, now: i64) -> Option<Principal> {
        let mut tokens = self.tokens.lock();
        match tokens.get(token) {
            Some(remembered) if now <= remembered.expires => Some(remembered.principal.clone()),
            Some(_) => {
                tokens.remove(token);
                None
            }
            None => None,
        }
    }

    /// Remembers a token checked; when there are too many, the others are forgotten first
    fn remember(&self, token: String, principal: Principal, expires: i64) {
        let mut tokens = self.tokens.lock();
        if tokens.len() >= MAX_CACHED {
            tokens.clear();
        }
        tokens.insert(token, Remembered { principal, expires });
    }

    /// The keys of the URL are read again when they are old, and when there are none
    fn may_fetch(&self, state: &State, now: Instant) -> bool {
        let old = state.keys.is_none() || state.loaded_at.is_none_or(|at| now - at > self.refresh);
        self.url.is_some() && old && state.tried_at.is_none_or(|at| now - at >= MIN_FETCH_INTERVAL)
    }

    /// Reads the keys of the URL in a task of the server, unless one does: it doesn't fail, an error is logged and
    /// the keys stay
    fn fetch(self: &Arc<Self>, state: &mut State) {
        if self.url.is_none() || state.fetching.is_some() {
            return;
        }
        state.fetches += 1;
        let (done, waiting) = watch::channel(());
        state.fetching = Some((state.fetches, waiting));
        state.tried_at = Some(Instant::now());
        let (plugin, fetch) = (self.clone(), state.fetches);
        tokio::spawn(async move {
            // Dropped in this order, also when the server stops: no reading, then the requests that wait go on
            let _done = done;
            let _fetching = Fetching { plugin: &plugin, fetch };
            let url = plugin.url.as_ref().expect("a URL");
            let read = tokio::time::timeout(FETCH_TIMEOUT, url.get()).await;
            match read
                .unwrap_or_else(|_| Err("no answer in 10 s".into()))
                .and_then(|body| JwkSet::parse(&body))
            {
                Ok(keys) => {
                    tracing::debug!("{} keys of {}", keys.len(), url.uri);
                    let mut state = plugin.state.lock();
                    state.keys = Some(Arc::new(keys));
                    state.loaded_at = Some(Instant::now());
                }
                Err(error) => tracing::warn!("the keys of {}: {error}", url.uri),
            }
        });
    }

    /// The user of the claims of a payload whose signature is checked, and when the token expires
    fn check(&self, payload: &[u8], now: i64) -> Result<(Principal, i64), String> {
        let claims: Json = serde_json::from_slice(payload).map_err(|_| "the payload is not a JSON object")?;
        if !claims.is_object() {
            return Err("the payload is not a JSON object".into());
        }
        let Some(exp) = claim(&claims, "exp").and_then(seconds_of) else {
            return Err("the token has no exp".into());
        };
        let expires = exp.saturating_add(self.leeway);
        let nbf = claim(&claims, "nbf");
        if now > expires {
            return Err("the token expired".into());
        }
        if nbf.is_some_and(|nbf| seconds_of(nbf).is_none_or(|nbf| now.saturating_add(self.leeway) < nbf)) {
            return Err("the token is not valid yet".into());
        }
        if claim(&claims, "iss").and_then(Json::as_str) != Some(self.issuer.as_str()) {
            return Err("the token is of another issuer".into());
        }
        if let Some(audience) = &self.audience
            && !has_audience(claim(&claims, "aud"), audience)
        {
            return Err("the token is for another audience".into());
        }
        let Some(name) = claim(&claims, &self.name).and_then(Json::as_str).filter(|name| !name.is_empty())
        else {
            return Err(format!("the token has no {}", self.name));
        };
        if let Some(users) = &self.users {
            return users
                .get(name)
                .map(|principal| (principal.clone(), expires))
                .ok_or_else(|| "unknown user".into());
        }
        let roles = match self.roles_claim.as_deref().and_then(|roles| claim(&claims, roles)) {
            Some(Json::Array(roles)) => roles.iter().filter_map(Json::as_str).map(Into::into).collect(),
            Some(Json::String(roles)) => split_roles(roles), // "read write", the scope
            _ => Vec::new(),
        };
        Ok((principal(name.into(), roles), expires))
    }
}

/// Ends a reading of the keys in the state: when it is done, or dropped with the runtime of the server
struct Fetching<'a> {
    plugin: &'a OAuth,
    fetch: u64,
}

impl Drop for Fetching<'_> {
    fn drop(&mut self) {
        let mut state = self.plugin.state.lock();
        if state.fetching.as_ref().is_some_and(|(fetch, _)| *fetch == self.fetch) {
            state.fetching = None;
        }
    }
}

impl KeysUrl {
    fn new(value: &Value, text: &str, ca: Option<&Value>) -> Result<Self, ConfigError> {
        let not_url = || value.error(format!("jwks: {text} is not a URL"));
        let uri: Uri = text.parse().map_err(|_| not_url())?;
        let https = uri.scheme_str() == Some("https");
        let host = uri.host().ok_or_else(not_url)?.trim_start_matches('[').trim_end_matches(']').to_owned();
        let port = uri.port_u16().unwrap_or(if https { 443 } else { 80 });
        let tls = match https {
            true => {
                let name = ServerName::try_from(host.clone()).map_err(|_| not_url())?;
                Some((TlsConnector::from(tls::client_config(ca, value, "jwksCa")?), name))
            }
            false => match ca {
                Some(ca) => return Err(ca.error("jwksCa is for a jwks of https")),
                None => None,
            },
        };
        Ok(Self { uri, host, port, tls })
    }

    /// The body of a GET of the URL, which must answer 200
    async fn get(&self) -> Result<Bytes, String> {
        let stream = TcpStream::connect((self.host.as_str(), self.port)).await.map_err(|e| e.to_string())?;
        match &self.tls {
            Some((connector, name)) => {
                let stream =
                    connector.connect(name.clone(), stream).await.map_err(|e| format!("TLS: {e}"))?;
                self.request(stream).await
            }
            None => self.request(stream).await,
        }
    }

    async fn request(
        &self,
        stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    ) -> Result<Bytes, String> {
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.map_err(|e| e.to_string())?;
        let path = self.uri.path_and_query().map_or("/", |path| path.as_str());
        let authority = self.uri.authority().map_or("", |authority| authority.as_str());
        let request = http::Request::get(path)
            .header(header::HOST, authority)
            .body(Empty::<Bytes>::new())
            .map_err(|e| e.to_string())?;
        let answer = async {
            let response = sender.send_request(request).await.map_err(|e| e.to_string())?;
            if response.status() != StatusCode::OK {
                return Err(format!("status {}", response.status().as_u16()));
            }
            let body = Limited::new(response.into_body(), MAX_KEYS_SIZE).collect().await;
            Ok(body.map_err(|e| e.to_string())?.to_bytes())
        };
        // The connection runs while the answer comes: it ends with the request, or with a timeout
        tokio::select! {
            answer = answer => answer,
            Err(error) = connection => Err(error.to_string()),
        }
    }
}

/// The keys of a file of the config, at least one
fn keys_of_file(value: &Value) -> Result<JwkSet, ConfigError> {
    let path = value.path()?;
    let json =
        std::fs::read(&path).map_err(|e| value.error(format!("cannot read {}: {e}", path.display())))?;
    let keys = JwkSet::parse(&json).map_err(|e| value.error(format!("{}: {e}", path.display())))?;
    if keys.len() == 0 {
        return Err(value.error(format!("{} has no key that signs", path.display())));
    }
    Ok(keys)
}

fn principal(name: String, roles: Vec<String>) -> Principal {
    Principal { name, roles, scheme: "Bearer".into() }
}

/// 401 with why the token is refused. Its control characters, which a header can't have, become `?`.
fn reject(why: &str) -> Outcome {
    let why: String = why.chars().map(|c| if c.is_control() { '?' } else { c }).collect();
    let challenge = format!("Bearer error=\"invalid_token\", error_description={}", quoted(&why));
    unauthorized(&HeaderValue::from_bytes(challenge.as_bytes()).expect("no control character"))
}

/// A claim of a payload: a member, else a path of members separated by `.` (`realm_access.roles`)
fn claim<'a>(claims: &'a Json, name: &str) -> Option<&'a Json> {
    claims.get(name).or_else(|| match name.contains('.') {
        true => name.split('.').try_fold(claims, |value, part| value.get(part)),
        false => None,
    })
}

/// A NumericDate in seconds since the epoch: `as` saturates, 1e300 is the end of time
fn seconds_of(value: &Json) -> Option<i64> {
    value.as_f64().map(|seconds| seconds as i64)
}

fn has_audience(aud: Option<&Json>, audience: &str) -> bool {
    match aud {
        Some(Json::String(aud)) => aud == audience,
        Some(Json::Array(auds)) => auds.iter().any(|aud| aud.as_str() == Some(audience)),
        _ => false,
    }
}

fn seconds_since_epoch() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_secs() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A plugin of the keys of a URL, or of a file
    fn plugin(url: bool) -> OAuth {
        let url = url.then(|| KeysUrl {
            uri: Uri::from_static("http://a/k"),
            host: "a".into(),
            port: 80,
            tls: None,
        });
        OAuth {
            issuer: "i".into(),
            audience: None,
            url,
            refresh: Duration::from_secs(3600),
            leeway: 60,
            name: "sub".into(),
            roles_claim: None,
            users: None,
            state: Mutex::default(),
            tokens: Mutex::default(),
        }
    }

    #[test]
    fn tokens_are_remembered_until_they_expire() {
        let plugin = plugin(false);
        plugin.remember("t".into(), principal("ann".into(), Vec::new()), 100);
        assert_eq!(plugin.remembered("t", 100).map(|user| user.name), Some("ann".into()));
        assert!(plugin.remembered("u", 100).is_none());
        assert!(plugin.remembered("t", 101).is_none());
        assert!(plugin.tokens.lock().is_empty(), "an expired token is forgotten");
    }

    #[test]
    fn too_many_tokens_are_forgotten() {
        let plugin = plugin(false);
        for token in 0..MAX_CACHED {
            plugin.remember(token.to_string(), principal("ann".into(), Vec::new()), 100);
        }
        assert_eq!(plugin.tokens.lock().len(), MAX_CACHED);
        plugin.remember("t".into(), principal("ann".into(), Vec::new()), 100);
        assert_eq!(plugin.tokens.lock().len(), 1);
        assert!(plugin.remembered("t", 100).is_some());
    }

    #[test]
    fn keys_are_read_again_when_old_or_missing() {
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let keys = || Some(Arc::new(JwkSet::parse(br#"{"keys": []}"#).unwrap()));
        let (file, url) = (plugin(false), plugin(true));
        assert!(!file.may_fetch(&State::default(), start));
        assert!(url.may_fetch(&State::default(), start));
        // Not again within 10 s
        let tried = State { tried_at: Some(start), ..State::default() };
        assert!(!url.may_fetch(&tried, at(9)));
        assert!(url.may_fetch(&tried, at(10)));
        // Read: again after the refresh, an hour
        let read = State { keys: keys(), loaded_at: Some(start), tried_at: Some(start), ..State::default() };
        assert!(!url.may_fetch(&read, at(3600)));
        assert!(url.may_fetch(&read, at(3601)));
        let tried_since = State { tried_at: Some(at(3595)), ..read };
        assert!(!url.may_fetch(&tried_since, at(3601)));
    }
}
