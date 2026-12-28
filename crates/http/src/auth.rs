//! The plugins that authenticate, and what they share: the users of a table, password hashes, the credentials of a
//! header

use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::Arc;

use aws_lc_rs::{digest, pbkdf2, rand};
use base64::Engine as _;
use base64::alphabet;
use base64::engine::DecodePaddingMode;
use base64::engine::general_purpose::{
    GeneralPurpose, GeneralPurposeConfig, STANDARD_NO_PAD, URL_SAFE_NO_PAD,
};
use http::{HeaderName, HeaderValue, StatusCode, header};
use nodenative_config::Value;
use nodenative_core::table::Table;
use nodenative_engine::NodeResult;
use parking_lot::Mutex;
use serde::Deserialize;

use crate::plugin::{HttpPlugin, PluginContext};
use crate::request::{Outcome, Principal, Request, empty};
use crate::routes::Routes;

/// A user of a table of users
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct User {
    pub name: String,
    pub roles: Vec<String>,
    /// [`hash_password`] of its password, if it has one
    pub password_hash: Option<String>,
}

/// The users of a table: the column `name`, and the optional columns `roles` (`"admin, trader"` or `"admin trader"`)
/// and `password` (a [`hash_password`]). A row without a name is skipped.
#[derive(Clone, Debug, Default)]
pub struct Users {
    users: Vec<User>,
    by_name: HashMap<String, usize>,
}

impl Users {
    /// Refuses a table without the column `name`, or with a user twice
    pub fn from_table(table: &Table) -> Result<Self, String> {
        let name = table
            .find("name")
            .ok_or_else(|| format!("the table {} of users has no column name", table.name()))?;
        let (roles, password) = (table.find("roles"), table.find("password"));
        let text = |row, column: Option<usize>| {
            column.filter(|&column| !table.is_null(row, column)).map(|column| table.to_text(row, column))
        };
        let mut users = Self::default();
        for row in 0..table.len() {
            let Some(name) = text(row, Some(name)) else { continue };
            if users.by_name.insert(name.clone(), users.users.len()).is_some() {
                return Err(format!("the table {} has the user {name} twice", table.name()));
            }
            let roles = text(row, roles).map_or_else(Vec::new, |roles| split_roles(&roles));
            users.users.push(User { name, roles, password_hash: text(row, password) });
        }
        Ok(users)
    }

    pub fn find(&self, name: &str) -> Option<&User> {
        self.by_name.get(name).map(|&index| &self.users[index])
    }

    pub fn users(&self) -> &[User] {
        &self.users
    }
}

/// The roles of a text: `"admin, trader"` or `"admin trader"`
pub fn split_roles(text: &str) -> Vec<String> {
    text.split([',', ' ', '\t']).filter(|role| !role.is_empty()).map(Into::into).collect()
}

/// The users of the table that `value` names, `users` without it: for the errors, `at` is the entry
pub(crate) fn users_of(
    ctx: &mut PluginContext<'_, '_>,
    value: Option<&Value>,
    at: &Value,
) -> NodeResult<Users> {
    let (name, at) = match value {
        Some(value) => (value.to::<String>()?, value),
        None => ("users".to_owned(), at),
    };
    let table = ctx
        .node()
        .table(&name)
        .map_err(|_| at.error(format!("no table {name} of users: add it to tables")))?;
    Ok(Users::from_table(&table).map_err(|e| at.error(e))?)
}

/// Base64 with its padding or without, as C++ reads it
pub(crate) const BASE64: GeneralPurpose = GeneralPurpose::new(
    &alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

const PASSWORD_SCHEME: &str = "$pbkdf2-sha256$";
/// Of a hash that [`hash_password`] makes
const PASSWORD_HASH_SIZE: usize = 32;
/// About 0.3 s on a laptop, on purpose: the C++ version's
pub const PASSWORD_ITERATIONS: u32 = 600_000;

/// A hash of a password to keep instead of it: `$pbkdf2-sha256$ITERATIONS$SALT$HASH`, PBKDF2-HMAC-SHA256 with a
/// random salt of 16 bytes, SALT and HASH in base64 without padding. The format of the C++ version: a table of users
/// works with both.
///
/// ```
/// use nodenative_http::{hash_password, verify_password};
///
/// let hash = hash_password(b"secret", 1000);
/// assert!(hash.starts_with("$pbkdf2-sha256$1000$"));
/// assert!(verify_password(&hash, b"secret"));
/// assert!(!verify_password(&hash, b"Secret"));
/// ```
///
/// # Panics
///
/// For 0 iterations, or more than `i32::MAX` as C++ refuses.
pub fn hash_password(password: &[u8], iterations: u32) -> String {
    assert!(iterations > 0 && iterations <= i32::MAX as u32, "PBKDF2 needs from 1 to 2^31 - 1 iterations");
    let mut salt = [0; 16];
    rand::fill(&mut salt).expect("the random bytes of the system");
    let mut hash = [0; PASSWORD_HASH_SIZE];
    let rounds = NonZeroU32::new(iterations).expect("checked above");
    pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA256, rounds, &salt, password, &mut hash);
    format!("{PASSWORD_SCHEME}{iterations}${}${}", STANDARD_NO_PAD.encode(salt), STANDARD_NO_PAD.encode(hash))
}

/// Whether the password has the hash of [`hash_password`], in a time that doesn't depend on where they differ. False
/// for a text that is not such a hash.
pub fn verify_password(hash: &str, password: &[u8]) -> bool {
    let Some(rest) = hash.strip_prefix(PASSWORD_SCHEME) else { return false };
    let mut parts = rest.splitn(3, '$');
    let (Some(iterations), Some(salt), Some(expected)) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    // Digits only: `parse` would take a sign. aws-lc refuses more than `i32::MAX` iterations, as C++.
    let digits = !iterations.is_empty() && iterations.bytes().all(|b| b.is_ascii_digit());
    let iterations = digits.then(|| iterations.parse::<u32>().ok()).flatten().and_then(NonZeroU32::new);
    let base64 = |text: &str| BASE64.decode(text).ok();
    let (Some(iterations), Some(salt), Some(expected)) = (iterations, base64(salt), base64(expected)) else {
        return false;
    };
    // As C++: a longer hash is no hash of a password. aws-lc refuses an empty one.
    if expected.len() > 64 {
        return false;
    }
    pbkdf2::verify(pbkdf2::PBKDF2_HMAC_SHA256, iterations, &salt, password, &expected).is_ok()
}

/// The credentials of an `Authorization` header of a scheme, whose name is not case sensitive: `Basic dXNlcg==`.
/// `None` for another scheme, or no credentials.
pub(crate) fn credentials_of<'a>(authorization: &'a str, scheme: &str) -> Option<&'a str> {
    let (own, credentials) = authorization.split_once(' ')?;
    let credentials = credentials.trim_start_matches(' ');
    (own.eq_ignore_ascii_case(scheme) && !credentials.is_empty()).then_some(credentials)
}

/// A text in quotes, `"` and `\` escaped: for the parameters of a challenge
pub(crate) fn quoted(text: &str) -> String {
    let mut quoted = String::from("\"");
    for c in text.chars() {
        if c == '"' || c == '\\' {
            quoted.push('\\');
        }
        quoted.push(c);
    }
    quoted + "\""
}

/// 401 with a challenge
pub(crate) fn unauthorized(challenge: &HeaderValue) -> Outcome {
    let mut response = empty(StatusCode::UNAUTHORIZED);
    response.headers_mut().insert(header::WWW_AUTHENTICATE, challenge.clone());
    Outcome::Respond(response)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BasicParams {
    #[serde(rename = "users")]
    _users: Option<String>,
    realm: Option<String>,
}

/// The users of a table and their passwords, by `Authorization: Basic`: see `doc/http.md`
pub struct BasicAuth {
    challenge: HeaderValue,
    /// Of the keys of the cache
    secret: [u8; 32],
    /// The users with a password
    users: HashMap<String, Arc<KnownUser>>,
    /// Of a user, to check the password of an unknown user as long as a known one's
    any_hash: String,
    /// Checked credentials: a keyed hash of the user and the password, not the password itself
    cache: Mutex<HashMap<[u8; 32], Arc<KnownUser>>>,
}

/// Without the secret and the hashes
impl std::fmt::Debug for BasicAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let users: Vec<&String> = self.users.keys().collect();
        f.debug_struct("BasicAuth")
            .field("challenge", &self.challenge)
            .field("users", &users)
            .finish_non_exhaustive()
    }
}

struct KnownUser {
    principal: Principal,
    password_hash: String,
}

/// The size of the cache of checked credentials, emptied when full
const MAX_CACHED: usize = 10_000;

impl HttpPlugin for BasicAuth {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let entry = ctx.entry().clone();
        let params: BasicParams = ctx.params()?;
        let realm = params.realm.unwrap_or_else(|| ctx.node().name().to_owned());
        let challenge = format!("Basic realm={}, charset=\"UTF-8\"", quoted(&realm));
        // From bytes: the realm may have UTF-8
        let challenge = HeaderValue::from_bytes(challenge.as_bytes()).map_err(|_| {
            entry
                .get("realm")
                .unwrap_or(&entry)
                .error("realm: a text without line breaks or control characters")
        })?;
        let mut users = HashMap::new();
        for user in users_of(ctx, entry.get("users"), &entry)?.users() {
            let Some(password_hash) = user.password_hash.clone() else { continue };
            let principal =
                Principal { name: user.name.clone(), roles: user.roles.clone(), scheme: "Basic".into() };
            users.insert(user.name.clone(), Arc::new(KnownUser { principal, password_hash }));
        }
        let Some(any_hash) = users.values().next().map(|user| user.password_hash.clone()) else {
            return Err(entry.error("BasicAuth: no user of the table has a password").into());
        };
        let mut secret = [0; 32];
        rand::fill(&mut secret).map_err(|_| entry.error("BasicAuth: no random bytes"))?;
        Ok(Self { challenge, secret, users, any_hash, cache: Mutex::default() })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.any("/", move |request| self.clone().authenticate(request))?;
        Ok(())
    }

    fn challenge(&self) -> Option<String> {
        // Made of a String
        std::str::from_utf8(self.challenge.as_bytes()).ok().map(Into::into)
    }
}

impl BasicAuth {
    /// A request without credentials goes on, to the next plugins; wrong ones get 401
    async fn authenticate(self: Arc<Self>, mut request: Request) -> Outcome {
        let credentials =
            request.header(header::AUTHORIZATION).and_then(|value| credentials_of(value, "Basic"));
        let Some(credentials) = credentials else { return Outcome::Next(request) };
        let Ok(decoded) = BASE64.decode(credentials) else { return unauthorized(&self.challenge) };
        let Some(colon) = decoded.iter().position(|&byte| byte == b':') else {
            return unauthorized(&self.challenge);
        };
        let key = self.key(&decoded);
        if let Some(user) = self.cache.lock().get(&key).cloned() {
            request.set_principal(user.principal.clone());
            return Outcome::Next(request);
        }
        let known =
            std::str::from_utf8(&decoded[..colon]).ok().and_then(|name| self.users.get(name)).cloned();
        // An unknown user takes as long as a wrong password: the time doesn't tell which users exist
        let hash = known.as_ref().map_or(&self.any_hash, |user| &user.password_hash).clone();
        let password = decoded[colon + 1..].to_vec();
        // PBKDF2 is slow on purpose: off the threads that serve requests
        let valid =
            tokio::task::spawn_blocking(move || verify_password(&hash, &password)).await.unwrap_or(false);
        let (true, Some(user)) = (valid, known) else { return unauthorized(&self.challenge) };
        self.remember(key, user.clone());
        request.set_principal(user.principal.clone());
        Outcome::Next(request)
    }

    /// Caches checked credentials; a full cache is emptied first
    fn remember(&self, key: [u8; 32], user: Arc<KnownUser>) {
        let mut cache = self.cache.lock();
        if cache.len() >= MAX_CACHED {
            cache.clear();
        }
        cache.insert(key, user);
    }

    fn key(&self, credentials: &[u8]) -> [u8; 32] {
        let mut context = digest::Context::new(&digest::SHA256);
        context.update(&self.secret);
        context.update(credentials);
        context.finish().as_ref().try_into().expect("SHA-256 has 32 bytes")
    }
}

/// A new token for a client of [`TokenAuth`]: 32 random bytes in base64url, without padding. The table of tokens keeps
/// its [`token_hash`].
///
/// ```
/// let token = nodenative_http::new_token();
/// assert_eq!(token.len(), 43);
/// assert_eq!(nodenative_http::token_hash(&token).len(), 64);
/// ```
pub fn new_token() -> String {
    let mut bytes = [0; 32];
    rand::fill(&mut bytes).expect("the random bytes of the system");
    URL_SAFE_NO_PAD.encode(bytes)
}

/// The SHA-256 of a token in hexadecimal, as a table of tokens has it: a copy of the config doesn't give the tokens. A
/// token is random, so a fast hash is enough.
pub fn token_hash(token: &str) -> String {
    hex(digest::digest(&digest::SHA256, token.as_bytes()).as_ref())
}

/// Lowercase hexadecimal
pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The bytes of a SHA-256 in hexadecimal, of either case
fn sha256_of_hex(hex: &str) -> Option<[u8; 32]> {
    let digits = hex.chars().map(|c| c.to_digit(16)).collect::<Option<Vec<u32>>>()?;
    let pairs = digits.as_chunks::<2>().0;
    if digits.len() != 64 {
        return None;
    }
    let mut hash = [0; 32];
    for (byte, [high, low]) in hash.iter_mut().zip(pairs) {
        *byte = (high * 16 + low) as u8;
    }
    Some(hash)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenParams {
    tokens: Option<String>,
    #[serde(rename = "users")]
    _users: Option<String>,
    header: Option<String>,
}

/// The tokens of a table, by `Authorization: Bearer` or a header of their own: see `doc/http.md`
pub struct TokenAuth {
    /// `None` for `Authorization`, where the token follows `Bearer`
    header: Option<HeaderName>,
    /// Of a wrong token
    refusal: HeaderValue,
    /// By the SHA-256 of the token
    tokens: HashMap<[u8; 32], Principal>,
}

/// Without the hashes of the tokens
impl std::fmt::Debug for TokenAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut names: Vec<&str> = self.tokens.values().map(|principal| principal.name.as_str()).collect();
        names.sort_unstable();
        f.debug_struct("TokenAuth")
            .field("header", &self.header)
            .field("names", &names)
            .finish_non_exhaustive()
    }
}

impl HttpPlugin for TokenAuth {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let entry = ctx.entry().clone();
        let params: TokenParams = ctx.params()?;
        let header = match (params.header, entry.get("header")) {
            (Some(name), Some(at)) => {
                let header =
                    HeaderName::try_from(name).map_err(|_| at.error("header: the name of a header"))?;
                (header != header::AUTHORIZATION).then_some(header)
            }
            _ => None,
        };
        let (Some(name), Some(at)) = (params.tokens, entry.get("tokens")) else {
            return Err(entry
                .error("TokenAuth needs tokens: a table with the columns hash, name and roles")
                .into());
        };
        let table =
            ctx.node().table(&name).map_err(|_| at.error(format!("no table {name}: add it to tables")))?;
        let users = match entry.get("users") {
            Some(value) => Some((users_of(ctx, Some(value), &entry)?, value)),
            None => None,
        };
        let (Some(hash), Some(name)) = (table.find("hash"), table.find("name")) else {
            return Err(at
                .error(format!("the table {} needs the columns hash and name", table.name()))
                .into());
        };
        let roles = table.find("roles");
        let mut tokens = HashMap::new();
        for row in 0..table.len() {
            let (hex, name) = (table.to_text(row, hash), table.to_text(row, name));
            let Some(hash) = sha256_of_hex(&hex) else {
                let why =
                    format!("the token of {name} in {} is not a SHA-256 in hexadecimal: {hex}", table.name());
                return Err(at.error(why).into());
            };
            let roles = match &users {
                Some((users, value)) => match users.find(&name) {
                    Some(user) => user.roles.clone(),
                    None => {
                        let users = value.to::<String>()?;
                        return Err(value
                            .error(format!("the token of {name} has no user in {users}"))
                            .into());
                    }
                },
                // A null cell has no roles: its text is empty
                None => roles.map_or_else(Vec::new, |roles| split_roles(&table.to_text(row, roles))),
            };
            let principal = Principal { name, roles, scheme: "Bearer".into() };
            if tokens.insert(hash, principal).is_some() {
                return Err(at.error(format!("the table {} has a token twice", table.name())).into());
            }
        }
        let refusal = HeaderValue::from_static(match header {
            None => "Bearer error=\"invalid_token\"",
            Some(_) => "Bearer",
        });
        Ok(Self { header, refusal, tokens })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.any("/", move |request| {
            let outcome = self.authenticate(request);
            async move { outcome }
        })?;
        Ok(())
    }

    /// With a header of its own, the token is not a challenge of `Authorization`
    fn challenge(&self) -> Option<String> {
        self.header.is_none().then(|| "Bearer".into())
    }
}

impl TokenAuth {
    /// A request without a token goes on, to the next plugins; a wrong one gets 401
    fn authenticate(&self, mut request: Request) -> Outcome {
        let name = self.header.as_ref().unwrap_or(&header::AUTHORIZATION);
        // Bytes that are not ASCII make a wrong token, not none
        let value = request.headers().get(name).map(|value| String::from_utf8_lossy(value.as_bytes()));
        let token = match (&value, &self.header) {
            (Some(value), None) => credentials_of(value, "Bearer"),
            (Some(value), Some(_)) => Some(value.as_ref()).filter(|token| !token.is_empty()),
            (None, _) => None,
        };
        let Some(token) = token else { return Outcome::Next(request) };
        let hash = digest::digest(&digest::SHA256, token.as_bytes());
        let Some(principal) = self.tokens.get(hash.as_ref()).cloned() else {
            return unauthorized(&self.refusal);
        };
        request.set_principal(principal);
        Outcome::Next(request)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SslParams {
    name: Option<String>,
    #[serde(rename = "users")]
    _users: Option<String>,
}

/// The field of a certificate that is the name of its user
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NameField {
    CommonName,
    /// The first rfc822Name of the subjectAltName
    Email,
    Subject,
    Fingerprint,
}

/// The users of the clients' certificates, from a listener with `clientCa`: see `doc/http.md`
#[derive(Debug)]
pub struct SslAuth {
    name: NameField,
    /// With `users`: only theirs, with their roles. Without: every certificate is a user without roles.
    users: Option<HashMap<String, Principal>>,
}

impl HttpPlugin for SslAuth {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let entry = ctx.entry().clone();
        let params: SslParams = ctx.params()?;
        let name = match (params.name.as_deref(), entry.get("name")) {
            (Some("commonName") | None, _) => NameField::CommonName,
            (Some("email"), _) => NameField::Email,
            (Some("subject"), _) => NameField::Subject,
            (Some("fingerprint"), _) => NameField::Fingerprint,
            (Some(_), at) => {
                let at = at.unwrap_or(&entry);
                return Err(at
                    .error("name is the field of the certificate: commonName, email, subject or fingerprint")
                    .into());
            }
        };
        let users = match entry.get("users") {
            Some(value) => {
                let users = users_of(ctx, Some(value), &entry)?;
                let principal = |user: &User| Principal {
                    name: user.name.clone(),
                    roles: user.roles.clone(),
                    scheme: "Certificate".into(),
                };
                Some(users.users().iter().map(|user| (user.name.clone(), principal(user))).collect())
            }
            None => None,
        };
        if !ctx.asks_client_certificates() {
            return Err(entry
                .error("SslAuth needs a listener with clientCa: the authorities of the clients")
                .into());
        }
        Ok(Self { name, users })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.any("/", move |request| {
            let outcome = self.authenticate(request);
            async move { outcome }
        })?;
        Ok(())
    }
}

impl SslAuth {
    /// A request without a certificate, or whose user is not in `users`, goes on, to the next plugins
    fn authenticate(&self, mut request: Request) -> Outcome {
        let Some(certificate) = request.peer_certificate() else { return Outcome::Next(request) };
        let name = match self.name {
            NameField::CommonName => &certificate.common_name,
            NameField::Email => certificate.emails.first().map_or("", String::as_str),
            NameField::Subject => &certificate.subject,
            NameField::Fingerprint => &certificate.fingerprint,
        };
        let principal = match (&self.users, name) {
            (_, "") => None,
            (Some(users), name) => users.get(name).cloned(),
            (None, name) => {
                Some(Principal { name: name.into(), roles: Vec::new(), scheme: "Certificate".into() })
            }
        };
        if let Some(principal) = principal {
            request.set_principal(principal);
        }
        Outcome::Next(request)
    }
}

#[cfg(test)]
mod tests {
    use base64::engine::general_purpose::STANDARD;
    use nodenative_core::table::parse_csv;

    use super::*;

    #[test]
    fn hashes_of_the_cpp_version() {
        // echo "s3cret pass" | engine_sample --hash-password, of the C++ nodenative
        let hash = "$pbkdf2-sha256$600000$oynhR/Hc6EzyxvdDAnHJ9A$pIjcsvSSe/49kXjI2L9tAN2VnTLDjPqyCT5yeWwPkIs";
        assert!(verify_password(hash, b"s3cret pass"));
        assert!(!verify_password(hash, b"s3cret pas"));
    }

    #[test]
    fn hashes() {
        let hash = hash_password(b"pw", 3);
        let parts: Vec<&str> = hash.split('$').collect();
        assert_eq!(parts[..3], ["", "pbkdf2-sha256", "3"]);
        assert_eq!(
            (BASE64.decode(parts[3]).unwrap().len(), BASE64.decode(parts[4]).unwrap().len()),
            (16, 32)
        );
        assert!(!hash.contains('='), "without padding");
        assert_ne!(hash, hash_password(b"pw", 3), "a salt of its own");
        assert!(verify_password(&hash, b"pw"));
        // With padding too, as C++ reads them
        let padded = format!(
            "$pbkdf2-sha256$3${}${}",
            STANDARD.encode(BASE64.decode(parts[3]).unwrap()),
            STANDARD.encode(BASE64.decode(parts[4]).unwrap())
        );
        assert!(verify_password(&padded, b"pw"));
        let (salt, expected) = (parts[3], parts[4]);
        // Hashes of 64 bytes, and of 65
        let derive = |size: usize| {
            let mut hash = vec![0; size];
            let salt = BASE64.decode(salt).unwrap();
            pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA256, NonZeroU32::new(3).unwrap(), &salt, b"pw", &mut hash);
            STANDARD_NO_PAD.encode(hash)
        };
        assert!(verify_password(&format!("$pbkdf2-sha256$3${salt}${}", derive(64)), b"pw"));
        let long = derive(65);
        for wrong in [
            String::new(),
            format!("$pbkdf2-sha1$3${salt}${expected}"),
            format!("$pbkdf2-sha256$3${salt}"),
            format!("$pbkdf2-sha256$0${salt}${expected}"),
            format!("$pbkdf2-sha256$x${salt}${expected}"),
            format!("$pbkdf2-sha256$+3${salt}${expected}"),
            format!("$pbkdf2-sha256$2147483648${salt}${expected}"),
            format!("$pbkdf2-sha256$3$!${expected}"),
            format!("$pbkdf2-sha256$3${salt}$!"),
            format!("$pbkdf2-sha256$3${salt}$"),
            format!("$pbkdf2-sha256$3${salt}${long}"),
            format!("$pbkdf2-sha256$4${salt}${expected}"),
        ] {
            assert!(!verify_password(&wrong, b"pw"), "{wrong}");
        }
    }

    #[test]
    #[should_panic(expected = "PBKDF2 needs from 1 to 2^31 - 1 iterations")]
    fn no_iterations() {
        hash_password(b"pw", 0);
    }

    #[test]
    fn users_of_a_table() {
        let table =
            parse_csv("staff", "name,roles,password\nalice,\"admin, trader\",h\n,x,y\nbob,,\n", b',', "s")
                .unwrap();
        let users = Users::from_table(&table).unwrap();
        assert_eq!(users.users().len(), 2, "a row without a name is skipped");
        let alice = users.find("alice").unwrap();
        assert_eq!(
            (alice.roles.clone(), alice.password_hash.as_deref()),
            (vec!["admin".into(), "trader".into()], Some("h"))
        );
        let bob = users.find("bob").unwrap();
        assert_eq!((bob.roles.len(), bob.password_hash.as_deref()), (0, None));
        assert!(users.find("carol").is_none());
        // Only a name
        let table = parse_csv("staff", "name\nalice\n", b',', "s").unwrap();
        assert_eq!(Users::from_table(&table).unwrap().find("alice").unwrap().password_hash, None);

        let error = |csv: &str| Users::from_table(&parse_csv("staff", csv, b',', "s").unwrap()).unwrap_err();
        assert_eq!(error("user\nalice\n"), "the table staff of users has no column name");
        assert_eq!(error("name\nalice\nalice\n"), "the table staff has the user alice twice");
    }

    #[test]
    fn the_cache_is_bounded() {
        let auth = |secret| BasicAuth {
            challenge: HeaderValue::from_static("Basic"),
            secret: [secret; 32],
            users: HashMap::new(),
            any_hash: String::new(),
            cache: Mutex::default(),
        };
        let (one, two) = (auth(1), auth(2));
        assert_ne!(one.key(b"a:b"), one.key(b"a:c"));
        assert_ne!(one.key(b"a:b"), two.key(b"a:b"), "keyed by the secret");
        let principal = Principal { name: "a".into(), roles: Vec::new(), scheme: "Basic".into() };
        let user = Arc::new(KnownUser { principal, password_hash: String::new() });
        for n in 0..MAX_CACHED as u32 {
            one.remember(one.key(&n.to_le_bytes()), user.clone());
        }
        assert_eq!(one.cache.lock().len(), MAX_CACHED);
        one.remember(one.key(b"one more"), user);
        assert_eq!(one.cache.lock().len(), 1, "emptied when full");
    }

    #[test]
    fn tokens() {
        // engine_sample --new-token, of the C++ nodenative
        assert_eq!(
            token_hash("l_ax8Ua8-hog-qeSd72pYt1g48yT-P5isGr6uIMv2cc"),
            "235c4be62ada13ad1c12c033ad6da99a7957201a81f96621f0890b7c3b0c7cdd"
        );
        let token = new_token();
        assert_eq!(token.len(), 43);
        assert!(token.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'), "{token}");
        assert_eq!(URL_SAFE_NO_PAD.decode(&token).unwrap().len(), 32);
        assert_ne!(token, new_token());

        let hash = token_hash("abc");
        let bytes = sha256_of_hex(&hash).unwrap();
        assert_eq!(bytes.as_slice(), digest::digest(&digest::SHA256, b"abc").as_ref());
        assert_eq!(sha256_of_hex(&hash.to_uppercase()), Some(bytes));
        for wrong in
            [&hash[1..], &format!("{hash}0"), &format!("+{}", &hash[1..]), &format!("g{}", &hash[1..])]
        {
            assert_eq!(sha256_of_hex(wrong), None, "{wrong}");
        }
        assert_eq!(sha256_of_hex(&format!("é{}", &hash[2..])), None);
        assert_eq!(sha256_of_hex(""), None);
    }

    #[test]
    fn texts() {
        assert_eq!(split_roles(" admin,trader\tdesk, ,"), ["admin", "trader", "desk"]);
        assert_eq!(credentials_of("Basic abc", "Basic"), Some("abc"));
        assert_eq!(credentials_of("bAsIc   abc", "Basic"), Some("abc"));
        assert_eq!(credentials_of("Basic ", "Basic"), None);
        assert_eq!(credentials_of("Basic", "Basic"), None);
        assert_eq!(credentials_of("Bearer abc", "Basic"), None);
        assert_eq!(credentials_of("Basicabc d", "Basic"), None);
        assert_eq!(quoted(r#"a "b" \c"#), r#""a \"b\" \\c""#);
    }
}
