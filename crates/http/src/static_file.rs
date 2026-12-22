//! The plugin StaticFile: the files of a folder, e.g. the build of a single page application (SPA). The same as the C++
//! nodenative's (`src/engine/HttpStaticFile.cpp`).

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use foldhash::fast::RandomState;
use http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use nodenative_config::{ConfigError, Value, duration};
use nodenative_engine::NodeResult;
use serde::Deserialize;

use crate::plugin::{HttpPlugin, PluginContext};
use crate::request::{Body, Outcome, Request, Response, body};
use crate::routes::Routes;

/// The keys of an entry
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Params {
    root: Option<String>,
    #[serde(default = "index_html")]
    index: String,
    #[serde(default)]
    spa: bool,
    #[serde(default, deserialize_with = "optional_duration")]
    cache: Option<Duration>,
    #[serde(default = "max_size")]
    max_size: u64,
}

fn index_html() -> String {
    "index.html".into()
}

fn max_size() -> u64 {
    256 << 20
}

fn optional_duration<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Duration>, D::Error> {
    duration::deserialize(deserializer).map(Some)
}

/// A file, ready to send: its bytes are shared by the responses
#[derive(Debug)]
struct File {
    plain: Variant,
    /// `app.js.br` and `app.js.gz` next to `app.js`
    codings: Vec<Variant>,
}

/// The file or one of its codings, with the headers of its responses, made once
#[derive(Debug)]
struct Variant {
    content: Bytes,
    /// The name of its coding in `Accept-Encoding`; empty for the file itself
    coding: &'static str,
    /// Its `ETag`, to find in `If-None-Match`
    etag: String,
    /// `ETag`, `Cache-Control`, and with codings `Vary` and `Content-Encoding`: those of a 304
    not_modified: HeaderMap,
    /// Those and `Content-Type`: those of a 200
    headers: HeaderMap,
}

/// What the variants of a file share
struct Common {
    cache_control: HeaderValue,
    content_type: HeaderValue,
    /// The file has codings: its responses vary with `Accept-Encoding`
    vary: bool,
}

impl Variant {
    /// `coding`: its name in `Accept-Encoding` and the suffix of its file; `None` for the file itself
    fn new(content: &Bytes, coding: Option<(&'static str, &str)>, common: &Common) -> Self {
        let (name, suffix) = coding.unwrap_or(("", ""));
        let etag = etag(content, suffix);
        let mut not_modified = HeaderMap::with_capacity(4);
        not_modified.insert(header::ETAG, HeaderValue::from_str(&etag).expect("hexadecimal and a suffix"));
        not_modified.insert(header::CACHE_CONTROL, common.cache_control.clone());
        if common.vary {
            not_modified.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
        }
        if !name.is_empty() {
            not_modified.insert(header::CONTENT_ENCODING, HeaderValue::from_static(name));
        }
        let mut headers = not_modified.clone();
        headers.insert(header::CONTENT_TYPE, common.content_type.clone());
        Self { content: content.clone(), coding: name, etag, not_modified, headers }
    }
}

/// Serves the files of a folder, read once when the node is created: a request never waits for the disk.
///
/// | Key | Default | |
/// |---|---|---|
/// | `root` | | The folder, relative to the config file |
/// | `index` | `index.html` | The file of a folder |
/// | `spa` | `false` | A page request (`Accept: text/html`) of a path without file and without `.` in its last segment gets the root's index |
/// | `cache` | | The `max-age` of the files but the indexes; without it, `no-cache` |
/// | `maxSize` | 256 MiB | Of all the files |
///
/// Each file has an `ETag`, and `If-None-Match` gets 304. `app.js.br` or `app.js.gz` next to `app.js` is sent instead of
/// it to the clients that accept it. A request path is percent-decoded and looked up in the files read: `..` or a link
/// can't reach other files. A method other than GET and HEAD, or a path without file, goes to the next plugins.
#[derive(Debug)]
pub struct StaticFile {
    files: HashMap<String, File, RandomState>,
    index: String,
    spa: bool,
}

impl HttpPlugin for StaticFile {
    fn new(ctx: &mut PluginContext<'_, '_>) -> NodeResult<Self> {
        let params: Params = ctx.params()?;
        let entry = ctx.entry();
        let Some(root_value) = entry.get("root").filter(|_| params.root.is_some()) else {
            return Err(entry.error("a StaticFile needs root: the folder of the files").into());
        };
        let root = root_value.path()?;
        if !root.is_dir() {
            return Err(root_value.error(format!("no folder {}", root.display())).into());
        }
        let mut contents = HashMap::new();
        let mut total = 0;
        read_folder(&root, &root, &mut contents, &mut total, params.max_size, root_value)?;
        let cache = match params.cache {
            Some(cache) => HeaderValue::from_str(&format!("public, max-age={}", cache.as_secs()))?,
            None => HeaderValue::from_static("no-cache"),
        };
        let mut files = HashMap::with_capacity_and_hasher(contents.len(), RandomState::default());
        for (path, content) in &contents {
            let codings: Vec<_> = [(".br", "br"), (".gz", "gzip")]
                .into_iter()
                .filter_map(|(suffix, name)| Some((contents.get(&format!("{path}{suffix}"))?, name, suffix)))
                .collect();
            let is_index =
                path.strip_suffix(params.index.as_str()).is_some_and(|folder| folder.ends_with('/'));
            let common = Common {
                cache_control: if is_index { HeaderValue::from_static("no-cache") } else { cache.clone() },
                content_type: HeaderValue::from_static(content_type(path)),
                vary: !codings.is_empty(),
            };
            let file = File {
                plain: Variant::new(content, None, &common),
                codings: codings
                    .into_iter()
                    .map(|(compressed, name, suffix)| Variant::new(compressed, Some((name, suffix)), &common))
                    .collect(),
            };
            files.insert(path.clone(), file);
        }
        if params.spa && !files.contains_key(&format!("/{}", params.index)) {
            let error = format!("spa: true needs {} in {}", params.index, root.display());
            return Err(entry.error(error).into());
        }
        tracing::info!("StaticFile {}: {} files, {total} bytes", root.display(), files.len());
        Ok(Self { files, index: params.index, spa: params.spa })
    }

    fn routes(self: Arc<Self>, routes: &mut Routes) -> NodeResult {
        routes.any("/", move |request: Request| {
            let response = self.respond(&request);
            async move {
                match response {
                    Some(response) => Outcome::Respond(response),
                    None => Outcome::Next(request),
                }
            }
        })?;
        Ok(())
    }
}

impl StaticFile {
    /// The response to a request, `None` for the next plugins
    fn respond(&self, request: &Request) -> Option<Response> {
        if request.method() != Method::GET && request.method() != Method::HEAD {
            return None;
        }
        let page = request.header(header::ACCEPT).is_some_and(|accept| accept.contains("text/html"));
        let file = match request.path().contains('%') {
            true => self.resolve(&percent_decode(request.path())?, page),
            false => self.resolve(request.path(), page),
        }?;
        let variant = if file.codings.is_empty() {
            &file.plain
        } else {
            let accepted = request.header(header::ACCEPT_ENCODING).unwrap_or("");
            file.codings.iter().find(|coding| accepts(accepted, coding.coding)).unwrap_or(&file.plain)
        };
        let response =
            if request.header(header::IF_NONE_MATCH).is_some_and(|tags| tags.contains(&variant.etag)) {
                let mut response = Response::new(Body::empty());
                *response.status_mut() = StatusCode::NOT_MODIFIED;
                *response.headers_mut() = variant.not_modified.clone();
                response
            } else {
                let mut response = Response::new(body(variant.content.clone())); // shares the bytes
                *response.headers_mut() = variant.headers.clone();
                response
            };
        Some(response)
    }

    /// The file of a decoded path. `page`: the request is for a page (it accepts text/html).
    fn resolve(&self, path: &str, page: bool) -> Option<&File> {
        if path.ends_with('/') {
            return self.files.get(&format!("{path}{}", self.index)); // a folder: its index
        }
        if let Some(file) = self.files.get(path) {
            return Some(file);
        }
        if let Some(index) = self.files.get(&format!("{path}/{}", self.index)) {
            return Some(index);
        }
        let last = path.rsplit('/').next().unwrap_or(path);
        if self.spa && page && !last.contains('.') {
            return self.files.get(&format!("/{}", self.index)); // a route of the application
        }
        None
    }
}

/// Reads the files of a folder and of the folders in it, by their path from the root: `/docs/index.html`. A link to a
/// file is read; a link to a folder is not followed.
fn read_folder(
    root: &Path,
    folder: &Path,
    files: &mut HashMap<String, Bytes>,
    total: &mut u64,
    max_size: u64,
    at: &Value,
) -> Result<(), ConfigError> {
    let cannot = |path: &Path, e: std::io::Error| at.error(format!("cannot read {}: {e}", path.display()));
    for entry in std::fs::read_dir(folder).map_err(|e| cannot(folder, e))? {
        let entry = entry.map_err(|e| cannot(folder, e))?;
        let path = entry.path();
        let kind = entry.file_type().map_err(|e| cannot(&path, e))?;
        if kind.is_dir() {
            read_folder(root, &path, files, total, max_size, at)?;
            continue;
        }
        if !std::fs::metadata(&path).is_ok_and(|metadata| metadata.is_file()) {
            continue; // a link to a folder, or to nothing
        }
        let content = std::fs::read(&path).map_err(|e| cannot(&path, e))?;
        *total += content.len() as u64;
        if *total > max_size {
            let error = format!("the files of {} are larger than maxSize, {max_size} bytes", root.display());
            return Err(at.error(error));
        }
        let relative = path.strip_prefix(root).expect("under the root");
        let Some(relative) = relative.to_str() else {
            return Err(at.error(format!("{}: the name is not UTF-8", path.display())));
        };
        files.insert(format!("/{}", relative.replace(std::path::MAIN_SEPARATOR, "/")), Bytes::from(content));
    }
    Ok(())
}

/// The type of a file, by its extension
fn content_type(path: &str) -> &'static str {
    const TYPES: [(&str, &str); 28] = [
        ("html", "text/html; charset=utf-8"),
        ("htm", "text/html; charset=utf-8"),
        ("js", "text/javascript; charset=utf-8"),
        ("mjs", "text/javascript; charset=utf-8"),
        ("css", "text/css; charset=utf-8"),
        ("json", "application/json"),
        ("map", "application/json"),
        ("webmanifest", "application/manifest+json"),
        ("txt", "text/plain; charset=utf-8"),
        ("csv", "text/csv; charset=utf-8"),
        ("xml", "application/xml"),
        ("svg", "image/svg+xml"),
        ("png", "image/png"),
        ("jpg", "image/jpeg"),
        ("jpeg", "image/jpeg"),
        ("gif", "image/gif"),
        ("webp", "image/webp"),
        ("avif", "image/avif"),
        ("ico", "image/x-icon"),
        ("woff", "font/woff"),
        ("woff2", "font/woff2"),
        ("ttf", "font/ttf"),
        ("otf", "font/otf"),
        ("wasm", "application/wasm"),
        ("pdf", "application/pdf"),
        ("mp4", "video/mp4"),
        ("webm", "video/webm"),
        ("mp3", "audio/mpeg"),
    ];
    let name = path.rsplit('/').next().unwrap_or(path);
    let Some((_, extension)) = name.rsplit_once('.') else { return "application/octet-stream" };
    let known = TYPES.iter().find(|(known, _)| known.eq_ignore_ascii_case(extension));
    known.map_or("application/octet-stream", |(_, content_type)| content_type)
}

/// A strong validator of a content: FNV-1a of 64 bits, in hexadecimal and quotes, with the suffix of its coding
fn etag(content: &[u8], suffix: &str) -> String {
    let hash = content
        .iter()
        .fold(0xcbf2_9ce4_8422_2325_u64, |hash, &c| (hash ^ u64::from(c)).wrapping_mul(0x100_0000_01b3));
    format!("\"{hash:016x}{suffix}\"")
}

/// The client accepts a content coding: it is in `Accept-Encoding`, or `*` is, without `q=0`
fn accepts(accept_encoding: &str, coding: &str) -> bool {
    accept_encoding.split(',').any(|item| {
        let (name, parameters) = item.split_once(';').unwrap_or((item, ""));
        let name = name.trim();
        if name != coding && name != "*" {
            return false;
        }
        match parameters.find("q=") {
            // q=0, q=0.0, q=0.000: refused
            Some(q) => {
                let weight = &parameters[q + 2..];
                !(weight.starts_with('0') && !weight.contains(|c: char| ('1'..='9').contains(&c)))
            }
            None => true,
        }
    })
}

/// A path with its `%XX` decoded, `None` if an escape is wrong or the bytes are not UTF-8
fn percent_decode(path: &str) -> Option<String> {
    let bytes = path.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
            decoded.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(decoded).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_types() {
        assert_eq!(content_type("/a/app.JS"), "text/javascript; charset=utf-8");
        assert_eq!(content_type("/index.html"), "text/html; charset=utf-8");
        assert_eq!(content_type("/app.js.br"), "application/octet-stream");
        assert_eq!(content_type("/v1.0/README"), "application/octet-stream");
        assert_eq!(content_type("/.woff2"), "font/woff2");
    }

    #[test]
    fn etags() {
        // FNV-1a of 64 bits: the offset basis for nothing, and the published value of "a"
        assert_eq!(etag(b"", ""), "\"cbf29ce484222325\"");
        assert_eq!(etag(b"a", ".br"), "\"af63dc4c8601ec8c.br\"");
    }

    #[test]
    fn accepted_codings() {
        assert!(accepts("gzip, br", "br"));
        assert!(accepts(" br ;q=0.5", "br"));
        assert!(accepts("*", "gzip"));
        assert!(!accepts("br;q=0, gzip", "br"));
        assert!(!accepts("br;q=0.000", "br"));
        assert!(accepts("br;q=0.001", "br"));
        assert!(!accepts("gzip", "br"));
        assert!(!accepts("", "br"));
        assert!(!accepts("brotli", "br"));
    }

    #[test]
    fn decoded_paths() {
        assert_eq!(percent_decode("/a%20b.txt").as_deref(), Some("/a b.txt"));
        assert_eq!(percent_decode("/%2e%2E/x").as_deref(), Some("/../x"));
        assert_eq!(percent_decode("/%C3%A9").as_deref(), Some("/é"));
        assert_eq!(percent_decode("/%zz"), None);
        assert_eq!(percent_decode("/%2"), None);
        assert_eq!(percent_decode("/%ff"), None);
    }
}
