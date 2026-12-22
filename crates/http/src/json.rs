//! What the JSON plugins share: their errors, the values of the requests, and the keys of their entries

use std::sync::Arc;

use http::StatusCode;
use nodenative_config::{Kind, Value};
use nodenative_core::SymbolStore;
use nodenative_core::text::write_json_string;
use nodenative_engine::NodeResult;

use crate::plugin::{NODE_KEYS, PluginContext};
use crate::request::{Request, Response, json};

/// `{"error":"..."}`
pub(crate) fn error(status: StatusCode, message: &str) -> Response {
    let mut body = String::from("{\"error\":");
    write_json_string(&mut body, message);
    body.push_str("}\n");
    json(status, body)
}

/// A parameter of the path of the request, decoded: `BRK%20B` is `BRK B`. As it is if an escape is wrong.
pub(crate) fn path_value(request: &Request, name: &str) -> String {
    let text = request.values().str(name).unwrap_or_default();
    percent_decode(text).unwrap_or_else(|| text.into())
}

/// A parameter of a query (`a=1&b=x%20y`), decoded, with `+` for a space: `None` without it
pub(crate) fn query_value(query: Option<&str>, name: &str) -> Option<String> {
    let decode = |text: &str| {
        let text = text.replace('+', " ");
        percent_decode(&text).unwrap_or(text)
    };
    query?.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        (decode(key) == name).then(|| decode(value))
    })
}

/// A text with its `%XX` decoded, `None` if an escape is wrong or the bytes are not UTF-8
pub(crate) fn percent_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = bytes.get(i + 1..i + 3).filter(|hex| hex.iter().all(u8::is_ascii_hexdigit))?;
            decoded.push(u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?);
            i += 3;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(decoded).ok()
}

/// The items of a list, or the value alone: `symbols: main` or `symbols: [main, test.Stock]`
pub(crate) fn one_or_many(value: &Value) -> &[Value] {
    match &value.kind {
        Kind::List(items) => items,
        _ => std::slice::from_ref(value),
    }
}

/// The entry of a plugin, whose keys are those of the node and `keys`
pub(crate) fn entry(ctx: &mut PluginContext<'_, '_>, plugin: &str, keys: &[&str]) -> NodeResult<Value> {
    let entry = ctx.entry().clone();
    if let Kind::Map(entries) = &entry.kind
        && let Some(unknown) =
            entries.iter().find(|e| ![&NODE_KEYS[..], keys].concat().contains(&e.key.as_str()))
    {
        let known = [&NODE_KEYS[..], keys].concat().join(", ");
        return Err(unknown
            .value
            .error(format!("unknown key {} in a plugin {plugin}: {known}", unknown.key))
            .into());
    }
    Ok(entry)
}

/// The table of a symbol type of the entry, by its name
pub(crate) fn symbol_store(ctx: &mut PluginContext<'_, '_>, value: &Value) -> NodeResult<Arc<SymbolStore>> {
    let name: String = value.to()?;
    ctx.node().symbol_store(&name).map_err(|e| value.error(e.to_string()).into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoded() {
        assert_eq!(percent_decode("/a%20b.txt").as_deref(), Some("/a b.txt"));
        assert_eq!(percent_decode("/%2e%2E/x").as_deref(), Some("/../x"));
        assert_eq!(percent_decode("/%C3%A9").as_deref(), Some("/é"));
        assert_eq!(percent_decode("/%zz"), None);
        assert_eq!(percent_decode("/%2"), None);
        assert_eq!(percent_decode("/%ff"), None);
        // from_str_radix takes a sign
        assert_eq!(percent_decode("/%+f"), None);
    }

    #[test]
    fn queries() {
        let query = Some("from=2&limit=10&name=BRK+B%2Fx&empty&a%20b=c");
        assert_eq!(query_value(query, "from").as_deref(), Some("2"));
        assert_eq!(query_value(query, "limit").as_deref(), Some("10"));
        assert_eq!(query_value(query, "name").as_deref(), Some("BRK B/x"));
        assert_eq!(query_value(query, "empty").as_deref(), Some(""));
        assert_eq!(query_value(query, "a b").as_deref(), Some("c"));
        assert_eq!(query_value(query, "nope"), None);
        assert_eq!(query_value(None, "from"), None);
        assert_eq!(query_value(Some("x=%zz"), "x").as_deref(), Some("%zz"));
    }
}
