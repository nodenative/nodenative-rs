//! Templates of URI paths: text with parameters, matched against the path of a request. The same templates as the C++
//! nodenative (`native/UriTemplate.hpp`).
//!
//! ```
//! use nodenative_http::{End, UriTemplate, UriValue};
//!
//! let users = UriTemplate::new("/users/{id}/roles").unwrap();
//! let mut values = UriValue::default();
//! assert_eq!(users.extract("/users/42/roles", End::Whole, &mut values), Some(15));
//! assert_eq!(values.str("id"), Some("42"));
//! assert_eq!(users.matches("/users/42/roles/admin", End::Segments), Some(15));
//! ```

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use regex::Regex;

/// What `{name}` and `:name` match: one segment
const SEGMENT: &str = "[^/]+";

/// A template that can't be used: its text, and why
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("URI template \"{template}\": {reason}")]
pub struct UriTemplateError {
    template: String,
    reason: String,
}

impl UriTemplateError {
    fn new(template: &str, reason: impl Into<String>) -> Self {
        Self { template: template.into(), reason: reason.into() }
    }
}

/// What a match must cover of the path
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// The whole path
    Whole,
    /// A beginning of the path
    Prefix,
    /// A beginning that ends at the end of the path, before a `/`, or after one: `/api` matches `/api/x`, not `/apix`
    Segments,
}

/// A template of URI paths: text with parameters.
///
/// - `/users/{id}` or `/users/:id` (`:` at the start or after `/`): `id` matches one segment, `[^/]+`
/// - `/flights/{leg:Leg}`: `leg` matches the format `Leg` of [`UriFormats`], whose own parameters become the children
///   of the value of `leg`
///
/// The text is a regular expression without capturing groups: `(?:a|b)` is allowed, `(a|b)` is an error.
///
/// A template of text and `{name}` or `:name` parameters is matched without a regular expression, in one pass; `.`
/// still matches any character there, as in a regular expression. The others use a regular expression.
#[derive(Clone)]
pub struct UriTemplate {
    text: String,
    match_pattern: String,
    extract_pattern: String,
    params: Vec<String>,
    /// By parameter: the template of its format, `None` for `{name}` and `:name`
    formats: Vec<Option<Arc<UriTemplate>>>,
    kind: Matcher,
}

/// How a template matches
#[derive(Clone)]
enum Matcher {
    /// Only its text
    Literal,
    /// Text and parameters of one segment, in one pass
    Simple {
        parts: Vec<Part>,
        /// The text before the first parameter or `.`, which every match starts with
        prefix: String,
        /// Of the shortest path it matches
        min_length: usize,
    },
    /// A regular expression with a group for each parameter, in the order of the template and of their formats:
    /// anchored at the start of the path, and at both ends
    Regex { start: Regex, whole: Regex },
}

/// A part of a simple template
#[derive(Clone, Debug)]
enum Part {
    /// Matched as it is, `.` matching any character
    Text(String),
    /// The index of a parameter
    Param(usize),
}

impl UriTemplate {
    /// A template without formats. Fails for a capturing group, a parameter twice, a format, or a wrong regular
    /// expression.
    pub fn new(text: &str) -> Result<Self, UriTemplateError> {
        Self::with_formats(text, &UriFormats::default())
    }

    /// A template whose parameters may have the formats of `formats`: `{leg:Leg}`
    pub fn with_formats(text: &str, formats: &UriFormats) -> Result<Self, UriTemplateError> {
        if has_capturing_group(text) {
            return Err(UriTemplateError::new(text, "a capturing group: use (?:...)"));
        }
        let mut template = Self {
            text: text.into(),
            match_pattern: String::new(),
            extract_pattern: String::new(),
            params: Vec::new(),
            formats: Vec::new(),
            kind: Matcher::Literal,
        };
        let mut parts = Vec::new();
        let (mut simple, mut regex_text, mut dot) = (true, false, false);
        let mut literal = String::new(); // since the last parameter
        let bytes = text.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            let Some((name, format, next)) = parameter(text, i) else {
                regex_text |= b"\\^$|?*+()[]{}".contains(&bytes[i]);
                dot |= bytes[i] == b'.';
                let length = text[i..].chars().next().map_or(1, char::len_utf8);
                literal.push_str(&text[i..i + length]);
                i += length;
                continue;
            };
            if template.params.iter().any(|other| other == name) {
                return Err(UriTemplateError::new(text, format!("the parameter {name} twice")));
            }
            template.add_text(&mut parts, &mut literal);
            template.params.push(name.into());
            match format {
                None => {
                    template.match_pattern.push_str(SEGMENT);
                    template.extract_pattern.push_str(&format!("({SEGMENT})"));
                    parts.push(Part::Param(template.params.len() - 1));
                    template.formats.push(None);
                }
                Some(format) => {
                    let found = formats
                        .get(format)
                        .ok_or_else(|| UriTemplateError::new(text, format!("no format {format}")))?;
                    template.match_pattern.push_str(&found.match_pattern);
                    template.extract_pattern.push_str(&format!("({})", found.extract_pattern));
                    template.formats.push(Some(found.clone()));
                    simple = false;
                }
            }
            i = next;
        }
        template.add_text(&mut parts, &mut literal);
        template.kind = if template.params.is_empty() && !regex_text && !dot {
            Matcher::Literal
        } else if simple && !regex_text {
            let mut prefix = String::new();
            for part in &parts {
                let Part::Text(text) = part else { break };
                let before_dot = text.split('.').next().unwrap_or("");
                prefix.push_str(before_dot);
                if before_dot.len() < text.len() {
                    break;
                }
            }
            let min_length =
                parts.iter().map(|part| if let Part::Text(text) = part { text.len() } else { 1 }).sum();
            Matcher::Simple { parts, prefix, min_length }
        } else {
            let regex = |anchors: (&str, &str)| {
                Regex::new(&format!("{}(?:{}){}", anchors.0, template.extract_pattern, anchors.1))
                    .map_err(|e| UriTemplateError::new(text, e.to_string()))
            };
            Matcher::Regex { start: regex(("^", ""))?, whole: regex(("^", "$"))? }
        };
        Ok(template)
    }

    fn add_text(&mut self, parts: &mut Vec<Part>, literal: &mut String) {
        self.match_pattern.push_str(literal);
        self.extract_pattern.push_str(literal);
        if !literal.is_empty() {
            parts.push(Part::Text(std::mem::take(literal)));
        }
    }

    /// The template as given
    pub fn text(&self) -> &str {
        &self.text
    }

    /// The regular expression of the template, without anchors and without groups
    pub fn pattern(&self) -> &str {
        &self.match_pattern
    }

    /// The regular expression of the template, without anchors, with a group for each parameter, in the order of the
    /// template and, inside a format, of the format's parameters
    pub fn extract_pattern(&self) -> &str {
        &self.extract_pattern
    }

    /// The parameter names, in the order of the template
    pub fn params(&self) -> &[String] {
        &self.params
    }

    /// Without parameters and regular expression: it matches only its text
    pub fn is_literal(&self) -> bool {
        matches!(self.kind, Matcher::Literal)
    }

    /// Matched without a regular expression: only text and `{name}` or `:name` parameters
    pub fn is_simple(&self) -> bool {
        matches!(self.kind, Matcher::Literal | Matcher::Simple { .. })
    }

    /// The length of the part of `path` the template matches from its start, if it does. No allocation for a simple
    /// template.
    pub fn matches(&self, path: &str, end: End) -> Option<usize> {
        match &self.kind {
            Matcher::Literal => self.literal(path, end),
            Matcher::Simple { parts, prefix, min_length } => {
                if path.len() < *min_length || !path.starts_with(prefix.as_str()) {
                    return None;
                }
                match_parts(parts, path, 0, end, &mut [])
            }
            Matcher::Regex { start, whole } => {
                let found = if end == End::Whole { whole.find(path) } else { start.find(path) }?;
                ends_well(path.as_bytes(), found.end(), end).then_some(found.end())
            }
        }
    }

    /// The same as [`matches`](Self::matches), and the values of the parameters: `values` gets the matched text, and a
    /// child for each parameter, replacing a child of the same name; the child of a parameter with a format has a
    /// child for each parameter of the format.
    pub fn extract(&self, path: &str, end: End, values: &mut UriValue) -> Option<usize> {
        match &self.kind {
            Matcher::Literal => {
                let length = self.literal(path, end)?;
                values.text.replace_range(.., &path[..length]);
                Some(length)
            }
            Matcher::Simple { parts, prefix, min_length } => {
                if path.len() < *min_length || !path.starts_with(prefix.as_str()) {
                    return None;
                }
                let mut fixed = [(0, 0); 8];
                let mut more = Vec::new();
                let captures = if self.params.len() <= fixed.len() {
                    &mut fixed[..self.params.len()]
                } else {
                    more.resize(self.params.len(), (0, 0));
                    &mut more[..]
                };
                let length = match_parts(parts, path, 0, end, captures)?;
                values.text.replace_range(.., &path[..length]);
                for (name, &(from, to)) in self.params.iter().zip(captures.iter()) {
                    values.set(name, &path[from..to]).children.clear();
                }
                Some(length)
            }
            Matcher::Regex { start, whole } => {
                let found = if end == End::Whole { whole.captures(path) } else { start.captures(path) }?;
                let length = found.get(0).map_or(0, |all| all.end());
                if !ends_well(path.as_bytes(), length, end) {
                    return None;
                }
                values.text.replace_range(.., &path[..length]);
                let mut group = 1;
                self.save(values, &found, &mut group);
                Some(length)
            }
        }
    }

    /// The groups of a match, from `group` on, as the children of `values`: those of a format as the children of its
    /// parameter
    fn save(&self, values: &mut UriValue, found: &regex::Captures<'_>, group: &mut usize) {
        for (name, format) in self.params.iter().zip(&self.formats) {
            let child = values.set(name, found.get(*group).map_or("", |text| text.as_str()));
            *group += 1;
            match format {
                // The children the format sets are kept, with their memory: an extract doesn't allocate them again
                Some(format) => {
                    child.children.retain(|name, _| format.params.contains(name));
                    format.save(child, found, group);
                }
                None => child.children.clear(),
            }
        }
    }

    fn literal(&self, path: &str, end: End) -> Option<usize> {
        let length = self.text.len();
        (path.starts_with(self.text.as_str()) && ends_well(path.as_bytes(), length, end)).then_some(length)
    }
}

impl fmt::Debug for UriTemplate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UriTemplate({:?})", self.text)
    }
}

/// `{name}`, `{name:Format}` or `:name` (at the start or after `/`) at `i`: the name, the format, and where the text
/// goes on. `None` for text: `{2}` of a regular expression, `:1`.
fn parameter(text: &str, i: usize) -> Option<(&str, Option<&str>, usize)> {
    let bytes = text.as_bytes();
    let name_start = |at: usize| bytes.get(at).is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_');
    match bytes[i] {
        b'{' if name_start(i + 1) => {
            let close = i + 1 + text[i + 1..].find('}')?;
            let inside = &text[i + 1..close];
            Some(match inside.split_once(':') {
                Some((name, format)) => (name, Some(format), close + 1),
                None => (inside, None, close + 1),
            })
        }
        b':' if (i == 0 || bytes[i - 1] == b'/') && name_start(i + 1) => {
            let end = text[i + 1..].find('/').map_or(text.len(), |slash| i + 1 + slash);
            Some((&text[i + 1..end], None, end))
        }
        _ => None,
    }
}

/// Whether a regular expression has a capturing group: `(` not followed by `?`, outside `[...]` and not escaped
fn has_capturing_group(pattern: &str) -> bool {
    let bytes = pattern.as_bytes();
    let mut in_class = false; // in [...], where '(' is a character
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if c == b'\\' {
            i += 1; // an escaped character
        } else if in_class {
            in_class = c != b']';
        } else if c == b'[' {
            in_class = true;
            if bytes.get(i + 1) == Some(&b']') {
                i += 1; // "[]...]": the first ']' is a character
            }
        } else if c == b'(' && bytes.get(i + 1) != Some(&b'?') {
            return true;
        }
        i += 1;
    }
    false
}

/// The end of a match at `at` is allowed
fn ends_well(path: &[u8], at: usize, end: End) -> bool {
    match end {
        End::Whole => at == path.len(),
        End::Prefix => true,
        End::Segments => at == path.len() || path[at] == b'/' || (at > 0 && path[at - 1] == b'/'),
    }
}

/// Matches `parts` from `position` of `path`: the end of the match, and the byte range of each parameter in
/// `captures` (which may be empty: no captures). A parameter takes the most characters of its segment that let the
/// rest match, as `[^/]+` would, and a `.` of the text one character.
fn match_parts(
    parts: &[Part],
    path: &str,
    mut position: usize,
    end: End,
    captures: &mut [(usize, usize)],
) -> Option<usize> {
    let bytes = path.as_bytes();
    let mut next = 0;
    while let Some(Part::Text(text)) = parts.get(next) {
        for &t in text.as_bytes() {
            let &p = bytes.get(position)?;
            if t == b'.' {
                // A whole character: `path` is valid UTF-8, its first byte tells its length
                position += path[position..].chars().next().map_or(1, char::len_utf8);
            } else if t == p {
                position += 1;
            } else {
                return None;
            }
        }
        next += 1;
    }
    let Some(&Part::Param(param)) = parts.get(next) else {
        return ends_well(bytes, position, end).then_some(position);
    };
    let segment_end =
        bytes[position..].iter().position(|&c| c == b'/').map_or(bytes.len(), |at| position + at);
    // Only the whole segment can be followed by the end or by a '/'
    let whole_segment = match parts.get(next + 1) {
        None => true,
        Some(Part::Text(text)) => text.starts_with('/'),
        Some(Part::Param(_)) => false,
    };
    let shortest = if whole_segment { segment_end } else { position + 1 };
    for to in (shortest.max(position + 1)..=segment_end).rev() {
        if !path.is_char_boundary(to) {
            continue;
        }
        if let Some(matched) = match_parts(&parts[next + 1..], path, to, end, captures) {
            if let Some(capture) = captures.get_mut(param) {
                *capture = (position, to);
            }
            return Some(matched);
        }
    }
    None
}

/// Named formats of parameters, for [`UriTemplate::with_formats`]: `{leg:Leg}` matches the format `Leg`, a template
/// whose own parameters (which may have formats added before) become the children of the value of `leg`
#[derive(Clone, Debug, Default)]
pub struct UriFormats {
    formats: BTreeMap<String, Arc<UriTemplate>>,
}

impl UriFormats {
    /// Adds a format. Fails for a name that has one, or a template that can't be used.
    pub fn add(&mut self, name: &str, template: &str) -> Result<&mut Self, UriTemplateError> {
        if self.formats.contains_key(name) {
            return Err(UriTemplateError::new(template, format!("the format {name} exists already")));
        }
        let template = UriTemplate::with_formats(template, self)?;
        self.formats.insert(name.into(), Arc::new(template));
        Ok(self)
    }

    /// The template of a format
    pub fn get(&self, name: &str) -> Option<&Arc<UriTemplate>> {
        self.formats.get(name)
    }
}

/// What a template matched: its text, and a child for each parameter, which has a child for each parameter of its
/// format
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UriValue {
    text: String,
    children: BTreeMap<String, UriValue>,
}

impl UriValue {
    /// The matched text
    pub fn text(&self) -> &str {
        &self.text
    }

    /// The value of a parameter
    pub fn get(&self, name: &str) -> Option<&UriValue> {
        self.children.get(name)
    }

    /// The text of a parameter: `values.str("id")`
    pub fn str(&self, name: &str) -> Option<&str> {
        self.get(name).map(UriValue::text)
    }

    /// The parameters, by name
    pub fn children(&self) -> impl Iterator<Item = (&str, &UriValue)> {
        self.children.iter().map(|(name, value)| (name.as_str(), value))
    }

    /// How many parameters
    pub fn len(&self) -> usize {
        self.children.len()
    }

    /// Without parameters
    pub fn is_empty(&self) -> bool {
        self.children.is_empty()
    }

    /// Sets the text of a parameter, whose children stay: a value it had is replaced, and its memory kept
    fn set(&mut self, name: &str, text: &str) -> &mut UriValue {
        if !self.children.contains_key(name) {
            self.children.insert(name.into(), UriValue::default());
        }
        let child = self.children.get_mut(name).expect("inserted");
        child.text.replace_range(.., text);
        child
    }
}
