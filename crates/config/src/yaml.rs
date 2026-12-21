use std::collections::HashMap;
use std::sync::Arc;

use saphyr_parser::{Event, Marker, Parser, ScalarStyle, ScanError, Span, Tag};

use crate::value::insert;
use crate::{ConfigError, Entry, Kind, Location, Value, scalar};

/// Reads a config in YAML 1.2, one document. Quoted values are texts.
pub fn parse_yaml(text: &str, file: &str) -> Result<Value, ConfigError> {
    let mut reader =
        Reader { parser: Parser::new_from_str(text), file: file.into(), anchors: HashMap::new() };
    let mut root = None;
    loop {
        let (event, span) = reader.next()?;
        match event {
            Event::StreamEnd => break,
            Event::Nothing | Event::StreamStart | Event::DocumentStart(_) | Event::DocumentEnd => {}
            _ if root.is_some() => {
                return Err(ConfigError::new("a config is one document").or_at(Some(&reader.at(span.start))));
            }
            event => root = Some(reader.value(event, span)?),
        }
    }
    Ok(root.unwrap_or_else(|| Value::new(Kind::Null, Some(Location::file(file)))))
}

struct Reader<'a> {
    parser: Parser<'a, saphyr_parser::StrInput<'a>>,
    file: Arc<str>,
    /// `&name` values, for `*name`
    anchors: HashMap<usize, Value>,
}

fn is_text(style: ScalarStyle, tag: Option<&Tag>) -> bool {
    style != ScalarStyle::Plain || tag.is_some_and(|tag| tag.is_yaml_core_schema() && tag.suffix == "str")
}

impl<'a> Reader<'a> {
    fn at(&self, mark: Marker) -> Location {
        Location { file: self.file.clone(), line: mark.line() as u32, column: mark.col() as u32 + 1 }
    }

    fn next(&mut self) -> Result<(Event<'a>, Span), ConfigError> {
        let error = |this: &Self, e: ScanError| ConfigError::new(e.info()).or_at(Some(&this.at(*e.marker())));
        match self.parser.next_event() {
            Some(event) => event.map_err(|e| error(self, e)),
            None => Ok((Event::StreamEnd, Span::default())),
        }
    }

    /// The value that starts with this event
    fn value(&mut self, event: Event<'a>, span: Span) -> Result<Value, ConfigError> {
        let location = self.at(span.start);
        let (kind, anchor) = match event {
            Event::Scalar(text, style, anchor, tag) => {
                let kind = if is_text(style, tag.as_deref()) {
                    Kind::String(text.into_owned())
                } else {
                    scalar(&text).map_err(|e| e.or_at(Some(&location)))?
                };
                (kind, anchor)
            }
            Event::SequenceStart(anchor, _) => {
                let mut items = Vec::new();
                loop {
                    match self.next()? {
                        (Event::SequenceEnd, _) => break,
                        (event, span) => items.push(self.value(event, span)?),
                    }
                }
                (Kind::List(items), anchor)
            }
            Event::MappingStart(anchor, _) => {
                let mut entries = Vec::new();
                loop {
                    let (event, span) = self.next()?;
                    let key_location = self.at(span.start);
                    let key = match event {
                        Event::MappingEnd => break,
                        Event::Scalar(text, ..) => text.into_owned(),
                        _ => return Err(ConfigError::new("a key is a text").or_at(Some(&key_location))),
                    };
                    let (event, span) = self.next()?;
                    let value = self.value(event, span)?;
                    insert(&mut entries, Entry { key, key_location: Some(key_location), value })?;
                }
                (Kind::Map(entries), anchor)
            }
            Event::Alias(id) => {
                let known = self.anchors.get(&id).cloned();
                return known.ok_or_else(|| ConfigError::new("unknown alias").or_at(Some(&location)));
            }
            _ => return Err(ConfigError::new("expected a value").or_at(Some(&location))),
        };
        let value = Value::new(kind, Some(location));
        if anchor != 0 {
            self.anchors.insert(anchor, value.clone());
        }
        Ok(value)
    }
}
