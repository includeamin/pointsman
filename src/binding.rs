//! Reading a CloudEvent from an HTTP request: the binary and structured content modes.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue};
use serde::de::{Deserialize, Deserializer, Error as _, IgnoredAny, MapAccess, Visitor};
use serde_json::Value;

use crate::event::Attributes;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Attributes in `ce-` headers, data in the body.
    Binary,
    /// The whole event in a JSON body.
    Structured,
}

#[derive(Debug)]
pub struct Event {
    pub attributes: Attributes,
    pub mode: Mode,
    /// The data in binary mode, the whole event in structured mode. Kept as received.
    pub body: Vec<u8>,
}

/// The event in a request, or what is wrong with it.
pub fn parse(headers: &HeaderMap, body: Vec<u8>) -> Result<Event, String> {
    if headers.get_all(CONTENT_TYPE).iter().count() > 1 {
        return Err("`content-type` appears twice".into());
    }
    let content_type = headers.get(CONTENT_TYPE).map(|v| text("content-type", v));
    let content_type = content_type.transpose()?;
    let media_type = content_type
        .and_then(|value| value.split(';').next())
        .map(|value| value.trim().to_ascii_lowercase())
        .unwrap_or_default();

    let (mode, attributes) = if media_type.starts_with("application/cloudevents") {
        if media_type != "application/cloudevents+json" {
            return Err("only single events in the JSON format are supported".into());
        }
        let envelope: Envelope = serde_json::from_slice(&body)
            .map_err(|problem| format!("not a JSON event: {problem}"))?;
        (Mode::Structured, envelope.0)
    } else {
        (Mode::Binary, from_headers(headers, content_type)?)
    };
    Ok(Event {
        attributes: Attributes::new(attributes)?,
        mode,
        body,
    })
}

fn text<'a>(name: &str, value: &'a HeaderValue) -> Result<&'a str, String> {
    value
        .to_str()
        .map_err(|_| format!("`{name}` holds characters that must be percent-encoded"))
}

/// Attribute names are lower-case letters and digits, and `data` is not one.
fn is_name(name: &str) -> bool {
    !name.is_empty()
        && name != "data"
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

fn from_headers(
    headers: &HeaderMap,
    content_type: Option<&str>,
) -> Result<BTreeMap<String, String>, String> {
    let mut attributes = BTreeMap::new();
    for (header, value) in headers {
        let header = header.as_str();
        let Some(name) = header.strip_prefix("ce-") else {
            continue;
        };
        if name == "datacontenttype" {
            return Err("send `datacontenttype` as `content-type`".into());
        }
        if !is_name(name) {
            return Err(format!("`{header}` is not an attribute name"));
        }
        let value = unquote(text(header, value)?);
        let value = percent_encoding::percent_decode_str(&value)
            .decode_utf8()
            .map_err(|_| format!("`{header}` is not UTF-8 once decoded"))?;
        if attributes
            .insert(name.to_string(), value.into_owned())
            .is_some()
        {
            return Err(format!("`{header}` appears twice"));
        }
    }
    if let Some(content_type) = content_type {
        attributes.insert("datacontenttype".into(), content_type.to_string());
    }
    Ok(attributes)
}

/// Removes the quoting a header value may have, as the HTTP binding asks of receivers.
fn unquote(value: &str) -> String {
    let inner = value.strip_prefix('"').and_then(|v| v.strip_suffix('"'));
    let Some(inner) = inner else {
        return value.to_string();
    };
    let mut plain = String::with_capacity(inner.len());
    let mut characters = inner.chars();
    while let Some(c) = characters.next() {
        match c {
            '\\' => plain.extend(characters.next()),
            c => plain.push(c),
        }
    }
    plain
}

/// The attributes of a structured event. `data` is skipped over, never built.
struct Envelope(BTreeMap<String, String>);

impl<'de> Deserialize<'de> for Envelope {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        struct Object;

        impl<'de> Visitor<'de> for Object {
            type Value = Envelope;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Envelope, M::Error> {
                let mut attributes = BTreeMap::new();
                let mut seen = BTreeSet::new();
                while let Some(name) = map.next_key::<String>()? {
                    // A receiver might read the other one, and route differently.
                    if !seen.insert(name.clone()) {
                        return Err(M::Error::custom(format!("`{name}` appears twice")));
                    }
                    if name == "data" || name == "data_base64" {
                        map.next_value::<IgnoredAny>()?;
                        continue;
                    }
                    if !is_name(&name) {
                        return Err(M::Error::custom(format!(
                            "`{name}` is not an attribute name"
                        )));
                    }
                    let value = match map.next_value()? {
                        Value::Null => continue,
                        Value::String(text) => text,
                        Value::Bool(flag) => flag.to_string(),
                        Value::Number(n) if !n.is_f64() => n.to_string(),
                        _ => {
                            return Err(M::Error::custom(format!(
                                "`{name}` must be a string, integer or boolean"
                            )))
                        }
                    };
                    attributes.insert(name, value);
                }
                if seen.contains("data") && seen.contains("data_base64") {
                    return Err(M::Error::custom(
                        "`data` and `data_base64` cannot both be set",
                    ));
                }
                Ok(Envelope(attributes))
            }
        }

        from.deserialize_map(Object)
    }
}
