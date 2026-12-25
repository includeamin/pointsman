//! The CloudEvents context attributes, which are all that routing reads.

use std::collections::BTreeMap;

/// The validated context attributes of one event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attributes(BTreeMap<String, String>);

impl Attributes {
    /// Checks the attributes CloudEvents 1.0 requires.
    pub fn new(attributes: BTreeMap<String, String>) -> Result<Self, String> {
        for name in ["specversion", "id", "source", "type"] {
            if attributes.get(name).is_none_or(String::is_empty) {
                return Err(format!("`{name}` is missing or empty"));
            }
        }
        if attributes["specversion"] != "1.0" {
            return Err("only `specversion` 1.0 is supported".into());
        }
        Ok(Self(attributes))
    }

    pub fn all(&self) -> &BTreeMap<String, String> {
        &self.0
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }
}
