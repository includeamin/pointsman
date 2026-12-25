//! Deciding which destinations an event goes to.

use crate::event::Attributes;

/// A compiled route.
#[derive(Debug, Clone)]
pub struct Route {
    pub matches: Vec<(String, Pattern)>,
    pub to: Vec<String>,
    pub fallback: bool,
}

/// An attribute value to match, where `*` stands for any text.
#[derive(Debug, Clone)]
pub struct Pattern(String);

impl Pattern {
    pub fn new(pattern: impl Into<String>) -> Self {
        Self(pattern.into())
    }

    pub fn matches(&self, value: &str) -> bool {
        let Some((first, rest)) = self.0.split_once('*') else {
            return self.0 == value;
        };
        let Some(mut value) = value.strip_prefix(first) else {
            return false;
        };
        // Between wildcards the earliest occurrence is always the best one.
        let (middle, last) = rest.rsplit_once('*').unwrap_or(("", rest));
        for part in middle.split('*') {
            let Some(at) = value.find(part) else {
                return false;
            };
            value = &value[at + part.len()..];
        }
        value.ends_with(last)
    }
}

/// The destinations for an event, each once, in the order the routes name them.
///
/// Fallback routes are used only when no other route matches.
pub fn destinations<'a>(routes: &'a [Route], event: &Attributes) -> Vec<&'a str> {
    let matching = |fallback: bool| {
        let mut to = Vec::new();
        for route in routes.iter().filter(|route| route.fallback == fallback) {
            let all = route
                .matches
                .iter()
                .all(|(name, pattern)| event.get(name).is_some_and(|v| pattern.matches(v)));
            if all {
                for destination in &route.to {
                    if !to.contains(&destination.as_str()) {
                        to.push(destination.as_str());
                    }
                }
            }
        }
        to
    };
    let matched = matching(false);
    if matched.is_empty() {
        matching(true)
    } else {
        matched
    }
}
