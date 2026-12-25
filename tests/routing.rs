use std::collections::BTreeMap;

use pointsman::event::Attributes;
use pointsman::live::Live;
use pointsman::route::{destinations, Pattern, Route};

fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn event(kind: &str, source: &str) -> Attributes {
    Attributes::new(map(&[
        ("specversion", "1.0"),
        ("id", "1"),
        ("type", kind),
        ("source", source),
    ]))
    .unwrap()
}

fn route(matches: &[(&str, &str)], to: &[&str], fallback: bool) -> Route {
    Route {
        matches: matches
            .iter()
            .map(|(k, v)| (k.to_string(), Pattern::new(*v)))
            .collect(),
        to: to.iter().map(|d| d.to_string()).collect(),
        fallback,
    }
}

#[test]
fn a_pattern_matches_exactly_or_with_wildcards() {
    for (pattern, value, expected) in [
        ("order.placed", "order.placed", true),
        ("order.placed", "order.placed.v2", false),
        ("order.*", "order.placed", true),
        ("order.*", "order.", true),
        ("order.*", "orders.placed", false),
        ("*.placed", "order.placed", true),
        ("a*b*c", "aXbYc", true),
        ("a*b*c", "acb", false),
        ("a*a", "a", false),
        ("*", "", true),
        ("", "", true),
        ("", "x", false),
        ("é*", "éa", true),
    ] {
        assert_eq!(
            Pattern::new(pattern).matches(value),
            expected,
            "{pattern:?} on {value:?}"
        );
    }
}

#[test]
fn every_attribute_of_a_route_must_match() {
    let routes = [route(
        &[("type", "order.*"), ("source", "/shop")],
        &["billing"],
        false,
    )];
    assert_eq!(
        destinations(&routes, &event("order.placed", "/shop")),
        ["billing"]
    );
    assert!(destinations(&routes, &event("order.placed", "/other")).is_empty());
}

#[test]
fn a_missing_attribute_does_not_match_even_a_wildcard() {
    let routes = [route(&[("subject", "*")], &["audit"], false)];
    assert!(destinations(&routes, &event("a", "/s")).is_empty());
}

#[test]
fn matching_routes_are_combined_without_duplicates() {
    let routes = [
        route(&[("type", "order.*")], &["billing", "audit"], false),
        route(&[], &["audit", "search"], false),
    ];
    assert_eq!(
        destinations(&routes, &event("order.placed", "/s")),
        ["billing", "audit", "search"]
    );
}

#[test]
fn fallback_routes_apply_only_when_nothing_else_matches() {
    let routes = [
        route(&[], &["catch_all"], true),
        route(&[("type", "order.*")], &["billing"], false),
    ];
    assert_eq!(
        destinations(&routes, &event("order.placed", "/s")),
        ["billing"]
    );
    assert_eq!(
        destinations(&routes, &event("user.created", "/s")),
        ["catch_all"]
    );
}

#[test]
fn required_attributes_are_checked() {
    let good = [
        ("specversion", "1.0"),
        ("id", "1"),
        ("type", "t"),
        ("source", "/s"),
    ];
    assert!(Attributes::new(map(&good)).is_ok());
    for missing in 0..good.len() {
        let mut pairs = good.to_vec();
        let name = pairs.remove(missing).0;
        let error = Attributes::new(map(&pairs)).unwrap_err();
        assert!(error.contains(name), "{error}");
        pairs.push((name, ""));
        assert!(Attributes::new(map(&pairs)).is_err(), "empty {name}");
    }
    let mut old = good;
    old[0].1 = "0.3";
    assert!(Attributes::new(map(&old)).is_err());
}

#[test]
fn a_reader_keeps_its_value_across_a_replace() {
    let live = Live::new(1);
    let before = live.get();
    live.replace(2);
    assert_eq!((*before, *live.get()), (1, 2));
}
