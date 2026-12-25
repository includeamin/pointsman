//! Counts of what has happened, served in the Prometheus text format.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::{Mutex, MutexGuard, PoisonError};

pub const INGEST: &str = "pointsman_ingest_requests_total";
pub const DELIVERIES: &str = "pointsman_deliveries_total";
pub const DEAD_LETTERED: &str = "pointsman_dead_lettered_total";
pub const DROPPED: &str = "pointsman_dropped_total";
pub const DISCARDED: &str = "pointsman_dead_letters_discarded_total";
pub const RELOADS: &str = "pointsman_config_reloads_total";
pub const RETRIES_PENDING: &str = "pointsman_retries_pending";
pub const UNREAD: &str = "pointsman_unread_records";
pub const DISK_USED: &str = "pointsman_disk_used_bytes";
pub const DISK_LIMIT: &str = "pointsman_disk_limit_bytes";

const HELP: [(&str, &str, &str); 10] = [
    (
        INGEST,
        "counter",
        "Requests to post an event, by the status answered.",
    ),
    (
        DELIVERIES,
        "counter",
        "Attempts to deliver an event, by how they ended.",
    ),
    (
        DEAD_LETTERED,
        "counter",
        "Events given up on and written to a dead-letter file.",
    ),
    (DROPPED, "counter", "Events given up on and discarded."),
    (
        DISCARDED,
        "counter",
        "Dead letters removed to stay within their size limit.",
    ),
    (RELOADS, "counter", "Config reloads, applied or refused."),
    (
        RETRIES_PENDING,
        "gauge",
        "Events waiting to be tried again.",
    ),
    (
        UNREAD,
        "gauge",
        "Stored records the destination has yet to get past.",
    ),
    (DISK_USED, "gauge", "Bytes counted against the disk limit."),
    (DISK_LIMIT, "gauge", "The disk limit in bytes."),
];

/// A metric and its labels, such as `destination="a"`.
type Series = (&'static str, String);

#[derive(Default)]
pub struct Metrics(Mutex<BTreeMap<Series, u64>>);

impl Metrics {
    /// Adds `by` to a series. Adding nothing makes it show before anything has happened.
    pub fn add(&self, name: &'static str, labels: &str, by: u64) {
        *self.series().entry((name, labels.to_string())).or_default() += by;
    }

    pub fn set(&self, name: &'static str, labels: &str, value: u64) {
        self.series().insert((name, labels.to_string()), value);
    }

    pub fn remove(&self, name: &'static str, labels: &str) {
        self.series().remove(&(name, labels.to_string()));
    }

    /// Everything counted, with `gauges` that are only worked out when asked for.
    pub fn render(&self, gauges: Vec<(&'static str, String, u64)>) -> String {
        let mut all = self.series().clone();
        for (name, labels, value) in gauges {
            all.insert((name, labels), value);
        }
        let mut text = String::new();
        for (name, kind, help) in HELP {
            let mut series = all.iter().filter(|((n, _), _)| *n == name).peekable();
            if series.peek().is_none() {
                continue;
            }
            let _ = writeln!(text, "# HELP {name} {help}\n# TYPE {name} {kind}");
            for ((_, labels), value) in series {
                let _ = if labels.is_empty() {
                    writeln!(text, "{name} {value}")
                } else {
                    writeln!(text, "{name}{{{labels}}} {value}")
                };
            }
        }
        text
    }

    fn series(&self) -> MutexGuard<'_, BTreeMap<Series, u64>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The label naming a destination. Names hold nothing that needs escaping.
pub fn destination(name: &str) -> String {
    format!("destination=\"{name}\"")
}
