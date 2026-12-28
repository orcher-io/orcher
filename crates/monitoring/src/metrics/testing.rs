//! Reading back what code recorded, for tests.
//!
//! [`Recorded::capture`] runs a closure with a recorder local to the calling
//! thread, so tests running side by side never see each other's metrics.

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use metrics_util::CompositeKey;

/// The metrics a closure recorded.
pub struct Recorded {
    entries: Vec<(CompositeKey, DebugValue)>,
}

impl Recorded {
    /// Runs `f` with a recorder of its own and returns what it recorded.
    pub fn capture(f: impl FnOnce()) -> Self {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, f);
        let entries = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(key, _unit, _description, value)| (key, value))
            .collect();
        Self { entries }
    }

    /// Like [`capture`](Self::capture), for async code: `f` runs to completion
    /// on a current-thread runtime of its own.
    pub fn capture_async<F: std::future::Future>(f: F) -> Self {
        Self::capture(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .expect("a current-thread runtime")
                .block_on(f);
        })
    }

    fn named<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a (CompositeKey, DebugValue)> {
        self.entries
            .iter()
            .filter(move |(key, _)| key.key().name() == name)
    }

    /// The counter `name`, summed over its label sets; 0 if never recorded.
    pub fn counter(&self, name: &str) -> u64 {
        self.named(name)
            .map(|(_, value)| match value {
                DebugValue::Counter(n) => *n,
                _ => 0,
            })
            .sum()
    }

    /// The counter `name` over the series whose label `label` is `value`.
    pub fn counter_with(&self, name: &str, label: &str, value: &str) -> u64 {
        self.named(name)
            .filter(|(key, _)| {
                key.key()
                    .labels()
                    .any(|l| l.key() == label && l.value() == value)
            })
            .map(|(_, value)| match value {
                DebugValue::Counter(n) => *n,
                _ => 0,
            })
            .sum()
    }

    /// The last value of the gauge `name` (one label set expected).
    pub fn gauge(&self, name: &str) -> Option<f64> {
        self.named(name).find_map(|(_, value)| match value {
            DebugValue::Gauge(v) => Some(v.into_inner()),
            _ => None,
        })
    }

    /// How many values the histogram `name` holds, over its label sets.
    pub fn histogram_count(&self, name: &str) -> usize {
        self.named(name)
            .map(|(_, value)| match value {
                DebugValue::Histogram(values) => values.len(),
                _ => 0,
            })
            .sum()
    }

    /// The value of label `label` on the first series of `name`.
    pub fn label(&self, name: &str, label: &str) -> Option<String> {
        self.named(name).find_map(|(key, _)| {
            key.key()
                .labels()
                .find(|l| l.key() == label)
                .map(|l| l.value().to_string())
        })
    }
}
