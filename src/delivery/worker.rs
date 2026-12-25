//! The task that delivers one destination's events.

use std::collections::BTreeSet;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::watch;
use tokio::task::{spawn_blocking, JoinError, JoinSet};
use tokio::time::MissedTickBehavior;

use super::dead::DeadLetters;
use super::journal::Journal;
use super::send::{self, HttpClient, Outcome};
use crate::config::{Config, Destination, OnFailure};
use crate::live::Live;
use crate::log::{Log, Reader};
use crate::metrics;
use crate::record::Record;

/// How often the cursor is saved. Events finished since then are sent again after a crash.
const TICK: Duration = Duration::from_millis(200);
/// How many records for other destinations are passed over before letting other tasks run.
const SKIP: usize = 256;

/// A destination's files.
pub(super) struct Store {
    pub journal: Journal,
    pub dead: DeadLetters,
}

impl Store {
    pub(super) fn bytes(&self) -> u64 {
        self.journal.bytes() + self.dead.bytes()
    }

    /// Returns how many dead letters were discarded to stay within `limit`.
    fn commit(&mut self, limit: Option<u64>) -> io::Result<u64> {
        // Dead letters first: an event leaves the journal only once it is written.
        let discarded = self.dead.commit(limit)?;
        self.journal.commit()?;
        Ok(discarded)
    }
}

/// Where an event being sent came from.
#[derive(Clone, Copy)]
enum Source {
    Log(u64),
    Journal(u64),
}

struct Attempt {
    source: Source,
    /// Including this one.
    number: u32,
    /// The stored form of the event.
    record: Vec<u8>,
    outcome: Outcome,
}

pub(super) struct Worker {
    name: String,
    config: Arc<Live<Config>>,
    log: Arc<Log>,
    client: HttpClient,
    /// `None` only while its files are being written on another thread.
    store: Option<Store>,
    reader: Reader,
    /// The offset after the last record read from the log.
    position: u64,
    /// Records from the log that are being sent, which the cursor must not pass.
    unsettled: BTreeSet<u64>,
    saved: u64,
    /// Bytes of its files last counted against the disk limit.
    counted: u64,
    /// How many events its retry journal holds, for a reload to see.
    waiting: Arc<AtomicUsize>,
    in_flight: JoinSet<Attempt>,
    failing: bool,
    /// Set when the process is stopping.
    stopping: watch::Receiver<bool>,
}

fn task(problem: JoinError) -> io::Error {
    io::Error::other(problem)
}

/// Whether the error is only the runtime cancelling a task on its way down.
fn stopping(problem: &io::Error) -> bool {
    let inner = problem.get_ref();
    let join = inner.and_then(|inner| inner.downcast_ref::<JoinError>());
    join.is_some_and(JoinError::is_cancelled)
}

pub(super) fn now() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    u64::try_from(since.unwrap_or_default().as_millis()).unwrap_or(u64::MAX)
}

impl Worker {
    pub(super) fn new(
        name: String,
        config: Arc<Live<Config>>,
        log: Arc<Log>,
        client: HttpClient,
        store: Store,
        waiting: Arc<AtomicUsize>,
        stopping: watch::Receiver<bool>,
    ) -> Self {
        let saved = log.cursor(&name).unwrap_or(0);
        let counted = store.bytes();
        log.count_other_files(0, counted);
        waiting.store(store.journal.len(), Ordering::Release);
        let labels = metrics::destination(&name);
        let pending = store.journal.len() as u64;
        log.metrics()
            .set(metrics::RETRIES_PENDING, &labels, pending);
        for result in ["delivered", "failed", "rejected"] {
            let labels = format!("{labels},result=\"{result}\"");
            log.metrics().add(metrics::DELIVERIES, &labels, 0);
        }
        log.metrics().add(metrics::DEAD_LETTERED, &labels, 0);
        log.metrics().add(metrics::DROPPED, &labels, 0);
        log.metrics().add(metrics::DISCARDED, &labels, 0);
        Self {
            waiting,
            stopping,
            reader: log.reader(saved),
            position: saved,
            name,
            config,
            log,
            client,
            store: Some(store),
            unsettled: BTreeSet::new(),
            saved,
            counted,
            in_flight: JoinSet::new(),
            failing: false,
        }
    }

    /// Delivers until the config no longer has the destination, then returns the bytes of its
    /// files that are counted against the disk limit.
    pub(super) async fn run(mut self) -> u64 {
        if let Err(problem) = self.deliver().await {
            if stopping(&problem) {
                return self.counted;
            }
            // Carrying on could lose events that have been acknowledged.
            eprintln!("fatal: delivering to `{}` failed: {problem}", self.name);
            std::process::exit(1);
        }
        self.counted
    }

    fn counted_attempt(&self, result: &str) {
        let labels = format!("{},result=\"{result}\"", metrics::destination(&self.name));
        self.log.metrics().add(metrics::DELIVERIES, &labels, 1);
    }

    /// Waits for what is being sent and records how it ended, starting nothing new.
    async fn finish(&mut self, destination: &Destination) -> io::Result<()> {
        while let Some(first) = self.in_flight.join_next().await {
            let mut finished = vec![first.map_err(task)?];
            while let Some(next) = self.in_flight.try_join_next() {
                finished.push(next.map_err(task)?);
            }
            self.settle(destination, finished).await?;
        }
        self.save_progress().await
    }

    async fn deliver(&mut self) -> io::Result<()> {
        let mut committed = self.log.subscribe();
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let config = self.config.get();
            // Removed by a reload, which only does so once nothing is waiting.
            let Some(destination) = config.destinations.get(&self.name) else {
                return Ok(());
            };
            if *self.stopping.borrow() {
                return self.finish(destination).await;
            }
            // Marked as seen before reading, so that nothing stored meanwhile is missed.
            committed.borrow_and_update();
            let more = self.fill(destination)?;
            let room = self.in_flight.len() < destination.concurrency as usize;
            let journal = &self.store.as_ref().expect("not being written").journal;
            let until_due = journal
                .next_due()
                .map(|due| Duration::from_millis(due.saturating_sub(now())));

            let mut stopping = self.stopping.clone();
            tokio::select! {
                () = async move {
                    // Nobody left to say stop is not the same as being told to.
                    let abandoned = stopping.wait_for(|stop| *stop).await.is_err();
                    if abandoned {
                        std::future::pending::<()>().await;
                    }
                } => {}
                Some(first) = self.in_flight.join_next() => {
                    let mut finished = vec![first.map_err(task)?];
                    while let Some(next) = self.in_flight.try_join_next() {
                        finished.push(next.map_err(task)?);
                    }
                    self.settle(destination, finished).await?;
                }
                changed = committed.changed(), if room => changed.map_err(io::Error::other)?,
                () = tokio::time::sleep(until_due.unwrap_or_default()),
                    if room && until_due.is_some() => {}
                () = tokio::task::yield_now(), if more => {}
                _ = tick.tick() => self.save_progress().await?,
            }
        }
    }

    /// Starts as many attempts as there is room for, retries that are due before new events.
    /// Returns whether it stopped early with more of the log to read.
    fn fill(&mut self, destination: &Destination) -> io::Result<bool> {
        let mut skipped = 0;
        while self.in_flight.len() < destination.concurrency as usize {
            let store = self.store.as_mut().expect("not being written");
            if let Some(due) = store.journal.take_due(now())? {
                let source = Source::Journal(due.id);
                self.start(destination, source, due.attempts + 1, due.record)?;
                continue;
            }
            let Some((offset, record)) = self.reader.next_record()? else {
                break;
            };
            self.position = offset + 1;
            if decode(&record)?.to.contains(&self.name) {
                self.unsettled.insert(offset);
                self.start(destination, Source::Log(offset), 1, record)?;
            } else {
                skipped += 1;
                if skipped == SKIP {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    fn start(
        &mut self,
        destination: &Destination,
        source: Source,
        number: u32,
        record: Vec<u8>,
    ) -> io::Result<()> {
        let event = decode(&record)?;
        let (client, destination) = (self.client.clone(), destination.clone());
        self.in_flight.spawn(async move {
            let outcome = send::send(&client, &destination, event).await;
            Attempt {
                source,
                number,
                record,
                outcome,
            }
        });
        Ok(())
    }

    /// Records what became of finished attempts, durably where it matters.
    async fn settle(
        &mut self,
        destination: &Destination,
        finished: Vec<Attempt>,
    ) -> io::Result<()> {
        let labels = metrics::destination(&self.name);
        let mut settled = Vec::new();
        for attempt in finished {
            let Attempt {
                source,
                number,
                record,
                outcome,
            } = attempt;
            if let Source::Log(offset) = source {
                settled.push(offset);
            }
            self.counted_attempt(match outcome {
                Outcome::Delivered => "delivered",
                Outcome::Failed { .. } => "failed",
                Outcome::Rejected { .. } => "rejected",
            });
            let store = self.store.as_mut().expect("not being written");
            let (reason, retry_after) = match outcome {
                Outcome::Delivered => {
                    if self.failing {
                        eprintln!("`{}` is accepting events again", self.name);
                        self.failing = false;
                    }
                    if let Source::Journal(id) = source {
                        store.journal.done(id);
                    }
                    continue;
                }
                Outcome::Failed {
                    reason,
                    retry_after,
                } => (reason, Some(retry_after)),
                Outcome::Rejected { reason } => (reason, None),
            };
            if !self.failing {
                eprintln!("warning: delivery to `{}` is failing: {reason}", self.name);
                self.failing = true;
            }
            match retry_after {
                Some(asked) if number < destination.retry.max_attempts => {
                    let wait = send::wait(destination.retry, number, asked);
                    let due = now().saturating_add(wait.as_millis() as u64);
                    match source {
                        Source::Log(_) => store.journal.put(&record, number, due),
                        Source::Journal(id) => store.journal.update(id, number, due),
                    }
                }
                _ => {
                    if destination.on_failure == OnFailure::DeadLetter {
                        store.dead.add(&decode(&record)?, number, &reason);
                        self.log.metrics().add(metrics::DEAD_LETTERED, &labels, 1);
                    } else {
                        self.log.metrics().add(metrics::DROPPED, &labels, 1);
                    }
                    if let Source::Journal(id) = source {
                        store.journal.done(id);
                    }
                }
            }
        }

        let mut store = self.store.take().expect("not being written");
        let limit = destination.dead_letter_max_size;
        let (store, written) = spawn_blocking(move || {
            let written = store.commit(limit);
            (store, written)
        })
        .await
        .map_err(task)?;
        let discarded = written?;
        if discarded > 0 {
            eprintln!(
                "warning: discarded the {discarded} oldest dead letters of `{}`",
                self.name
            );
            self.log
                .metrics()
                .add(metrics::DISCARDED, &labels, discarded);
        }
        self.count(store.bytes());
        self.waiting.store(store.journal.len(), Ordering::Release);
        let pending = store.journal.len() as u64;
        self.log
            .metrics()
            .set(metrics::RETRIES_PENDING, &labels, pending);
        self.store = Some(store);
        // Only now is it safe for the cursor to pass them.
        for offset in settled {
            self.unsettled.remove(&offset);
        }
        Ok(())
    }

    fn count(&mut self, bytes: u64) {
        self.log.count_other_files(self.counted, bytes);
        self.counted = bytes;
    }

    async fn save_progress(&mut self) -> io::Result<()> {
        // An operator may have removed dead letters.
        let bytes = self.store.as_ref().expect("not being written").bytes();
        self.count(bytes);
        let cursor = self.unsettled.first().copied().unwrap_or(self.position);
        if cursor == self.saved {
            return Ok(());
        }
        let (log, name) = (self.log.clone(), self.name.clone());
        spawn_blocking(move || log.save_cursor(&name, cursor))
            .await
            .map_err(task)??;
        self.saved = cursor;
        Ok(())
    }
}

pub(super) fn decode(record: &[u8]) -> io::Result<Record> {
    Record::decode(record).map_err(|problem| io::Error::new(io::ErrorKind::InvalidData, problem))
}
