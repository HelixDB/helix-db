//! Process-local ledger of where each building secondary generation's
//! pending build deltas are.
//!
//! Delta rows are keyed by entity, and every reconciliation deletes its row,
//! so the delta prefix of a long build fills with tombstones that SlateDB
//! keeps until compaction. A scan from the start of the prefix walks every
//! one of them, and catch-up, validation and activation observe the backlog
//! on every step. A resume cursor alone cannot skip them: a writer records
//! the delta of an entity before any position a scan has passed.
//!
//! A ledger therefore holds the exact keys that may hold a pending delta in
//! the part of the prefix observed so far, and where the unobserved rest
//! begins. Observations verify those keys by point reads and scan only the
//! unobserved rest, so no tombstone an observation passed is scanned again.
//!
//! # Contract
//!
//! Every writer of a secondary build delta records its key here
//! ([`DeltaLedgers::record`]) after its commit has applied and before it
//! releases the scope's mutation permit: [`super::super::IndexScopeMutationPermit`]
//! records the deltas staged on it when dropped. Recording after the commit,
//! never before, is what lets an observation forget a key it saw absent (see
//! [`DeltaLedgers::observe`]). A delta committed before its generation's
//! ledger exists needs no record: the ledger begins with the whole prefix
//! unobserved. Writers record nothing unless a ledger exists, and build steps
//! only delete deltas, so they record nothing either.
//!
//! Under that contract, every pending delta of a generation is either among
//! its ledger's keys or in its unobserved rest, except a delta whose writer
//! still holds its mutation permit. A step holding the write fence or the
//! lifecycle permit excludes every such writer, so a complete observation
//! taken under either sees every pending delta.
//!
//! The ledger lives only in memory. A restarted process, or a generation
//! whose ledger was dropped, starts again from one scan of the whole prefix.
//! That includes an observation whose ledger is dropped while it verifies
//! the ledger's keys: the keys it had not verified left with the ledger, so
//! it starts again from one scan of the whole prefix rather than return part
//! of the backlog.
//!
//! # Memory
//!
//! A ledger lives from its generation's first observation until activation,
//! a block, an abort or cleanup drops it, and each key costs about two
//! hundred bytes. One ledger is dropped once it holds more than
//! [`LEDGER_CAPACITY`] keys, or an observation would take it past that, and
//! the largest are dropped while all of them together hold more than
//! [`LEDGERS_CAPACITY`], so a database handle never holds more than about
//! 50 MB of ledgers. Dropping one only costs its generation one scan of its
//! prefix. Dropped ledgers are freed after the lock is released, so writers
//! of other scopes never wait on freeing one.

use std::collections::{btree_map, BTreeMap, HashMap};
use std::ops::Bound;

use bytes::Bytes;

use crate::config::SearchIndexBatchLimits;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::RecordKind;
use crate::error::Result;
use crate::index_lifecycle::{IndexGenerationId, IndexId};

/// Keys one generation's ledger may hold before it is dropped and the
/// generation falls back to one scan of its whole prefix.
///
/// Observations read at most a few batches past the reach they count to, and
/// verified keys leave the ledger once a drain deletes them, so a ledger
/// grows past this only while writes add deltas much faster than the build
/// drains them, or while its build waits for a worker.
const LEDGER_CAPACITY: usize = 1 << 16;

/// Keys every ledger of one database handle may hold together before the
/// largest are dropped, about 50 MB.
const LEDGERS_CAPACITY: usize = 4 * LEDGER_CAPACITY;

/// Most deltas any reach counts to, whatever the batch limits.
///
/// An observation adds the keys it scans to its ledger, so a reach past
/// [`LEDGER_CAPACITY`] would drop the ledger on every observation and make
/// each one rescan the prefix from its start. Large configured batches would
/// otherwise reach that far: eight batches of 8,192 entities.
const REACH_ROWS: usize = LEDGER_CAPACITY / 4;

/// Delta keys one multi-get verifies, and the most keys an observation
/// copies out of the ledgers per lock: writers of every scope record under
/// the same lock, so a large ledger is never copied in one hold.
const VERIFY_CHUNK: usize = 1024;

/// The building generation one ledger covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct DeltaGeneration {
    pub(crate) scope: DataScope,
    pub(crate) index_id: IndexId,
    pub(crate) generation: IndexGenerationId,
}

/// Delta keys a writer staged in one transaction, recorded once it commits.
#[must_use = "staged build deltas must be recorded after their transaction commits"]
#[derive(Debug, Default)]
pub(crate) struct StagedBuildDeltas(pub(super) Vec<(DeltaGeneration, Bytes)>);

impl StagedBuildDeltas {
    /// Adds one staged delta key of `generation`.
    pub(crate) fn push(&mut self, generation: DeltaGeneration, key: Bytes) {
        self.0.push((generation, key));
    }

    /// Moves every key of `other` into this set.
    pub(crate) fn append(&mut self, mut other: Self) {
        self.0.append(&mut other.0);
    }

    /// Whether no delta was staged.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Where the part of a delta prefix no observation has read begins.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Unobserved {
    /// Keys within this start bound are unobserved; `Unbounded` is the
    /// whole prefix.
    From(Bound<Bytes>),
    /// An observation read the prefix to its end.
    Nothing,
}

/// One generation's ledger.
#[derive(Debug)]
struct Ledger {
    /// Distinguishes this ledger from a later one of the same generation, so
    /// an observation begun on a dropped ledger changes nothing.
    id: u64,
    unobserved: Unobserved,
    /// Keys that may hold a pending delta, each with the sequence it was
    /// last recorded at.
    keys: BTreeMap<Bytes, u64>,
}

/// One observation between reading the ledger and applying what it read.
#[derive(Debug)]
struct Observation {
    generation: DeltaGeneration,
    ledger: u64,
    /// Keys recorded at or after this sequence were recorded after the
    /// observation began.
    began: u64,
    unobserved: Unobserved,
}

#[derive(Debug, Default)]
struct LedgerState {
    /// Orders records against observations; also numbers ledgers.
    next_sequence: u64,
    ledgers: HashMap<DeltaGeneration, Ledger>,
    /// Keys across every ledger; at most [`LEDGERS_CAPACITY`] between calls.
    keys: usize,
}

impl LedgerState {
    /// Takes the next sequence. A sequence is never handed out twice, so a
    /// ledger id never names two ledgers.
    fn sequence(&mut self) -> u64 {
        let sequence = self.next_sequence;
        self.next_sequence = sequence
            .checked_add(1)
            .expect("a process never takes 2^64 ledger sequences");
        sequence
    }

    /// Takes `generation`'s ledger, if any, out of the state; the caller
    /// frees it once the lock is released.
    fn remove(&mut self, generation: &DeltaGeneration) -> Option<Ledger> {
        let ledger = self.ledgers.remove(generation)?;
        self.keys -= ledger.keys.len();
        Some(ledger)
    }

    /// Takes `generation`'s ledger out if it outgrew [`LEDGER_CAPACITY`],
    /// then the largest ledgers until all fit [`LEDGERS_CAPACITY`] together,
    /// into `dropped`, which the caller frees once the lock is released.
    fn bound(&mut self, generation: &DeltaGeneration, dropped: &mut Vec<Ledger>) {
        if self
            .ledgers
            .get(generation)
            .is_some_and(|ledger| ledger.keys.len() > LEDGER_CAPACITY)
        {
            dropped.extend(self.remove(generation));
        }
        while self.keys > LEDGERS_CAPACITY {
            let largest = *self
                .ledgers
                .iter()
                .max_by_key(|(_, ledger)| ledger.keys.len())
                .map(|(generation, _)| generation)
                .expect("ledgers hold every counted key");
            dropped.extend(self.remove(&largest));
        }
    }
}

/// Every building secondary generation's ledger in one process.
#[derive(Debug, Default)]
pub(crate) struct DeltaLedgers {
    state: parking_lot::Mutex<LedgerState>,
    /// Tests set a generation here to evict its ledger, by filling the
    /// handle's capacity with other ledgers, once an observation of it has
    /// verified one chunk of its keys.
    #[cfg(test)]
    pub(super) evict_after_chunk: parking_lot::Mutex<Option<DeltaGeneration>>,
    /// The most rows any observation returned, so tests can bound what an
    /// observation holds in memory.
    #[cfg(test)]
    pub(super) largest_observation: std::sync::atomic::AtomicUsize,
}

/// What [`DeltaLedgers::candidates`] found in an observation's ledger.
#[derive(Debug, PartialEq, Eq)]
enum Candidates {
    /// The next keys to verify, in key order; never empty.
    Chunk(Vec<Bytes>),
    /// The observation has verified every key of its ledger.
    Exhausted,
    /// The observation's ledger was dropped, and with it every key the
    /// observation had not verified yet.
    Dropped,
}

/// How much of the backlog an observation reads before it stops counting.
///
/// Production observations always stop at a reach, so one never holds more
/// than about that many batches of deltas in memory, however large the
/// backlog; a caller that needs every delta observes again after draining
/// what it read.
#[derive(Debug, Clone, Copy)]
pub(super) enum Reach {
    /// Stops once the deltas read exceed this many batches.
    Batches(usize),
    /// Reads every pending delta.
    #[cfg(test)]
    Complete,
}

/// The pending deltas one observation read, keyed by delta key.
#[derive(Debug, Default)]
pub(super) struct ObservedBacklog {
    pub(super) rows: BTreeMap<Bytes, Bytes>,
    /// Key and value bytes of `rows`.
    pub(super) input_bytes: u64,
}

impl ObservedBacklog {
    /// Whether the backlog is beyond `batches` batches of `limits`, counting
    /// at most [`REACH_ROWS`] deltas; exact for any `batches` up to the reach
    /// it was observed to, since a reach stops by this same measure.
    pub(super) fn exceeds(&self, limits: SearchIndexBatchLimits, batches: usize) -> bool {
        self.rows.len()
            > limits
                .max_entities()
                .get()
                .saturating_mul(batches)
                .min(REACH_ROWS)
            || self.input_bytes
                > limits
                    .max_input_bytes()
                    .get()
                    .saturating_mul(u64::try_from(batches).unwrap_or(u64::MAX))
    }

    fn insert(&mut self, key: Bytes, value: Bytes) {
        let bytes = u64::try_from(key.len().saturating_add(value.len())).unwrap_or(u64::MAX);
        if self.rows.insert(key, value).is_none() {
            self.input_bytes = self.input_bytes.saturating_add(bytes);
        }
    }

    fn reached(&self, limits: SearchIndexBatchLimits, reach: Reach) -> bool {
        match reach {
            Reach::Batches(batches) => self.exceeds(limits, batches),
            #[cfg(test)]
            Reach::Complete => false,
        }
    }
}

impl DeltaLedgers {
    /// Records committed delta keys in the ledgers of their generations.
    ///
    /// Call only once the transaction that staged them has committed or
    /// failed, while its mutation permit is still held (see the module
    /// contract). A key of a transaction that did not commit is harmless: an
    /// observation finds it absent and forgets it.
    pub(crate) fn record(&self, staged: StagedBuildDeltas) {
        if staged.is_empty() {
            return;
        }
        let mut dropped = Vec::new();
        let mut state = self.state.lock();
        let sequence = state.sequence();
        for (generation, key) in staged.0 {
            let LedgerState { ledgers, keys, .. } = &mut *state;
            let Some(ledger) = ledgers.get_mut(&generation) else {
                continue;
            };
            if ledger.keys.insert(key, sequence).is_none() {
                *keys += 1;
            }
            state.bound(&generation, &mut dropped);
        }
        drop(state);
        drop(dropped);
    }

    /// Drops `generation`'s ledger; its next observation scans the whole
    /// prefix again, and so does one under way (see [`Self::observe`]).
    pub(super) fn forget(&self, generation: DeltaGeneration) {
        let dropped = self.state.lock().remove(&generation);
        drop(dropped);
    }

    /// Observes `generation`'s pending deltas outside any transaction, until
    /// they exceed `reach` or all are read, and advances its ledger.
    ///
    /// Creates the ledger on first use. The ledger's keys are verified by
    /// point reads in key order, a chunk at a time, and the unobserved rest
    /// is scanned; deltas the scan reads join the ledger, which then covers
    /// the prefix through the last of them, or all of it once the scan
    /// reaches the end.
    ///
    /// The returned backlog is never cut short by its ledger being dropped
    /// (by [`Self::forget`] or by the capacity bounds) while the observation
    /// runs. Once verification has passed every key, a drop changes nothing
    /// the observation returns. Before that, the keys it had not verified are
    /// gone, so it discards what it read and starts again on a new ledger
    /// from one scan of the whole prefix, which needs no ledger to be
    /// complete. The restart happens at most once.
    pub(super) async fn observe(
        &self,
        db: &slatedb::Db,
        generation: DeltaGeneration,
        limits: SearchIndexBatchLimits,
        reach: Reach,
    ) -> Result<ObservedBacklog> {
        let mut observation = self.begin(generation);
        let mut observed = ObservedBacklog::default();
        let mut absent = Vec::new();
        let mut verified = None::<Bytes>;
        // Where the scan starts: the observation's unobserved rest, or the
        // whole prefix once its ledger was dropped.
        let mut unobserved = observation.unobserved.clone();
        while !observed.reached(limits, reach) {
            let chunk = match self.candidates(
                &observation,
                verified.as_ref().map_or(Bound::Unbounded, Bound::Excluded),
            ) {
                Candidates::Chunk(chunk) => chunk,
                Candidates::Exhausted => break,
                Candidates::Dropped => {
                    observation = self.begin(generation);
                    observed = ObservedBacklog::default();
                    absent.clear();
                    unobserved = Unobserved::From(Bound::Unbounded);
                    break;
                }
            };
            let values = db.multi_get(&chunk).await?;
            verified = chunk.last().cloned();
            // Stops at the reach mid-chunk, so a chunk never takes the
            // observation past it by more than one delta.
            for (key, value) in chunk.into_iter().zip(values) {
                if observed.reached(limits, reach) {
                    break;
                }
                match value {
                    Some(value) => observed.insert(key, value),
                    None => absent.push(key),
                }
            }
            #[cfg(test)]
            {
                let evicted = self
                    .evict_after_chunk
                    .lock()
                    .take_if(|evicted| *evicted == generation);
                evicted
                    .into_iter()
                    .for_each(|evicted| self.crowd_out(evicted));
            }
        }
        let mut scanned = Vec::new();
        let mut advanced = observation.unobserved.clone();
        // Ledger keys verified to the reach make the scan unnecessary.
        if let Unobserved::From(start) = &unobserved
            && !observed.reached(limits, reach)
        {
            let prefix = super::generation_prefix(
                generation.scope,
                RecordKind::BuildDelta,
                generation.index_id,
                generation.generation,
            );
            // Scan bounds are suffixes of the prefix; every bound is a key a
            // scan of it returned.
            let suffix = |key: &Bytes| key.slice(prefix.len()..);
            let start = match start {
                Bound::Unbounded => Bound::Unbounded,
                Bound::Included(key) => Bound::Included(suffix(key)),
                Bound::Excluded(key) => Bound::Excluded(suffix(key)),
            };
            let mut rows = db
                .scan_prefix(&prefix, (start, Bound::<Bytes>::Unbounded))
                .await?;
            advanced = loop {
                let Some(row) = rows.next().await? else {
                    break Unobserved::Nothing;
                };
                scanned.push(row.key.clone());
                observed.insert(row.key.clone(), row.value);
                if observed.reached(limits, reach) {
                    break Unobserved::From(Bound::Excluded(row.key));
                }
            };
        }
        self.finish(observation, absent, scanned, advanced);
        #[cfg(test)]
        self.largest_observation
            .fetch_max(observed.rows.len(), std::sync::atomic::Ordering::Relaxed);
        Ok(observed)
    }

    /// Opens an observation of `generation`, creating its ledger on first
    /// use, and notes where the scan of the unobserved rest starts.
    fn begin(&self, generation: DeltaGeneration) -> Observation {
        let mut state = self.state.lock();
        if !state.ledgers.contains_key(&generation) {
            let id = state.sequence();
            state.ledgers.insert(
                generation,
                Ledger {
                    id,
                    unobserved: Unobserved::From(Bound::Unbounded),
                    keys: BTreeMap::new(),
                },
            );
        }
        let began = state.sequence();
        let ledger = &state.ledgers[&generation];
        Observation {
            generation,
            ledger: ledger.id,
            began,
            unobserved: ledger.unobserved.clone(),
        }
    }

    /// The next [`VERIFY_CHUNK`] keys of `observation`'s ledger after
    /// `after`, in key order, or whether there are none left or the ledger
    /// was dropped since the observation began.
    ///
    /// The ledger is read as it stands, so keys recorded since the
    /// observation began are verified too, and keys another observation
    /// forgot are skipped: those were read absent after their last record.
    fn candidates(&self, observation: &Observation, after: Bound<&Bytes>) -> Candidates {
        let state = self.state.lock();
        let Some(ledger) = state
            .ledgers
            .get(&observation.generation)
            .filter(|ledger| ledger.id == observation.ledger)
        else {
            return Candidates::Dropped;
        };
        let chunk = ledger
            .keys
            .range::<Bytes, _>((after, Bound::Unbounded))
            .take(VERIFY_CHUNK)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        if chunk.is_empty() {
            Candidates::Exhausted
        } else {
            Candidates::Chunk(chunk)
        }
    }

    /// Applies what `observation` read: the keys it read `absent`, the delta
    /// keys its scan returned, and where the unobserved rest now begins.
    ///
    /// A key read absent leaves the ledger unless it was recorded after the
    /// observation began. A writer records only after its commit applied, so
    /// a key recorded before the observation began was committed before the
    /// read: a delta read absent was deleted, and a write after the read is
    /// recorded again, after it. Concurrent observations stay sound: only one
    /// of them advances the unobserved rest from where it started, and the
    /// others add only keys that were present. An observation of a ledger
    /// since dropped changes nothing. A ledger the scanned keys could take
    /// past [`LEDGER_CAPACITY`] is dropped instead of grown.
    fn finish(
        &self,
        observation: Observation,
        absent: Vec<Bytes>,
        scanned: Vec<Bytes>,
        advanced: Unobserved,
    ) {
        let mut dropped = Vec::new();
        let mut state = self.state.lock();
        let LedgerState { ledgers, keys, .. } = &mut *state;
        let Some(current) = ledgers
            .get_mut(&observation.generation)
            .filter(|current| current.id == observation.ledger)
        else {
            return;
        };
        for key in absent {
            if current
                .keys
                .get(&key)
                .is_some_and(|recorded| *recorded < observation.began)
            {
                current.keys.remove(&key);
                *keys -= 1;
            }
        }
        // Counts scanned keys the ledger already holds too, so it may drop a
        // ledger that would just fit; that costs one scan of the prefix.
        if current.keys.len().saturating_add(scanned.len()) > LEDGER_CAPACITY {
            dropped.extend(state.remove(&observation.generation));
            drop(state);
            drop(dropped);
            return;
        }
        for key in scanned {
            let btree_map::Entry::Vacant(vacant) = current.keys.entry(key) else {
                continue;
            };
            vacant.insert(observation.began);
            *keys += 1;
        }
        if current.unobserved == observation.unobserved {
            current.unobserved = advanced;
        }
        state.bound(&observation.generation, &mut dropped);
        drop(state);
        drop(dropped);
    }

    /// Evicts `generation`'s ledger the way a busy handle does: records
    /// into other generations' ledgers, each smaller than it, until the
    /// handle's capacity bound drops it as the largest.
    #[cfg(test)]
    pub(super) fn crowd_out(&self, generation: DeltaGeneration) {
        let size = self
            .state
            .lock()
            .ledgers
            .get(&generation)
            .map(|ledger| ledger.keys.len())
            .expect("the crowded-out ledger exists");
        assert!(size > 1, "a crowded-out ledger holds more than one key");
        let filler = u64::try_from(size - 1).expect("fits");
        for other in 1_u64.. {
            if !self.state.lock().ledgers.contains_key(&generation) {
                return;
            }
            assert!(
                other <= u64::try_from(LEDGERS_CAPACITY).expect("fits"),
                "crowding out a ledger takes at most one ledger per key"
            );
            let other = DeltaGeneration {
                index_id: IndexId::new((1 << 40) + other).expect("positive index id"),
                ..generation
            };
            let observation = self.begin(other);
            self.finish(observation, Vec::new(), Vec::new(), Unobserved::Nothing);
            let mut staged = StagedBuildDeltas::default();
            (0..filler).for_each(|key| {
                staged.push(other, Bytes::copy_from_slice(&key.to_be_bytes()));
            });
            self.record(staged);
        }
    }

    /// The keys `generation`'s ledger holds and where its unobserved rest
    /// begins, or `None` without a ledger.
    #[cfg(test)]
    pub(super) fn snapshot(
        &self,
        generation: DeltaGeneration,
    ) -> Option<(Vec<Bytes>, Option<Bound<Bytes>>)> {
        self.state.lock().ledgers.get(&generation).map(|ledger| {
            (
                ledger.keys.keys().cloned().collect(),
                match &ledger.unobserved {
                    Unobserved::From(bound) => Some(bound.clone()),
                    Unobserved::Nothing => None,
                },
            )
        })
    }

    /// The keys every ledger holds, checked against the running count.
    #[cfg(test)]
    fn key_count(&self) -> usize {
        let state = self.state.lock();
        assert_eq!(
            state.keys,
            state
                .ledgers
                .values()
                .map(|ledger| ledger.keys.len())
                .sum::<usize>(),
            "the running key count matches the ledgers"
        );
        state.keys
    }
}

#[cfg(test)]
mod tests;
