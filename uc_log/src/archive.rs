// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Peter Knego

//! The archive agent (spec §4): polls the log buffer from the durable
//! position, block-writes whatever accumulated (≤ max_block_bytes,
//! frame-aligned) as ONE journal record per block — seq = block index,
//! meta = block base position — with one fdatasync per block
//! (Durability::Consistent, the default), then advances the durable counter;
//! under the opt-in Durability::Eventual the counter advances after the
//! buffered write and the journal fsyncs asynchronously (see
//! `ArchiveConfig::durability` for the exact loss model). The poll
//! batching IS the group commit: fsync frequency scales with block rate,
//! not message rate, and there is no linger anywhere.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use uc_journal::{Durability, Journal, JournalConfig, JournalError};
use uc_protocol::v2::frame::{
    self, ClusterKind, FRAME_TYPE_CLUSTER, FRAME_TYPE_PADDING, FrameHeader, HEADER_LEN,
    read_cluster_prefix,
};

use crate::buffer::LogBuffer;

// The replay-session path (uc_net, M4) shares the archive's journal handle
// across the sender thread, so it must be `Send + Sync`. It is: `Journal` is
// `&self` throughout with internal locking (`Arc<Mutex<..>>`). Assert it at
// compile time so a regression here is loud rather than a distant trait error.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Journal>();
};

#[derive(Debug, thiserror::Error)]
pub enum ArchiveError {
    #[error("journal error: {0}")]
    Journal(#[from] JournalError),
    #[error("position {pos} is below the first archived block (first base {first_base})")]
    PositionPurged { pos: u64, first_base: u64 },
    /// Post-M7 follow-up: a recorded block whose frame headers are inconsistent
    /// with the block length (sub-header claimed length, or a frame overrunning
    /// the block). Archived blocks are journal-CRC-covered, so this is a
    /// recorder-side bug or on-disk corruption — surfaced as a diagnosable
    /// error (previously an unlabeled OOB slice panic in `Replay::next`).
    #[error(
        "corrupt archived block seq {seq} (base {base}): frame at off {off} claims len {claimed_len}, block len {block_len}"
    )]
    CorruptBlock {
        seq: u64,
        base: u64,
        off: usize,
        claimed_len: u32,
        block_len: usize,
    },
    /// Post-M7 follow-up: `LogBuffer::recordable_slice`'s frame walk hit a
    /// length word inconsistent with the committed region — a recorder-side
    /// invariant break (see `RecordableCorrupt`'s doc comment). Fail-stop
    /// rather than record a malformed block.
    #[error("recorder-side corrupt frame walk: {0:?}")]
    RecorderCorrupt(crate::buffer::RecordableCorrupt),
}

#[derive(Debug, Clone)]
pub struct ArchiveConfig {
    pub dir: PathBuf,
    /// Soft cap per recorded block; a single frame larger than this still
    /// records as one block (blocks are frame-aligned, never split a frame).
    pub max_block_bytes: usize,
    pub segment_size_bytes: u64,
    pub preallocate_segments: bool,
    /// Journal durability for recorded blocks. Default
    /// [`Durability::Consistent`]: the durable counter advances only after
    /// the block's fdatasync completes — the posture every UC gate and the
    /// spec's stated guarantees assume.
    ///
    /// [`Durability::Eventual`] advances the durable counter after the
    /// BUFFERED write (the journal fsyncs asynchronously): the archive acks
    /// positions that live only in the page cache. Durability then comes
    /// from replication, not disk — a process crash loses nothing, but a
    /// power-loss/host failure can drop acked bytes, and a node can restart
    /// with a shorter log than it reported durable (the same posture as
    /// Aeron Archive `file.sync.level=0` or Kafka acks-without-flush).
    /// Opt-in for benchmarks and deployments that explicitly choose
    /// replication-durability; never the default.
    pub durability: Durability,
    /// Eventual mode only: the journal writer's async-fsync interval (see
    /// `JournalConfig::eventual_fsync_interval` for the lump-size trade-off).
    /// Ignored under Consistent.
    pub eventual_fsync_interval: std::time::Duration,
}

impl ArchiveConfig {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            max_block_bytes: 1024 * 1024,
            segment_size_bytes: 64 * 1024 * 1024,
            preallocate_segments: true,
            durability: Durability::Consistent,
            eventual_fsync_interval: std::time::Duration::from_millis(1),
        }
    }
}

/// Counters the archive agent exports for `/metrics` (issue #172). Plain
/// `AtomicU64` cells in the `uc_net::SenderStats` pattern: the archive agent is
/// the only writer (`Relaxed` stores), the scrape reads `Relaxed`.
#[derive(Default, Debug)]
pub struct ArchiveStats {
    /// Blocks this process has recorded (a counter; `Archive::blocks_recorded`
    /// is the journal block index, which also counts blocks recovered at open).
    pub blocks_recorded: AtomicU64,
    /// Payload bytes of those blocks.
    pub bytes_recorded: AtomicU64,
    /// Journal fsyncs attributable to the archive. Consistent mode: one
    /// fdatasync per recorded block (plus one per segment roll, not counted
    /// here). Eventual mode: the journal fsyncs asynchronously, so this counts
    /// each ADVANCE of the journal's durable-block count the archive observes;
    /// two flushes landing between two looks count once.
    pub fsyncs: AtomicU64,
    /// Eventual mode only: bytes recorded (buffered-written) but not yet
    /// covered by a journal fsync. Always 0 in Consistent mode.
    pub pending_flush_bytes: AtomicU64,
}

pub struct Archive {
    journal: Arc<Journal>,
    cfg: ArchiveConfig,
    durable_pos: u64,
    next_block_seq: u64,
    /// Lowest stream position still replayable from this archive: the base of
    /// the FIRST retained journal block, `== durable_pos` when the journal is
    /// empty. Tracked across `open` (recovered from `journal.first_seq()`'s
    /// block meta), `do_work` (first block seeds it), `truncate_to` (the
    /// first-block arm re-seeds it), and `purge_below` (recomputed after the
    /// journal drops leading segments). This is the real "floor" reported in
    /// every `PositionPurged`.
    first_base: u64,
    /// The leadership term of the last non-padding frame observed by `do_work`'s
    /// header walk (M4, spec §6). A frame whose term differs from this is a
    /// term transition — recorded into `term_observations` as
    /// `(term, that frame's base position)`. Reset to 0 by `truncate_to` (see
    /// there): re-observing an already-known term downstream is harmless (the
    /// SM's `DataTermObserved` handler is idempotent for `term <= last`).
    last_observed_term: u32,
    /// Term transitions detected post-fsync, position-ordered by construction
    /// (blocks record the contiguous prefix in order). Drained by
    /// `take_term_observations`.
    term_observations: Vec<(u32, u64)>,
    /// M7 (spec 2026-07-13), spec §4.3/§4.6 (plan 1 task 2): `(frame-END
    /// position, payload-after-prefix bytes)` for every `FRAME_TYPE_CLUSTER`
    /// frame of kind `Membership` durably recorded since the last
    /// `take_config_observations` call — detected in the SAME header walk as
    /// `term_observations` (one scan, two outputs). Every other `CLUSTER`
    /// kind (ScheduleTable, Settings) is the cluster FSM's own business at
    /// commit and never reaches this feed. Position-ordered by construction.
    /// `frame_end = base + off + align_frame_len(h.length)` is the effect
    /// point matching `ConfigRecord.position` semantics. Reset by
    /// `truncate_to` exactly like `term_observations`: any observation from a
    /// dropped tail is stale and must not be re-fed as if still durable.
    config_observations: Vec<(u64, Vec<u8>)>,
    /// The highest `time_ns` stamp seen by `observe_terms`'s header walk
    /// (time-and-timers spec §3.2), published to the cnc `log_time_ns` word
    /// after every recorded block. Monotonic — `do_work` never lowers the
    /// word even if this value would (it can't: it only grows). NOT reset by
    /// `truncate_to` (Task 0 step 2): a truncated tail's stamps were already
    /// published and a new leader's `seed_stamp` must still be `>=` them.
    last_time_ns: u64,
    /// Exported counters (issue #172); see [`ArchiveStats`].
    stats: Arc<ArchiveStats>,
    /// Eventual mode only: `(journal seq, block bytes)` for blocks written
    /// but not yet seen fsync-durable. Empty in Consistent mode.
    unflushed: VecDeque<(u64, u64)>,
    /// Eventual mode only: sum of the byte lengths in `unflushed`.
    unflushed_bytes: u64,
    /// Eventual mode only: the last `Journal::durable_count` observed.
    last_durable_count: u64,
}

/// How many recorded blocks `Archive::open` walks back looking for a
/// non-padding frame to recover the log-time seed from. One is normally
/// enough; a block that is entirely wrap padding is possible, and this bounds
/// the scan so a pathological journal cannot make `open` walk the whole log.
const RECOVER_TIME_BLOCK_SCAN: u32 = 8;

/// Highest `time_ns` over the non-padding frames of one recorded block, or
/// `None` if the block holds no non-padding frame. Header-only walk with the
/// same defensive stop as `Archive::observe_terms`.
fn max_frame_time_ns(block: &[u8]) -> Option<u64> {
    let mut off = 0usize;
    let mut best: Option<u64> = None;
    while off + HEADER_LEN <= block.len() {
        let h = frame::read_header(&block[off..]);
        let aligned = frame::align_frame_len(h.length as usize);
        if (h.length as usize) < HEADER_LEN || off + aligned > block.len() {
            break;
        }
        if h.frame_type != FRAME_TYPE_PADDING {
            best = Some(best.map_or(h.time_ns, |b: u64| b.max(h.time_ns)));
        }
        off += aligned;
    }
    best
}

impl Archive {
    /// Open the journal and recover the durable frontier: the last block's
    /// base position + length. Fresh dir -> position 0.
    pub fn open(cfg: ArchiveConfig) -> Result<Self, ArchiveError> {
        let jcfg = JournalConfig {
            segment_size_bytes: cfg.segment_size_bytes,
            durability: cfg.durability,
            eventual_fsync_interval: cfg.eventual_fsync_interval,
            preallocate_segments: cfg.preallocate_segments,
            ..JournalConfig::new(&cfg.dir)
        };
        let journal = Arc::new(Journal::open(jcfg)?);
        let (durable_pos, next_block_seq) = match journal.last_seq() {
            None => (0, 0),
            Some(last) => {
                let (meta, payload) = journal
                    .read(last)?
                    .expect("last_seq block must be readable");
                (meta + payload.len() as u64, last + 1)
            }
        };
        // Recover the floor from the FIRST retained block's meta (a
        // purged-then-reopened journal keeps correct bounds); `durable_pos`
        // (== 0 here) when the journal is empty.
        let first_base = match journal.first_seq() {
            None => durable_pos,
            Some(first) => journal.read(first)?.expect("first block readable").0,
        };
        // Time-and-timers spec §3.2 (final-review C1): recover the log-time
        // seed from the journal. The cnc page is recreated zeroed every boot
        // and the archive only publishes `log_time_ns` after recording a NEW
        // block, so without this a node that restarts and wins an election
        // before recording anything would seed its appender with 0 and stamp
        // from its raw wall clock — below the previous leader's last stamp if
        // this host's clock lags. Stamps are non-decreasing along the log, so
        // the last non-padding frame carries the maximum: walk the last
        // recorded block's frame headers (exactly as `observe_terms` does) and
        // step back a bounded number of blocks while we only find padding.
        let mut last_time_ns = 0u64;
        if let Some(last) = journal.last_seq() {
            let floor = journal.first_seq().unwrap_or(last);
            let mut seq = last;
            for _ in 0..RECOVER_TIME_BLOCK_SCAN {
                if let Some((_meta, payload)) = journal.read(seq)?
                    && let Some(t) = max_frame_time_ns(&payload)
                {
                    last_time_ns = t;
                    break;
                }
                if seq == floor {
                    break;
                }
                seq -= 1;
            }
        }

        Ok(Self {
            journal,
            cfg,
            durable_pos,
            next_block_seq,
            first_base,
            last_observed_term: 0,
            term_observations: Vec::new(),
            config_observations: Vec::new(),
            last_time_ns,
            stats: Arc::new(ArchiveStats::default()),
            unflushed: VecDeque::new(),
            unflushed_bytes: 0,
            last_durable_count: 0,
        })
    }

    /// The log-time seed recovered from the journal at `open` — the highest
    /// `time_ns` stamp on a non-padding frame in the last recorded block(s).
    /// The node stores this into the cnc `log_time_ns` word BEFORE any agent
    /// runs, so a restarted node that wins the next election seeds its
    /// appender's clamp from it and can never stamp below the previous
    /// leader's last stamp (time-and-timers spec §3.2). `0` only for a fresh
    /// instance dir (empty journal), where the first stamp is wall time.
    #[inline]
    pub fn recovered_log_time_ns(&self) -> u64 {
        self.last_time_ns
    }

    /// Where the log resumes after recovery (counters.prime(this)).
    #[inline]
    pub fn recovered_position(&self) -> u64 {
        self.durable_pos
    }

    /// The exported counters, shared with the metrics scrape.
    pub fn stats(&self) -> Arc<ArchiveStats> {
        Arc::clone(&self.stats)
    }

    /// A truncation or wipe rewrote the journal tail: the unflushed ledger and
    /// the watermark it was tracking describe seqs that no longer exist.
    fn reset_flush_tracking(&mut self) {
        self.unflushed.clear();
        self.unflushed_bytes = 0;
        self.last_durable_count = self.journal.durable_count();
        self.stats.pending_flush_bytes.store(0, Ordering::Relaxed);
    }

    /// Eventual mode: retire blocks the journal has since fsynced, count each
    /// advance of its durable-block count as a flush, and publish the backlog.
    /// Not called in Consistent mode, where `pending_flush_bytes` stays 0.
    fn refresh_flush_backlog(&mut self) {
        let n = self.journal.durable_count();
        if n > self.last_durable_count {
            self.last_durable_count = n;
            self.stats.fsyncs.fetch_add(1, Ordering::Relaxed);
        }
        while let Some(&(seq, bytes)) = self.unflushed.front() {
            if seq < n {
                self.unflushed.pop_front();
                self.unflushed_bytes -= bytes;
            } else {
                break;
            }
        }
        self.stats
            .pending_flush_bytes
            .store(self.unflushed_bytes, Ordering::Relaxed);
    }

    #[inline]
    pub fn blocks_recorded(&self) -> u64 {
        self.next_block_seq
    }

    /// Lowest position still replayable from this archive: base of the first
    /// retained block; `== recovered_position()` when the journal is empty.
    /// Task 4's purge driver and Task 5's gap guard both read this.
    #[inline]
    pub fn first_base(&self) -> u64 {
        self.first_base
    }

    /// Whether `open()` found and healed a torn active-segment tail (an
    /// incomplete/garbage record left by a process that died mid-write). M11's
    /// offline backup verify reports this rather than treating it as a failure
    /// (the copy of a running node's log is crash-equivalent by construction).
    #[inline]
    pub fn healed_torn_tail(&self) -> bool {
        self.journal.healed_torn_tail()
    }

    /// Purge journal blocks strictly below the block COVERING `pos` (the
    /// covering block is retained — a replay at `pos` must succeed after).
    /// No-op if `pos <= first_base`, if no block covers `pos`, or if the
    /// covering block is already the first retained one. Returns the new
    /// `first_base`.
    ///
    /// Purge is SEGMENT-granular (`Journal::purge_before` drops whole
    /// non-active segment files), so the new floor is the first record meta of
    /// the first surviving segment — always `<= pos`. The active-segment guard
    /// in `purge_before` is extra slack: we never ask it to touch the covering
    /// block's segment because we purge strictly below `covering_seq`.
    pub fn purge_below(&mut self, pos: u64) -> Result<u64, ArchiveError> {
        if pos <= self.first_base {
            return Ok(self.first_base);
        }
        let Some((covering_seq, _base)) = find_block(&self.journal, pos)? else {
            // `pos` below the first block (can't happen given the guard above)
            // or the journal is empty: nothing to purge.
            return Ok(self.first_base);
        };
        let first_seq = self
            .journal
            .first_seq()
            .expect("find_block returned Some => non-empty journal");
        // Only purge when the covering block is strictly above the first
        // retained one. `covering_seq - 1 >= first_seq`, so `purge_before` drops
        // exactly the segments below the covering block's segment and never the
        // covering block itself (whose segment's last seq >= covering_seq).
        // (Guarding on `covering_seq > first_seq` rather than a bare
        // `saturating_sub(1)` avoids purge_before(0) dropping a lone first
        // segment whose last seq is 0.)
        if covering_seq > first_seq {
            self.journal.purge_before(covering_seq - 1)?;
            self.first_base = match self.journal.first_seq() {
                None => self.durable_pos,
                Some(first) => self.journal.read(first)?.expect("first block readable").0,
            };
        }
        Ok(self.first_base)
    }

    /// M6 Task 6: adopt `pos` as this archive's floor WITHOUT any bytes — the
    /// receiving side of a snapshot session (a fresh learner) has just installed
    /// the state below `pos` from the shipped snapshot, so the archive advances
    /// its durable frontier to `pos` and the next block records at base `pos`.
    ///
    /// Legal only for an EMPTY archive whose frontier is at/below `pos` (the
    /// learner-join case). A non-empty archive already covering `pos` treats it
    /// as a no-op (a mid-life follower ignores an AdoptFloor for state it has);
    /// a non-empty archive BELOW `pos` errors — adopting would orphan the real
    /// prefix in `[durable, pos)`. Returns the new `durable`/`first_base`.
    pub fn adopt_floor(&mut self, pos: u64) -> Result<u64, ArchiveError> {
        if self.durable_pos >= pos {
            return Ok(self.durable_pos); // already covered — no-op
        }
        if self.journal.last_seq().is_some() {
            // Wipe-and-adopt (nightly 33488022809). A floor the leader ships
            // is at or below its commit, so every byte this archive holds
            // below it is committed history the snapshot subsumes — and the
            // span `[durable, pos)` is purged at the leader, so nothing can
            // ever fill it. Refusing here wedged a learner for good (it could
            // neither fetch the span nor adopt the floor); dropping the
            // journal and adopting is the same posture `NoCommonPrefix`'s
            // wipe-and-rejoin takes. The node re-primes the counters at the
            // new floor and re-seeds the SM's lineage from the leader's map
            // before commanding this, exactly as for an empty archive.
            self.journal.truncate_all()?.wait()?;
            self.next_block_seq = 0;
            self.last_observed_term = 0;
            self.term_observations.clear();
            self.config_observations.clear();
            self.reset_flush_tracking();
        }
        self.durable_pos = pos;
        self.first_base = pos;
        Ok(pos)
    }

    /// Test/replay access to the underlying journal.
    pub fn journal(&self) -> &Journal {
        &self.journal
    }

    /// A shared handle to the underlying journal, for a replay source that
    /// outlives this borrow (the sender's NAK replay path, M4). Cheap clone —
    /// the journal itself is `&self` with internal locking.
    pub fn journal_arc(&self) -> Arc<Journal> {
        Arc::clone(&self.journal)
    }

    /// One duty cycle: record at most one block. Returns Ok(true) if work was
    /// done. The durable counter is advanced ONLY after Notifier::wait()
    /// returns — post-fdatasync under Consistent durability, post-buffered-
    /// write under Eventual (the journal's async fsync trails).
    pub fn do_work(&mut self, buffer: &LogBuffer) -> Result<bool, ArchiveError> {
        let slice = buffer
            .recordable_slice(self.durable_pos, self.cfg.max_block_bytes)
            .map_err(|c| {
                // DIAGNOSTIC (nightly elle_partition fail-stop): dump the buffer
                // state before the caller turns this into a fail-stop panic.
                eprintln!(
                    "{}  archive: first_base={} next_block_seq={}",
                    buffer.corrupt_report(&c),
                    self.first_base,
                    self.next_block_seq,
                );
                ArchiveError::RecorderCorrupt(c)
            })?;
        if slice.is_empty() {
            if self.cfg.durability == Durability::Eventual && !self.unflushed.is_empty() {
                self.refresh_flush_backlog();
            }
            return Ok(false);
        }
        let base = self.durable_pos;
        let notifier = self
            .journal
            .append(self.next_block_seq, self.durable_pos, slice)?;
        let len = slice.len() as u64;
        // If wait() errors here, next_block_seq is left unadvanced, so a
        // retry would hit NonMonotonicSeq — acceptable because a Consistent-
        // mode fsync failure poisons the journal fail-stop; the archive is
        // not retryable across it.
        notifier.wait()?;
        // Post-fsync term observation (M4): walk the (now durable) block's frame
        // headers for leadership-term transitions. Cheap — headers only, no
        // payload touch. `slice` is the contiguous prefix in stream order, so
        // the pushed observations are position-ordered by construction.
        self.observe_terms(slice, base);
        // Time-and-timers spec §3.2: the highest recorded stamp, the seed for
        // the next leader and the `uc2_log_time_ns` gauge. Never lowered — the
        // archive is the single writer of this word, so read-then-write here
        // is race-free.
        let cur = buffer.cnc().log_time_ns();
        if self.last_time_ns > cur {
            buffer.cnc().store_log_time_ns(self.last_time_ns);
        }
        // The first block ever recorded (fresh journal, or one just cleared by a
        // first-block `truncate_to`) seeds the floor at its base.
        if self.next_block_seq == 0 {
            self.first_base = base;
        }
        let seq = self.next_block_seq;
        self.durable_pos += len;
        self.next_block_seq += 1;
        buffer.counters().durable.store_release(self.durable_pos);
        self.stats.blocks_recorded.fetch_add(1, Ordering::Relaxed);
        self.stats.bytes_recorded.fetch_add(len, Ordering::Relaxed);
        if self.cfg.durability == Durability::Eventual {
            self.unflushed.push_back((seq, len));
            self.unflushed_bytes += len;
            self.refresh_flush_backlog();
        } else {
            // Consistent: `notifier.wait()` above returned post-fdatasync.
            self.stats.fsyncs.fetch_add(1, Ordering::Relaxed);
        }
        Ok(true)
    }

    /// Walk `block`'s frame headers (payload of the record whose base stream
    /// position is `base`), recording each leadership-term transition into
    /// `term_observations` as `(term, base position of the transition's first
    /// frame)`. PADDING frames are skipped (a wrap padding carries a stale term
    /// stamp and is not a real term boundary). Header-only, so it never reads
    /// payload bytes (except a `CLUSTER` frame's own 8-byte kind prefix, which
    /// is itself part of the block already brought into memory to record it).
    fn observe_terms(&mut self, block: &[u8], base: u64) {
        let mut off = 0usize;
        while off + HEADER_LEN <= block.len() {
            let h = frame::read_header(&block[off..]);
            let aligned = frame::align_frame_len(h.length as usize);
            // Defense in depth: a sub-header or zero length would stall the walk
            // (archived blocks are frame-aligned + CRC-validated, so unreachable
            // on real input). Stop rather than spin/over-index.
            if (h.length as usize) < HEADER_LEN || off + aligned > block.len() {
                break;
            }
            if h.frame_type != FRAME_TYPE_PADDING && h.leadership_term_id != self.last_observed_term
            {
                self.term_observations
                    .push((h.leadership_term_id, base + off as u64));
                self.last_observed_term = h.leadership_term_id;
            }
            if h.frame_type != FRAME_TYPE_PADDING && h.time_ns > self.last_time_ns {
                self.last_time_ns = h.time_ns;
            }
            // Spec §4.3/§4.6 (plan 1 task 2): `CLUSTER` frames in the same
            // header walk. `aligned` is already the frame's end offset within
            // `block` — `base + off + aligned` is the frame-END stream
            // position (the adoption effect point, matching
            // `ConfigRecord.position`). The kernel's durable-time membership
            // feed only wants `Membership` payloads, after the prefix; every
            // other kind (ScheduleTable, Settings) is the cluster FSM's own
            // business at commit and the walk does not look at it.
            if h.frame_type == FRAME_TYPE_CLUSTER {
                let body = &block[off + HEADER_LEN..off + h.length as usize];
                if let Some((ClusterKind::Membership, payload)) = read_cluster_prefix(body) {
                    self.config_observations
                        .push((base + off as u64 + aligned as u64, payload.to_vec()));
                }
            }
            off += aligned;
        }
    }

    /// Drain the CONFIG-frame observations detected since the last call (M7):
    /// `(frame-END position, payload bytes)`, position-ordered. Fed by the
    /// consensus agent as `Event::ConfigObserved` — the follower / boot-recovery
    /// half of config adoption (the leader's own append path feeds itself
    /// directly at append time; this is how everyone ELSE learns of it once it
    /// is durable).
    pub fn take_config_observations(&mut self) -> Vec<(u64, Vec<u8>)> {
        std::mem::take(&mut self.config_observations)
    }

    /// Drain the term transitions detected since the last call (M4). Each entry
    /// is `(term, base position of that term's first frame in the recorded
    /// stream)` — the NewTerm frame's position for an election-opened term.
    /// Position-ordered. The consensus agent (Task 8) feeds these to the SM as
    /// `DataTermObserved`, which is idempotent for already-known terms.
    pub fn take_term_observations(&mut self) -> Vec<(u32, u64)> {
        std::mem::take(&mut self.term_observations)
    }

    /// Put back observations the caller could not deliver (a full channel), so
    /// the next duty cycle retries them. They are re-queued AHEAD of anything
    /// observed since, preserving position order — the SM's `DataTermObserved`
    /// handler only ever extends the map, so an out-of-order delivery would
    /// silently drop map entries. Lossless delivery matters: nothing
    /// re-derives a dropped observation short of a restart's journal re-scan,
    /// and a map missing terms it holds bytes for makes reconcile see false
    /// divergence and truncate committed data (2026-08-16 hunt).
    pub fn retain_term_observations(&mut self, mut unsent: Vec<(u32, u64)>) {
        unsent.append(&mut self.term_observations);
        self.term_observations = unsent;
    }

    /// Truncate the archived stream to end exactly at `pos` (spec §4, election
    /// reconciliation): drop whole blocks at/above `pos` and re-append the
    /// partial prefix of the block that contains it. `pos` must be a frame
    /// boundary within `(first archived base ..= durable frontier]`.
    ///
    /// `pos == durable frontier` is a no-op; `pos > frontier` errors (truncation
    /// never extends); `pos` below the first archived base is `PositionPurged`.
    ///
    /// This method touches only the journal and the archive's own cursors
    /// (`durable_pos` / `next_block_seq`). The CALLER (the consensus agent,
    /// Task 8) is responsible for resetting the buffer counters afterward
    /// (`counters.prime(pos)`) and re-deriving everything volatile.
    ///
    /// # First-block truncation (M4 carry #3)
    ///
    /// A cut at or inside the FIRST archived block cannot be expressed via
    /// `Journal::truncate_after` (it keeps every record with `seq <= keep_seq`
    /// and so can never remove the earliest block). This IS reachable in an
    /// early-life contested election: a node fsyncs its term-1 `NewTerm` frame,
    /// is partitioned before any datagram lands, and a peer wins term 2 at
    /// base 0; on heal, reconciliation yields `Truncate{to: 0}` → `pos ==
    /// first_base` → `lo == first`. Pre-fix this returned an `UnsupportedTruncation`
    /// fail-stop that recurred on every restart (a permanent single-node loss).
    ///
    /// It is now supported by clearing the whole journal (`Journal::truncate_all`)
    /// and re-seeding the surviving prefix `[first_base, pos)` as a fresh block
    /// seq 0. `pos == first_base` (drop everything) leaves the journal empty.
    pub fn truncate_to(&mut self, pos: u64) -> Result<(), ArchiveError> {
        if pos == self.durable_pos {
            return Ok(());
        }
        if pos > self.durable_pos {
            return Err(ArchiveError::PositionPurged {
                pos,
                first_base: self.first_base,
            });
        }
        // Alignment is only meaningful for a position we will actually cut at;
        // out-of-range values are rejected above and never reach here.
        debug_assert!(
            pos.is_multiple_of(frame::FRAME_ALIGNMENT as u64),
            "truncation positions are frame boundaries"
        );
        let (Some(first), Some(last)) = (self.journal.first_seq(), self.journal.last_seq()) else {
            return Err(ArchiveError::PositionPurged {
                pos,
                first_base: self.first_base,
            });
        };
        let (first_base, _) = self.journal.read(first)?.expect("first block readable");
        if pos < first_base {
            return Err(ArchiveError::PositionPurged {
                pos,
                first_base: self.first_base,
            });
        }
        // Binary search: greatest block with base <= pos (replay_from's shape).
        let (mut lo, mut hi) = (first, last);
        while lo < hi {
            let mid = lo + (hi - lo).div_ceil(2);
            let (meta, _) = self.journal.read(mid)?.expect("block readable");
            if meta <= pos { lo = mid } else { hi = mid - 1 }
        }
        let (base, bytes) = self.journal.read(lo)?.expect("block readable");
        // A cut at or inside the FIRST archived block (drop it whole when
        // pos == first_base, or shrink it when pos is inside it) is inexpressible
        // via `truncate_after`, which can never remove the earliest block. Clear
        // the whole journal instead and re-seed the surviving prefix as a fresh
        // block seq 0. `base == first_base` here (lo == first).
        if lo == first {
            let keep = (pos - base) as usize;
            debug_assert!(
                keep < bytes.len(),
                "first-block cut must be strictly inside the block"
            );
            let prefix = bytes[..keep].to_vec();
            self.journal.truncate_all()?.wait()?;
            if pos > base {
                // Re-append the surviving prefix [base, pos) as block seq 0.
                self.journal.append(0, base, &prefix)?.wait()?;
                self.next_block_seq = 1;
            } else {
                // pos == base == first_base: keep nothing.
                self.next_block_seq = 0;
            }
            self.durable_pos = pos;
            // The first block was rewritten (or dropped): the floor is now the
            // re-seeded prefix's base, which equals `base` (== old first_base);
            // when `pos == base` the journal is empty and the floor is `pos`
            // (== base). Either way the surviving floor is `base`.
            self.first_base = base;
            self.last_observed_term = 0;
            self.term_observations.clear();
            self.config_observations.clear();
            self.reset_flush_tracking();
            return Ok(());
        }
        if base == pos {
            // pos is exactly this block's start: drop it and everything after,
            // keeping blocks [first, lo).
            self.journal.truncate_after(lo - 1)?.wait()?;
            self.next_block_seq = lo;
        } else {
            // Partial block: keep [base, pos) — drop the block, re-append its
            // prefix at the same seq (a monotonic append since lo > lo - 1).
            let keep = (pos - base) as usize;
            debug_assert!(keep < bytes.len());
            self.journal.truncate_after(lo - 1)?.wait()?;
            self.journal.append(lo, base, &bytes[..keep])?.wait()?;
            self.next_block_seq = lo + 1;
        }
        self.durable_pos = pos;
        // The recorded stream changed under us: reset the term-observation
        // cursor (M4). Simplest correct choice — drop any pending observations
        // and re-stamp terms as the truncated tail is re-recorded. Re-observing
        // an already-known term is harmless (the SM's `DataTermObserved` handler
        // is idempotent for `term <= last`); walking the map back to the exact
        // covering term is the caller's job if it ever needs it.
        self.last_observed_term = 0;
        self.term_observations.clear();
        self.config_observations.clear();
        self.reset_flush_tracking();
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayFrame {
    pub position: u64,
    pub header: FrameHeader,
    pub payload: Vec<u8>,
}

/// Sequential frame reader over archived blocks. Not a std::Iterator because
/// journal reads are fallible.
pub struct Replay<'a> {
    journal: &'a Journal,
    /// next block seq to read; > last_seq means exhausted
    seq: u64,
    last_seq: Option<u64>,
    block: Vec<u8>,
    block_base: u64,
    off: usize,
    /// skip frames below this position (mid-block replay starts)
    skip_below: u64,
}

impl std::fmt::Debug for Replay<'_> {
    // `Journal` is not `Debug`; surface the replay's cursor state instead (a
    // `Result<Replay, _>` is `{:?}`-printed by tests when an unexpected `Ok`
    // arrives where `PositionPurged` was asserted).
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Replay")
            .field("seq", &self.seq)
            .field("last_seq", &self.last_seq)
            .field("block_base", &self.block_base)
            .field("off", &self.off)
            .field("skip_below", &self.skip_below)
            .finish_non_exhaustive()
    }
}

impl Replay<'_> {
    #[allow(clippy::should_implement_trait)] // fallible journal reads: not std::Iterator
    pub fn next(&mut self) -> Result<Option<ReplayFrame>, ArchiveError> {
        loop {
            if self.off >= self.block.len() {
                let Some(last) = self.last_seq else {
                    return Ok(None);
                };
                if self.seq > last {
                    return Ok(None);
                }
                let (meta, payload) = self
                    .journal
                    .read(self.seq)?
                    .expect("block in [first,last] must be readable");
                debug_assert!(
                    self.block.is_empty() || meta == self.block_base + self.block.len() as u64,
                    "archived blocks must be position-contiguous"
                );
                self.block_base = meta;
                self.block = payload;
                self.off = 0;
                self.seq += 1;
            }
            // Defense in depth (mirrors `observe_terms`'s walk guard): a
            // sub-header remainder or a frame overrunning the block would
            // previously OOB-panic at the header read / payload slice below.
            if self.block.len() - self.off < HEADER_LEN {
                return Err(ArchiveError::CorruptBlock {
                    seq: self.seq.saturating_sub(1),
                    base: self.block_base,
                    off: self.off,
                    claimed_len: 0,
                    block_len: self.block.len(),
                });
            }
            let hdr = frame::read_header(&self.block[self.off..]);
            let total = hdr.length as usize;
            let aligned = frame::align_frame_len(total);
            if total < HEADER_LEN || self.off + aligned > self.block.len() {
                return Err(ArchiveError::CorruptBlock {
                    seq: self.seq.saturating_sub(1),
                    base: self.block_base,
                    off: self.off,
                    claimed_len: hdr.length,
                    block_len: self.block.len(),
                });
            }
            let position = self.block_base + self.off as u64;
            let payload_range = self.off + HEADER_LEN..self.off + total;
            self.off += aligned;
            if hdr.frame_type == FRAME_TYPE_PADDING || position < self.skip_below {
                continue;
            }
            return Ok(Some(ReplayFrame {
                position,
                header: hdr,
                payload: self.block[payload_range].to_vec(),
            }));
        }
    }
}

/// Binary-search the archived blocks for the one whose payload contains `pos`:
/// the block with the greatest base `<= pos`. Returns its `(seq, base)`, or
/// `None` when there are no blocks or `pos` is below the first archived base
/// (purged). Extracted verbatim from `replay_from`'s search; shared with the
/// sender's NAK replay path (M4).
///
/// PURGE-RACE TOLERANCE (post-M7 t3b, #166): this is called LOCK-FREE by the
/// sender's `serve_nak_from_journal` (it holds no purge lock), so a concurrent
/// `purge_below` can drop the segment backing `first`/`mid`/`lo` in the window
/// between the `first_seq()`/`last_seq()` snapshot and any read below — a read
/// of a since-purged seq then returns `Ok(None)`. That says the SEARCH was
/// overtaken, not that `pos` is purged: blocks far below `pos` may be the ones
/// that went. So a vanished block restarts the search whenever the floor moved,
/// and `Ok(None)` means only "below the floor" (every caller acts on that:
/// the sender upgrades the follower to a tier install or a snapshot session).
/// Each restart needs `first_seq` to have risen, so the loop ends when the
/// purge stops, or once the floor passes `pos`. A block missing under an
/// UNMOVED floor (a concurrent truncation) is still `Ok(None)`. A genuine
/// journal I/O error propagates via `?`. Exercised by `tests/archive_stress.rs`
/// (arm D) and the `find_block_*` unit tests below, which place a purge between
/// two chosen reads.
pub fn find_block(journal: &Journal, pos: u64) -> Result<Option<(u64, u64)>, ArchiveError> {
    find_block_with(journal, pos, |seq| journal.read(seq))
}

/// [`find_block`] with its block read passed in, so a test can move the floor
/// at an exact point of the search.
fn find_block_with(
    journal: &Journal,
    pos: u64,
    mut read: impl FnMut(u64) -> Result<Option<(u64, Vec<u8>)>, uc_journal::JournalError>,
) -> Result<Option<(u64, u64)>, ArchiveError> {
    loop {
        let (Some(first), Some(last)) = (journal.first_seq(), journal.last_seq()) else {
            return Ok(None);
        };
        match search_blocks(&mut read, pos, first, last)? {
            BlockSearch::Found(seq, base) => return Ok(Some((seq, base))),
            BlockSearch::BelowFirst => return Ok(None),
            BlockSearch::Vanished => {
                if journal.first_seq().is_none_or(|now| now <= first) {
                    return Ok(None);
                }
            }
        }
    }
}

/// One pass of [`find_block`]'s search over the `[first, last]` snapshot.
enum BlockSearch {
    Found(u64, u64),
    /// `pos` is below the first block's base: purged.
    BelowFirst,
    /// A block in the snapshot could not be read: purged (or truncated) while
    /// the search ran, which says nothing about `pos`.
    Vanished,
}

fn search_blocks(
    read: &mut impl FnMut(u64) -> Result<Option<(u64, Vec<u8>)>, uc_journal::JournalError>,
    pos: u64,
    first: u64,
    last: u64,
) -> Result<BlockSearch, ArchiveError> {
    let Some((first_meta, _)) = read(first)? else {
        return Ok(BlockSearch::Vanished);
    };
    if pos < first_meta {
        return Ok(BlockSearch::BelowFirst);
    }
    // greatest block with base <= pos
    let (mut lo, mut hi) = (first, last);
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        let Some((meta, _)) = read(mid)? else {
            return Ok(BlockSearch::Vanished);
        };
        if meta <= pos { lo = mid } else { hi = mid - 1 }
    }
    let Some((base, _)) = read(lo)? else {
        return Ok(BlockSearch::Vanished);
    };
    Ok(BlockSearch::Found(lo, base))
}

/// Replay archived frames starting at `pos` over a bare `&Journal` — the
/// shared-handle counterpart of [`Archive::replay_from`] for callers holding a
/// [`journal_arc`](Archive::journal_arc) clone WITHOUT the `Archive` (the
/// sender-thread shape, M4: journal reads racing the archive agent's
/// appends/fsyncs, which `Journal`'s internal locking makes safe — blocks
/// appended concurrently land strictly above the `last_seq` snapshot taken
/// here and are never read).
///
/// # Return contract — the `Some(exhausted)` / `None` split (T2)
///
/// The two return shapes are the shared-handle mirror of `Archive::replay_from`'s
/// exhausted-vs-`PositionPurged` split, NOT an accidental asymmetry:
///
/// - `Ok(Some(replay))` — a drainable replay. This covers both a `pos` inside
///   the retained range (yields its frames) AND a `pos` at/beyond the durable
///   frontier or on an EMPTY journal (a constructible replay that drains to
///   nothing — the caller is CAUGHT UP, not missing data). `replay_from`
///   returns `Ok(exhausted)` for these same two cases.
/// - `Ok(None)` — `pos` is below the first archived block: the covering bytes
///   are PURGED and gone (the caller must upgrade to a snapshot session). This
///   is where `replay_from` returns `Err(PositionPurged)`; the free function has
///   no `Archive` floor bookkeeping to report, so it collapses that to `None`.
///
/// So empty-journal → `Some(exhausted)` (caught up to nothing) and below-floor →
/// `None` (purged) are deliberately different: "caught up" and "data gone" are
/// distinct outcomes a caller must handle differently, exactly as `replay_from`
/// distinguishes them.
///
/// LIFETIME/RACE CONTRACT (as `Archive::replay_from`): `pos` is a frame start,
/// and the blocks in the returned replay's `[seq, last_seq]` snapshot must not
/// be purged/truncated/rewritten while it is drained — `Replay::next` expects
/// every block in its range readable. Concurrent APPENDS are fine.
///
/// `#[doc(hidden)]`: this is test-support / a future-adoption seam (the
/// sender's deep-NAK path currently has its own `serve_nak_from_journal`
/// replay); it is exercised by `tests/archive_stress.rs` and the unit test
/// below, but is not part of the crate's stable surface.
#[doc(hidden)]
pub fn replay_journal_from(
    journal: &Journal,
    pos: u64,
) -> Result<Option<Replay<'_>>, ArchiveError> {
    let Some(last) = journal.last_seq() else {
        // Empty journal: an exhausted replay (mirrors replay_from's shape).
        return Ok(Some(Replay {
            journal,
            seq: 1,
            last_seq: None,
            block: Vec::new(),
            block_base: 0,
            off: 0,
            skip_below: 0,
        }));
    };
    let Some((lo, _base)) = find_block(journal, pos)? else {
        return Ok(None); // below the first archived block (purged)
    };
    Ok(Some(Replay {
        journal,
        seq: lo,
        last_seq: Some(last),
        block: Vec::new(),
        block_base: 0,
        off: 0,
        skip_below: pos,
    }))
}

impl Archive {
    /// Replay archived frames starting at `pos` (a frame start). Positions at
    /// or beyond the durable frontier yield an empty replay. Positions below
    /// the first archived block are gone (purged) -> error.
    pub fn replay_from(&self, pos: u64) -> Result<Replay<'_>, ArchiveError> {
        let exhausted = Replay {
            journal: self.journal.as_ref(),
            seq: 1,
            last_seq: None,
            block: Vec::new(),
            block_base: 0,
            off: 0,
            skip_below: 0,
        };
        if pos >= self.durable_pos {
            return Ok(exhausted);
        }
        let Some(last) = self.journal.last_seq() else {
            return Ok(exhausted);
        };
        let Some((lo, _base)) = find_block(&self.journal, pos)? else {
            // pos < durable frontier but below the first archived block: purged.
            // Report the tracked floor (the first retained block's base).
            return Err(ArchiveError::PositionPurged {
                pos,
                first_base: self.first_base,
            });
        };
        Ok(Replay {
            journal: self.journal.as_ref(),
            seq: lo,
            last_seq: Some(last),
            block: Vec::new(),
            block_base: 0,
            off: 0,
            skip_below: pos,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buffer::{Appender, LogBuffer};
    use crate::cnc::{CncMeta, CncPage};
    use crate::region::Region;
    use std::sync::Arc;
    use uc_protocol::v2::config::{WireConfig, WireMember, encode_config};
    use uc_protocol::v2::frame::read_header;
    use uc_protocol::v2::settings::{Settings, encode_settings};

    /// A genesis-shaped two-voter `WireConfig`, for tests that only need
    /// *some* well-formed Membership payload to append and re-decode.
    fn two_voter_wire_config() -> WireConfig {
        WireConfig {
            version: 1,
            prev_position: 0,
            voters: vec![
                WireMember {
                    id: 0,
                    ip: u32::from_be_bytes([127, 0, 0, 1]),
                    port: 9200,
                },
                WireMember {
                    id: 1,
                    ip: u32::from_be_bytes([127, 0, 0, 1]),
                    port: 9201,
                },
            ],
            learners: vec![],
            tombstones: vec![],
        }
    }

    /// A scratch dir on REAL DISK, never `/tmp` — `/tmp` on the dev box is
    /// RAM-backed tmpfs with no swap, and a journal segment parked there is
    /// resident memory racing the busy-spin node clusters (see CLAUDE.md).
    /// `CARGO_TARGET_TMPDIR` is only set for `tests/` and `benches/`, not for
    /// `src/` unit tests, so fall back to the target dir under the manifest.
    /// Same discipline as `uc_net::sender::tests::crypto_transport`.
    fn scratch_dir() -> tempfile::TempDir {
        let base = std::env::var("CARGO_TARGET_TMPDIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|_| {
                std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/uc_log_tests")
            });
        std::fs::create_dir_all(&base).unwrap();
        let dir = tempfile::Builder::new()
            .prefix("uc2-log-")
            .tempdir_in(&base)
            .unwrap();
        assert!(
            !dir.path().starts_with("/tmp"),
            "test scratch must not live on tmpfs: {dir:?}"
        );
        dir
    }

    fn setup(cap: usize) -> (Arc<LogBuffer>, Arc<CncPage>, tempfile::TempDir) {
        let dir = scratch_dir();
        let cnc = CncPage::heap(&CncMeta {
            node_id: 0,
            instance_id: 0,
            app_id: "test".into(),
            buffer_bytes: cap as u64,
            max_payload: 256,
            services: [None; uc_protocol::v2::cnc::CNC_MAX_SERVICES],
        });
        let b = Arc::new(LogBuffer::new(
            Region::heap_zeroed(cap),
            Arc::clone(&cnc),
            256,
        ));
        (b, cnc, dir)
    }

    /// Small segments so parallel test journals don't exhaust quota'd tmpfs;
    /// preallocation stays on (the production default path is covered by
    /// archive_config_defaults).
    fn test_cfg(dir: &std::path::Path) -> ArchiveConfig {
        ArchiveConfig {
            segment_size_bytes: 4 * 1024 * 1024,
            ..ArchiveConfig::new(dir)
        }
    }

    /// REPRODUCTION of the nightly `elle_partition` archive fail-stop
    /// (`RecorderCorrupt { end: 0, claimed_len: <garbage> }`).
    ///
    /// **This test asserts the BUG, not the fix.** It is a characterization
    /// test: it drives the bad sequence by hand to keep an executable record of
    /// the mechanism, and it would pass on either side of the repair — the fix
    /// lives in `uc_node` (`ArchiveCmd::Collapse` / `Consensus::on_collapsed`),
    /// guarded by `leader_open_routes_the_collapse_through_the_archive` there.
    /// If you are here because a change to `recordable_slice` turned this red,
    /// the failure is about THIS test's premise, not your change — read
    /// `collapse_routed_through_the_archive_keeps_the_walk_intact` below for
    /// the behaviour that is actually contractual.
    ///
    /// `Action::BecomeLeader` (uc_node `node.rs`) collapses the volatile tail
    /// with `LogCounters::prime(base)` on the CONSENSUS thread, where
    /// `base = ElectionSm::durable` — a value sampled in an EARLIER duty cycle
    /// (`do_work` step 2) than the vote drain that produced the action (step 1).
    /// The ARCHIVE agent runs concurrently and may have recorded another block
    /// in between, leaving its private `durable_pos` STRICTLY ABOVE `base`.
    /// Nothing resets it: unlike `ArchiveCmd::Truncate`, this prime does not go
    /// through the archive at all.
    ///
    /// The new leader then rewrites the buffer from `base` with a DIFFERENT
    /// frame layout, so the archive's cursor is left mid-frame — it reads a
    /// payload byte as a length word. This test drives exactly that sequence.
    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn become_leader_collapse_below_archive_cursor_corrupts_the_walk() {
        let (b, c, dir) = setup(1 << 16);
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();

        // Old leader's stream: 96-byte frames (32 header + 64 payload).
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        for n in 0..5u32 {
            a.append(1, n, &[0xAB; 64]).unwrap();
        }
        assert_eq!(c.counters().append.load_acquire(), 480);

        // The archive records the whole stream: its cursor is now 480.
        while arch.do_work(&b).unwrap() {}
        assert_eq!(arch.recovered_position(), 480);

        // BecomeLeader with a STALE `base`: consensus sampled `durable` one
        // block ago (384), before the archive recorded the last frame (480).
        let base = 384;
        assert!(
            base < arch.recovered_position(),
            "the race window: base < cursor"
        );
        c.counters().prime(base);

        // The new leader rewrites from `base` with a different layout: a
        // 64-byte NewTerm frame, then a 96-byte frame that STRADDLES 480.
        let mut a2 = Appender::new(Arc::clone(&b), 2, 0);
        a2.append_new_term().unwrap();
        a2.append(1, 99, &[0xAB; 64]).unwrap();
        assert_eq!(c.counters().append.load_acquire(), 544);

        // The archive resumes at its own 480 — now the first payload byte of [448, 544).
        let err = arch.do_work(&b).unwrap_err();
        let ArchiveError::RecorderCorrupt(c) = err else {
            panic!("expected RecorderCorrupt: {err:?}")
        };
        assert_eq!(c.from, 480);
        assert_eq!(
            c.end, 0,
            "the very first length word is garbage (CI signature)"
        );
        assert_eq!(
            c.claimed_len, 0xABAB_ABAB,
            "a payload byte read as a length word"
        );
    }

    /// The other half of the reproduction above: routing the SAME collapse
    /// through the archive (`truncate_to(base)` on the archive's own thread,
    /// THEN `prime`) resets `durable_pos` with it, so the new leader's frames
    /// land exactly at the cursor and the walk stays intact. This is the
    /// contract `uc_node`'s `ArchiveCmd::Collapse` exists to hold.
    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn collapse_routed_through_the_archive_keeps_the_walk_intact() {
        let (b, c, dir) = setup(1 << 16);
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();

        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        for n in 0..5u32 {
            a.append(1, n, &[0xAB; 64]).unwrap();
        }
        while arch.do_work(&b).unwrap() {}
        assert_eq!(arch.recovered_position(), 480);

        // The collapse now goes through the archive FIRST — the cursor follows
        // the cut instead of being stranded above it.
        let base = 384;
        arch.truncate_to(base).unwrap();
        assert_eq!(
            arch.recovered_position(),
            base,
            "the cursor moved with the cut"
        );
        c.counters().prime(base);

        let mut a2 = Appender::new(Arc::clone(&b), 2, 0);
        a2.append_new_term().unwrap();
        a2.append(1, 99, &[0xAB; 64]).unwrap();

        // The archive resumes at `base`, on a frame boundary of the NEW stream.
        while arch.do_work(&b).unwrap() {}
        assert_eq!(
            arch.recovered_position(),
            c.counters().append.load_acquire()
        );

        // And the journal no longer holds the discarded tail: replaying from
        // `base` yields the new leader's frames, not the old term's.
        let mut r = arch.replay_from(base).unwrap();
        let f = r.next().unwrap().expect("the NewTerm frame");
        assert_eq!(f.position, base);
        assert_eq!(f.header.leadership_term_id, 2);
    }

    #[test]
    fn archive_config_defaults() {
        let cfg = ArchiveConfig::new("/nonexistent");
        assert_eq!(cfg.segment_size_bytes, 64 * 1024 * 1024);
        assert_eq!(cfg.max_block_bytes, 1024 * 1024);
        assert!(cfg.preallocate_segments);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn adopt_floor_on_empty_advances_frontier_without_bytes() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
            assert_eq!(arch.recovered_position(), 0);
            assert_eq!(arch.adopt_floor(64 * 1024).unwrap(), 64 * 1024);
            assert_eq!(
                arch.recovered_position(),
                64 * 1024,
                "durable advanced with no data"
            );
            assert_eq!(arch.first_base(), 64 * 1024);
            // Idempotent no-op when already at/below the floor.
            assert_eq!(arch.adopt_floor(64 * 1024).unwrap(), 64 * 1024);
        }
    }

    /// Nightly 33488022809 (2026-09-01, the two-FSM learner capstone): a
    /// learner adopted floor F1 on an empty archive, deep-NAK replay fetched a
    /// few blocks, and the leader's purge floor climbed past them to F2. The
    /// second session's `adopt_floor(F2)` was refused ("archive already holds
    /// data up to D") and the learner was wedged for good: it could neither
    /// fetch `[D, F2)` (purged at the leader) nor adopt F2 (non-empty). A floor
    /// the leader ships is at or below its commit, so every byte in `[.., D]`
    /// is committed history the snapshot at F2 subsumes: drop the journal and
    /// adopt — the same wipe-and-rejoin posture `NoCommonPrefix` has.
    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn adopt_floor_above_a_nonempty_archive_wipes_and_adopts() {
        let (b, c, dir) = setup(1 << 16);
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        for i in 0..5 {
            a.append(1, i, &[7u8; 64]).unwrap();
        }
        arch.do_work(&b).unwrap(); // durable = 480, journal non-empty
        assert_eq!(arch.recovered_position(), 480);

        // Adopting one we already cover is a harmless no-op.
        assert_eq!(arch.adopt_floor(0).unwrap(), 480);

        // A floor ABOVE the frontier: the prefix is dropped, the floor adopted.
        assert_eq!(arch.adopt_floor(64 * 1024).unwrap(), 64 * 1024);
        assert_eq!(arch.recovered_position(), 64 * 1024, "durable = the floor");
        assert_eq!(arch.first_base(), 64 * 1024, "first_base = the floor");
        assert_eq!(
            arch.journal().last_seq(),
            None,
            "the orphaned prefix is gone"
        );

        // The live stream continues from the floor: the node primes the
        // counters there and the next recorded block is seq 0 at base = floor.
        c.counters().prime(64 * 1024);
        let mut a = Appender::new(Arc::clone(&b), 2, 0);
        a.append(2, 0, &[9u8; 64]).unwrap();
        assert!(arch.do_work(&b).unwrap());
        assert_eq!(arch.journal().first_seq(), Some(0));
        let (base, _) = arch.journal().read(0).unwrap().expect("block 0");
        assert_eq!(
            base,
            64 * 1024,
            "the first block after the wipe sits at the floor"
        );
        assert_eq!(arch.recovered_position(), 64 * 1024 + 96);
    }

    /// A floor BELOW the frontier never lowers it: a no-op returning the
    /// frontier, on an empty archive as on a non-empty one.
    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn adopt_floor_below_the_frontier_is_a_no_op() {
        let dir = tempfile::tempdir().unwrap();
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
        assert_eq!(arch.adopt_floor(64 * 1024).unwrap(), 64 * 1024);
        assert_eq!(arch.adopt_floor(32 * 1024).unwrap(), 64 * 1024);
        assert_eq!(arch.recovered_position(), 64 * 1024);
        assert_eq!(arch.first_base(), 64 * 1024);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn records_blocks_and_advances_durable() {
        let (b, c, dir) = setup(1 << 16);
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
        assert_eq!(arch.recovered_position(), 0);

        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        for i in 0..10 {
            a.append(1, i, &[7u8; 64]).unwrap();
        }
        assert!(arch.do_work(&b).unwrap()); // one block: all 10 frames (960 B < 1 MiB)
        assert!(!arch.do_work(&b).unwrap()); // caught up
        assert_eq!(c.counters().durable.load_acquire(), 960);
        assert_eq!(arch.blocks_recorded(), 1);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // real journal files
    fn eventual_durability_records_and_advances_on_buffered_write() {
        // The opt-in Eventual posture: the durable counter advances after the
        // BUFFERED write (the journal's async fsync trails), and everything
        // recorded stays readable + recoverable exactly like Consistent — the
        // difference is the loss model under power failure, which no unit
        // test can exercise; this pins that the plumbing selects the mode and
        // the archive's block/counter mechanics are unchanged under it.
        let (b, c, dir) = setup(1 << 16);
        let cfg = ArchiveConfig {
            durability: Durability::Eventual,
            ..test_cfg(dir.path())
        };
        let mut arch = Archive::open(cfg).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        for i in 0..10 {
            a.append(1, i, &[7u8; 64]).unwrap();
        }
        assert!(arch.do_work(&b).unwrap());
        assert!(!arch.do_work(&b).unwrap());
        assert_eq!(c.counters().durable.load_acquire(), 960);
        assert_eq!(arch.blocks_recorded(), 1);
        // Recorded block is immediately readable back (page-cache read).
        let (meta, blk) = arch.journal().read(0).unwrap().unwrap();
        assert_eq!((meta, blk.len()), (0, 960));
    }

    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn stats_count_blocks_bytes_and_fsyncs_in_consistent_mode() {
        // Issue #172: 4 frames of 96 B at a 200 B cap record as 2 blocks.
        let (b, _c, dir) = setup(1 << 16);
        let cfg = ArchiveConfig {
            max_block_bytes: 200,
            ..test_cfg(dir.path())
        };
        let mut arch = Archive::open(cfg).unwrap();
        let stats = arch.stats();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        for i in 0..4 {
            a.append(1, i, &[0u8; 64]).unwrap();
        }
        while arch.do_work(&b).unwrap() {}
        assert_eq!(stats.blocks_recorded.load(Ordering::Relaxed), 2);
        assert_eq!(stats.bytes_recorded.load(Ordering::Relaxed), 4 * 96);
        assert!(stats.fsyncs.load(Ordering::Relaxed) >= 1);
        assert_eq!(stats.pending_flush_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // real journal files
    fn stats_track_the_flush_backlog_in_eventual_mode() {
        let (b, _c, dir) = setup(1 << 16);
        let cfg = ArchiveConfig {
            durability: Durability::Eventual,
            // Absurdly long so the async fsync does not race the assertions
            // until we wait for it explicitly below.
            eventual_fsync_interval: std::time::Duration::from_secs(3600),
            ..test_cfg(dir.path())
        };
        let mut arch = Archive::open(cfg).unwrap();
        let stats = arch.stats();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        for i in 0..4 {
            a.append(1, i, &[0u8; 64]).unwrap();
        }
        assert!(arch.do_work(&b).unwrap());
        assert_eq!(stats.blocks_recorded.load(Ordering::Relaxed), 1);
        assert_eq!(stats.bytes_recorded.load(Ordering::Relaxed), 4 * 96);
        // Block seq 0 is not yet fsynced (`durable_count()` reads 0, and the
        // interval is an hour): the whole block is backlog.
        assert_eq!(stats.pending_flush_bytes.load(Ordering::Relaxed), 4 * 96);
        assert_eq!(stats.fsyncs.load(Ordering::Relaxed), 0);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // real journal files
    fn stats_drain_the_flush_backlog_once_the_journal_fsyncs() {
        let (b, _c, dir) = setup(1 << 16);
        let cfg = ArchiveConfig {
            durability: Durability::Eventual,
            ..test_cfg(dir.path())
        };
        let mut arch = Archive::open(cfg).unwrap();
        let stats = arch.stats();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        // A lone block 0 that goes quiet must still retire once fsynced.
        a.append(1, 0, &[0u8; 64]).unwrap();
        assert!(arch.do_work(&b).unwrap());
        for _ in 0..200 {
            arch.do_work(&b).unwrap();
            if stats.pending_flush_bytes.load(Ordering::Relaxed) == 0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(stats.pending_flush_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(stats.fsyncs.load(Ordering::Relaxed), 1);
        // Block 1 retires the same way.
        a.append(1, 1, &[0u8; 64]).unwrap();
        assert!(arch.do_work(&b).unwrap());
        arch.journal().wait_durable(1).unwrap();
        for _ in 0..200 {
            arch.do_work(&b).unwrap();
            if stats.pending_flush_bytes.load(Ordering::Relaxed) == 0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(stats.pending_flush_bytes.load(Ordering::Relaxed), 0);
        // Exact since `durable_count()`: one advance per fsynced block.
        assert_eq!(stats.fsyncs.load(Ordering::Relaxed), 2);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn blocks_split_at_max_and_meta_is_base_position() {
        let (b, _c, dir) = setup(1 << 16);
        let cfg = ArchiveConfig {
            max_block_bytes: 200,
            ..test_cfg(dir.path())
        };
        let mut arch = Archive::open(cfg).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        for i in 0..4 {
            a.append(1, i, &[0u8; 64]).unwrap(); // 4 x 96 B
        }
        // 200-byte cap -> 2 frames per block (192 B), frame-aligned
        assert!(arch.do_work(&b).unwrap());
        assert!(arch.do_work(&b).unwrap());
        assert!(!arch.do_work(&b).unwrap());
        let j = arch.journal();
        let (meta0, blk0) = j.read(0).unwrap().unwrap();
        let (meta1, blk1) = j.read(1).unwrap().unwrap();
        assert_eq!((meta0, blk0.len()), (0, 192));
        assert_eq!((meta1, blk1.len()), (192, 192));
        // block content is raw frames: header parses, payload intact
        let h = read_header(&blk1);
        assert_eq!(h.seq, 2);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn durable_only_advances_after_fsync_completion() {
        // Durability::Consistent -> Notifier::wait() returns post-fdatasync;
        // observable contract here: durable equals exactly what was recorded,
        // and journal.durable_seq() covers every block we advanced over.
        let (b, c, dir) = setup(1 << 16);
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        a.append(1, 0, &[1u8; 64]).unwrap();
        arch.do_work(&b).unwrap();
        assert_eq!(c.counters().durable.load_acquire(), 96);
        // block 0 must already be durable (wait returns immediately)
        arch.journal().wait_durable(0).unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn reopen_recovers_durable_frontier_and_appends_continue() {
        let (b, c, dir) = setup(1 << 16);
        {
            let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
            let mut a = Appender::new(Arc::clone(&b), 1, 0);
            for i in 0..5 {
                a.append(1, i, &[0u8; 64]).unwrap();
            }
            while arch.do_work(&b).unwrap() {}
        }
        // "restart": fresh archive over the same dir, fresh buffer/counters
        let arch = Archive::open(test_cfg(dir.path())).unwrap();
        assert_eq!(arch.recovered_position(), 480);
        let (b2, c2, _) = setup(1 << 16);
        c2.counters().prime(arch.recovered_position());
        let mut arch = arch;
        let mut a2 = Appender::new(Arc::clone(&b2), 2, 0);
        // Appender::new picks up position from the primed counters
        assert_eq!(a2.position(), 480);
        let pos = a2.append(1, 100, &[0u8; 64]).unwrap();
        assert_eq!(pos, 480);
        assert!(arch.do_work(&b2).unwrap());
        assert_eq!(c2.counters().durable.load_acquire(), 576);
        let _ = (c, b);
    }

    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn replay_from_yields_frames_and_skips_padding() {
        // small buffer so a wrap (padding frame) lands in the journal
        let (b, c, dir) = setup(4096);
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        let mut n = 0u32;
        let mut positions = Vec::new();
        while a.position() < 5000 {
            match a.append(1, n, &[n as u8; 64]) {
                Ok(p) => {
                    positions.push((p, n));
                    n += 1;
                }
                Err(crate::buffer::AppendError::WouldOverrun) => {
                    arch.do_work(&b).unwrap();
                }
                Err(e) => panic!("{e}"),
            }
            let _ = &c;
        }
        while arch.do_work(&b).unwrap() {}

        // replay from the very beginning: every message frame, in order,
        // padding silently skipped
        let mut r = arch.replay_from(0).unwrap();
        for (p, corr) in &positions {
            let f = r.next().unwrap().expect("frame");
            assert_eq!(f.position, *p);
            assert_eq!(f.header.seq, *corr);
            assert_eq!(f.payload, vec![*corr as u8; 64]);
        }
        assert!(r.next().unwrap().is_none());

        // replay from a mid-stream frame start (binary search across blocks)
        let (mid_pos, mid_corr) = positions[positions.len() / 2];
        let mut r = arch.replay_from(mid_pos).unwrap();
        let f = r.next().unwrap().expect("frame");
        assert_eq!((f.position, f.header.seq), (mid_pos, mid_corr));

        // at/beyond durable: empty replay, not an error
        let mut r = arch.replay_from(arch.recovered_position()).unwrap();
        assert!(r.next().unwrap().is_none());
    }

    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn truncate_to_drops_tail_and_reappends_partial_block() {
        let (b, _c, dir) = setup(1 << 16);
        // small blocks so the stream spans several: 2 frames per block
        let cfg = ArchiveConfig {
            max_block_bytes: 200,
            ..test_cfg(dir.path())
        };
        let mut arch = Archive::open(cfg).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        for i in 0..8 {
            a.append(1, i, &[i as u8; 64]).unwrap(); // 8 x 96 B = 768
        }
        while arch.do_work(&b).unwrap() {}
        assert_eq!(arch.recovered_position(), 768); // 4 blocks of 192
        // truncate mid-block-2: keep [0, 480) = blocks 0,1 whole + 96 of block 2
        arch.truncate_to(480).unwrap();
        assert_eq!(arch.recovered_position(), 480);
        // replay sees exactly frames 0..4 (positions 0..480), nothing beyond
        let mut r = arch.replay_from(0).unwrap();
        for i in 0..5u32 {
            let f = r.next().unwrap().expect("frame");
            assert_eq!(f.header.seq, i);
        }
        assert!(r.next().unwrap().is_none());
        // reopen-pin the PARTIAL-block path (the whole-block path is pinned
        // in the boundary test): the re-appended prefix's meta+len must
        // recover to exactly the truncation point across a restart
        drop(arch);
        let mut arch = Archive::open(ArchiveConfig {
            max_block_bytes: 200,
            ..test_cfg(dir.path())
        })
        .unwrap();
        assert_eq!(arch.recovered_position(), 480);
        // the archive keeps working after truncation: append + record resumes
        let (b2, c2, _) = setup(1 << 16);
        c2.counters().prime(480);
        let mut a2 = Appender::new(Arc::clone(&b2), 2, 0);
        assert_eq!(a2.append(1, 100, &[9u8; 64]).unwrap(), 480);
        assert!(arch.do_work(&b2).unwrap());
        assert_eq!(arch.recovered_position(), 576);
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn truncate_to_block_boundary_and_noop_and_errors() {
        let (b, _c, dir) = setup(1 << 16);
        let cfg = ArchiveConfig {
            max_block_bytes: 200,
            ..test_cfg(dir.path())
        };
        let mut arch = Archive::open(cfg).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        for i in 0..4 {
            a.append(1, i, &[0u8; 64]).unwrap();
        }
        while arch.do_work(&b).unwrap() {}
        assert_eq!(arch.recovered_position(), 384);
        // exact block boundary: drop block 1 whole, no re-append needed
        arch.truncate_to(192).unwrap();
        assert_eq!(arch.recovered_position(), 192);
        // no-op at the frontier
        arch.truncate_to(192).unwrap();
        assert_eq!(arch.recovered_position(), 192);
        // beyond the frontier: error (truncation never extends)
        assert!(arch.truncate_to(500).is_err());
        // survives reopen: recovery sees the truncated frontier
        drop(arch);
        let arch = Archive::open(ArchiveConfig {
            max_block_bytes: 200,
            ..test_cfg(dir.path())
        })
        .unwrap();
        assert_eq!(arch.recovered_position(), 192);
    }

    /// Helper: an archive holding `n_blocks` blocks of 4 frames each (96 B per
    /// frame → 384 B per block), one block PER SEGMENT (so a purge can actually
    /// drop whole segment files), recorded + fsynced. Returns the frame start
    /// positions across every block. The `TempDir` is RETURNED, not
    /// `mem::forget`-ed: the caller must bind it so the journal dir outlives
    /// the returned `Archive` and is still reclaimed when the test ends.
    /// Forgetting it leaked one dir per test run, forever (see `scratch_dir`).
    fn archive_with_blocks(
        n_blocks: usize,
    ) -> (Archive, Arc<LogBuffer>, Vec<u64>, tempfile::TempDir) {
        let (b, _c, dir) = setup(1 << 16);
        // 384 B block cap = exactly 4 frames/block; a 408 B journal record fills
        // a 440 B segment, so the next block rolls a new segment (1 block/seg).
        let cfg = ArchiveConfig {
            max_block_bytes: 384,
            segment_size_bytes: 440,
            preallocate_segments: false,
            ..ArchiveConfig::new(dir.path())
        };
        let mut arch = Archive::open(cfg).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        let mut frames = Vec::new();
        for i in 0..(n_blocks as u32 * 4) {
            frames.push(a.append(1, i, &[i as u8; 64]).unwrap());
        }
        while arch.do_work(&b).unwrap() {}
        assert_eq!(
            arch.blocks_recorded(),
            n_blocks as u64,
            "one block per 4 frames"
        );
        (arch, b, frames, dir)
    }

    /// The journal directory backing `a` (test accessor; `cfg` is same-module).
    fn archive_dir(a: &Archive) -> std::path::PathBuf {
        a.cfg.dir.clone()
    }

    /// The durable frontier implied by `frames`: end of the last frame (96 B).
    fn frames_end(frames: &[u64]) -> u64 {
        frames.last().unwrap() + 96
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn purge_below_keeps_covering_block_and_replay_at_pos_succeeds() {
        let (mut archive, _buffer, frames, _dir) = archive_with_blocks(4); // 4 blocks, 4 frames each
        let cut = frames[9]; // a frame inside block 2
        let new_first = archive.purge_below(cut).unwrap();
        assert!(new_first <= cut, "covering block retained");
        assert_eq!(archive.first_base(), new_first);
        // replay at the cut still works…
        let mut r = archive.replay_from(cut).unwrap();
        assert!(r.next().unwrap().is_some());
        // …and replay BELOW the new floor is PositionPurged with correct bounds
        match archive.replay_from(new_first.saturating_sub(1)) {
            Err(ArchiveError::PositionPurged { pos, first_base }) => {
                assert_eq!(first_base, new_first);
                assert!(pos < first_base);
            }
            other => panic!("expected PositionPurged, got {other:?}"),
        }
    }

    /// #166: a purge landing before ANY one read of the lock-free search must
    /// not make a retained position answer `None` — the sender takes `None` as
    /// "below the purge floor" and asks a live follower to install a set.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn find_block_finds_a_retained_position_whichever_read_a_purge_overtakes() {
        let mut overtaken = 0;
        for at in 0.. {
            let (archive, _b, frames, _dir) = archive_with_blocks(8);
            let journal = archive.journal_arc();
            let pos = frames[29]; // inside block 7, the last
            let expected = find_block(&journal, pos).unwrap();
            assert_eq!(expected.map(|(seq, _)| seq), Some(7));
            let (mut reads, mut vanished) = (0, false);
            let found = find_block_with(&journal, pos, |seq| {
                if reads == at {
                    journal.purge_before(6).unwrap();
                    assert_eq!(journal.first_seq(), Some(7));
                }
                reads += 1;
                let block = journal.read(seq)?;
                vanished |= block.is_none();
                Ok(block)
            })
            .unwrap();
            assert_eq!(found, expected, "purge before read {at}");
            overtaken += vanished as u32;
            if reads <= at {
                break; // the search ended before the purge: every read covered
            }
        }
        assert!(overtaken > 0, "no purge overtook the search");
    }

    /// The other side of the retry: a position the overtaking purge DID drop
    /// is still `None`.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn find_block_answers_none_when_the_overtaking_purge_drops_the_position() {
        let (archive, _b, frames, _dir) = archive_with_blocks(8);
        let journal = archive.journal_arc();
        let mut purged = false;
        let found = find_block_with(&journal, frames[1], |seq| {
            if !std::mem::replace(&mut purged, true) {
                journal.purge_before(6).unwrap();
            }
            journal.read(seq)
        })
        .unwrap();
        assert_eq!(found, None);
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn purge_below_is_noop_at_or_below_floor_and_survives_reopen() {
        let (mut archive, _b, frames, _dir) = archive_with_blocks(4);
        let cut = frames[9];
        let first = archive.purge_below(cut).unwrap();
        assert_eq!(archive.purge_below(first).unwrap(), first, "no-op at floor");
        let dir = archive_dir(&archive);
        drop(archive);
        // Reopen with the SAME small-segment config the helper wrote with: bare
        // `ArchiveConfig::new` would fall back to the 64 MiB production default
        // with `preallocate_segments: true` and fallocate a 64 MiB segment just
        // to read a recovery floor.
        let re = Archive::open(ArchiveConfig {
            max_block_bytes: 384,
            segment_size_bytes: 440,
            preallocate_segments: false,
            ..ArchiveConfig::new(&dir)
        })
        .unwrap();
        assert_eq!(
            re.first_base(),
            first,
            "floor recovered from journal.first_seq"
        );
        assert_eq!(
            re.recovered_position(),
            frames_end(&frames),
            "frontier untouched by purge"
        );
    }

    /// Helper: an archive holding exactly ONE block of 4 frames (positions
    /// 0, 96, 192, 288; block [0, 384)), recorded + fsynced. Returns the frame
    /// start positions. The `TempDir` is RETURNED, not `mem::forget`-ed: the
    /// caller must bind it so the journal dir outlives the returned `Archive`
    /// (which keeps the journal open) and is still reclaimed at end of test.
    fn archive_with_one_block() -> (Archive, Arc<LogBuffer>, Vec<u64>, tempfile::TempDir) {
        let (b, _c, dir) = setup(1 << 16);
        // Default 1 MiB block cap: all 4 frames (384 B) land in ONE block.
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        let mut frames = Vec::new();
        for i in 0..4 {
            frames.push(a.append(1, i, &[i as u8; 64]).unwrap());
        }
        while arch.do_work(&b).unwrap() {}
        assert_eq!(arch.recovered_position(), 384, "4 frames = one 384 B block");
        assert_eq!(
            arch.blocks_recorded(),
            1,
            "helper must record exactly one block"
        );
        assert_eq!(frames, vec![0, 96, 192, 288]);
        (arch, b, frames, dir)
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn truncate_inside_first_block_clears_and_reappends_prefix() {
        // one block [0, N) with several frames; cut at a frame boundary inside it
        let (mut archive, buffer, appender_frames, _dir) = archive_with_one_block(); // helper: appends 4 frames, records+fsyncs 1 block
        let cut = appender_frames[2]; // position of the 3rd frame = keep frames 0,1
        archive.truncate_to(cut).unwrap();
        assert_eq!(archive.recovered_position(), cut);
        let mut replay = archive.replay_from(0).unwrap();
        let mut n = 0;
        while replay.next().unwrap().is_some() {
            n += 1;
        }
        assert_eq!(n, 2, "only the surviving prefix frames replay");
        let _ = buffer;
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn truncate_to_zero_clears_everything() {
        let (mut archive, _b, _f, _dir) = archive_with_one_block();
        archive.truncate_to(0).unwrap(); // the contested-first-election case (M4 final review I-2)
        assert_eq!(archive.recovered_position(), 0);
        assert!(archive.replay_from(0).unwrap().next().unwrap().is_none());
    }

    /// First-block truncation must survive a reopen: after clearing everything
    /// (`truncate_to(0)`) the recovered frontier is 0 and the archive keeps
    /// working; after a partial first-block cut the re-seeded prefix recovers.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn first_block_truncation_survives_reopen() {
        let (b, _c, dir) = setup(1 << 16);
        {
            let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
            let mut a = Appender::new(Arc::clone(&b), 1, 0);
            for i in 0..4 {
                a.append(1, i, &[i as u8; 64]).unwrap();
            }
            while arch.do_work(&b).unwrap() {}
            assert_eq!(arch.recovered_position(), 384);
            // partial cut inside the first (only) block: keep [0, 192)
            arch.truncate_to(192).unwrap();
            assert_eq!(arch.recovered_position(), 192);
        }
        // reopen: the re-seeded prefix recovers to exactly the truncation point
        let arch = Archive::open(test_cfg(dir.path())).unwrap();
        assert_eq!(arch.recovered_position(), 192);
        let mut r = arch.replay_from(0).unwrap();
        let mut n = 0;
        while r.next().unwrap().is_some() {
            n += 1;
        }
        assert_eq!(n, 2, "surviving prefix frames recover across reopen");
    }

    // ----------------------------------------------- M4 term observation (T7)

    use uc_protocol::v2::frame::{FRAME_TYPE_MESSAGE, FrameHeader, write_header_except_length};

    /// A recorded block spanning a term change yields the transition at the
    /// EXACT base of the new term's first frame; draining empties the buffer.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn term_observations_capture_transitions_with_exact_base() {
        let (b, _c, dir) = setup(1 << 16);
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
        // term 1 frames at 0, 96; term 2 frames at 192, 288 (one block, 384 B)
        let mut a1 = Appender::new(Arc::clone(&b), 1, 0);
        a1.append(1, 0, &[0u8; 64]).unwrap();
        a1.append(1, 1, &[0u8; 64]).unwrap();
        let mut a2 = Appender::new(Arc::clone(&b), 2, 0);
        a2.append(1, 2, &[0u8; 64]).unwrap();
        a2.append(1, 3, &[0u8; 64]).unwrap();
        assert!(arch.do_work(&b).unwrap());
        assert_eq!(arch.take_term_observations(), vec![(1, 0), (2, 192)]);
        // draining consumed them
        assert!(arch.take_term_observations().is_empty());
    }

    /// Task 3: the archive publishes the highest recorded `time_ns` stamp to
    /// the cnc word after every recorded block, and never lowers it (a value
    /// left by a previous leader life must survive a lower-stamped block).
    #[test]
    #[cfg_attr(miri, ignore)]
    fn archive_publishes_the_highest_recorded_stamp_and_never_lowers_it() {
        let (b, c, dir) = setup(1 << 16);
        let mut archive = Archive::open(test_cfg(dir.path())).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        a.set_now(700);
        a.append(1, 1, b"a").unwrap();
        a.set_now(900);
        a.append(1, 2, b"b").unwrap();
        archive.do_work(&b).unwrap();
        assert_eq!(c.log_time_ns(), 900);
        c.store_log_time_ns(1_500); // e.g. a value left by a previous leader life
        a.set_now(1_000);
        a.append(1, 3, b"c").unwrap();
        archive.do_work(&b).unwrap();
        assert_eq!(c.log_time_ns(), 1_500, "the archive never lowers the word");
    }

    /// Final-review C1: the log-time seed survives a restart. A reopened
    /// archive recovers the highest stamp from the last recorded block, so a
    /// node that restarts and wins an election before recording anything still
    /// clamps its first stamps against the previous leader's last one.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn archive_recovers_the_log_time_seed_from_the_journal_at_open() {
        let (b, c, dir) = setup(1 << 16);
        {
            let mut archive = Archive::open(test_cfg(dir.path())).unwrap();
            let mut a = Appender::new(Arc::clone(&b), 1, 0);
            a.set_now(700);
            a.append(1, 1, b"a").unwrap();
            a.set_now(900);
            a.append(1, 2, b"b").unwrap();
            archive.do_work(&b).unwrap();
            assert_eq!(c.log_time_ns(), 900);
        }
        // A restart recreates the cnc page zeroed; the seed must come back from
        // the journal, not from the (now empty) word.
        let reopened = Archive::open(test_cfg(dir.path())).unwrap();
        assert_eq!(
            reopened.recovered_log_time_ns(),
            900,
            "the reopened archive must recover the last recorded stamp"
        );
    }

    /// The seed walk skips padding: a padding-only block yields no stamp (so
    /// `open` steps back a block), and a mixed block yields the highest
    /// non-padding stamp.
    #[test]
    fn max_frame_time_ns_skips_padding_and_takes_the_highest() {
        fn frame(ftype: u8, len: usize, time_ns: u64) -> Vec<u8> {
            let mut f = vec![0u8; frame::align_frame_len(len)];
            write_header_except_length(
                &mut f,
                &FrameHeader {
                    length: 0,
                    frame_type: ftype,
                    flags: 0,
                    leadership_term_id: 1,
                    client_id: 0,
                    seq: 0,
                    time_ns,
                },
            );
            f[..4].copy_from_slice(&(len as u32).to_le_bytes());
            f
        }
        // padding carries a stale stamp and must not seed anything
        let pad = frame(FRAME_TYPE_PADDING, HEADER_LEN, 9_999);
        assert_eq!(max_frame_time_ns(&pad), None);
        // mixed block: two messages then padding -> the highest MESSAGE stamp
        let mut block = frame(FRAME_TYPE_MESSAGE, HEADER_LEN + 64, 700);
        block.extend_from_slice(&frame(FRAME_TYPE_MESSAGE, HEADER_LEN + 64, 900));
        block.extend_from_slice(&pad);
        assert_eq!(max_frame_time_ns(&block), Some(900));
        assert_eq!(max_frame_time_ns(&[]), None);
    }

    /// Truncation resets the observation cursor; re-recording the still-in-ring
    /// tail re-yields its term (idempotent downstream).
    #[test]
    #[cfg_attr(miri, ignore)]
    fn truncate_resets_and_reobserves_terms() {
        let (b, _c, dir) = setup(1 << 16);
        let cfg = ArchiveConfig {
            max_block_bytes: 200,
            ..test_cfg(dir.path())
        };
        let mut arch = Archive::open(cfg).unwrap();
        // block 0 = term 1 (frames 0, 96); block 1 = term 2 (frames 192, 288)
        let mut a1 = Appender::new(Arc::clone(&b), 1, 0);
        for i in 0..2 {
            a1.append(1, i, &[0u8; 64]).unwrap();
        }
        let mut a2 = Appender::new(Arc::clone(&b), 2, 0);
        for i in 2..4 {
            a2.append(1, i, &[0u8; 64]).unwrap();
        }
        while arch.do_work(&b).unwrap() {}
        assert_eq!(arch.take_term_observations(), vec![(1, 0), (2, 192)]);
        // drop block 1 (term 2); the reset clears the cursor + pending buffer
        arch.truncate_to(192).unwrap();
        assert!(arch.take_term_observations().is_empty());
        // term 2's frames are still in the ring [192, 384): re-recording them
        // re-yields (2, 192) because last_observed_term was reset to 0
        assert!(arch.do_work(&b).unwrap());
        assert_eq!(arch.take_term_observations(), vec![(2, 192)]);
    }

    /// A padding-only span yields no observation (padding carries a stale term
    /// stamp and is not a real term boundary); a following message frame at the
    /// same term still transitions from the initial 0.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn observe_terms_skips_padding_only_spans() {
        let (_b, _c, dir) = setup(1 << 16);
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();

        // header-only padding frame (32 B), term-stamped 5
        let mut pad = vec![0u8; HEADER_LEN];
        write_header_except_length(
            &mut pad,
            &FrameHeader {
                length: 0,
                frame_type: FRAME_TYPE_PADDING,
                flags: 0,
                leadership_term_id: 5,
                client_id: 0,
                seq: 0,
                time_ns: 0,
            },
        );
        pad[..4].copy_from_slice(&(HEADER_LEN as u32).to_le_bytes());
        arch.observe_terms(&pad, 4096);
        assert!(
            arch.take_term_observations().is_empty(),
            "padding produced a spurious term"
        );

        // a real message frame at term 5 now transitions from 0 -> 5 at base 0
        let mut msg = vec![0u8; frame::align_frame_len(HEADER_LEN + 64)];
        write_header_except_length(
            &mut msg,
            &FrameHeader {
                length: 0,
                frame_type: FRAME_TYPE_MESSAGE,
                flags: 0,
                leadership_term_id: 5,
                client_id: 0,
                seq: 0,
                time_ns: 0,
            },
        );
        msg[..4].copy_from_slice(&((HEADER_LEN + 64) as u32).to_le_bytes());
        arch.observe_terms(&msg, 0);
        assert_eq!(arch.take_term_observations(), vec![(5, 0)]);
    }

    // --------------------------------------------------------- M7 config scan

    /// A recorded block containing a CONFIG frame between two MESSAGE frames
    /// yields exactly `(frame-END position, payload)`; draining empties it.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn config_observations_capture_frame_at_exact_frame_end() {
        let (b, _c, dir) = setup(1 << 16);
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        a.append(1, 0, &[0u8; 64]).unwrap(); // ordinary MESSAGE frame first (96 B)
        let end = a
            .append_cluster(1, ClusterKind::Membership, b"cfg-v1")
            .unwrap(); // CLUSTER frame next
        a.append(1, 1, &[0u8; 64]).unwrap(); // MESSAGE frame after it
        assert!(arch.do_work(&b).unwrap());
        assert_eq!(
            arch.take_config_observations(),
            vec![(end, b"cfg-v1".to_vec())]
        );
        // draining consumed them
        assert!(arch.take_config_observations().is_empty());
    }

    /// A block with only MESSAGE/PADDING frames (no CONFIG) yields nothing.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn config_observations_empty_for_message_and_padding_only_block() {
        let (b, _c, dir) = setup(1 << 16);
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        for i in 0..4 {
            a.append(1, i, &[0u8; 64]).unwrap();
        }
        assert!(arch.do_work(&b).unwrap());
        assert!(arch.take_config_observations().is_empty());
    }

    /// Truncation resets the config-observation buffer exactly like the term
    /// cursor: an observation from a dropped tail must never be re-fed as if
    /// still durable (it would be a stale-but-higher-version `ConfigObserved`
    /// racing the SM's own truncation-revert adoption).
    #[test]
    #[cfg_attr(miri, ignore)]
    fn truncate_resets_config_observations() {
        let (b, _c, dir) = setup(1 << 16);
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
        let mut a = Appender::new(Arc::clone(&b), 1, 0);
        a.append(1, 0, &[0u8; 64]).unwrap(); // [0, 96)
        a.append_cluster(1, ClusterKind::Membership, b"cfg-v1")
            .unwrap(); // [96, 160), same (only) block
        assert!(arch.do_work(&b).unwrap());
        // Deliberately NOT drained here — the observation is still pending when
        // the truncation lands, so the reset below is the thing under test
        // rather than an already-empty buffer.
        arch.truncate_to(96).unwrap(); // drops the CLUSTER frame's bytes (first-block cut)
        assert!(
            arch.take_config_observations().is_empty(),
            "stale observation must not survive truncation"
        );
    }

    // ------------------------------------------- cluster-kind filtering scan

    /// Spec §4.3/§4.6 (plan 1 task 2): the archive walk feeds ONLY
    /// `Membership`-kind `CLUSTER` payloads to the kernel's config-observation
    /// feed. A `Settings`-kind frame in the same block is durably recorded
    /// (the cluster FSM sees it at apply) but must never reach
    /// `take_config_observations` — it is not a membership change.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn archive_walk_feeds_only_membership_payloads_to_config_observations() {
        let (b, _c, dir) = setup(1 << 16);
        let mut arch = Archive::open(test_cfg(dir.path())).unwrap();
        let mut app = Appender::new(Arc::clone(&b), 1, 0);
        let mut cfg = Vec::new();
        encode_config(&two_voter_wire_config(), &mut cfg);
        let end_m = app
            .append_cluster(1, ClusterKind::Membership, &cfg)
            .unwrap();
        let mut s = Vec::new();
        encode_settings(&Settings::genesis_default(), &mut s);
        let _end_s = app.append_cluster(1, ClusterKind::Settings, &s).unwrap();
        while arch.do_work(&b).unwrap() {}
        let obs = arch.take_config_observations();
        assert_eq!(obs.len(), 1, "the Settings frame must NOT reach the kernel");
        assert_eq!(
            obs[0].0, end_m,
            "frame-END position, as CONFIG's convention"
        );
        assert_eq!(obs[0].1, cfg, "the payload AFTER the 8-byte prefix");
    }

    /// Post-M7 Task 3 (review carry): `replay_journal_from` — the shared-
    /// handle `Replay` constructor — matches `Archive::replay_from` frame-for-
    /// frame, returns `Ok(None)` below the purge floor (where `replay_from`
    /// errors `PositionPurged`), and drains empty at/beyond the durable
    /// frontier and on an empty journal.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn replay_journal_from_matches_replay_from_and_handles_bounds() {
        let (mut archive, _b, frames, _dir) = archive_with_blocks(4); // 16 frames, 4 blocks
        let journal = archive.journal_arc();

        // Mid-stream frame start: identical stream to replay_from.
        let mid = frames[frames.len() / 2];
        let mut a = archive.replay_from(mid).unwrap();
        let mut b = replay_journal_from(&journal, mid)
            .unwrap()
            .expect("covered position");
        loop {
            match (a.next().unwrap(), b.next().unwrap()) {
                (Some(x), Some(y)) => assert_eq!(x, y),
                (None, None) => break,
                (x, y) => panic!("streams diverged: {x:?} vs {y:?}"),
            }
        }

        // At/beyond the durable frontier: exhausted, not an error.
        let frontier = frames_end(&frames);
        let mut r = replay_journal_from(&journal, frontier)
            .unwrap()
            .expect("constructible");
        assert!(r.next().unwrap().is_none());

        // Below the purge floor: Ok(None) (no floor bookkeeping to report).
        let cut = frames[9];
        let new_first = archive.purge_below(cut).unwrap();
        let journal = archive.journal_arc();
        assert!(
            replay_journal_from(&journal, new_first.saturating_sub(1))
                .unwrap()
                .is_none(),
            "below-floor position must yield Ok(None)"
        );

        // Empty journal: exhausted replay.
        let dir = tempfile::tempdir().unwrap();
        let empty = Archive::open(test_cfg(dir.path())).unwrap();
        let ej = empty.journal_arc();
        let mut r = replay_journal_from(&ej, 0).unwrap().expect("constructible");
        assert!(r.next().unwrap().is_none());
    }

    // --- Post-M7 follow-up: Replay::next corrupt-block guard ---------------

    /// Encode one frame (header + payload, 32-byte aligned) appended to `buf`,
    /// matching `Appender::append`'s wire layout: payload, then header-sans-
    /// length via `write_header_except_length`, then the unaligned
    /// header+payload byte count written into the leading commit word.
    fn push_frame(buf: &mut Vec<u8>, payload: &[u8], seq: u32) {
        let total = HEADER_LEN + payload.len();
        let start = buf.len();
        buf.resize(start + frame::align_frame_len(total), 0u8);
        buf[start + HEADER_LEN..start + total].copy_from_slice(payload);
        frame::write_header_except_length(
            &mut buf[start..start + HEADER_LEN],
            &FrameHeader {
                length: 0,
                frame_type: FRAME_TYPE_MESSAGE,
                flags: 0,
                leadership_term_id: 0,
                client_id: 0,
                seq,
                time_ns: 0,
            },
        );
        buf[start..start + 4].copy_from_slice(&(total as u32).to_le_bytes());
    }

    /// Append a bare frame header (no payload bytes behind it) whose `length`
    /// field claims `claimed_len` bytes — simulates a corrupted/truncated
    /// block tail.
    fn push_corrupt_header(buf: &mut Vec<u8>, claimed_len: u32) {
        let start = buf.len();
        buf.resize(start + HEADER_LEN, 0u8);
        frame::write_header_except_length(
            &mut buf[start..start + HEADER_LEN],
            &FrameHeader {
                length: 0,
                frame_type: FRAME_TYPE_MESSAGE,
                flags: 0,
                leadership_term_id: 0,
                client_id: 0,
                seq: 0,
                time_ns: 0,
            },
        );
        buf[start..start + 4].copy_from_slice(&claimed_len.to_le_bytes());
    }

    /// A `Replay` reading block seq 0 of `journal` from the start — same
    /// construction `Archive::replay_from` uses for its "start of a found
    /// block" case, but independent of any `Archive`'s own durable-frontier
    /// bookkeeping since these tests append directly to the journal (bypassing
    /// `Archive::do_work`) to hand-corrupt a block's tail.
    fn replay_block_zero(journal: &Journal) -> Replay<'_> {
        Replay {
            journal,
            seq: 0,
            last_seq: journal.last_seq(),
            block: Vec::new(),
            block_base: 0,
            off: 0,
            skip_below: 0,
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn replay_surfaces_corrupt_block_instead_of_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let arch = Archive::open(test_cfg(dir.path())).unwrap();
        let journal = arch.journal();

        let mut block = Vec::new();
        push_frame(&mut block, b"hello", 7); // one valid frame
        let valid_len = block.len();
        push_corrupt_header(&mut block, 4096); // claims far more than the block holds

        let notifier = journal.append(0, 0, &block).unwrap();
        notifier.wait().unwrap();

        let mut replay = replay_block_zero(journal);
        let first = replay
            .next()
            .unwrap()
            .expect("the valid frame replays fine");
        assert_eq!(first.payload, b"hello");
        assert_eq!(first.header.seq, 7);

        let err = replay.next().unwrap_err();
        match err {
            ArchiveError::CorruptBlock {
                off,
                claimed_len,
                block_len,
                ..
            } => {
                assert_eq!(off, valid_len);
                assert_eq!(claimed_len, 4096);
                assert_eq!(block_len, block.len());
                assert!(off + claimed_len as usize > block_len);
            }
            other => panic!("expected CorruptBlock, got {other:?}"),
        }
    }

    /// Second hazard: a block whose tail has fewer than `HEADER_LEN` bytes
    /// left after the last valid frame (a sub-header remainder, e.g. a torn
    /// final block) — distinct from the overrunning-length case above.
    #[test]
    #[cfg_attr(miri, ignore)] // real journal files + fsync
    fn replay_surfaces_corrupt_block_for_subheader_remainder() {
        let dir = tempfile::tempdir().unwrap();
        let arch = Archive::open(test_cfg(dir.path())).unwrap();
        let journal = arch.journal();

        let mut block = Vec::new();
        push_frame(&mut block, b"hi", 3); // one valid frame
        let valid_len = block.len();
        block.extend_from_slice(&[0u8; 10]); // < HEADER_LEN bytes left in the block

        let notifier = journal.append(0, 0, &block).unwrap();
        notifier.wait().unwrap();

        let mut replay = replay_block_zero(journal);
        assert!(
            replay.next().unwrap().is_some(),
            "the valid frame replays fine"
        );

        let err = replay.next().unwrap_err();
        match err {
            ArchiveError::CorruptBlock {
                off,
                claimed_len,
                block_len,
                ..
            } => {
                assert_eq!(off, valid_len);
                assert_eq!(claimed_len, 0);
                assert_eq!(block_len, block.len());
            }
            other => panic!("expected CorruptBlock, got {other:?}"),
        }
    }
}
