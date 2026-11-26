//! health: core, scheme-independent readiness state -- the writer
//! process's lifecycle plus chain-freshness, in-memory. Zero knowledge of
//! HTTP, gRPC, or wire format -- `scheme::grpc::health`/
//! `scheme::http::metrics` only snapshot and render this.
//!
//! Two independent axes, deliberately not collapsed into one:
//!
//! - [`Phase`] (`crate::index::types`, persisted by `index::store`) is
//!   durable and one-way: which region of the chain the index is working
//!   in, and so whether a rollback can reach what was just applied.
//!   `Volatile` begins at `depth <= k + margin`, a reorg-safety threshold
//!   reached long before the live tip.
//! - `at_tip` is live and oscillates, with hysteresis: are we actually
//!   close enough to the peer's tip to answer queries?
//!
//! `is_ready` is the conjunction, and the stricter signal query handlers
//! gate on (`Ctx::require_ready`). Callers that get `NotReady` can still
//! read `block_no`/`peer_tip_block_no` off `/health` to see how far
//! behind that is.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};

use floe_dto_http::health::RunHealth;

use crate::index::types::{Phase, TxHash};

/// Hysteresis for `at_tip`: enter at `AT_TIP_ENTER_DEPTH`, only fall
/// back out past `AT_TIP_EXIT_DEPTH`. Depth-based, not time-based --
/// Cardano can go several minutes between blocks with nothing wrong,
/// and that alone must never look like falling behind.
const AT_TIP_ENTER_DEPTH: u64 = 2;
const AT_TIP_EXIT_DEPTH: u64 = 10;

#[derive(Debug, Default)]
pub struct Health {
    magic: AtomicU64,
    phase: AtomicU8,
    at_tip: AtomicBool,
    tip_slot: AtomicU64,
    block_no: AtomicU64,
    peer_tip_block_no: AtomicU64,
    applied: AtomicU64,
    rolled_back: AtomicU64,
    utxos_created: AtomicU64,
    utxos_spent: AtomicU64,
    /// Not an atomic: a 32-byte hash, written once per applied block --
    /// nowhere near hot enough to need lock-free.
    tip_hash: Mutex<TxHash>,
}

impl Health {
    pub fn set_phase(&self, phase: Phase) {
        self.phase.store(phase as u8, Ordering::Relaxed);
    }

    pub fn set_magic(&self, magic: u64) {
        self.magic.store(magic, Ordering::Relaxed);
    }

    /// Only for `main.rs`'s `--no-peer` path, called before any
    /// listener spawns (not racing an incoming request against this):
    /// with no sync loop, no block ever reaches `record_apply` to set
    /// `at_tip` the normal way, so `is_ready()` would stay permanently
    /// false even once `Phase::Volatile`. There's no live peer tip to
    /// fall behind in the first place, so "at tip" is vacuously true
    /// here, not a readiness bypass.
    pub fn force_at_tip_no_peer(&self) {
        self.at_tip.store(true, Ordering::Relaxed);
    }

    // One applied block's full update, all positional: adding
    // `utxos_spent` tipped this past clippy's default arg-count limit,
    // not worth a dedicated params struct for one caller.
    #[allow(clippy::too_many_arguments)]
    pub fn record_apply(
        &self,
        phase: Phase,
        slot: u64,
        block_no: u64,
        hash: TxHash,
        peer_tip_block_no: u64,
        utxos_created: u64,
        utxos_spent: u64,
    ) {
        self.set_phase(phase);
        let threshold = if self.at_tip.load(Ordering::Relaxed) {
            AT_TIP_EXIT_DEPTH
        } else {
            AT_TIP_ENTER_DEPTH
        };
        let depth = peer_tip_block_no.saturating_sub(block_no);
        self.at_tip.store(
            phase == Phase::Volatile && depth <= threshold,
            Ordering::Relaxed,
        );
        self.tip_slot.store(slot, Ordering::Relaxed);
        self.block_no.store(block_no, Ordering::Relaxed);
        self.peer_tip_block_no
            .store(peer_tip_block_no, Ordering::Relaxed);
        self.applied.fetch_add(1, Ordering::Relaxed);
        self.utxos_created
            .fetch_add(utxos_created, Ordering::Relaxed);
        self.utxos_spent.fetch_add(utxos_spent, Ordering::Relaxed);
        *self.tip_hash.lock().unwrap() = hash;
    }

    pub fn record_rollback(&self) {
        self.rolled_back.fetch_add(1, Ordering::Relaxed);
    }

    pub fn phase(&self) -> Phase {
        match self.phase.load(Ordering::Relaxed) {
            0 => Phase::Seeding,
            1 => Phase::Immutable,
            _ => Phase::Volatile,
        }
    }

    /// `Phase::Volatile` and within `at_tip`'s hysteresis of the peer tip
    /// -- what query handlers gate on, stricter than `phase().is_ready()`.
    pub fn is_ready(&self) -> bool {
        self.phase().is_ready() && self.at_tip.load(Ordering::Relaxed)
    }

    pub fn applied_total(&self) -> u64 {
        self.applied.load(Ordering::Relaxed)
    }

    pub fn rolled_back_total(&self) -> u64 {
        self.rolled_back.load(Ordering::Relaxed)
    }

    pub fn utxos_created_total(&self) -> u64 {
        self.utxos_created.load(Ordering::Relaxed)
    }

    pub fn utxos_spent_total(&self) -> u64 {
        self.utxos_spent.load(Ordering::Relaxed)
    }

    /// `/health`/`GetHealth` payload.
    pub fn snapshot(&self) -> RunHealth {
        RunHealth {
            phase: self.phase(),
            tip_slot: self.tip_slot.load(Ordering::Relaxed),
            block_no: self.block_no.load(Ordering::Relaxed),
            tip_hash: *self.tip_hash.lock().unwrap(),
            peer_tip_block_no: self.peer_tip_block_no.load(Ordering::Relaxed),
            build: Some(floe_dto_http::health::BuildInfo {
                version: floe_build_info::VERSION.to_string(),
                rev: floe_build_info::REV.map(str::to_string),
            }),
        }
    }
}
