# Reorg rollback crash-loop: report

## Problem

Every mid-run chain reorg killed floe. amaru's chain-sync initiator resolves
a `RollBackward` target through a `ChainStore` and treats a miss as fatal
(`or_terminate_with`, `chainsync/initiator.rs:276`), but `floe-n2n` could not
reach floe's index -- it depends on amaru crates only -- so `n2n/resume.rs`
handed amaru a private, single-entry in-memory store holding just the resume
header. Any rollback to anything else missed, ChainSync died, the process
exited 1, and systemd restarted it: 369 restarts over ~10 days, 2-5/hour.

## Solution

Factor the index out of `ingest` into a new `index` module (peer to `ingest`
and `serve`) and make it implement amaru's `ChainStore`, so the store amaru
queries is the real, durable, k-pruned `block` table rather than one header.
`resume.rs` is deleted and `Client::connect` now takes `Arc<dyn ChainStore>`.
No schema change and no retention policy are needed: `block` is already
pruned to k, so the window of resolvable rollback targets is exactly the
window a rollback can reach.

## Analysis

Validated against live preprod amaru on 2026-11-05 by running the new build
ad-hoc against a `VACUUM INTO` snapshot of the production DB, alongside the
still-deployed old build on the same peer. Both hit the same reorg 4ms apart:
the old one logged `chainsync.initiator.rollback_point_not_found` and exited 1
(restart #9), while the new one logged `rollback to_slot=138213935` and kept
applying -- `floe_rolled_back_total` incremented once, `floe_applied_total`
stayed monotonic, no restart. `chain_store_probe` separately confirmed the
intersect ladder now offers 14 candidates spanning ~2176 blocks where the old
store could only ever offer 1.

## Consequences

The crash-loop ends, and with it the restart-driven secondary failure mode
where a restarted floe's stale cached resume header was off-chain and produced
`intersect not found` on reconnect. `index` becoming a leaf module also drops
`serve -> ingest::store`/`ingest::decode` and `health -> ingest` edges, so
`ingest` holds only processes. The residual risk is an amaru bump calling a
third `ChainStore` method: the unimplemented ones return `None`/empty with a
`tracing::error!` rather than terminating, making that visible instead of
fatal.

## Why the header is hacked together via serde

Line references are to amaru at the rev locked in `Cargo.lock`, `a698b24`
(`kompact-io/amaru`, branch `nix-proper`).

amaru asks for a *point* -- slot, hash, block_height -- and the index has all
three as columns in `block`. The effect is point-shaped end to end:
`amaru-protocols/src/store_effects.rs:275` returns `Option<Point>`, and the
only two store call sites are `amaru-protocols/src/chainsync/initiator.rs:191`
(`sample_ancestor_points`, to open `FindIntersect`) and `:276` (`load_point`,
to resolve an `IntersectFound`/`RollBackward` target), the latter fatal via
`.or_terminate_with` on `:277`.

But both are *provided* trait methods, and the blanket `Arc` impl does not
forward them:

- `amaru-ouroboros-traits/src/stores/chain_store/base_read_chain_store.rs:71`
  defines `load_point` with a default body ending
  `self.load_header(hash).map(|h| h.point())` (`:75`).
- `.../chain_store/read_chain_store.rs:378` -- `impl<T: BaseReadChainStore +
  ?Sized> BaseReadChainStore for Arc<T>` -- forwards exactly the twelve
  *required* methods, `load_header` (`:379`) through `has_header` (`:423`),
  and not `load_point`.
- Likewise `sample_ancestor_points` (`.../read_chain_store.rs:221`) is
  provided and reaches the store through `snapshot.load_header` (`:227`),
  while `impl ReadChainStore for Arc<T>` (`:428`) forwards only `snapshot()`
  (`:429`).

Since `ResourceHeaderStore = Arc<dyn ChainStore>`, method resolution picks the
`Arc` impl at the first autoref step and never derefs to `dyn ChainStore`, so
the default bodies run with `Self = Arc<dyn ChainStore>` and an override on
our own store is never reached. Both requests thus arrive as `load_header`,
and we must return a `Header` where a `Point` would do:
`crates/server/src/index/chain.rs:115`'s `header_from_row` builds one from the
four real values and zeroes the other eight, serving `load_header` at `:186`.

The hash cannot be set directly. `amaru-kernel/src/cardano/header.rs:39` holds
`hash: HeaderHash` as a private field; `Header::new` (`:125`) overwrites it
with `Hasher::<{ HEADER * 8 }>::hash(&to_cbor(&header))` (`:130`), and `Decode`
(`:199`) likewise computes `Hasher::<{ HEADER * 8 }>::hash(header_bytes)`
(`:210`) from the bytes it consumed -- so neither constructor can yield a
chosen hash. It is injected through `Deserialize`, derived at `header.rs:35`,
whose derive binds fields by name regardless of visibility;
`chain.rs:99`'s `HeaderParts` is the field-for-field shim and `chain.rs:588`'s
`serde_injects_a_chosen_hash` pins it, so an amaru bump renaming a field or
adding a `#[serde(...)]` attribute fails that test rather than making
`load_header` quietly return `None`. `Header::with_hash` (`header.rs:136`)
would do this honestly, but it is `#[cfg(any(test, feature = "test-utils"))]`
(`:135`) and that feature is `test-utils = ["dep:proptest", "dep:rand"]`
(`amaru-kernel/Cargo.toml:19`), which would ship a property-testing framework
in the binary.

## The perceived problem with the amaru API

Two faults, both in `read_chain_store.rs`. The `Arc<T>` impl at `:378`
forwards only required methods, so a provided method on a `dyn`-held store
resolves to its default body and any override is silently bypassed -- a bug
that type-checks, passes every test exercising the concrete type (where static
dispatch does pick the override), and surfaces only in production. Second, the
initiator's actual need is a `Point` (`store_effects.rs:275`), but the only
trait surface reaching it is `load_header`, so an implementor must fabricate
eleven fields of a consensus object to answer a three-field question.
Forwarding `load_point` and `sample_ancestor_points` in amaru's two `Arc`
impls is a two-line fix; amaru is not ours to edit.
