//! sync: chainsync + blockfetch client, wired to `decode`,
//! `crate::index::store` and `catchup`.
//!
//! Chain-sync and block-fetch alike go entirely through `floe_n2n`'s
//! amaru-protocols/amaru-pure-stage based client (real CIP-0164
//! pipelining). `floe_n2n` is protocol only -- it decides nothing about
//! when to reconnect or where to resume from; both of those live here.
//!
//! Resuming is the index's own job rather than a point handed across that
//! boundary: amaru's chain-sync initiator samples its `FindIntersect`
//! candidates from whatever `ChainStore` it's given, and
//! `crate::index::chain` answers them from the `block` table. That
//! replaced a single cached header, which is why a reorg past that one
//! header used to kill chain-sync outright.

use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::Arc;

use amaru_kernel::cardano::block::Block;
use amaru_kernel::cardano::header::Header;
use amaru_kernel::{IsHeader, NetworkMagic, NetworkPoint, Point};
use amaru_ouroboros_traits::stores::chain_store::{BaseReadChainStore, ChainStore};
use anyhow::{Result, anyhow, bail};
use floe_n2n::client::Client;
use floe_n2n::pipeline::HeaderEvent;
use rusqlite::Connection;
use tokio::sync::mpsc;
use tracing::{info, instrument, warn};

use crate::health::Health;
use crate::index::chain::IndexChainStore;
use crate::index::store::{self, BlockMeta};
use crate::index::types::{DecodedBlock, Phase};
use crate::ingest::catchup::{self, ChunkConfig};
use crate::ingest::decode;

/// jemalloc only returns a chunk to the OS once it's entirely free. Catch-up's
/// chunk buffer (see `catchup::ChunkConfig`, up to 256MiB) spreads its
/// allocations across many chunks; the volatile phase's own small long-lived
/// allocations (e.g. per-request SQLite connections) can end up pinning a
/// few slots in each one indefinitely, so none of them are ever fully free
/// and none get returned, even once the live working set has shrunk back
/// down. The catchup -> running switch is the one moment we know a large
/// one-off burst just ended and won't recur at that scale, so it's safe to
/// nudge jemalloc to purge here rather than wait for its own decay/fragmentation
/// heuristics, which may never fire for chunks pinned this way.
fn jemalloc_purge_all_arenas() {
    // `arena.<i>.purge` is a void, write-only mallctl (triggered by the call
    // itself, nothing is actually read or written); `4096` is jemalloc's
    // `MALLCTL_ARENAS_ALL` sentinel, meaning "every arena".
    if let Err(e) = unsafe { tikv_jemalloc_ctl::raw::write(b"arena.4096.purge\0", ()) } {
        warn!(error = %e, "jemalloc arena purge failed");
    }
}

/// `block_no` and `peer_tip_block_no` are what the apply side uses to
/// decide mode per block: `depth = peer_tip.block_no - blk.block_no`.
pub enum Event {
    Apply {
        meta: BlockMeta,
        decoded: Box<DecodedBlock>,
        block_no: u64,
        peer_tip_block_no: u64,
        /// This block's own header, re-encoded CBOR -- cached via
        /// `store::set_resume_header` once applied, so a restart can resume
        /// chain-sync from here without `fetch_header_via_blockfetch`.
        header_cbor: Vec<u8>,
    },
    Rollback {
        slot: u64,
    },
}

/// Catch-up while `depth > k + margin`; mainnet k = 2160. `batch_size`
/// bounds how many headers `fetch_loop` buffers per `fetch_range` call.
/// `prune_interval` is how often (in applied blocks) the volatile phase calls
/// `store::prune(conn, k)`.
#[derive(Debug, Clone, Copy)]
pub struct SyncConfig {
    pub k: u64,
    pub margin: u64,
    pub batch_size: usize,
    pub prune_interval: u64,
}

impl SyncConfig {
    pub fn volatile_depth(&self) -> u64 {
        self.k + self.margin
    }
}

fn depth(peer_tip_block_no: u64, block_no: u64) -> u64 {
    peer_tip_block_no.saturating_sub(block_no)
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            k: 2160,
            margin: 500,
            batch_size: 100,
            prune_interval: 100,
        }
    }
}

/// Decoded just enough to fetch and apply its body later; the blockfetch
/// call is deferred so headers can be buffered into a batch.
struct PendingHeader {
    point: Point,
    meta: BlockMeta,
    block_no: u64,
    header_cbor: Vec<u8>,
}

/// `IntersectNotFound` is a valid protocol response, not something resuming
/// treats as an error -- it's the routine case right after the peer
/// restarts: unlike a `cardano-node` that's always near its own live tip,
/// amaru persists state and resumes from an earlier point in its own
/// history, then chainsyncs back up to where it left off from its own
/// peers. Our resume point (floe's own tip) can easily be ahead of that
/// for a while. `connect_with_retry` (below) retries by reconnecting from
/// scratch -- `amaru-protocols`' chain-sync initiator has no "retry
/// `FindIntersect` on this same connection" primitive.
const INTERSECT_RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(2);
/// ~2 minutes at `INTERSECT_RETRY_DELAY` -- long enough for a peer to
/// chainsync back up to a reasonably recent point after a restart, not
/// so long that a genuinely wrong/unreachable resume point hangs
/// silently forever.
const MAX_INTERSECT_RETRIES: u32 = 60;
/// How long a single dial may take before giving up on it. A policy
/// choice, so it lives here rather than in `floe-n2n`.
const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// A header's own point: slot + hash + block height.
fn point_of(header: &Header) -> Point {
    Point::new(
        NetworkPoint::Specific(header.slot(), header.hash()),
        header.block_height(),
    )
}

/// One dial, plus the first chain-sync event it yields. That event has to
/// be looked at here -- it's the only way to see `IntersectNotFound` -- so
/// it's handed back rather than dropped.
async fn dial(
    socket_addr: SocketAddr,
    magic: u64,
    chain: &Arc<dyn ChainStore>,
) -> Result<(Client, HeaderEvent)> {
    let mut client = Client::connect(
        socket_addr,
        NetworkMagic::from(magic),
        chain.clone(),
        CONNECT_TIMEOUT,
    )
    .await?;
    let first = client.next_header().await?;
    Ok((client, first))
}

/// Dial, reconnecting from scratch for as long as the peer answers
/// `IntersectNotFound` -- the "peer hasn't caught up to our resume point
/// yet" case `INTERSECT_RETRY_DELAY` exists for.
async fn connect_with_retry(
    socket_addr: SocketAddr,
    magic: u64,
    chain: &Arc<dyn ChainStore>,
    max_retries: u32,
) -> Result<(Client, HeaderEvent)> {
    let mut last_tip_block_no = 0;
    for attempt in 1..=max_retries {
        match dial(socket_addr, magic, chain).await? {
            (_, HeaderEvent::IntersectNotFound { tip_block_no }) => {
                last_tip_block_no = tip_block_no;
                warn!(
                    attempt,
                    tip_block_no,
                    "intersect not found -- peer hasn't caught up to our resume point yet; \
                     reconnecting"
                );
                tokio::time::sleep(INTERSECT_RETRY_DELAY).await;
            }
            found => return Ok(found),
        }
    }
    bail!(
        "peer never caught up to our resume point after {max_retries} attempts (peer tip \
         block_no={last_tip_block_no})"
    )
}

/// The index's own tip can be a point the peer doesn't have at all -- not
/// the "hasn't caught up yet" case above, but a genuine orphan: our
/// last-applied block was rolled back by a reorg this node never locally
/// observed (e.g. its connection dropped at the wrong moment).
///
/// The two are told apart by the peer's own reported tip on
/// `IntersectNotFound`: "still catching up" means that tip is behind
/// ours; "orphaned" means it is already past it, since a peer already
/// ahead of our point and still lacking it never will have it.
///
/// The index now offers a whole exponentially-spaced ladder of intersect
/// candidates (`index::chain`'s `sample_ancestor_points`) rather than one
/// point, so the peer picks a deep common ancestor by itself and a true
/// orphan is rare. On a confirmed one, roll back a block at a time via
/// `store::rollback` -- the same call a real `RollBackward` makes -- and
/// re-probe, bounded by `cfg.volatile_depth()` (k + margin): the same depth
/// `apply_loop`'s `Event::Rollback` arm assumes no real rollback can
/// exceed in `Phase::Volatile`. Beyond that the chain has diverged past that
/// assumption entirely, so it's a hard error rather than something to keep
/// silently rolling back through.
#[instrument(skip(chain, conn, cfg), fields(addr, magic))]
async fn recover_resume_point(
    addr: &str,
    magic: u64,
    chain: &Arc<dyn ChainStore>,
    conn: &mut Connection,
    cfg: SyncConfig,
) -> Result<()> {
    let socket_addr = addr
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| anyhow!("could not resolve {addr}"))?;
    let mut rolled_back = 0u64;
    loop {
        let our_tip = chain.get_best_chain_tip();
        if matches!(our_tip, Point::Origin) {
            // Nothing committed to roll back from.
            return Ok(());
        }
        let our_block_no = our_tip.block_height().as_u64();
        match dial(socket_addr, magic, chain).await {
            Ok((_, HeaderEvent::IntersectNotFound { tip_block_no }))
                if tip_block_no >= our_block_no =>
            {
                let Some(prev_slot) = store::previous_tip_slot(conn)? else {
                    bail!(
                        "resume point (block_no={our_block_no}) not found on peer, and no \
                         earlier local history to fall back to"
                    );
                };
                store::rollback(conn, prev_slot)?;
                rolled_back += 1;
                anyhow::ensure!(
                    rolled_back <= cfg.volatile_depth(),
                    "resume point still not found on peer after locally rolling back \
                     {rolled_back} blocks (> k+margin={}) -- chain state has likely diverged \
                     beyond reorg-safety assumptions; needs manual investigation",
                    cfg.volatile_depth()
                );
                warn!(
                    rolled_back,
                    prev_slot, "resume point orphaned -- rolled back one block and retrying"
                );
            }
            // Either the peer's tip is still behind ours (ordinary "hasn't
            // caught up yet") or some unrelated connect error -- both are
            // `fetch_loop`'s own `connect_with_retry` call's job, with its
            // full retry budget.
            _ => return Ok(()),
        }
    }
}

/// `fetch_single`/`fetch_range`-equivalent via `Client::fetch_bodies`;
/// decodes in parallel, then sends one `Event::Apply` per block in order.
/// Returns `true` if `tx`'s receiver is gone and the caller should stop.
#[instrument(skip(client, headers, tx), fields(n = headers.len(), peer_tip_block_no))]
async fn flush_pending(
    client: &mut Client,
    headers: Vec<PendingHeader>,
    peer_tip_block_no: u64,
    tx: &mpsc::Sender<Event>,
) -> Result<bool> {
    if headers.is_empty() {
        return Ok(false);
    }

    let from = headers.first().expect("checked non-empty above").point;
    let through = headers.last().expect("checked non-empty above").point;
    let network_blocks = client.fetch_bodies(from, through).await?;
    anyhow::ensure!(
        network_blocks.len() == headers.len(),
        "block-fetch returned {} bodies for {} requested headers",
        network_blocks.len(),
        headers.len()
    );

    let blocks: Vec<Block> = network_blocks
        .iter()
        .map(|b| b.decode_block())
        .collect::<Result<_, _>>()?;
    let decoded_all = decode::decode_blocks_parallel(&blocks);

    for (h, decoded) in headers.into_iter().zip(decoded_all) {
        let ev = Event::Apply {
            meta: h.meta,
            decoded: Box::new(decoded),
            block_no: h.block_no,
            peer_tip_block_no,
            header_cbor: h.header_cbor,
        };
        if tx.send(ev).await.is_err() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Pushes `Event`s into `tx` in chain order until the channel closes or an
/// error occurs. While still deep, headers are batched up to
/// `cfg.batch_size` per `fetch_bodies` call; near the tip, each block is
/// fetched as soon as its header arrives, with no buffering delay.
#[instrument(skip(chain, tx, cfg), fields(addr, magic))]
pub(crate) async fn fetch_loop(
    addr: &str,
    magic: u64,
    chain: Arc<dyn ChainStore>,
    tx: mpsc::Sender<Event>,
    cfg: SyncConfig,
) -> Result<()> {
    let socket_addr = addr
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| anyhow!("could not resolve {addr}"))?;
    let (mut client, first) =
        connect_with_retry(socket_addr, magic, &chain, MAX_INTERSECT_RETRIES).await?;

    // `connect_with_retry` had to look at the first event to tell
    // `IntersectNotFound` apart from a real one -- don't drop it.
    let mut queued = Some(first);
    let mut pending: Vec<PendingHeader> = Vec::new();

    loop {
        let event = match queued.take() {
            Some(event) => event,
            None => client.next_header().await?,
        };
        match event {
            HeaderEvent::RollBackward { point, .. } => {
                // Any buffered-but-not-yet-fetched headers are upstream of
                // nothing we've emitted, so they're simply discarded.
                pending.clear();
                let slot = point.slot_or_default().as_u64();
                if tx.send(Event::Rollback { slot }).await.is_err() {
                    return Ok(());
                }
            }
            HeaderEvent::RollForward {
                header,
                tip_block_no,
            } => {
                let point = point_of(&header);
                let slot = point.slot().as_u64();
                let hash: [u8; 32] = *header.hash();
                let prev_hash: [u8; 32] = *header
                    .parent_hash()
                    .ok_or_else(|| anyhow!("header at slot {slot} has no previous_hash"))?;
                let block_no = header.block_height().as_u64();
                let header_cbor = amaru_kernel::cbor::to_vec(&*header)?;
                let meta = BlockMeta {
                    slot,
                    hash,
                    prev_hash,
                    block_no: Some(block_no),
                };

                let depth = depth(tip_block_no, block_no);
                let still_deep = depth > cfg.volatile_depth();

                pending.push(PendingHeader {
                    point,
                    meta,
                    block_no,
                    header_cbor,
                });
                if !still_deep || pending.len() >= cfg.batch_size {
                    let batch = std::mem::take(&mut pending);
                    if flush_pending(&mut client, batch, tip_block_no, &tx).await? {
                        return Ok(());
                    }
                }
            }
            HeaderEvent::IntersectNotFound { .. } => {
                bail!("Client::connect_with_retry should have already resolved this")
            }
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct ApplyStats {
    pub applied: u64,
    pub rolled_back: u64,
    pub last_block_no: u64,
    pub peer_tip_block_no: u64,
}

/// Routes each block through the catch-up chunk buffer or `store::apply`
/// per current mode, switching over by depth as needed. Owning `rx` means
/// an early return here drops it, which is how `fetch_loop`'s next send
/// fails and lets it return gracefully. A clean stop flushes any buffered
/// catch-up chunk, so only a crash pays for a re-fetch.
#[instrument(skip(conn, rx, health, cfg), fields(max_blocks, k = cfg.k))]
pub fn apply_loop(
    conn: &mut Connection,
    mut rx: mpsc::Receiver<Event>,
    max_blocks: Option<u64>,
    cfg: SyncConfig,
    health: Option<&Health>,
) -> Result<ApplyStats> {
    let mut stats = ApplyStats::default();
    let mut phase = store::get_phase(conn)?;
    let mut engine =
        (phase == Phase::Immutable).then(|| catchup::Engine::new(store::tip(conn).unwrap()));
    let chunk_cfg = ChunkConfig::default();
    let mut blocks_since_prune = 0u64;
    let mut blocks_since_progress_log = 0u64;
    const CATCHUP_PROGRESS_INTERVAL: u64 = 1000;

    while let Some(ev) = rx.blocking_recv() {
        match ev {
            Event::Apply {
                meta,
                decoded,
                block_no,
                peer_tip_block_no,
                header_cbor,
            } => {
                let depth = depth(peer_tip_block_no, block_no);

                if phase == Phase::Immutable && depth <= cfg.volatile_depth() {
                    let mut eng = engine
                        .take()
                        .expect("engine present while phase is Immutable");
                    eng.switch_to_volatile(conn)?;
                    phase = Phase::Volatile;
                    info!(
                        slot = meta.slot,
                        depth, "caught up, switched to the volatile phase"
                    );
                    jemalloc_purge_all_arenas();
                }

                match phase {
                    // `get_phase` never yields `Seeding`: it describes a
                    // process that has not written anything yet.
                    Phase::Seeding | Phase::Immutable => {
                        let eng = engine
                            .as_mut()
                            .expect("engine present while phase is Immutable");
                        eng.apply_block(meta, &decoded, Some(&header_cbor))?;
                        if eng.should_flush(&chunk_cfg) {
                            eng.flush(conn)?;
                        }
                        blocks_since_progress_log += 1;
                        if blocks_since_progress_log >= CATCHUP_PROGRESS_INTERVAL {
                            info!(
                                block_no,
                                depth,
                                peer_tip_block_no,
                                pending_blocks = eng.pending_blocks(),
                                pending_bytes = eng.pending_bytes(),
                                "catch-up progress"
                            );
                            blocks_since_progress_log = 0;
                        }
                    }
                    Phase::Volatile => {
                        store::apply(conn, &meta, &decoded, Some(&header_cbor))?;
                        blocks_since_prune += 1;
                        if blocks_since_prune >= cfg.prune_interval {
                            store::prune(conn, cfg.k)?;
                            blocks_since_prune = 0;
                        }
                    }
                }

                stats.applied += 1;
                stats.last_block_no = block_no;
                stats.peer_tip_block_no = peer_tip_block_no;
                if let Some(h) = health {
                    h.record_apply(
                        phase,
                        meta.slot,
                        block_no,
                        meta.hash,
                        peer_tip_block_no,
                        decoded.created.len() as u64,
                        decoded.spent.len() as u64,
                    );
                }
            }
            Event::Rollback { slot } => {
                match phase {
                    // Catch-up blocks are already deeper than k+margin, so
                    // no real rollback can reach them; the only
                    // RollBackward catch-up sees is the initial
                    // find_intersect correction.
                    Phase::Seeding | Phase::Immutable => {}
                    Phase::Volatile => {
                        warn!(to_slot = slot, "rollback");
                        store::rollback(conn, slot)?;
                    }
                }
                stats.rolled_back += 1;
                if let Some(h) = health {
                    h.record_rollback();
                }
            }
        }
        if max_blocks.is_some_and(|max| stats.applied >= max) {
            break;
        }
    }

    if let Some(mut eng) = engine {
        eng.flush(conn)?;
    }
    Ok(stats)
}

/// Runs `fetch_loop` and `apply_loop` concurrently (fetch on a tokio task,
/// apply on a blocking task, connected by a bounded channel) until
/// `max_blocks` applies have happened or the peer connection ends.
#[instrument(skip(conn, health, cfg), fields(addr, magic))]
pub async fn run(
    addr: String,
    magic: u64,
    db_path: &str,
    mut conn: Connection,
    max_blocks: Option<u64>,
    cfg: SyncConfig,
    health: Option<Arc<Health>>,
) -> Result<(ApplyStats, Connection)> {
    let (tx, rx) = mpsc::channel(32);

    // The index *is* the resume point: amaru's chain-sync initiator samples
    // its own `FindIntersect` candidates from this store (see
    // `crate::index::chain`), so there's nothing to resolve up front.
    let chain: Arc<dyn ChainStore> = Arc::new(IndexChainStore::new(db_path));

    // Validate that point against the peer here, while `conn` is still
    // ours -- `recover_resume_point` may need to roll back, and `conn`
    // isn't available once it moves into `apply_task` below. `fetch_loop`
    // itself never touches the DB.
    recover_resume_point(&addr, magic, &chain, &mut conn, cfg).await?;

    // `Client::connect`'s future isn't `Send` (amaru-pure-stage
    // internals), so it can't be `tokio::spawn`'d like `fetch_loop` used to
    // be with pallas-network. Run it directly on this task instead, joined
    // with the (separately-spawned, since it's blocking) apply task --
    // dropping `rx` (apply_loop returning) still makes fetch_loop's next
    // send fail and return `Ok(())`, same as before.
    let apply_task = tokio::task::spawn_blocking(move || {
        let stats = apply_loop(&mut conn, rx, max_blocks, cfg, health.as_deref());
        stats.map(|s| (s, conn))
    });
    let fetch_fut = fetch_loop(&addr, magic, chain, tx, cfg);

    let (apply_result, fetch_result) = tokio::join!(apply_task, fetch_fut);
    let stats = apply_result??;
    fetch_result?;
    Ok(stats)
}
