//! Confidence test: drives the real `floe-n2n` client (`orchestrator` +
//! `pipeline`, via `client::Client`) against an in-process mock peer
//! (pallas-network's server-side chainsync + blockfetch, already a
//! well-understood floe dependency) serving a synthetic, deterministic
//! chain. No real network or remote host required -- this is what CI can
//! actually run, unlike the `dial_peer` example which needs a live Cardano
//! peer.
//!
//! This exercises the exact thing the spike set out to prove: real CIP-0164
//! pipelining (multiple outstanding `RequestNext`s) against
//! `amaru-protocols`/`amaru-pure-stage`, via `floe_n2n::orchestrator`'s
//! from-scratch initiator-only connection setup -- for both headers
//! (chain-sync) and bodies (block-fetch).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use amaru_kernel::cardano::header::make_header;
use amaru_kernel::cardano::network_block::make_encoded_chain;
use amaru_kernel::{IsHeader, NetworkMagic, NetworkPoint, PREPROD_ERA_HISTORY, Point};
use amaru_ouroboros_traits::stores::chain_store::{
    ChainStore, InMemoryChainStore, WriteChainStore,
};
use floe_n2n::client::Client;
use floe_n2n::pipeline::HeaderEvent;
use pallas_network::facades::{DEFAULT_HANDSHAKE_TIMEOUT, PeerServer};
use pallas_network::miniprotocols::Point as PallasPoint;
use pallas_network::miniprotocols::chainsync::{ClientRequest, HeaderContent, Tip as PallasTip};
use tokio::net::TcpListener;

// Comfortably more than HEADER_LIMIT + PIPELINE_DEPTH (amaru's chainsync
// initiator keeps that many requests outstanding, which can land past
// HEADER_LIMIT before this stage's Done takes effect) -- otherwise the mock
// peer runs out of chain and hits its `send_await_reply` path, which this
// mock's simple loop doesn't implement.
const CHAIN_LEN: usize = 60;
const HEADER_LIMIT: u64 = 20;
const MAGIC: u64 = 2;

/// Mutually-consistent (header, body) pairs, chained by `prev_hash`, built via
/// amaru-kernel's own test helper rather than hand-rolled headers -- so the
/// block bodies served over blockfetch actually decode as the `NetworkBlock`
/// the real wire format carries, not an ad hoc blob.
fn build_chain() -> Vec<amaru_kernel::cardano::network_block::EncodedTestBlock> {
    let seeds = (0..CHAIN_LEN as u64).map(|i| make_header(1_000_000 + i, 2_000_000 + i, None));
    make_encoded_chain(seeds, &PREPROD_ERA_HISTORY)
}

/// A header's own point. `floe-n2n` no longer offers this -- it lived in
/// the deleted `resume` module, and chain position is the caller's now.
fn point_of(h: &amaru_kernel::Header) -> Point {
    Point::new(NetworkPoint::Specific(h.slot(), h.hash()), h.block_height())
}

/// A `ChainStore` holding the whole synthetic chain, anchored at its root,
/// standing in for floe's index. Every header is present, so a
/// `RollBackward` to any of them resolves -- which is what the real index
/// provides, and what the single cached header it replaced did not.
fn chain_store_with(
    chain: &[amaru_kernel::cardano::network_block::EncodedTestBlock],
) -> Arc<dyn ChainStore> {
    let store = InMemoryChainStore::default();
    for block in chain {
        store.store_header(&block.header).expect("store header");
    }
    let root = point_of(&chain[0].header);
    store.set_anchor_point(&root).expect("set anchor");
    store.set_best_chain_tip(&root).expect("set best tip");
    Arc::new(store)
}

fn pallas_point_of(h: &amaru_kernel::Header) -> PallasPoint {
    PallasPoint::Specific(h.slot().as_u64(), h.hash().to_vec())
}

/// Makes the mock peer announce a reorg: after `after_forwards`
/// `RollForward`s it sends one `RollBackward` to `chain[to_index]`, then
/// continues forward from there.
#[derive(Clone, Copy)]
struct Reorg {
    after_forwards: usize,
    to_index: usize,
}

async fn run_mock_peer(
    listener: TcpListener,
    chain: Vec<amaru_kernel::cardano::network_block::EncodedTestBlock>,
    reorg: Option<Reorg>,
) -> anyhow::Result<()> {
    let server =
        PeerServer::accept_with_timeout(&listener, MAGIC, DEFAULT_HANDSHAKE_TIMEOUT).await?;
    let PeerServer {
        mut chainsync,
        mut blockfetch,
        ..
    } = server;

    let root_point = pallas_point_of(&chain[0].header);
    let tip = PallasTip(
        pallas_point_of(&chain.last().expect("non-empty chain").header),
        chain.len() as u64,
    );

    let chainsync_chain = chain.clone();
    let chainsync_task = tokio::spawn(async move {
        let mut rolled_back = false;
        let mut cursor = 1usize;
        let mut forwards_sent = 0usize;
        let mut reorg_done = false;
        loop {
            match chainsync.recv_while_idle().await? {
                None => break,
                Some(ClientRequest::Intersect(points)) => {
                    if points.contains(&root_point) {
                        chainsync
                            .send_intersect_found(root_point.clone(), tip.clone())
                            .await?;
                    } else {
                        chainsync.send_intersect_not_found(tip.clone()).await?;
                    }
                }
                Some(ClientRequest::RequestNext) => {
                    let due_reorg = reorg
                        .filter(|_| !reorg_done)
                        .filter(|r| forwards_sent >= r.after_forwards);
                    if !rolled_back {
                        chainsync
                            .send_roll_backward(root_point.clone(), tip.clone())
                            .await?;
                        rolled_back = true;
                    } else if let Some(r) = due_reorg {
                        // A mid-chain rollback target: the case that used to
                        // kill chain-sync outright, back when the client's
                        // chain store held only the intersect point.
                        chainsync
                            .send_roll_backward(
                                pallas_point_of(&chainsync_chain[r.to_index].header),
                                tip.clone(),
                            )
                            .await?;
                        reorg_done = true;
                        cursor = r.to_index + 1;
                    } else if cursor < chainsync_chain.len() {
                        let variant =
                            amaru_kernel::cardano::era_name::EraName::Conway.header_variant();
                        let content = HeaderContent {
                            variant,
                            byron_prefix: None,
                            cbor: amaru_kernel::cardano::raw_block::extract_block_header_cbor(
                                &chainsync_chain[cursor].raw,
                            )?
                            .to_vec(),
                        };
                        chainsync.send_roll_forward(content, tip.clone()).await?;
                        cursor += 1;
                        forwards_sent += 1;
                    } else {
                        chainsync.send_await_reply().await?;
                    }
                }
            }
        }
        Ok::<(), anyhow::Error>(())
    });
    let blockfetch_block = chain[0].raw.clone();
    let blockfetch_task = tokio::spawn(async move {
        loop {
            match blockfetch.recv_while_idle().await? {
                None => break,
                Some(_request) => {
                    blockfetch.send_start_batch().await?;
                    blockfetch.send_block(blockfetch_block.to_vec()).await?;
                    blockfetch.send_batch_done().await?;
                }
            }
        }
        Ok::<(), anyhow::Error>(())
    });

    let (cs, bf) = tokio::join!(chainsync_task, blockfetch_task);
    cs??;
    bf??;
    Ok(())
}

#[tokio::test]
async fn pipelined_chainsync_and_blockfetch_pull_from_mock_peer() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();

    let chain = build_chain();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr: SocketAddr = listener.local_addr()?;

    let mock_chain = chain.clone();
    tokio::spawn(async move {
        if let Err(e) = run_mock_peer(listener, mock_chain, None).await {
            eprintln!("mock peer error: {e:#}");
        }
    });

    // Chain position is injected now: a store holding the whole synthetic
    // chain, anchored at its root. `floe-server` passes
    // `index::chain::IndexChainStore` here -- the point being that
    // `floe-n2n` itself keeps no chain state of its own.
    let store = chain_store_with(&chain);

    let mut client = tokio::time::timeout(
        Duration::from_secs(10),
        Client::connect(
            addr,
            NetworkMagic::from(MAGIC),
            store,
            Duration::from_secs(10),
        ),
    )
    .await
    .map_err(|_| anyhow::anyhow!("timed out connecting"))??;

    let mut headers_seen = 0u64;
    let mut rollbacks_seen = 0u64;
    let mut first_point = None;
    // clippy unhappy with unused var
    let mut _last_point = None;
    loop {
        match tokio::time::timeout(Duration::from_secs(10), client.next_header())
            .await
            .map_err(|_| anyhow::anyhow!("timed out waiting for a header"))??
        {
            HeaderEvent::RollForward { header, .. } => {
                headers_seen += 1;
                let point = point_of(&header);
                first_point.get_or_insert(point);
                _last_point = Some(point);
                if headers_seen >= HEADER_LIMIT {
                    break;
                }
            }
            HeaderEvent::RollBackward { .. } => rollbacks_seen += 1,
            HeaderEvent::IntersectNotFound { .. } => {
                panic!("mock peer should intersect at the chain root")
            }
        }
    }

    assert_eq!(
        headers_seen, HEADER_LIMIT,
        "should have pulled exactly header_limit headers"
    );
    // The mock peer always sends exactly one RollBackward (to the intersect
    // point) before any RollForward, matching real chain-sync semantics.
    assert_eq!(rollbacks_seen, 1);

    let (from, through) = (
        first_point.expect("saw headers"),
        _last_point.expect("saw headers"),
    );
    let blocks = tokio::time::timeout(Duration::from_secs(10), client.fetch_bodies(from, through))
        .await
        .map_err(|_| anyhow::anyhow!("timed out waiting for a blockfetch result"))??;
    assert!(!blocks.is_empty(), "expected at least one block body");

    Ok(())
}

/// Regression test for the reorg crash-loop: a `RollBackward` to a point
/// the client has already rolled past must arrive as a
/// [`HeaderEvent::RollBackward`], and chain-sync must keep running after
/// it.
///
/// amaru's chain-sync initiator resolves every rollback target through the
/// chain store (`load_point`) and terminates the whole connection on a
/// miss. `floe-n2n` used to hand it a store seeded with a single header,
/// so the first real reorg past that header killed chain-sync and took the
/// process with it -- 364 systemd restarts on mindex-test before anyone
/// read the journal closely. The store injected here holds the chain, as
/// floe's index does.
#[tokio::test]
async fn mid_chain_rollback_is_relayed_and_chainsync_survives() -> anyhow::Result<()> {
    const REORG_AFTER: usize = 10;
    const REORG_TO: usize = 5;
    const FORWARDS_WANTED: u64 = 3;

    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();

    let chain = build_chain();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr: SocketAddr = listener.local_addr()?;

    let mock_chain = chain.clone();
    tokio::spawn(async move {
        let reorg = Some(Reorg {
            after_forwards: REORG_AFTER,
            to_index: REORG_TO,
        });
        if let Err(e) = run_mock_peer(listener, mock_chain, reorg).await {
            eprintln!("mock peer error: {e:#}");
        }
    });

    let mut client = tokio::time::timeout(
        Duration::from_secs(10),
        Client::connect(
            addr,
            NetworkMagic::from(MAGIC),
            chain_store_with(&chain),
            Duration::from_secs(10),
        ),
    )
    .await
    .map_err(|_| anyhow::anyhow!("timed out connecting"))??;

    let expected = point_of(&chain[REORG_TO].header);
    let mut saw_reorg = false;
    let mut forwards_after_reorg = 0u64;

    // The intersect correction (a `RollBackward` to the root) comes first;
    // the reorg is the second one. Keep reading until enough headers have
    // arrived *after* it to show the connection is still live.
    while forwards_after_reorg < FORWARDS_WANTED {
        match tokio::time::timeout(Duration::from_secs(10), client.next_header())
            .await
            .map_err(|_| anyhow::anyhow!("timed out waiting for an event"))??
        {
            HeaderEvent::RollBackward { point, .. } => {
                if point == expected {
                    saw_reorg = true;
                }
            }
            HeaderEvent::RollForward { .. } => {
                if saw_reorg {
                    forwards_after_reorg += 1;
                }
            }
            HeaderEvent::IntersectNotFound { .. } => {
                panic!("mock peer should intersect at the chain root")
            }
        }
    }

    assert!(
        saw_reorg,
        "the mid-chain rollback should have been relayed as a RollBackward"
    );
    assert_eq!(
        forwards_after_reorg, FORWARDS_WANTED,
        "chain-sync should keep delivering headers past a reorg"
    );
    Ok(())
}
