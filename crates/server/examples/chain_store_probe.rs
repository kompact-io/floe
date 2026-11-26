//! chain_store_probe: drive floe's own n2n client against a live peer,
//! resuming from a real index's `block` table via
//! `floe::index::chain::IndexChainStore`.
//!
//! The live-peer counterpart to the in-process mock-peer test
//! (`crates/n2n/tests/pipelined_chainsync.rs`). It exercises the only two
//! `ChainStore` calls amaru's chain-sync initiator actually makes:
//! `sample_ancestor_points`, to open `FindIntersect`, and `load_point`, to
//! resolve an `IntersectFound`/`RollBackward` target. A `load_point` miss
//! is fatal inside amaru, which is what used to kill floe on every reorg.
//!
//! Read-only and side-effect free: `IndexChainStore` opens the DB
//! `SQLITE_OPEN_READ_ONLY` and every `WriteChainStore` method on it is a
//! logged no-op, so pointing this at a live deployment's own DB while
//! floe is running is safe. Unlike the pallas-based probes next to it,
//! this one goes through floe's real client, so it tests floe's code and
//! not just the peer's.
//!
//! usage: chain_store_probe <host:port> <magic> --db <path>
//!          [--count N] [--watch-secs N]
//!   magic: mainnet=764824073 preprod=1 preview=2
//!   exits 0 having seen `--count` events, 1 if the connection dies.

use std::sync::Arc;
use std::time::{Duration, Instant};

use amaru_kernel::{IsHeader, NetworkMagic};
use amaru_ouroboros_traits::stores::chain_store::{
    ChainStore, ReadChainStore, SampleAncestorPointsResult,
};
use anyhow::{Result, anyhow};
use floe::index::chain::IndexChainStore;
use floe_n2n::client::Client;
use floe_n2n::pipeline::HeaderEvent;

#[tokio::main]
async fn main() -> Result<()> {
    floe_build_info::exit_if_version_requested("chain-store-probe");
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let mut args = std::env::args().skip(1);
    let addr = args
        .next()
        .ok_or_else(|| anyhow!("usage: <host:port> <magic> --db <path> [--count N]"))?;
    let magic: u64 = args
        .next()
        .ok_or_else(|| anyhow!("missing magic"))?
        .parse()?;

    let mut db = None;
    let mut count = 20usize;
    let mut watch_secs = 600u64;
    while let Some(a) = args.next() {
        match a.as_str() {
            "--db" => db = Some(args.next().ok_or_else(|| anyhow!("--db needs a path"))?),
            "--count" => {
                count = args
                    .next()
                    .ok_or_else(|| anyhow!("--count needs N"))?
                    .parse()?
            }
            "--watch-secs" => {
                watch_secs = args
                    .next()
                    .ok_or_else(|| anyhow!("--watch-secs needs N"))?
                    .parse()?
            }
            other => return Err(anyhow!("unknown arg {other}")),
        }
    }
    let db = db.ok_or_else(|| anyhow!("--db is required"))?;

    let socket_addr = std::net::ToSocketAddrs::to_socket_addrs(&addr)?
        .next()
        .ok_or_else(|| anyhow!("could not resolve {addr}"))?;

    let chain: Arc<dyn ChainStore> = Arc::new(IndexChainStore::new(db.as_str()));

    // The intersect ladder. The whole bug was that this could only ever
    // be one point, because the store held one header.
    let ladder = chain.sample_ancestor_points()?;
    match &ladder {
        SampleAncestorPointsResult::BestChainTipNotFound => {
            return Err(anyhow!("index has no best chain tip"));
        }
        SampleAncestorPointsResult::Found(points) => {
            println!("ladder: {} intersect candidates", points.len());
            if let (Some(first), Some(last)) = (points.first(), points.last()) {
                println!(
                    "  newest: slot={} height={}",
                    first.slot(),
                    first.block_height()
                );
                println!(
                    "  oldest: slot={} height={}",
                    last.slot(),
                    last.block_height()
                );
            }
        }
    }

    println!("dialing {addr} (magic {magic})");
    let mut client = Client::connect(
        socket_addr,
        NetworkMagic::from(magic),
        chain,
        Duration::from_secs(10),
    )
    .await?;

    let started = Instant::now();
    let deadline = Duration::from_secs(watch_secs);
    let mut forwards = 0usize;
    let mut rollbacks = 0usize;

    for _ in 0..count {
        let remaining = deadline.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            println!("--watch-secs reached");
            break;
        }
        match tokio::time::timeout(remaining, client.next_header()).await {
            Err(_) => {
                println!("no further events within --watch-secs");
                break;
            }
            // A closed connection is the failure this probe exists to
            // catch: it is what an unresolvable rollback target looks
            // like from out here.
            Ok(Err(e)) => {
                eprintln!("FAIL: chain-sync ended: {e}");
                eprintln!("      {forwards} headers, {rollbacks} rollbacks before it died");
                std::process::exit(1);
            }
            Ok(Ok(HeaderEvent::RollForward {
                header,
                tip_block_no,
            })) => {
                forwards += 1;
                println!(
                    "  roll forward slot={} height={} (peer tip height={tip_block_no})",
                    header.slot(),
                    header.block_height()
                );
            }
            Ok(Ok(HeaderEvent::RollBackward {
                point,
                tip_block_no,
            })) => {
                rollbacks += 1;
                // Resolved through `load_point` inside amaru before it got
                // here. Reaching this line at all is the fix working.
                println!(
                    "  ROLL BACK to slot={} height={} (peer tip height={tip_block_no}) \
                     -- resolved, connection alive",
                    point.slot(),
                    point.block_height()
                );
            }
            Ok(Ok(HeaderEvent::IntersectNotFound { tip_block_no })) => {
                println!("intersect not found; peer tip height={tip_block_no}");
                println!("  (peer is behind this index, or the index is orphaned)");
                return Ok(());
            }
        }
    }

    println!("OK: {forwards} headers, {rollbacks} rollbacks, connection still alive");
    Ok(())
}
