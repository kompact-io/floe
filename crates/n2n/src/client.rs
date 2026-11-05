//! Facade over `connection` + `pipeline`: a single-peer client. Caller
//! drives its own fetch policy (batch size, depth) and its own retry
//! policy -- see `pipeline`'s docs, and `floe-server`'s `ingest::sync`.
//!
//! Nothing here decides *when* to reconnect or *where* to resume from.
//! Resumption is the chain store's job: amaru's chain-sync initiator
//! samples its own `FindIntersect` candidates from the
//! `ResourceHeaderStore` handed to [`Client::connect`], so the caller
//! resumes by passing a store that knows its chain position.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use amaru_kernel::cardano::network_block::NetworkBlock;
use amaru_kernel::{NetworkMagic, Peer, Point};
use amaru_network::connection::TokioConnections;
use amaru_ouroboros::{ConnectionProvider, ConnectionsResource};
use amaru_protocols::blockfetch::Blocks;
use amaru_protocols::connection::ConnectionMessage;
use amaru_protocols::store_effects::ResourceHeaderStore;
use amaru_pure_stage::tokio::{TokioBuilder, TokioRunning};
use amaru_pure_stage::{Receiver, Sender, StageGraph};
use futures_util::StreamExt;

use crate::Result;
use crate::error::Error;
use crate::pipeline::HeaderEvent;
use crate::{connection, pipeline};

pub struct Client {
    headers: Receiver<HeaderEvent>,
    /// Sends `ConnectionMessage::FetchBlocks` straight to `connection`'s
    /// mailbox, not `pipeline`'s -- see `connection`'s module docs for why.
    fetch: Sender<ConnectionMessage>,
    blocks_out: amaru_pure_stage::StageRef<Blocks>,
    blocks: Receiver<Blocks>,
    next_fetch_id: u64,
    _running: TokioRunning,
}

impl Client {
    /// Dial `addr` and open chain-sync, resuming wherever `chain`'s own
    /// best chain tip puts us: amaru's initiator calls
    /// `sample_ancestor_points` on that store to build its
    /// `FindIntersect` candidates. One attempt, no retry -- if the peer
    /// answers `IntersectNotFound`, that arrives as a
    /// [`HeaderEvent::IntersectNotFound`] for the caller to act on.
    pub async fn connect(
        addr: SocketAddr,
        magic: NetworkMagic,
        chain: ResourceHeaderStore,
        connect_timeout: Duration,
    ) -> Result<Self> {
        let peer = Peer::try_from(addr)?;
        let connections = Arc::new(TokioConnections::new(64 * 1024));
        let conn_id = connections.connect(peer, connect_timeout).await?;

        let mut network = TokioBuilder::default();
        network.resources().put::<ConnectionsResource>(connections);
        network.resources().put::<ResourceHeaderStore>(chain);

        let (headers_ref, headers_rx) = network.output::<HeaderEvent>("headers", 64);
        let (blocks_ref, blocks_rx) = network.output::<Blocks>("blocks", 64);

        let pipeline_stage = network.stage("pipeline", pipeline::stage);
        let pipeline_ref = network
            .wire_up(pipeline_stage, pipeline::Pipeline::new(headers_ref))
            .without_state();

        let connection_stage = network.stage("connection", connection::stage);
        let connection_ref = network.wire_up(
            connection_stage,
            connection::Connection::new(connection::Params {
                peer,
                conn_id,
                magic,
                pipeline: pipeline_ref,
            }),
        );

        // Kept, not a one-shot send: `fetch_bodies` reuses this for every
        // later `FetchBlocks` too.
        let fetch = network.input(&connection_ref);
        let running = network.run(tokio::runtime::Handle::current());
        fetch
            .send(ConnectionMessage::Initialize)
            .await
            .map_err(|_| Error::StageGone("connection"))?;

        Ok(Self {
            headers: headers_rx,
            fetch,
            blocks_out: blocks_ref,
            blocks: blocks_rx,
            next_fetch_id: 0,
            _running: running,
        })
    }

    /// Next chain-sync event. Pipelining (keeping multiple `RequestNext`s
    /// outstanding) happens transparently underneath; this just drains the
    /// buffered results in order.
    pub async fn next_header(&mut self) -> Result<HeaderEvent> {
        self.headers.next().await.ok_or(Error::ConnectionClosed)
    }

    /// Request bodies for the (inclusive) point range `from..=through` and
    /// wait for all of them. The caller decides the range -- this crate has
    /// no batching policy of its own.
    pub async fn fetch_bodies(&mut self, from: Point, through: Point) -> Result<Vec<NetworkBlock>> {
        let id = self.next_fetch_id;
        self.next_fetch_id += 1;
        self.fetch
            .send(ConnectionMessage::FetchBlocks {
                from,
                through,
                id,
                cr: self.blocks_out.clone(),
            })
            .await
            .map_err(|_| Error::StageGone("connection"))?;

        let mut blocks = Vec::new();
        loop {
            match self.blocks.next().await.ok_or(Error::ConnectionClosed)? {
                Blocks::Block(got_id, _peer, block) if got_id == id => blocks.push(block),
                Blocks::Done(got_id) if got_id == id => return Ok(blocks),
                Blocks::NoBlocks(got_id, _peer) if got_id == id => {
                    return Err(Error::NoBlocksInRange { from, through });
                }
                Blocks::NoPeersAvailable(got_id) if got_id == id => {
                    return Err(Error::BlockFetchNotReady);
                }
                // Not for this request -- shouldn't happen (Client only has
                // one fetch in flight at a time), but don't silently hang.
                other => tracing::warn!(?other, "ignoring unexpected block-fetch message"),
            }
        }
    }
}
