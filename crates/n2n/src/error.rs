//! This crate's own error type, replacing `anyhow` -- every public
//! function here returns a typed [`Error`], not an opaque chain of
//! strings, so a caller can match on what actually went wrong instead of
//! only ever logging/propagating it.
//!
//! Protocol failures only. Nothing here describes a *policy* outcome:
//! "the peer hasn't caught up to where we want to resume from" is an
//! ordinary [`crate::pipeline::HeaderEvent::IntersectNotFound`], for the
//! caller to classify and react to.

use amaru_kernel::{PeerError, Point};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid peer address: {0}")]
    InvalidPeer(#[from] PeerError),

    #[error("failed to connect to peer: {0}")]
    Connect(#[from] std::io::Error),

    /// `{0}`: which stage's mailbox is gone (`"connection"`,
    /// `"pipeline"`).
    #[error("{0} stage already gone")]
    StageGone(&'static str),

    #[error("connection closed")]
    ConnectionClosed,

    #[error("peer has no blocks in {from:?}..={through:?}")]
    NoBlocksInRange { from: Point, through: Point },

    #[error("block-fetch initiator not ready")]
    BlockFetchNotReady,
}

pub type Result<T> = std::result::Result<T, Error>;
