//! ingest: chain -> index. The processes that turn raw chain bytes
//! (chainsync, a bootstrap snapshot) into `crate::index` rows.

pub mod catchup;
pub mod decode;
pub mod mempack;
pub mod seed;
pub mod sync;
pub mod tvar;
