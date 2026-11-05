//! index: the UTxO index itself -- the definitions and data-access
//! apparatus that `ingest` writes through and `serve` reads through.
//!
//! This is deliberately a peer of `ingest` and `serve`, not a child of
//! either: `types` is the shared row/domain vocabulary, `store` owns the
//! schema and the write path, and `chain` exposes the index's own chain
//! position as amaru's `ChainStore` -- which is what lets `floe-n2n` stay
//! protocol-only instead of keeping a private substitute for it.

pub mod chain;
pub mod store;
pub mod types;

use anyhow::Result;
use rusqlite::{Connection, OpenFlags};

/// One per request or small batch; don't hold it open (blocks WAL
/// checkpoints).
///
/// `SQLITE_OPEN_URI`: harmless for a plain path (SQLite only treats a
/// filename as a URI if it starts with `file:`), but needed if
/// `db_path` is ever a `file:...?vfs=<name>` URI selecting a
/// non-default VFS.
pub fn open_reader(db_path: &str) -> Result<Connection> {
    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    conn.pragma_update(None, "query_only", true)?;
    Ok(conn)
}
