//! chain: the index, exposed as amaru's `ChainStore`.
//!
//! amaru's chain-sync initiator reaches for this in exactly two places --
//! `sample_ancestor_points()` when it opens `FindIntersect`, and
//! `load_point(hash)` to resolve an `IntersectFound`/`RollBackward`
//! target -- and treats a `load_point` miss as fatal
//! (`or_terminate_with`). That is what used to kill floe on every reorg,
//! back when `floe-n2n` handed it an `InMemoryChainStore` seeded with a
//! single header.
//!
//! Both of those answer with a `Point`: slot, hash, block height. Never a
//! `Header`. The `block` table already holds exactly that for every
//! retained block, indexed by hash and pruned to k -- so the window of
//! resolvable rollback targets is exactly the window a rollback can
//! reach, and the index answers both calls directly without storing
//! header bytes at all.
//!
//! Both are *provided* trait methods, so they only reach this type
//! because amaru's `Arc<T>`/`Box<dyn ..>` impls forward them (they did
//! not until kompact-io/amaru `15f631b`; before that the default bodies
//! ran and derived everything from `load_header`, discarding these
//! overrides entirely). The tests below therefore go through
//! `Arc<dyn ChainStore>`, which is how `ResourceHeaderStore` holds it --
//! exercising the concrete type would pass while production failed.
//!
//! Everything else on the trait is unreachable for an initiator-only
//! client. Those methods answer with what the index genuinely knows --
//! nothing, for headers, bodies, nonces and opcerts -- and log at error
//! level, so an amaru bump that starts calling one is loud rather than
//! fatal.

use std::sync::Arc;

use amaru_kernel::cardano::fixed_bytes::FixedBytes;
use amaru_kernel::cardano::header::KesSignature;
use amaru_kernel::cardano::header_body::HeaderBody;
use amaru_kernel::cardano::operational_cert::OperationalCert;
use amaru_kernel::cardano::protocol_version::ProtocolVersion;
use amaru_kernel::cardano::verification_key::VerificationKey;
use amaru_kernel::cardano::vrf_cert::VrfCert;
use amaru_kernel::{
    BlockHeight, Bytes, Hash, Header, HeaderHash, NetworkPoint, ORIGIN_HASH, Point, PoolId,
    RawBlock, Slot, vrf,
};
use amaru_ouroboros_traits::stores::chain_store::{
    BaseReadChainStore, ReadChainStore, WriteChainStore,
};
use amaru_ouroboros_traits::{Nonces, OpcertSequenceNumbers, StoreError};
use rusqlite::{Connection, OptionalExtension, params};
use tracing::error;

/// `ChainStore` over floe's own index. Holds a path, not a connection --
/// each call opens its own short-lived reader, like `serve::Ctx` does.
/// Both call sites fire rarely (once per connect, once per rollback).
#[derive(Clone)]
pub struct IndexChainStore {
    db_path: Arc<str>,
}

impl IndexChainStore {
    pub fn new(db_path: impl Into<Arc<str>>) -> Self {
        Self {
            db_path: db_path.into(),
        }
    }

    fn reader(&self) -> Option<Connection> {
        match super::open_reader(&self.db_path) {
            Ok(conn) => Some(conn),
            Err(error) => {
                error!(%error, "chain store could not open a reader");
                None
            }
        }
    }
}

/// `block_no` is nullable in the schema, so a row without one reads as
/// height 0 rather than failing the lookup outright.
fn point_of(slot: i64, hash: &[u8], block_no: Option<i64>) -> Option<Point> {
    let hash = HeaderHash::from(<[u8; 32]>::try_from(hash).ok()?);
    Some(Point::new(
        NetworkPoint::Specific(Slot::from(slot as u64), hash),
        BlockHeight::from(block_no.unwrap_or(0) as u64),
    ))
}

/// Field-for-field stand-in for `Header`, used only to hand serde a
/// `hash`. `Header`'s own field is private and `Header::new` recomputes it
/// from the body's CBOR, so there is no public constructor that accepts a
/// chosen hash -- but `Header` derives `Deserialize`, and a derive binds
/// fields by name regardless of visibility. The names here must match
/// `Header`'s exactly (`hash`, `body`, `signature`).
///
/// `serde_injects_a_chosen_hash` below pins this: if an amaru bump renames
/// a field or adds a `#[serde(...)]` attribute, that test fails rather
/// than `load_header` quietly starting to return `None`.
#[derive(serde::Serialize)]
struct HeaderParts<'a> {
    hash: &'a HeaderHash,
    body: &'a HeaderBody,
    signature: &'a KesSignature,
}

/// A `Header` carrying just the four values anything on floe's path reads
/// -- hash, slot, block height, parent -- with the eight consensus fields
/// zeroed.
///
/// Those eight are never read here: across all of `amaru-protocols` the
/// only header accessors used are `point()`, `hash()` and `slot()`, and
/// `vrf_output()`/the opcert/the KES signature are touched only by praos
/// validation and chain selection, which an initiator-only client does not
/// run. Zeroed rather than arbitrary so that, if validation ever did run,
/// it would fail loudly instead of plausibly.
fn header_from_row(
    hash: &HeaderHash,
    slot: u64,
    block_no: Option<i64>,
    prev_hash: &[u8],
) -> Option<Header> {
    let body = HeaderBody {
        block_number: block_no.unwrap_or(0) as u64,
        slot,
        prev_hash: Some(Hash::from(<[u8; 32]>::try_from(prev_hash).ok()?)),
        issuer_verification_key: VerificationKey::zeroes(),
        vrf_verification_key: vrf::PublicKey::zeroes(),
        vrf_result: VrfCert {
            output: Bytes::from(vec![]),
            proof: FixedBytes::zeroes(),
        },
        block_body_size: 0,
        block_body_hash: Hash::from([0u8; 32]),
        operational_cert: OperationalCert {
            operational_cert_kes_verification_key: FixedBytes::zeroes(),
            operational_cert_sequence_number: 0,
            operational_cert_kes_period: 0u64.into(),
            operational_cert_sigma: FixedBytes::zeroes(),
        },
        protocol_version: ProtocolVersion::new(10, 0),
    };
    let parts = HeaderParts {
        hash,
        body: &body,
        signature: &KesSignature::zeroes(),
    };
    match serde_json::to_value(&parts).and_then(serde_json::from_value::<Header>) {
        Ok(header) => Some(header),
        Err(error) => {
            error!(
                ?error,
                "could not build a Header for the point; amaru's serde shape may have changed"
            );
            None
        }
    }
}

/// The newest or oldest retained block's point, or `Origin` for an index
/// with no `block` rows at all (nothing seeded yet).
fn edge_point(conn: &Connection, newest: bool) -> Option<Point> {
    let sql = if newest {
        "SELECT slot, hash, block_no FROM block ORDER BY slot DESC LIMIT 1"
    } else {
        "SELECT slot, hash, block_no FROM block ORDER BY slot ASC LIMIT 1"
    };
    conn.query_row(sql, [], |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, Vec<u8>>(1)?,
            r.get::<_, Option<i64>>(2)?,
        ))
    })
    .optional()
    .ok()
    .flatten()
    .and_then(|(slot, hash, block_no)| point_of(slot, &hash, block_no))
}

impl BaseReadChainStore for IndexChainStore {
    /// The one method that has to work. `load_point` and
    /// `sample_ancestor_points` are both *provided* methods whose
    /// overrides never reach this type -- amaru's `Arc<T>` impls forward
    /// only the required ones -- so both arrive here as `load_header`,
    /// and amaru's own defaults take the point back out of what we
    /// return. See the module docs.
    fn load_header(&self, hash: &HeaderHash) -> Option<Header> {
        if hash == &ORIGIN_HASH {
            return None;
        }
        let conn = self.reader()?;
        let (slot, block_no, prev_hash) = conn
            .query_row(
                "SELECT slot, block_no, prev_hash FROM block WHERE hash = ?1",
                params![hash.as_ref()],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, Option<i64>>(1)?,
                        r.get::<_, Vec<u8>>(2)?,
                    ))
                },
            )
            .optional()
            .ok()
            .flatten()?;
        header_from_row(hash, slot as u64, block_no, &prev_hash)
    }

    /// floe never validates headers, so validity is unknown rather than
    /// absent.
    fn load_header_with_validity(&self, hash: &HeaderHash) -> Option<(Header, Option<bool>)> {
        self.load_header(hash).map(|header| (header, None))
    }

    fn has_header(&self, hash: &HeaderHash) -> bool {
        let Some(conn) = self.reader() else {
            return false;
        };
        conn.query_row(
            "SELECT 1 FROM block WHERE hash = ?1",
            params![hash.as_ref()],
            |_| Ok(()),
        )
        .optional()
        .ok()
        .flatten()
        .is_some()
    }

    /// Answerable: `block.prev_hash` is the parent link.
    fn get_children(&self, hash: &HeaderHash) -> Vec<HeaderHash> {
        let Some(conn) = self.reader() else {
            return Vec::new();
        };
        let Ok(mut stmt) = conn.prepare("SELECT hash FROM block WHERE prev_hash = ?1") else {
            return Vec::new();
        };
        let Ok(rows) = stmt.query_map(params![hash.as_ref()], |r| r.get::<_, Vec<u8>>(0)) else {
            return Vec::new();
        };
        rows.filter_map(|r| r.ok())
            .filter_map(|h| <[u8; 32]>::try_from(h.as_slice()).ok())
            .map(HeaderHash::from)
            .collect()
    }

    fn get_anchor_point(&self) -> Point {
        self.reader()
            .and_then(|c| edge_point(&c, false))
            .unwrap_or(Point::Origin)
    }

    fn get_best_chain_tip(&self) -> Point {
        self.reader()
            .and_then(|c| edge_point(&c, true))
            .unwrap_or(Point::Origin)
    }

    /// The index only ever holds its own best chain, so "on the best
    /// chain" is just "retained".
    fn is_on_best_chain(&self, point: NetworkPoint) -> bool {
        let NetworkPoint::Specific(slot, hash) = point else {
            return true;
        };
        let Some(conn) = self.reader() else {
            return false;
        };
        conn.query_row(
            "SELECT 1 FROM block WHERE slot = ?1 AND hash = ?2",
            params![u64::from(slot) as i64, hash.as_ref()],
            |_| Ok(()),
        )
        .optional()
        .ok()
        .flatten()
        .is_some()
    }

    fn next_best_chain(&self, point: &Point) -> Option<Point> {
        let conn = self.reader()?;
        let after = match point {
            Point::Origin => -1,
            p => u64::from(p.slot()) as i64,
        };
        conn.query_row(
            "SELECT slot, hash, block_no FROM block WHERE slot > ?1 ORDER BY slot ASC LIMIT 1",
            params![after],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, Vec<u8>>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                ))
            },
        )
        .optional()
        .ok()
        .flatten()
        .and_then(|(slot, hash, block_no)| point_of(slot, &hash, block_no))
    }

    fn load_block(&self, _hash: &HeaderHash) -> Result<Option<RawBlock>, StoreError> {
        error!("chain store asked for a block body; the index does not retain them");
        Ok(None)
    }

    fn has_block(&self, _hash: &HeaderHash) -> Result<bool, StoreError> {
        Ok(false)
    }

    fn get_nonces(&self, _header: &HeaderHash) -> Option<Nonces> {
        error!("chain store asked for nonces; floe does no header validation");
        None
    }

    fn get_latest_opcert_sequence_number(
        &self,
        _pool_id: &PoolId,
        _header: &Header,
    ) -> Result<Option<u64>, StoreError> {
        error!("chain store asked for an opcert sequence number; floe does no header validation");
        Ok(None)
    }
}

impl ReadChainStore for IndexChainStore {
    /// Another short-lived reader over the same file. Not a point-in-time
    /// snapshot in the strict sense; the index only advances, and the
    /// callers of this tolerate a tip that moved under them.
    fn snapshot(&self) -> Box<dyn BaseReadChainStore + '_> {
        Box::new(self.clone())
    }
}

/// Writes all no-op: `ingest` owns the write path, and amaru's
/// initiator-only usage never reaches these. They return `Ok` rather than
/// an error so that a future caller is logged, not terminated -- the
/// failure mode this whole module exists to remove.
impl WriteChainStore for IndexChainStore {
    fn store_header(&self, _header: &Header) -> Result<(), StoreError> {
        error!("chain store write ignored: store_header; ingest owns the write path");
        Ok(())
    }

    fn store_validated_header(&self, _header: &Header, _nonces: &Nonces) -> Result<(), StoreError> {
        error!("chain store write ignored: store_validated_header");
        Ok(())
    }

    fn set_anchor_point(&self, _point: &Point) -> Result<(), StoreError> {
        error!("chain store write ignored: set_anchor_point; pruning sets the anchor");
        Ok(())
    }

    fn set_best_chain_tip(&self, _tip: &Point) -> Result<(), StoreError> {
        error!("chain store write ignored: set_best_chain_tip; applying a block sets the tip");
        Ok(())
    }

    fn store_block(&self, _hash: &HeaderHash, _block: &RawBlock) -> Result<(), StoreError> {
        error!("chain store write ignored: store_block");
        Ok(())
    }

    fn set_block_valid(&self, _hash: &HeaderHash, _valid: bool) -> Result<(), StoreError> {
        error!("chain store write ignored: set_block_valid");
        Ok(())
    }

    fn remove_block_valid(&self, _hash: &HeaderHash) -> Result<(), StoreError> {
        error!("chain store write ignored: remove_block_valid");
        Ok(())
    }

    fn put_nonces(&self, _header: &HeaderHash, _nonces: &Nonces) -> Result<(), StoreError> {
        error!("chain store write ignored: put_nonces");
        Ok(())
    }

    fn put_opcert_seed(
        &self,
        _counters: &OpcertSequenceNumbers,
        _at: &Point,
    ) -> Result<(), StoreError> {
        error!("chain store write ignored: put_opcert_seed");
        Ok(())
    }

    fn switch_to_fork(
        &self,
        _fork_point: &Point,
        _forward_points: &[Point],
    ) -> Result<(), StoreError> {
        error!("chain store write ignored: switch_to_fork; ingest::sync handles rollbacks");
        Ok(())
    }

    fn roll_forward_chain(&self, _point: &Point) -> Result<(), StoreError> {
        error!("chain store write ignored: roll_forward_chain");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use amaru_kernel::IsHeader;
    use amaru_kernel::PREPROD_ERA_HISTORY;
    use amaru_kernel::cardano::header::make_header;
    use amaru_kernel::cardano::network_block::{EncodedTestBlock, make_encoded_chain};
    use amaru_ouroboros_traits::stores::chain_store::{ChainStore, SampleAncestorPointsResult};

    use crate::index::store::{self, BlockMeta};

    /// A real file, not `:memory:` -- `open_reader` opens by path, which
    /// is how this store gets every one of its connections.
    struct TempDb {
        path: String,
    }

    impl TempDb {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir()
                .join(format!("floe-chain-{name}-{}.sqlite", std::process::id()))
                .to_string_lossy()
                .into_owned();
            let _ = std::fs::remove_file(&path);
            let conn = Connection::open(&path).expect("open");
            store::init(&conn).expect("init");
            Self { path }
        }

        /// The store as amaru actually holds it. Every test here goes
        /// through this, never the concrete type: `load_point` and
        /// `sample_ancestor_points` are provided methods, so the concrete
        /// path would pass on overrides that an unforwarded `Arc` impl
        /// discards. That difference is what shipped a non-fix once.
        fn chain(&self) -> Arc<dyn ChainStore> {
            Arc::new(IndexChainStore::new(self.path.as_str()))
        }

        fn insert(&self, chain: &[EncodedTestBlock]) {
            let conn = Connection::open(&self.path).expect("open");
            for block in chain {
                let h = &block.header;
                store::insert_block_row(
                    &conn,
                    &BlockMeta {
                        slot: h.slot().into(),
                        hash: *h.hash(),
                        prev_hash: h.parent().map(|p| *p).unwrap_or([0u8; 32]),
                        block_no: Some(h.block_height().as_u64()),
                    },
                )
                .expect("insert");
            }
        }
    }

    impl Drop for TempDb {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    fn blocks(n: u64) -> Vec<EncodedTestBlock> {
        let seeds = (0..n).map(|i| make_header(1_000_000 + i, 2_000_000 + i, None));
        make_encoded_chain(seeds, &PREPROD_ERA_HISTORY)
    }

    /// The regression this module exists for: a rollback target behind
    /// the tip must resolve, through the `Arc`.
    #[test]
    fn load_point_resolves_a_mid_window_block() {
        let chain = blocks(10);
        let db = TempDb::new("load-point");
        db.insert(&chain);

        let target = &chain[4].header;
        let point = db
            .chain()
            .load_point(&target.hash())
            .expect("a retained block must resolve");
        assert_eq!(point.slot(), target.slot());
        assert_eq!(point.block_height(), target.block_height());
    }

    #[test]
    fn load_point_misses_a_block_we_never_retained() {
        let db = TempDb::new("load-point-miss");
        db.insert(&blocks(3));
        // A real header, from well outside the range we inserted.
        let absent = make_header(9_000_000, 9_000_000, None);
        assert!(db.chain().load_point(&absent.hash()).is_none());
    }

    #[test]
    fn load_point_resolves_origin_without_a_lookup() {
        let db = TempDb::new("origin");
        assert_eq!(db.chain().load_point(&ORIGIN_HASH), Some(Point::Origin));
    }

    #[test]
    fn ladder_is_exponentially_spaced_from_the_tip() {
        let chain = blocks(20);
        let db = TempDb::new("ladder");
        db.insert(&chain);

        let SampleAncestorPointsResult::Found(points) =
            db.chain().sample_ancestor_points().expect("ladder")
        else {
            panic!("expected Found");
        };
        let slots: Vec<u64> = points.iter().map(|p| u64::from(p.slot())).collect();
        let newest_first: Vec<u64> = chain
            .iter()
            .rev()
            .map(|b| u64::from(b.header.slot()))
            .collect();
        // Offsets back from the tip are 0, 1, 2, 4, 8, 16, then the
        // oldest retained row is appended.
        let expected: Vec<u64> = [0usize, 1, 2, 4, 8, 16]
            .iter()
            .map(|&i| newest_first[i])
            .chain(std::iter::once(*newest_first.last().expect("non-empty")))
            .collect();
        assert_eq!(slots, expected);
    }

    #[test]
    fn an_empty_index_offers_only_origin() {
        let db = TempDb::new("empty");
        let SampleAncestorPointsResult::Found(points) =
            db.chain().sample_ancestor_points().expect("ladder")
        else {
            panic!("expected Found");
        };
        assert_eq!(points, vec![Point::Origin]);
    }

    /// A non-empty index must never offer `Origin`: a peer that
    /// intersected there would make floe resync from genesis.
    #[test]
    fn a_populated_index_never_offers_origin() {
        let db = TempDb::new("no-origin");
        db.insert(&blocks(12));
        let SampleAncestorPointsResult::Found(points) =
            db.chain().sample_ancestor_points().expect("ladder")
        else {
            panic!("expected Found");
        };
        assert!(!points.contains(&Point::Origin));
    }

    #[test]
    fn best_chain_tip_and_anchor_are_the_retained_edges() {
        let chain = blocks(7);
        let db = TempDb::new("edges");
        db.insert(&chain);
        let store = db.chain();
        assert_eq!(
            store.get_best_chain_tip().slot(),
            chain.last().expect("non-empty").header.slot()
        );
        assert_eq!(store.get_anchor_point().slot(), chain[0].header.slot());
    }
}

#[cfg(test)]
mod serde_proof {
    use amaru_kernel::cardano::fixed_bytes::FixedBytes;
    use amaru_kernel::cardano::header::{Header, KesSignature};
    use amaru_kernel::cardano::header_body::HeaderBody;
    use amaru_kernel::cardano::operational_cert::OperationalCert;
    use amaru_kernel::cardano::protocol_version::ProtocolVersion;
    use amaru_kernel::cardano::verification_key::VerificationKey;
    use amaru_kernel::cardano::vrf_cert::VrfCert;
    use amaru_kernel::{Bytes, Hash, HeaderHash, IsHeader};

    #[derive(serde::Serialize)]
    struct HeaderParts<'a> {
        hash: &'a HeaderHash,
        body: &'a HeaderBody,
        signature: &'a KesSignature,
    }

    #[test]
    fn serde_injects_a_chosen_hash() {
        let hash: HeaderHash = Hash::from([7u8; 32]);
        let prev: Hash<32> = Hash::from([6u8; 32]);

        let body = HeaderBody {
            block_number: 5_375_831,
            slot: 138_184_336,
            prev_hash: Some(prev),
            issuer_verification_key: VerificationKey::zeroes(),
            vrf_verification_key: amaru_kernel::vrf::PublicKey::zeroes(),
            vrf_result: VrfCert {
                output: Bytes::from(vec![]),
                proof: FixedBytes::zeroes(),
            },
            block_body_size: 0,
            block_body_hash: Hash::from([0u8; 32]),
            operational_cert: OperationalCert {
                operational_cert_kes_verification_key: FixedBytes::zeroes(),
                operational_cert_sequence_number: 0,
                operational_cert_kes_period: 0u64.into(),
                operational_cert_sigma: FixedBytes::zeroes(),
            },
            protocol_version: ProtocolVersion::new(10, 0),
        };

        let parts = HeaderParts {
            hash: &hash,
            body: &body,
            signature: &KesSignature::zeroes(),
        };
        let value = serde_json::to_value(&parts).expect("serialize");
        let header: Header = serde_json::from_value(value).expect("deserialize");

        assert_eq!(header.hash(), hash, "the injected hash must survive");
        assert_eq!(u64::from(header.slot()), 138_184_336);
        assert_eq!(header.block_height().as_u64(), 5_375_831);
        assert_eq!(header.parent(), Some(prev));
    }
}
