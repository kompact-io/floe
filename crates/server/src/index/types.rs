//! types: the index's row and domain vocabulary -- shared by `ingest`
//! (which produces these), `store` (which persists them), `serve` (which
//! renders them) and `health`.
//!
//! No I/O and no SQL: `ingest::decode` builds these from an amaru-kernel
//! `Block`, `store` writes them, and nothing here knows about either.

use std::collections::BTreeMap;

pub type TxHash = [u8; 32];

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OutputRef {
    pub tx_hash: TxHash,
    pub ix: u16,
}

/// A real Cardano protocol constant (its discriminant is also the
/// blake2b-224 `lang_tag` byte prepended to the script bytes before
/// hashing), not a value unique to this crate's own modeling -- defined in
/// `floe-dto-http` (which both `floe-server` and `floe-client` depend on)
/// and re-exported here so the index's vocabulary is complete in one place.
pub use floe_dto_http::cardano::ScriptLang;

/// floe's one name for where the index sits relative to the chain --
/// persisted by `super::store`, reported by `crate::health`. Defined in
/// `floe-dto-http` because it is also a wire type.
pub use floe_dto_http::health::Phase;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatumKind {
    None = 0,
    Hash = 1,
    Inline = 2,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Utxo {
    pub output_ref: OutputRef,
    /// Always present: Byron outputs (the only address kind with no
    /// payment hash) are filtered out before a `Utxo` is ever built --
    /// see `ingest::decode`'s `decode_output`/`seed_utxo`.
    pub pay_hash: [u8; 28],
    pub stake_hash: Option<[u8; 28]>,
    /// The address's own header byte -- key-vs-script for both parts,
    /// network, and address type, all in one (see
    /// `ingest::decode::credentials_from_address`). The only thing that
    /// lets `reconstruct_address` rebuild the exact original address from
    /// `pay_hash`/`stake_hash` alone.
    pub address_header: u8,
    pub coin: u64,
    /// Raw CBOR of the multiasset map, `None` if the output carries ADA only.
    pub assets: Option<Vec<u8>>,
    pub datum_kind: DatumKind,
    pub datum_hash: Option<[u8; 32]>,
    pub script_hash: Option<[u8; 28]>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DatumRow {
    pub hash: [u8; 32],
    /// Raw CBOR of the original datum bytes (never re-encoded).
    pub cbor: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScriptRow {
    pub hash: [u8; 28],
    pub lang: ScriptLang,
    /// Raw script bytes: the CBOR-encoded native script, or the
    /// CBOR-bytestring-wrapped flat Plutus bytecode (the same bytes
    /// `amaru_kernel`'s own `HasScriptHash` impl hashes).
    pub cbor: Vec<u8>,
}

/// A tx's existence and parent block -- no other body fields (no
/// certs, mint, fee, ...). See `store::BASE_SCHEMA_SQL`'s `tx` table
/// doc: this stays minimal by design.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxRow {
    pub hash: TxHash,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct DecodedBlock {
    pub txs: Vec<TxRow>,
    /// Refs consumed by valid txs' inputs, or by invalid txs' collateral,
    /// keyed to the hash of the tx that spent them.
    pub spent: BTreeMap<OutputRef, TxHash>,
    pub created: Vec<Utxo>,
    pub datums: Vec<DatumRow>,
    pub scripts: Vec<ScriptRow>,
}
