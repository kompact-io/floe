//! A tx's fate -- landed, how deep, or dead -- read from exact-key
//! `ReadUtxos`, chunked since `ReadUtxos` is never paginated.
//!
//! Ported from subbit's `subbit-floe`, keyed by Floe's own [`TxoRef`] so
//! it needs no `cardano-sdk`.

use std::collections::BTreeMap;

use floe_dto_http::query::{ReadUtxosRequest, TxoRef};

use crate::{Backend, TxHash};

/// What Floe knows of one key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seen {
    /// Created and unspent, in the block at `height`.
    Live { height: u64 },
    /// Created in the block at `height` and spent by `by`. Positive
    /// evidence: settles landed vs dead.
    Spent { height: u64, by: TxHash },
    /// Not created (yet), or rolled back. Weaker evidence than `Spent`.
    Absent,
}

impl Seen {
    /// Height of the creating block, if it exists.
    pub fn height(&self) -> Option<u64> {
        match self {
            Seen::Live { height } | Seen::Spent { height, .. } => Some(*height),
            Seen::Absent => None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Sighting {
    /// Lowest tip height any chunk reported, so a depth is never
    /// overstated.
    pub tip: u64,
    /// Every key asked about, once.
    pub utxos: BTreeMap<TxoRef, Seen>,
}

/// `ReadUtxos` is never paginated; keep each request modest.
pub const CHUNK: usize = 200;

/// Look up `keys`. Duplicates are asked once. An empty set still reads
/// the tip.
pub async fn sight(
    client: &mut impl Backend,
    keys: impl IntoIterator<Item = TxoRef>,
) -> crate::Result<Sighting> {
    let mut utxos: BTreeMap<TxoRef, Seen> = keys.into_iter().map(|k| (k, Seen::Absent)).collect();
    let all: Vec<TxoRef> = utxos.keys().copied().collect();
    let mut tip: Option<u64> = None;
    for chunk in all.chunks(CHUNK) {
        let resp = client
            .read_utxos(ReadUtxosRequest {
                keys: chunk.to_vec(),
            })
            .await?;
        let h = resp.ledger_tip.height;
        tip = Some(tip.map_or(h, |t| t.min(h)));
        for u in resp.items {
            let height = u.block_ref.height;
            let seen = match u.spent_by {
                Some(by) => Seen::Spent { height, by },
                None => Seen::Live { height },
            };
            // Only keys we asked about.
            if let Some(slot) = utxos.get_mut(&u.txo_ref) {
                *slot = seen;
            }
        }
    }
    let tip = match tip {
        Some(t) => t,
        None => {
            client
                .read_utxos(ReadUtxosRequest { keys: Vec::new() })
                .await?
                .ledger_tip
                .height
        }
    };
    Ok(Sighting { tip, utxos })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search::mock::*;
    use floe_dto_http::cardano::TxOutput;
    use floe_dto_http::query::{ReadUtxosResponse, Utxo};

    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(f)
    }

    fn key(i: u16) -> TxoRef {
        TxoRef {
            hash: [7; 32],
            index: i,
        }
    }

    fn resp(tip: u64, items: Vec<Utxo>) -> crate::Result<ReadUtxosResponse> {
        Ok(ReadUtxosResponse {
            items,
            ledger_tip: point(tip),
        })
    }

    fn utxo(k: TxoRef, height: u64, spent_by: Option<TxHash>) -> Utxo {
        Utxo {
            txo_ref: k,
            output: TxOutput {
                address: floe_dto_http::query::Address(
                    amaru_kernel::address::Address::from_bytes(
                        &[&[0x61u8][..], &[0u8; 28][..]].concat(),
                    )
                    .unwrap(),
                ),
                coin: 0,
                assets: vec![],
                datum: None,
                script: None,
            },
            block_ref: point(height),
            spent_by,
        }
    }

    #[test]
    fn classifies_live_spent_absent() {
        let mut m = Mock::default();
        m.reads.push_back(resp(
            50,
            vec![utxo(key(0), 40, None), utxo(key(1), 41, Some([9; 32]))],
        ));
        let s = block_on(sight(&mut m, [key(0), key(1), key(2)])).unwrap();
        assert_eq!(s.tip, 50);
        assert_eq!(s.utxos[&key(0)], Seen::Live { height: 40 });
        assert_eq!(
            s.utxos[&key(1)],
            Seen::Spent {
                height: 41,
                by: [9; 32]
            }
        );
        assert_eq!(s.utxos[&key(2)], Seen::Absent);
    }

    #[test]
    fn chunks_and_reports_lowest_tip() {
        let keys: Vec<_> = (0..(CHUNK as u16 + 1)).map(key).collect();
        let mut m = Mock::default();
        m.reads.push_back(resp(60, vec![]));
        m.reads.push_back(resp(55, vec![]));
        let s = block_on(sight(&mut m, keys)).unwrap();
        assert_eq!(m.read_reqs.len(), 2);
        assert_eq!(m.read_reqs[0].keys.len(), CHUNK);
        assert_eq!(m.read_reqs[1].keys.len(), 1);
        assert_eq!(s.tip, 55);
    }

    #[test]
    fn empty_set_still_returns_tip() {
        let mut m = Mock::default();
        m.reads.push_back(resp(70, vec![]));
        let s = block_on(sight(&mut m, [])).unwrap();
        assert_eq!(s.tip, 70);
        assert!(s.utxos.is_empty());
    }

    #[test]
    fn duplicate_keys_are_asked_once() {
        let mut m = Mock::default();
        m.reads.push_back(resp(1, vec![]));
        block_on(sight(&mut m, [key(0), key(0)])).unwrap();
        assert_eq!(m.read_reqs[0].keys.len(), 1);
    }
}
