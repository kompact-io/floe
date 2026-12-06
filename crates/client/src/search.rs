//! Paginated `SearchUtxos`: the three searches every consumer wants,
//! each following `next_token` to the end.
//!
//! Ported from subbit's `subbit-floe`. Failures of a `since` search are
//! mapped from the typed [`search_utxos::Error`] -- nothing here reads
//! message text.

use floe_dto_http::query::{ChainPoint, SearchUtxosRequest, Utxo};

use crate::{Backend, Hash28, search_utxos};

/// Floe's default page is 100 and its default ceiling (`--max-page-size`)
/// 1000, above which it clamps. Pages are sequential, so page count is
/// the cost (~70k rows took ~150s at 100).
pub const PAGE_SIZE: i32 = 1000;

/// The live (unspent) set at `pay_hash`, optionally narrowed by
/// `stake_hash`, plus the ledger tip it was read at.
pub async fn search_live(
    client: &mut impl Backend,
    pay_hash: Hash28,
    stake_hash: Option<Hash28>,
) -> crate::Result<(Vec<Utxo>, ChainPoint)> {
    search(client, pay_hash, stake_hash, None).await
}

/// Live and spent (`spent_by` set) utxos since genesis, plus the ledger tip.
pub async fn search_history(
    client: &mut impl Backend,
    pay_hash: Hash28,
    stake_hash: Option<Hash28>,
) -> crate::Result<(Vec<Utxo>, ChainPoint)> {
    search(client, pay_hash, stake_hash, Some(0)).await
}

/// Why [`search_since`] failed.
#[derive(Debug, thiserror::Error)]
pub enum SearchError {
    /// The `since` point is within Floe's retained history but no longer
    /// on chain: retry from an earlier point, no older than
    /// `oldest_retained`.
    #[error("since point rolled back")]
    RolledBack { oldest_retained: ChainPoint },
    /// The `since` point predates Floe's retained history: resync from
    /// scratch. `oldest_retained` is Floe's cutoff, absent when Floe could
    /// only say the point is unknown (it had no slot to judge by).
    #[error("since point too old or unknown")]
    TooOld { oldest_retained: Option<ChainPoint> },
    /// Anything else, in or out of scope.
    #[error(transparent)]
    Other(crate::Error),
}

/// Utxos touched since `since` (live and spent), plus the new ledger tip.
pub async fn search_since(
    client: &mut impl Backend,
    pay_hash: Hash28,
    since: ChainPoint,
) -> Result<(Vec<Utxo>, ChainPoint), SearchError> {
    let since_hash: [u8; 32] = since
        .hash
        .as_slice()
        .try_into()
        .map_err(|_| SearchError::Other(crate::Error::msg("since hash must be 32 bytes")))?;
    search_inner(client, pay_hash, None, Some(since.slot), Some(since_hash))
        .await
        .map_err(|e| match e {
            crate::Error::Op(search_utxos::Error::RolledBack {
                oldest_retained, ..
            }) => SearchError::RolledBack { oldest_retained },
            crate::Error::Op(search_utxos::Error::TooOld {
                oldest_retained, ..
            }) => SearchError::TooOld {
                oldest_retained: Some(oldest_retained),
            },
            crate::Error::Op(search_utxos::Error::Unknown { .. }) => SearchError::TooOld {
                oldest_retained: None,
            },
            other => SearchError::Other(without_op(other)),
        })
}

/// Every `Op` is about `since`, so a search without one should never get
/// one; if it does, keep it as text rather than drop it.
fn without_op(e: crate::Error<search_utxos::Error>) -> crate::Error {
    match e {
        crate::Error::Op(op) => crate::Error::msg(format!("unexpected search error: {op}")),
        other => other.map_op(|_| unreachable!("Op matched above")),
    }
}

async fn search(
    client: &mut impl Backend,
    pay_hash: Hash28,
    stake_hash: Option<Hash28>,
    since_slot: Option<u64>,
) -> crate::Result<(Vec<Utxo>, ChainPoint)> {
    search_inner(client, pay_hash, stake_hash, since_slot, None)
        .await
        .map_err(without_op)
}

async fn search_inner(
    client: &mut impl Backend,
    pay_hash: Hash28,
    stake_hash: Option<Hash28>,
    since_slot: Option<u64>,
    since_hash: Option<[u8; 32]>,
) -> crate::Result<(Vec<Utxo>, ChainPoint), search_utxos::Error> {
    let mut items = Vec::new();
    let mut start_token = None;
    let ledger_tip = loop {
        let resp = client
            .search_utxos(SearchUtxosRequest {
                pay_hash: Some(pay_hash),
                stake_hash,
                since_slot,
                since_hash,
                start_token,
                max_items: Some(PAGE_SIZE),
            })
            .await?;
        items.extend(resp.items);
        start_token = resp.next_token;
        if start_token.is_none() {
            break resp.ledger_tip;
        }
    };
    Ok((items, ledger_tip))
}

#[cfg(test)]
pub(crate) mod mock {
    //! A scripted `Backend` for this crate's unit tests.

    use std::collections::VecDeque;

    use floe_dto_http::health::{HealthResponse, MetricsResponse};
    use floe_dto_http::query::*;
    use floe_dto_http::submit::SubmitTxResponse;

    use crate::{Backend, search_utxos, submit_tx};

    #[derive(Default)]
    pub struct Mock {
        pub searches: VecDeque<crate::Result<SearchUtxosResponse, search_utxos::Error>>,
        pub reads: VecDeque<crate::Result<ReadUtxosResponse>>,
        pub search_reqs: Vec<SearchUtxosRequest>,
        pub read_reqs: Vec<ReadUtxosRequest>,
    }

    impl Backend for Mock {
        async fn read_utxos(&mut self, req: ReadUtxosRequest) -> crate::Result<ReadUtxosResponse> {
            self.read_reqs.push(req);
            self.reads.pop_front().expect("unscripted read_utxos")
        }
        async fn search_utxos(
            &mut self,
            req: SearchUtxosRequest,
        ) -> crate::Result<SearchUtxosResponse, search_utxos::Error> {
            self.search_reqs.push(req);
            self.searches.pop_front().expect("unscripted search_utxos")
        }
        async fn read_data(
            &mut self,
            _: ReadDataRequest,
        ) -> crate::Result<Option<ReadDataResponse>> {
            unimplemented!()
        }
        async fn read_tx(&mut self, _: ReadTxRequest) -> crate::Result<Option<ReadTxResponse>> {
            unimplemented!()
        }
        async fn submit_tx(
            &mut self,
            _: Vec<u8>,
        ) -> crate::Result<SubmitTxResponse, submit_tx::Error> {
            unimplemented!()
        }
        async fn get_health(&mut self) -> crate::Result<HealthResponse> {
            unimplemented!()
        }
        async fn get_metrics(&mut self) -> crate::Result<MetricsResponse> {
            unimplemented!()
        }
    }

    pub fn point(height: u64) -> ChainPoint {
        ChainPoint {
            slot: height * 10,
            hash: vec![height as u8; 32],
            height,
            timestamp: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::mock::*;
    use super::*;
    use floe_dto_http::query::SearchUtxosResponse;

    fn page(tip: u64, next: Option<&str>) -> SearchUtxosResponse {
        SearchUtxosResponse {
            items: vec![],
            ledger_tip: point(tip),
            next_token: next.map(String::from),
        }
    }

    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(f)
    }

    #[test]
    fn follows_next_token_and_reports_final_tip() {
        let mut m = Mock::default();
        m.searches.push_back(Ok(page(1, Some("a"))));
        m.searches.push_back(Ok(page(2, Some("b"))));
        m.searches.push_back(Ok(page(3, None)));
        let (_, tip) = block_on(search_live(&mut m, [0; 28], None)).unwrap();
        assert_eq!(tip.height, 3);
        let tokens: Vec<_> = m
            .search_reqs
            .iter()
            .map(|r| r.start_token.clone())
            .collect();
        assert_eq!(tokens, [None, Some("a".into()), Some("b".into())]);
        assert!(m.search_reqs.iter().all(|r| r.max_items == Some(PAGE_SIZE)));
        assert!(m.search_reqs.iter().all(|r| r.since_slot.is_none()));
    }

    #[test]
    fn history_searches_from_genesis() {
        let mut m = Mock::default();
        m.searches.push_back(Ok(page(1, None)));
        block_on(search_history(&mut m, [0; 28], None)).unwrap();
        assert_eq!(m.search_reqs[0].since_slot, Some(0));
        assert_eq!(m.search_reqs[0].since_hash, None);
    }

    fn since_err(e: search_utxos::Error) -> SearchError {
        let mut m = Mock::default();
        m.searches.push_back(Err(crate::Error::Op(e)));
        block_on(search_since(&mut m, [0; 28], point(1))).unwrap_err()
    }

    #[test]
    fn since_errors_map_to_caller_facing_variants() {
        let msg = String::new();
        assert!(matches!(
            since_err(search_utxos::Error::RolledBack {
                oldest_retained: point(5),
                message: msg.clone()
            }),
            SearchError::RolledBack { oldest_retained } if oldest_retained.height == 5
        ));
        assert!(matches!(
            since_err(search_utxos::Error::TooOld {
                oldest_retained: point(5),
                message: msg.clone()
            }),
            SearchError::TooOld { oldest_retained: Some(p) } if p.height == 5
        ));
        assert!(matches!(
            since_err(search_utxos::Error::Unknown { message: msg }),
            SearchError::TooOld {
                oldest_retained: None
            }
        ));
    }

    #[test]
    fn since_sends_slot_and_hash() {
        let mut m = Mock::default();
        m.searches.push_back(Ok(page(2, None)));
        block_on(search_since(&mut m, [0; 28], point(1))).unwrap();
        assert_eq!(m.search_reqs[0].since_slot, Some(10));
        assert_eq!(m.search_reqs[0].since_hash, Some([1; 32]));
    }

    #[test]
    fn since_rejects_a_malformed_hash_without_a_request() {
        let mut m = Mock::default();
        let mut p = point(1);
        p.hash.pop();
        let e = block_on(search_since(&mut m, [0; 28], p)).unwrap_err();
        assert!(matches!(e, SearchError::Other(_)));
        assert!(m.search_reqs.is_empty());
    }
}
