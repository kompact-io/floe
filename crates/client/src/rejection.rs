//! What a failed submit means for the tx, as what can cure it.
//!
//! Ported from subbit's `subbit-floe`, minus its text matching: floe
//! recognises the node's wording server-side (`floe-server`'s
//! `serve::reject`) and sends typed [`submit_tx::Cause`]s, so this reads
//! no message. Wording from other sources (a CIP-30 wallet's error
//! string) is the caller's to classify.
//!
//! A server older than this client sends no cause for a rejection, which
//! is [`Rejection::Refused`] -- never a guess. Deploy floe first.

use floe_dto_http::query::TxoRef;

use crate::submit_tx::{Cause, Error as SubmitError};
use crate::{Common, Error};

/// What a failed submit means. Each case says what, if anything, can
/// cure it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejection {
    /// The backend already has this exact tx.
    AlreadyKnown,
    /// A named input is unknown to the backend's validation context:
    /// spent, or (briefly) not yet visible to it. Evidence, not a
    /// verdict: only the chain says which.
    MissingInput(TxoRef),
    /// The validity interval starts ahead of the chain. Waiting
    /// `wait_slots` cures it (a slot is a second on every public
    /// network; a devnet may differ).
    NotYetValid { wait_slots: u64 },
    /// Too big, or over the script budget; bytes, when the node said.
    Oversize {
        supplied: Option<u64>,
        limit: Option<u64>,
    },
    /// The backend refused it for a reason resubmitting the same tx
    /// cannot change -- or one this client can't read.
    Refused,
    /// Mempool full. Backpressure, not a refusal.
    Busy,
    /// Nothing was decided (unreachable, timed out, still catching up);
    /// retry.
    Unavailable,
}

impl Rejection {
    /// A failed `submit_tx`. A node rejection is a decision, so never
    /// `Unavailable`; out-of-scope errors (transport, a proxy's response,
    /// an undecodable body) decided nothing, so are.
    pub fn of(error: &Error<SubmitError>) -> Self {
        match error {
            Error::Op(SubmitError::Rejected { cause, .. }) => match cause {
                None => Rejection::Refused,
                Some(Cause::AlreadyKnown) => Rejection::AlreadyKnown,
                Some(Cause::MissingInput(out_ref)) => Rejection::MissingInput(*out_ref),
                Some(Cause::NotYetValid {
                    current_slot,
                    valid_from,
                    ..
                }) => Rejection::NotYetValid {
                    wait_slots: valid_from.saturating_sub(*current_slot),
                },
                Some(Cause::Oversize { supplied, limit }) => Rejection::Oversize {
                    supplied: *supplied,
                    limit: *limit,
                },
            },
            Error::Op(SubmitError::Busy { .. }) => Rejection::Busy,
            Error::Op(SubmitError::Unavailable { .. }) => Rejection::Unavailable,
            other => Rejection::of_other(other),
        }
    }

    /// Any error, from any RPC. An `Op` of another RPC is a refusal.
    pub fn of_other<E>(error: &Error<E>) -> Self {
        match (error, error.common()) {
            (_, Some(Common::NotReady(_) | Common::Internal(_))) => Rejection::Unavailable,
            (_, Some(Common::InvalidArgument(_) | Common::Unimplemented(_))) => Rejection::Refused,
            (Error::Op(_) | Error::Unrecognized(_), None) => Rejection::Refused,
            (_, None) => Rejection::Unavailable,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::classify;
    use floe_dto_http::{ErrorBody, Reason, RejectionDetail, RejectionKind};

    fn rejected(detail: Option<RejectionDetail>) -> Error<SubmitError> {
        classify(ErrorBody {
            error: "rejected by amaru: ...".into(),
            reason: Reason::TxRejected,
            oldest_retained: None,
            rejection: detail.map(Box::new),
        })
    }

    fn detail(kind: RejectionKind) -> RejectionDetail {
        RejectionDetail::new(kind)
    }

    #[test]
    fn each_cause_maps_to_what_cures_it() {
        assert_eq!(
            Rejection::of(&rejected(Some(detail(RejectionKind::AlreadyKnown)))),
            Rejection::AlreadyKnown
        );
        assert_eq!(
            Rejection::of(&rejected(Some(RejectionDetail {
                tx_hash: Some([5; 32]),
                index: Some(2),
                ..detail(RejectionKind::MissingInput)
            }))),
            Rejection::MissingInput(TxoRef {
                hash: [5; 32],
                index: 2
            })
        );
        assert_eq!(
            Rejection::of(&rejected(Some(RejectionDetail {
                current_slot: Some(100),
                valid_from: Some(160),
                ..detail(RejectionKind::NotYetValid)
            }))),
            Rejection::NotYetValid { wait_slots: 60 }
        );
        assert_eq!(
            Rejection::of(&rejected(Some(RejectionDetail {
                supplied: Some(20),
                limit: Some(10),
                ..detail(RejectionKind::Oversize)
            }))),
            Rejection::Oversize {
                supplied: Some(20),
                limit: Some(10)
            }
        );
    }

    #[test]
    fn a_cause_this_client_cannot_read_is_a_refusal() {
        // No detail (floe didn't recognise the wording, or is older).
        assert_eq!(Rejection::of(&rejected(None)), Rejection::Refused);
        // A kind from a newer server.
        assert_eq!(
            Rejection::of(&rejected(Some(detail(RejectionKind::Unknown("x".into()))))),
            Rejection::Refused
        );
        // A known kind missing what it needs, or out of range.
        assert_eq!(
            Rejection::of(&rejected(Some(detail(RejectionKind::MissingInput)))),
            Rejection::Refused
        );
        assert_eq!(
            Rejection::of(&rejected(Some(RejectionDetail {
                tx_hash: Some([5; 32]),
                index: Some(70_000),
                ..detail(RejectionKind::MissingInput)
            }))),
            Rejection::Refused
        );
    }

    fn of_reason(reason: Reason) -> Rejection {
        Rejection::of(&classify(ErrorBody {
            error: "msg".into(),
            reason,
            oldest_retained: None,
            rejection: None,
        }))
    }

    #[test]
    fn busy_and_unavailable_are_not_refusals() {
        assert_eq!(of_reason(Reason::SubmitBusy), Rejection::Busy);
        assert_eq!(of_reason(Reason::SubmitUnavailable), Rejection::Unavailable);
        assert_eq!(of_reason(Reason::NotReady), Rejection::Unavailable);
        assert_eq!(of_reason(Reason::Internal), Rejection::Unavailable);
    }

    #[test]
    fn caller_and_server_refusals() {
        assert_eq!(of_reason(Reason::InvalidArgument), Rejection::Refused);
        assert_eq!(of_reason(Reason::Unimplemented), Rejection::Refused);
        // A floe reason this client doesn't know: floe decided something.
        assert_eq!(
            of_reason(Reason::Unknown("from_the_future".into())),
            Rejection::Refused
        );
    }

    #[test]
    fn out_of_scope_errors_decided_nothing() {
        let e: Error<SubmitError> = Error::UnexpectedHttp {
            status: 502,
            body: b"bad gateway".to_vec(),
            server_build: None,
        };
        assert_eq!(Rejection::of(&e), Rejection::Unavailable);
        assert_eq!(
            Rejection::of(&Error::msg("connection reset")),
            Rejection::Unavailable
        );
    }
}
