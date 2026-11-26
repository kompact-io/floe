//! error: the scheme-independent errors a request can end in -- the one
//! source both schemes render from. `scheme::grpc` turns an `Error`
//! into a `tonic::Status` with `google.rpc.ErrorInfo` details
//! (`floe_dto_grpc::floe::v1::error`); `scheme::http::query` turns it
//! into a status code plus `floe_dto_http::ErrorBody`. The two wire
//! definitions are separate on purpose, each in its own ecosystem's
//! idiom, and share only the reason names -- `Reason::name` here,
//! checked against both by this module's tests.
//!
//! In scope for a client: every variant but `Internal` names something
//! the client can act on. `Internal` is still Floe's own report, as
//! opposed to a proxy's or a transport failure, but there is nothing to
//! do with it but log and retry.

use crate::serve::ctx::{BlockPoint, NotReady, Stale, StaleReason};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The request itself is malformed or asks for something out of range.
    InvalidArgument(String),
    /// A by-key lookup found nothing. `ReadData`/`ReadTx` only.
    NotFound(String),
    /// Still catching up (`Ctx::require_ready`/`query::require_running`).
    NotReady,
    /// A `since` that can't be resolved. `SearchUtxos` only.
    Stale(StaleReason),
    /// The tx didn't decode, or amaru rejected it. `SubmitTx` only.
    TxRejected(String),
    /// amaru's submit-api couldn't be reached. `SubmitTx` only.
    SubmitUnavailable(String),
    /// The RPC, or this shape of request, isn't supported.
    Unimplemented(String),
    /// Floe's own failure: a DB error, a broken invariant.
    Internal(String),
}

/// The reason names both schemes carry. `name()` is the gRPC spelling
/// (`ErrorInfo.reason`, also the proto `floe.v1.error.Reason` value
/// name); HTTP's `floe_dto_http::Reason` is the same name in lower
/// case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    InvalidArgument,
    NotFound,
    NotReady,
    SinceTooOld,
    SinceRolledBack,
    SinceUnknown,
    TxRejected,
    SubmitUnavailable,
    Unimplemented,
    Internal,
}

impl Reason {
    pub const ALL: [Reason; 10] = [
        Reason::InvalidArgument,
        Reason::NotFound,
        Reason::NotReady,
        Reason::SinceTooOld,
        Reason::SinceRolledBack,
        Reason::SinceUnknown,
        Reason::TxRejected,
        Reason::SubmitUnavailable,
        Reason::Unimplemented,
        Reason::Internal,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Reason::InvalidArgument => "INVALID_ARGUMENT",
            Reason::NotFound => "NOT_FOUND",
            Reason::NotReady => "NOT_READY",
            Reason::SinceTooOld => "SINCE_TOO_OLD",
            Reason::SinceRolledBack => "SINCE_ROLLED_BACK",
            Reason::SinceUnknown => "SINCE_UNKNOWN",
            Reason::TxRejected => "TX_REJECTED",
            Reason::SubmitUnavailable => "SUBMIT_UNAVAILABLE",
            Reason::Unimplemented => "UNIMPLEMENTED",
            Reason::Internal => "INTERNAL",
        }
    }
}

impl Error {
    /// Recovers the domain error from an `anyhow` chain out of `Ctx`:
    /// `Stale` and `NotReady` are downcast, anything else is `Internal`.
    pub fn from_anyhow(e: anyhow::Error) -> Self {
        if let Some(&Stale(reason)) = e.downcast_ref::<Stale>() {
            Error::Stale(reason)
        } else if e.downcast_ref::<NotReady>().is_some() {
            Error::NotReady
        } else {
            Error::Internal(e.to_string())
        }
    }

    pub fn reason(&self) -> Reason {
        match self {
            Error::InvalidArgument(_) => Reason::InvalidArgument,
            Error::NotFound(_) => Reason::NotFound,
            Error::NotReady => Reason::NotReady,
            Error::Stale(StaleReason::TooOld { .. }) => Reason::SinceTooOld,
            Error::Stale(StaleReason::RolledBack { .. }) => Reason::SinceRolledBack,
            Error::Stale(StaleReason::Unknown) => Reason::SinceUnknown,
            Error::TxRejected(_) => Reason::TxRejected,
            Error::SubmitUnavailable(_) => Reason::SubmitUnavailable,
            Error::Unimplemented(_) => Reason::Unimplemented,
            Error::Internal(_) => Reason::Internal,
        }
    }

    /// The retention horizon, for the two stale reasons that carry one.
    pub fn oldest_retained(&self) -> Option<BlockPoint> {
        match self {
            Error::Stale(
                StaleReason::TooOld { oldest_retained }
                | StaleReason::RolledBack { oldest_retained },
            ) => Some(*oldest_retained),
            _ => None,
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::InvalidArgument(m)
            | Error::NotFound(m)
            | Error::TxRejected(m)
            | Error::SubmitUnavailable(m)
            | Error::Unimplemented(m)
            | Error::Internal(m) => f.write_str(m),
            Error::NotReady => NotReady.fmt(f),
            Error::Stale(reason) => Stale(*reason).fmt(f),
        }
    }
}

impl std::error::Error for Error {}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// One instance of every variant, for the schemes' own exhaustive
    /// rendering tests. Adding a variant fails `every_reason_is_sampled`
    /// until it's listed here.
    pub(crate) fn samples() -> Vec<Error> {
        let point = BlockPoint {
            slot: 42,
            hash: [7; 32],
            height: Some(3),
        };
        vec![
            Error::InvalidArgument("bad".into()),
            Error::NotFound("missing".into()),
            Error::NotReady,
            Error::Stale(StaleReason::TooOld {
                oldest_retained: point,
            }),
            Error::Stale(StaleReason::RolledBack {
                oldest_retained: point,
            }),
            Error::Stale(StaleReason::Unknown),
            Error::TxRejected("bad tx".into()),
            Error::SubmitUnavailable("down".into()),
            Error::Unimplemented("nope".into()),
            Error::Internal("oops".into()),
        ]
    }

    #[test]
    fn every_reason_is_sampled() {
        let sampled: Vec<Reason> = samples().iter().map(Error::reason).collect();
        for r in Reason::ALL {
            assert!(sampled.contains(&r), "{r:?} has no sample");
        }
    }

    #[test]
    fn from_anyhow_recovers_domain_errors() {
        let stale = anyhow::Error::from(Stale(StaleReason::Unknown));
        assert_eq!(
            Error::from_anyhow(stale),
            Error::Stale(StaleReason::Unknown)
        );
        assert_eq!(
            Error::from_anyhow(anyhow::Error::from(NotReady)),
            Error::NotReady
        );
        assert!(matches!(
            Error::from_anyhow(anyhow::anyhow!("db gone")),
            Error::Internal(m) if m == "db gone"
        ));
    }
}
