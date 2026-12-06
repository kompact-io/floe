//! `floe-client`'s error type. `thiserror`, not `anyhow` -- a lib
//! exposes a concrete type; callers (the bins, or any downstream
//! consumer) add their own context/erasure on top, e.g. with `anyhow`
//! at the edge, which converts any `std::error::Error` for free.
//!
//! # Two classes of error
//!
//! - **In scope**: floe's own typed errors, decoded from the response
//!   (HTTP: `floe_dto_http::ErrorBody`; gRPC: `google.rpc.ErrorInfo`
//!   details, see `floe-dto-grpc`'s `floe.v1.error`). Both schemes
//!   decode into the same Rust types, so a consumer matches on them the
//!   same way whichever scheme it uses:
//!   - [`Error::Op`]: errors only this RPC returns, e.g.
//!     [`search_utxos::Error`], [`submit_tx::Error`]. RPCs with none use
//!     `Error<Infallible>` (the default), so `Op` can't occur.
//!   - [`Error::Common`]: errors any RPC can return, [`Common`].
//!   - [`Error::Unrecognized`]: floe's typed error, but not one this
//!     RPC's contract lists, or a reason newer than this client. Kept
//!     decoded, for logging.
//! - **Out of scope**: everything else -- transport failures, an error
//!   response that isn't floe's (a proxy's page: [`Error::UnexpectedHttp`],
//!   a status without floe details: `Error::UnexpectedGrpc`), and
//!   success bodies that fail to decode. Log and retry; never inspect.
//!
//! Nothing here reads meaning out of a message string: `message`
//! fields are for humans.

use std::convert::Infallible;

use floe_dto_http::query::ChainPoint;
use floe_dto_http::{ErrorBody, Reason};
use thiserror::Error as ThisError;

#[derive(Debug, ThisError)]
pub enum Error<E = Infallible> {
    /// In scope: an error only this RPC returns.
    #[error("{0}")]
    Op(E),
    /// In scope: an error any RPC can return.
    #[error("{0}")]
    Common(Common),
    /// Floe's own typed error, but not one this RPC lists -- a reason
    /// newer than this client, or a server bug.
    #[error("unrecognized floe error: {0}")]
    Unrecognized(ErrorBody),
    /// Out of scope: a non-2xx HTTP response whose body isn't a floe
    /// `ErrorBody` (a proxy or load balancer answered, say).
    /// `server_build` is the response's `floe-build` header, if any.
    #[error(
        "unexpected http {status} response: {} ({})",
        snippet(body),
        build_note(server_build.as_deref())
    )]
    UnexpectedHttp {
        status: u16,
        body: Vec<u8>,
        server_build: Option<String>,
    },
    /// Out of scope: a gRPC status with no floe `ErrorInfo` details.
    /// [`Error::server_build`] reads its `floe-build` metadata.
    #[cfg(feature = "grpc")]
    #[error(
        "unexpected grpc status: {} ({})",
        .0,
        build_note(grpc_server_build(.0))
    )]
    UnexpectedGrpc(tonic::Status),

    #[error("{0}")]
    Message(String),
    /// A transport-level error with what was being done. Only ever wraps
    /// an out-of-scope error, so its source carries no `Op`.
    #[error("{msg}: {source}")]
    Context { msg: String, source: Box<Error> },

    // `reqwest`/`gloo-net` are only actually dependencies when a
    // `http-*` scheme feature turns them on (native) or unconditionally
    // on wasm32 (see `Cargo.toml`'s target tables) -- same gating here.
    #[cfg(all(
        not(target_arch = "wasm32"),
        any(feature = "http-json", feature = "http-cbor")
    ))]
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[cfg(target_arch = "wasm32")]
    #[error(transparent)]
    Http(#[from] gloo_net::Error),

    #[cfg(any(feature = "http-json", target_arch = "wasm32"))]
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    CborDecode(#[from] minicbor::decode::Error),
    #[error(transparent)]
    CborEncode(#[from] minicbor::encode::Error<std::convert::Infallible>),

    #[cfg(feature = "grpc")]
    #[error(transparent)]
    GrpcTransport(#[from] tonic::transport::Error),
}

pub type Result<T, E = Infallible> = std::result::Result<T, Error<E>>;

/// At most 200 characters of a body, for `UnexpectedHttp`'s `Display`.
fn snippet(body: &[u8]) -> String {
    let text = String::from_utf8_lossy(body);
    match text.char_indices().nth(200) {
        Some((i, _)) => format!("{}...", &text[..i]),
        None => text.into_owned(),
    }
}

/// Which build answered, for the out-of-scope errors' `Display`: an
/// error a client can't classify is most often a server older or newer
/// than it expects, so the log line says which server it was.
fn build_note(server_build: Option<&str>) -> String {
    match server_build {
        Some(b) => format!(
            "server build {b}, client build {}",
            floe_build_info::VERSION_LINE
        ),
        None => format!(
            "no {} header: not floe, or a floe that predates it; client build {}",
            floe_build_info::HEADER,
            floe_build_info::VERSION_LINE
        ),
    }
}

#[cfg(feature = "grpc")]
fn grpc_server_build(s: &tonic::Status) -> Option<&str> {
    s.metadata()
        .get(floe_build_info::HEADER)
        .and_then(|v| v.to_str().ok())
}

/// In scope, any RPC.
#[derive(Debug, Clone, PartialEq, Eq, ThisError)]
pub enum Common {
    /// The request was malformed. Fix it; retrying won't help.
    #[error("{0}")]
    InvalidArgument(String),
    /// The server is still catching up. Retry later.
    #[error("{0}")]
    NotReady(String),
    /// The RPC, or this shape of request, isn't supported.
    #[error("{0}")]
    Unimplemented(String),
    /// The server's own failure.
    #[error("{0}")]
    Internal(String),
}

impl Common {
    fn from_body(body: ErrorBody) -> std::result::Result<Self, ErrorBody> {
        match body.reason {
            Reason::InvalidArgument => Ok(Common::InvalidArgument(body.error)),
            Reason::NotReady => Ok(Common::NotReady(body.error)),
            Reason::Unimplemented => Ok(Common::Unimplemented(body.error)),
            Reason::Internal => Ok(Common::Internal(body.error)),
            _ => Err(body),
        }
    }
}

/// An RPC's own errors, decoded from floe's typed error.
pub trait OpError: Sized {
    /// `Ok` if `body`'s reason is one of this RPC's own (with the
    /// details it requires), else `body` back unchanged.
    fn from_body(body: ErrorBody) -> std::result::Result<Self, ErrorBody>;
}

impl OpError for Infallible {
    fn from_body(body: ErrorBody) -> std::result::Result<Self, ErrorBody> {
        Err(body)
    }
}

/// Sorts floe's typed error into `Common`, `Op` or `Unrecognized`.
/// Shared by every scheme's decoder.
pub(crate) fn classify<E: OpError>(body: ErrorBody) -> Error<E> {
    match Common::from_body(body) {
        Ok(c) => Error::Common(c),
        Err(body) => match E::from_body(body) {
            Ok(op) => Error::Op(op),
            Err(body) => Error::Unrecognized(body),
        },
    }
}

/// `SearchUtxos`'s own errors: all about its `since`.
pub mod search_utxos {
    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq, ThisError)]
    pub enum Error {
        /// `since` predates the server's retained history. Resume from
        /// `oldest_retained` or later (it's always a valid `since`), or
        /// search again without `since`.
        #[error("{message}")]
        TooOld {
            oldest_retained: ChainPoint,
            message: String,
        },
        /// `since` is within retained history but no longer on chain.
        /// Pick an earlier point, no older than `oldest_retained`.
        #[error("{message}")]
        RolledBack {
            oldest_retained: ChainPoint,
            message: String,
        },
        /// `since.hash` isn't on chain and no `since.slot` was given to
        /// tell rolled back from too old.
        #[error("{message}")]
        Unknown { message: String },
    }

    impl OpError for Error {
        fn from_body(body: ErrorBody) -> std::result::Result<Self, ErrorBody> {
            match (&body.reason, body.oldest_retained) {
                (Reason::SinceTooOld, Some(oldest_retained)) => Ok(Error::TooOld {
                    oldest_retained,
                    message: body.error,
                }),
                (Reason::SinceRolledBack, Some(oldest_retained)) => Ok(Error::RolledBack {
                    oldest_retained,
                    message: body.error,
                }),
                (Reason::SinceUnknown, _) => Ok(Error::Unknown {
                    message: body.error,
                }),
                (_, oldest_retained) => Err(ErrorBody {
                    oldest_retained,
                    ..body
                }),
            }
        }
    }
}

/// `SubmitTx`'s own errors.
pub mod submit_tx {
    use super::*;
    use floe_dto_http::query::TxoRef;
    use floe_dto_http::{RejectionDetail, RejectionKind};

    #[derive(Debug, Clone, PartialEq, Eq, ThisError)]
    pub enum Error {
        /// The tx didn't decode, or the node rejected it. `reason` is the
        /// node's own explanation, as text, for humans. `cause` is what
        /// floe recognised from it -- `None` when it didn't, or when this
        /// client doesn't know the kind.
        #[error("{reason}")]
        Rejected {
            reason: String,
            cause: Option<Cause>,
        },
        /// The node's mempool is full. Backpressure: retry later.
        #[error("{message}")]
        Busy { message: String },
        /// The node's submit API couldn't be reached. Retry later.
        #[error("{message}")]
        Unavailable { message: String },
    }

    /// Why the node rejected a tx, as floe recognised it (see
    /// [`RejectionDetail`]).
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Cause {
        /// The node already has this exact tx.
        AlreadyKnown,
        /// A named input is unknown to the node: spent, or not yet
        /// visible to it. Evidence, not a verdict.
        MissingInput(TxoRef),
        /// Valid from a slot ahead of the node's. Floe only says this
        /// when waiting cures it.
        NotYetValid {
            current_slot: u64,
            valid_from: u64,
            valid_until: Option<u64>,
        },
        /// Over a size or budget limit; bytes, when the node said.
        Oversize {
            supplied: Option<u64>,
            limit: Option<u64>,
        },
    }

    impl Cause {
        /// `None` for a kind this client doesn't know, or a known kind
        /// missing a field it needs -- both are an unrecognised cause,
        /// never a guess.
        fn from_detail(d: &RejectionDetail) -> Option<Self> {
            match d.kind {
                RejectionKind::AlreadyKnown => Some(Cause::AlreadyKnown),
                RejectionKind::MissingInput => Some(Cause::MissingInput(TxoRef {
                    hash: d.tx_hash?,
                    index: u16::try_from(d.index?).ok()?,
                })),
                RejectionKind::NotYetValid => Some(Cause::NotYetValid {
                    current_slot: d.current_slot?,
                    valid_from: d.valid_from?,
                    valid_until: d.valid_until,
                }),
                RejectionKind::Oversize => Some(Cause::Oversize {
                    supplied: d.supplied,
                    limit: d.limit,
                }),
                RejectionKind::Unknown(_) => None,
            }
        }
    }

    impl OpError for Error {
        fn from_body(body: ErrorBody) -> std::result::Result<Self, ErrorBody> {
            match body.reason {
                Reason::TxRejected => Ok(Error::Rejected {
                    cause: body.rejection.as_deref().and_then(Cause::from_detail),
                    reason: body.error,
                }),
                Reason::SubmitBusy => Ok(Error::Busy {
                    message: body.error,
                }),
                Reason::SubmitUnavailable => Ok(Error::Unavailable {
                    message: body.error,
                }),
                _ => Err(body),
            }
        }
    }
}

impl<E> Error<E> {
    pub fn msg(s: impl Into<String>) -> Self {
        Self::Message(s.into())
    }

    /// This RPC's own error, if that's what this is.
    pub fn op(&self) -> Option<&E> {
        match self {
            Error::Op(e) => Some(e),
            _ => None,
        }
    }

    /// The error any RPC can return, if that's what this is.
    pub fn common(&self) -> Option<&Common> {
        match self {
            Error::Common(c) => Some(c),
            Error::Context { source, .. } => source.common(),
            _ => None,
        }
    }

    /// The `floe-build` header of the response behind an out-of-scope
    /// error: which server build answered. `None` if it sent none, or
    /// for any other kind of error.
    pub fn server_build(&self) -> Option<&str> {
        match self {
            Error::UnexpectedHttp { server_build, .. } => server_build.as_deref(),
            #[cfg(feature = "grpc")]
            Error::UnexpectedGrpc(s) => grpc_server_build(s),
            _ => None,
        }
    }

    /// Converts the `Op` payload, keeping every other variant -- e.g. to
    /// bring two RPCs' errors under one type of the caller's.
    pub fn map_op<F>(self, f: impl FnOnce(E) -> F) -> Error<F> {
        match self {
            Error::Op(e) => Error::Op(f(e)),
            Error::Common(c) => Error::Common(c),
            Error::Unrecognized(b) => Error::Unrecognized(b),
            Error::UnexpectedHttp {
                status,
                body,
                server_build,
            } => Error::UnexpectedHttp {
                status,
                body,
                server_build,
            },
            #[cfg(feature = "grpc")]
            Error::UnexpectedGrpc(s) => Error::UnexpectedGrpc(s),
            Error::Message(m) => Error::Message(m),
            Error::Context { msg, source } => Error::Context { msg, source },
            #[cfg(any(
                target_arch = "wasm32",
                all(
                    not(target_arch = "wasm32"),
                    any(feature = "http-json", feature = "http-cbor")
                )
            ))]
            Error::Http(e) => Error::Http(e),
            #[cfg(any(feature = "http-json", target_arch = "wasm32"))]
            Error::Json(e) => Error::Json(e),
            Error::CborDecode(e) => Error::CborDecode(e),
            Error::CborEncode(e) => Error::CborEncode(e),
            #[cfg(feature = "grpc")]
            Error::GrpcTransport(e) => Error::GrpcTransport(e),
        }
    }
}

impl Error<Infallible> {
    /// An error from an RPC with no `Op` errors, as any RPC's error type.
    pub fn widen<E>(self) -> Error<E> {
        self.map_op(|never| match never {})
    }
}

/// `anyhow::Context`'s two methods, same signatures -- so call sites
/// that only used `anyhow` for `.context()`/`.with_context()` port over
/// unchanged. Unused with every `http-*` feature off (nothing left to
/// add context to).
#[allow(dead_code)]
pub trait Context<T> {
    fn context(self, msg: impl Into<String>) -> Result<T>;
    fn with_context<F: FnOnce() -> String>(self, f: F) -> Result<T>;
}

impl<T, E: Into<Error>> Context<T> for std::result::Result<T, E> {
    fn context(self, msg: impl Into<String>) -> Result<T> {
        self.map_err(|e| Error::Context {
            msg: msg.into(),
            source: Box::new(e.into()),
        })
    }

    fn with_context<F: FnOnce() -> String>(self, f: F) -> Result<T> {
        self.map_err(|e| Error::Context {
            msg: f(),
            source: Box::new(e.into()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(reason: Reason, oldest_retained: Option<ChainPoint>) -> ErrorBody {
        ErrorBody {
            error: "msg".into(),
            reason,
            oldest_retained,
            rejection: None,
        }
    }

    fn point() -> ChainPoint {
        ChainPoint {
            slot: 42,
            hash: vec![7; 32],
            height: 3,
            timestamp: 0,
        }
    }

    #[test]
    fn common_reasons_are_common_for_every_rpc() {
        let e: Error<search_utxos::Error> = classify(body(Reason::NotReady, None));
        assert_eq!(e.common(), Some(&Common::NotReady("msg".into())));
        let e: Error = classify(body(Reason::Internal, None));
        assert!(matches!(e, Error::Common(Common::Internal(_))));
    }

    #[test]
    fn an_rpcs_own_reasons_are_op() {
        let e: Error<search_utxos::Error> = classify(body(Reason::SinceTooOld, Some(point())));
        assert_eq!(
            e.op(),
            Some(&search_utxos::Error::TooOld {
                oldest_retained: point(),
                message: "msg".into()
            })
        );
        let e: Error<submit_tx::Error> = classify(body(Reason::TxRejected, None));
        assert!(matches!(
            e,
            Error::Op(submit_tx::Error::Rejected { cause: None, .. })
        ));
    }

    #[test]
    fn another_rpcs_reasons_are_unrecognized() {
        // `TxRejected` on a search, or a stale `since` on a submit.
        let e: Error<search_utxos::Error> = classify(body(Reason::TxRejected, None));
        assert!(matches!(e, Error::Unrecognized(_)));
        let e: Error<submit_tx::Error> = classify(body(Reason::SinceUnknown, None));
        assert!(matches!(e, Error::Unrecognized(_)));
        let e: Error = classify(body(Reason::SinceUnknown, None));
        assert!(matches!(e, Error::Unrecognized(_)));
    }

    #[test]
    fn a_stale_reason_missing_its_horizon_is_unrecognized() {
        let e: Error<search_utxos::Error> = classify(body(Reason::SinceTooOld, None));
        assert!(matches!(e, Error::Unrecognized(b) if b.reason == Reason::SinceTooOld));
    }

    #[test]
    fn a_reason_from_a_newer_server_is_unrecognized() {
        let e: Error = classify(body(Reason::Unknown("from_the_future".into()), None));
        assert!(matches!(e, Error::Unrecognized(_)));
    }

    #[test]
    fn an_unexpected_response_names_both_builds() {
        let e: Error = Error::UnexpectedHttp {
            status: 502,
            body: b"<html>bad gateway</html>".to_vec(),
            server_build: None,
        };
        let text = e.to_string();
        assert!(text.contains("no floe-build header"), "{text}");
        assert!(text.contains(floe_build_info::VERSION_LINE), "{text}");
        assert_eq!(e.server_build(), None);

        let e: Error = Error::UnexpectedHttp {
            status: 404,
            body: vec![],
            server_build: Some("0.0.9 (1234567)".into()),
        };
        assert!(e.to_string().contains("server build 0.0.9 (1234567)"));
        assert_eq!(e.server_build(), Some("0.0.9 (1234567)"));
    }

    #[test]
    fn widen_keeps_the_variant() {
        let e: Error = Error::Common(Common::NotReady("x".into()));
        let wide: Error<submit_tx::Error> = e.widen();
        assert!(matches!(wide, Error::Common(Common::NotReady(_))));
    }
}
