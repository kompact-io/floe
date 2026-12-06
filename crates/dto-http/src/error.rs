//! The body of every floe error response over HTTP, in the negotiated
//! wire format (JSON or CBOR).
//!
//! Separate from gRPC's definition (`floe.v1.error` in `floe-dto-grpc`,
//! carried as `google.rpc.ErrorInfo` details) on purpose: each scheme
//! uses its own idiom. They share the reason names -- gRPC's
//! `SINCE_TOO_OLD` is `since_too_old` here -- and floe-server's tests
//! keep the two in step.
//!
//! A non-2xx response whose body doesn't decode as `ErrorBody` isn't
//! floe's (a proxy's error page, say). Clients treat it as opaque
//! rather than reading anything out of its text.

use std::fmt;

#[cfg(feature = "cbor")]
use minicbor::{Decode, Encode};
#[cfg(feature = "schema")]
use schemars::JsonSchema;
#[cfg(feature = "json")]
use serde::{Deserialize, Serialize};

use crate::query::ChainPoint;

/// Why a request failed. The HTTP status code says the category; this
/// says exactly what happened, and is what a client matches on.
///
/// Which reasons an endpoint can return is part of its contract. Every
/// endpoint can return `NotReady`, `InvalidArgument`, `Unimplemented`
/// and `Internal`; the rest belong to one endpoint each:
///
/// | reason | status | endpoint |
/// |---|---|---|
/// | `invalid_argument` | 400 | any |
/// | `not_found` | 404 | read-data, read-tx |
/// | `not_ready` | 503 | any |
/// | `since_too_old` | 410 | search-utxos (with `oldest_retained`) |
/// | `since_rolled_back` | 409 | search-utxos (with `oldest_retained`) |
/// | `since_unknown` | 410 | search-utxos |
/// | `tx_rejected` | 400 | submit-tx |
/// | `submit_unavailable` | 503 | submit-tx |
/// | `unimplemented` | 404 | any |
/// | `internal` | 500 | any |
///
/// Encoded as its name, a string, in both JSON and CBOR. A name this
/// version doesn't know decodes as `Unknown`, so a newer server can add
/// reasons without older clients failing to decode the body.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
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
    /// A reason this version of the crate doesn't know, kept verbatim.
    Unknown(String),
}

impl Reason {
    pub fn as_str(&self) -> &str {
        match self {
            Reason::InvalidArgument => "invalid_argument",
            Reason::NotFound => "not_found",
            Reason::NotReady => "not_ready",
            Reason::SinceTooOld => "since_too_old",
            Reason::SinceRolledBack => "since_rolled_back",
            Reason::SinceUnknown => "since_unknown",
            Reason::TxRejected => "tx_rejected",
            Reason::SubmitUnavailable => "submit_unavailable",
            Reason::Unimplemented => "unimplemented",
            Reason::Internal => "internal",
            Reason::Unknown(s) => s,
        }
    }

    pub fn parse(s: &str) -> Self {
        match s {
            "invalid_argument" => Reason::InvalidArgument,
            "not_found" => Reason::NotFound,
            "not_ready" => Reason::NotReady,
            "since_too_old" => Reason::SinceTooOld,
            "since_rolled_back" => Reason::SinceRolledBack,
            "since_unknown" => Reason::SinceUnknown,
            "tx_rejected" => Reason::TxRejected,
            "submit_unavailable" => Reason::SubmitUnavailable,
            "unimplemented" => Reason::Unimplemented,
            "internal" => Reason::Internal,
            other => Reason::Unknown(other.to_string()),
        }
    }
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(feature = "json")]
impl Serialize for Reason {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

#[cfg(feature = "json")]
impl<'de> Deserialize<'de> for Reason {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        Ok(Reason::parse(&s))
    }
}

#[cfg(feature = "schema")]
impl JsonSchema for Reason {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Reason".into()
    }
    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        String::json_schema(generator)
    }
}

#[cfg(feature = "cbor")]
impl<C> Encode<C> for Reason {
    fn encode<W: minicbor::encode::Write>(
        &self,
        e: &mut minicbor::Encoder<W>,
        _ctx: &mut C,
    ) -> Result<(), minicbor::encode::Error<W::Error>> {
        e.str(self.as_str())?;
        Ok(())
    }
}

#[cfg(feature = "cbor")]
impl<'b, C> Decode<'b, C> for Reason {
    fn decode(
        d: &mut minicbor::Decoder<'b>,
        _ctx: &mut C,
    ) -> Result<Self, minicbor::decode::Error> {
        Ok(Reason::parse(d.str()?))
    }
}

/// The body of a floe error response. `error` is for humans and logs
/// only -- never parse it. `reason` is what to branch on, and the
/// optional fields carry the details some reasons have.
///
/// `error` keeps its name and CBOR index from before `reason` existed,
/// so older clients still read the message.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "cbor", derive(Encode, Decode))]
pub struct ErrorBody {
    #[cfg_attr(feature = "cbor", n(0))]
    pub error: String,
    #[cfg_attr(feature = "cbor", n(1))]
    pub reason: Reason,
    /// `since_too_old` and `since_rolled_back` only: the oldest block
    /// the server still retains. A `since` at or after it is judged
    /// against retained history, and the point itself is always a
    /// valid `since`.
    #[cfg_attr(
        feature = "json",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    #[cfg_attr(feature = "cbor", n(2))]
    pub oldest_retained: Option<ChainPoint>,
}

impl fmt::Display for ErrorBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.error, self.reason)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stale() -> ErrorBody {
        ErrorBody {
            error: "since is stale: too old".into(),
            reason: Reason::SinceTooOld,
            oldest_retained: Some(ChainPoint {
                slot: 42,
                hash: vec![7; 32],
                height: 3,
                timestamp: 0,
            }),
        }
    }

    #[test]
    fn reason_names_round_trip() {
        for r in [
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
        ] {
            assert_eq!(Reason::parse(r.as_str()), r);
        }
        assert_eq!(
            Reason::parse("from_the_future"),
            Reason::Unknown("from_the_future".into())
        );
    }

    #[cfg(feature = "json")]
    mod json {
        use super::*;

        #[test]
        fn round_trips_and_omits_absent_details() {
            let body = stale();
            let text = serde_json::to_string(&body).unwrap();
            assert!(text.contains(r#""reason":"since_too_old""#), "{text}");
            assert_eq!(serde_json::from_str::<ErrorBody>(&text).unwrap(), body);

            let plain = ErrorBody {
                error: "nope".into(),
                reason: Reason::NotReady,
                oldest_retained: None,
            };
            let text = serde_json::to_string(&plain).unwrap();
            assert_eq!(text, r#"{"error":"nope","reason":"not_ready"}"#);
        }

        #[test]
        fn unknown_reason_still_decodes() {
            let body: ErrorBody =
                serde_json::from_str(r#"{"error":"x","reason":"from_the_future"}"#).unwrap();
            assert_eq!(body.reason, Reason::Unknown("from_the_future".into()));
        }

        #[test]
        fn a_body_without_a_reason_is_not_an_error_body() {
            // The shape before `reason` existed, or anything else that
            // isn't floe's: clients must not mistake it for a typed error.
            assert!(serde_json::from_str::<ErrorBody>(r#"{"error":"x"}"#).is_err());
        }
    }

    #[cfg(feature = "cbor")]
    mod cbor {
        use super::*;

        #[derive(Debug, Encode, Decode)]
        struct ErrorBodyBeforeReason {
            #[n(0)]
            error: String,
        }

        #[test]
        fn round_trips() {
            let body = stale();
            let bytes = minicbor::to_vec(&body).unwrap();
            assert_eq!(minicbor::decode::<ErrorBody>(&bytes).unwrap(), body);
        }

        #[test]
        fn older_clients_still_read_the_message() {
            let bytes = minicbor::to_vec(stale()).unwrap();
            let old: ErrorBodyBeforeReason = minicbor::decode(&bytes).unwrap();
            assert_eq!(old.error, "since is stale: too old");
        }

        #[test]
        fn unknown_reason_still_decodes() {
            let mut body = stale();
            body.reason = Reason::Unknown("from_the_future".into());
            let bytes = minicbor::to_vec(&body).unwrap();
            assert_eq!(minicbor::decode::<ErrorBody>(&bytes).unwrap(), body);
        }
    }
}
