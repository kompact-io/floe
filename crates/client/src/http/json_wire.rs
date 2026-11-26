//! JSON response decode, shared across targets by `json.rs`.

use super::common::Reply;
use crate::error::{Error, OpError, Result, classify};
use floe_dto_http::{ErrorBody, Reason};

/// A 2xx body decodes as `T`. Anything else is floe's typed error if
/// the body decodes as `ErrorBody` (sorted by `classify`), and
/// `UnexpectedHttp` if it doesn't -- never a message read out of text.
pub fn decode<T: serde::de::DeserializeOwned, E: OpError>(reply: Reply) -> Result<T, E> {
    if !(200..300).contains(&reply.status) {
        return Err(match serde_json::from_slice::<ErrorBody>(&reply.body) {
            Ok(b) => classify(b),
            Err(_) => unexpected(reply),
        });
    }
    Ok(serde_json::from_slice(&reply.body)?)
}

/// `decode`, with floe's `not_found` as `Ok(None)` -- for `read_data`/
/// `read_tx`. A bare 404 that isn't floe's stays an error.
pub fn decode_opt<T: serde::de::DeserializeOwned>(reply: Reply) -> Result<Option<T>> {
    if !(200..300).contains(&reply.status) {
        return match serde_json::from_slice::<ErrorBody>(&reply.body) {
            Ok(b) if b.reason == Reason::NotFound => Ok(None),
            Ok(b) => Err(classify(b)),
            Err(_) => Err(unexpected(reply)),
        };
    }
    Ok(Some(serde_json::from_slice(&reply.body)?))
}

fn unexpected<E>(reply: Reply) -> Error<E> {
    Error::UnexpectedHttp {
        status: reply.status,
        body: reply.body,
        server_build: reply.server_build,
    }
}
