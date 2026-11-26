//! JSON response decode, shared across targets by `json.rs`.

use crate::error::{Error, OpError, Result, classify};
use floe_dto_http::{ErrorBody, Reason};

/// A 2xx body decodes as `T`. Anything else is floe's typed error if
/// the body decodes as `ErrorBody` (sorted by `classify`), and
/// `UnexpectedHttp` if it doesn't -- never a message read out of text.
pub fn decode<T: serde::de::DeserializeOwned, E: OpError>(
    status: u16,
    body: &[u8],
) -> Result<T, E> {
    if !(200..300).contains(&status) {
        return Err(error(status, body));
    }
    Ok(serde_json::from_slice(body)?)
}

/// `decode`, with floe's `not_found` as `Ok(None)` -- for `read_data`/
/// `read_tx`. A bare 404 that isn't floe's stays an error.
pub fn decode_opt<T: serde::de::DeserializeOwned>(status: u16, body: &[u8]) -> Result<Option<T>> {
    if !(200..300).contains(&status) {
        return match serde_json::from_slice::<ErrorBody>(body) {
            Ok(b) if b.reason == Reason::NotFound => Ok(None),
            Ok(b) => Err(classify(b)),
            Err(_) => Err(unexpected(status, body)),
        };
    }
    Ok(Some(serde_json::from_slice(body)?))
}

fn error<E: OpError>(status: u16, body: &[u8]) -> Error<E> {
    match serde_json::from_slice::<ErrorBody>(body) {
        Ok(b) => classify(b),
        Err(_) => unexpected(status, body),
    }
}

fn unexpected<E>(status: u16, body: &[u8]) -> Error<E> {
    Error::UnexpectedHttp {
        status,
        body: body.to_vec(),
    }
}
