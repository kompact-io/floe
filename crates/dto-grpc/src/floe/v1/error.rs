//! Generated from `floe.v1.error` (`proto/floe/v1/error.proto`) -- see `build.rs`.
//! Depends on `super::query` (`Stale.oldest_retained`).
include!(concat!(env!("OUT_DIR"), "/floe.v1.error.rs"));

/// `google.rpc.ErrorInfo.domain` on every floe error. Proto has no
/// string constants, so it lives here; `error.proto` documents it.
pub const DOMAIN: &str = "floe.kompact.io";
