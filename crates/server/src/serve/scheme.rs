//! scheme: `floe-server`'s transports -- `grpc` (`QueryService`/
//! `SubmitService`/`HealthService`) and `http` (the query/submit API
//! plus `/health`/`/metrics`). Both are reporting/serving apparatus
//! over the crate-root `crate::health`/`crate::metrics`/`crate::serve::query`
//! core: neither scheme computes anything of its own.

#[cfg(feature = "grpc")]
pub mod grpc;
pub mod http;

use std::sync::LazyLock;

use ::http::{HeaderName, HeaderValue, Response};
use tower::util::MapResponseLayer;

static BUILD_HEADER: LazyLock<(HeaderName, HeaderValue)> = LazyLock::new(|| {
    (
        HeaderName::from_static(floe_build_info::HEADER),
        HeaderValue::from_static(floe_build_info::VERSION_LINE),
    )
});

/// Adds `floe-build: <VERSION_LINE>` (`floe_build_info::HEADER`) to a
/// response. On gRPC it's response metadata, and for an error status
/// (a trailers-only response) it arrives with the status -- so every
/// response says which build sent it, errors included, without a
/// second request to `/health`.
fn with_build_header<B>(mut res: Response<B>) -> Response<B> {
    let (name, value) = &*BUILD_HEADER;
    res.headers_mut().insert(name.clone(), value.clone());
    res
}

/// The layer every listener wraps its service in.
pub(crate) fn build_header_layer<B>() -> MapResponseLayer<fn(Response<B>) -> Response<B>> {
    MapResponseLayer::new(with_build_header::<B> as fn(Response<B>) -> Response<B>)
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_build_header_is_a_valid_header() {
        // `from_static` panics on an invalid name or value; force it.
        let (name, value) = &*super::BUILD_HEADER;
        assert_eq!(name.as_str(), floe_build_info::HEADER);
        assert_eq!(value.to_str().unwrap(), floe_build_info::VERSION_LINE);
    }
}
