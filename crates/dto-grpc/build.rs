//! Compiles floe's own UTxORPC fork (`proto/floe/v1/`; divergences
//! from upstream are commented inline on the diverging fields) into
//! Rust via `tonic-prost-build`.
//!
//! Uses `protox` (a pure-Rust protobuf parser) instead of shelling out
//! to a system `protoc` binary: there's no `protoc` on `PATH` in this
//! repo's dev/CI/Nix environments, and a pure-Rust build-dependency
//! keeps `nix build` hermetic without needing to plumb a protoc
//! derivation through `flake.nix`.
//!
use std::path::Path;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_root = Path::new("proto");
    let files = [
        proto_root.join("floe/v1/cardano.proto"),
        proto_root.join("floe/v1/query.proto"),
        proto_root.join("floe/v1/submit.proto"),
        proto_root.join("floe/v1/health.proto"),
        proto_root.join("floe/v1/error.proto"),
        proto_root.join("google/rpc/status.proto"),
        proto_root.join("google/rpc/error_details.proto"),
    ];

    let fds = protox::compile(&files, [proto_root])?;

    // Type names give every message a `prost::Name` impl, which
    // `prost_types::Any::{from_msg,to_msg}` need to pack and unpack
    // error details (`floe.v1.error`, `google.rpc`). The domain makes
    // the type URLs the conventional `type.googleapis.com/<full name>`
    // that other gRPC stacks expect in `google.rpc.Status.details`.
    let mut config = tonic_prost_build::Config::new();
    config.enable_type_names();
    config.type_name_domain(["."], "type.googleapis.com");

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        // `GovernanceAction`'s largest variant (680 bytes) dwarfs its
        // second-largest (104 bytes) -- box it so the enum's own size
        // doesn't balloon to fit a variant every other caller pays for
        // but rarely uses (clippy::large_enum_variant).
        .boxed(".floe.v1.cardano.GovernanceAction.governance_action.parameter_change_action")
        .compile_fds_with_config(fds, config)?;

    for file in &files {
        println!("cargo:rerun-if-changed={}", file.display());
    }
    Ok(())
}
