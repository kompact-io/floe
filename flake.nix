{
  description = "The last chunk of the Cardano chain";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    crane.url = "github:ipetkov/crane";
    flake-utils.url = "github:numtide/flake-utils";
    fenix = {
      url = "github:nix-community/fenix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { self, nixpkgs, crane, flake-utils, fenix }:
    (flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};

        # The commit every executable reports (`-v`/`--version`, `/health`,
        # the `floe-build` header) -- read by `crates/build-info/build.rs`,
        # since a Nix build has no `.git` to ask. `dirtyRev` is
        # `<rev>-dirty`, git's own `describe --dirty` convention. Set only
        # on the final `buildPackage`s, never on `buildDepsOnly`, so the
        # dependency artifacts stay cached across commits.
        revEnv = { FLOE_REV = self.rev or self.dirtyRev or ""; };

        src = nixpkgs.lib.fileset.toSource {
          root = ./.;
          fileset = nixpkgs.lib.fileset.unions [
            ((crane.mkLib pkgs).fileset.commonCargoSources ./.)
            ./crates/server/tests/data
            ./crates/dto-grpc/proto
          ];
        };

        mkCrateSet = { craneLib, extraArgs ? { } }:
          let
            commonArgs = {
              inherit src;
              strictDeps = true;
              pname = "floe-workspace";
              version = "0.1.1";
              cargoToml = ./Cargo.toml;
              cargoLock = ./Cargo.lock;
            } // extraArgs;
            cargoArtifacts = craneLib.buildDepsOnly commonArgs;
            mkPkg = { pname, cargoExtraArgs }:
              craneLib.buildPackage (commonArgs // revEnv // { inherit pname cargoArtifacts cargoExtraArgs; version = "0.1.1"; });
          in
          rec {
            inherit commonArgs cargoArtifacts craneLib;
            chainsync-probe = mkPkg { pname = "chainsync-probe"; cargoExtraArgs = "--locked -p floe-server --example chainsync_probe"; };
            seed-probe = mkPkg { pname = "seed-probe"; cargoExtraArgs = "--locked -p floe-server --example seed_probe"; };
            chain-store-probe = mkPkg { pname = "chain-store-probe"; cargoExtraArgs = "--locked -p floe-server --example chain_store_probe"; };
            floe = mkPkg { pname = "floe"; cargoExtraArgs = "--locked -p floe-server --bin floe"; };
            floe-client = mkPkg { pname = "floe-client"; cargoExtraArgs = "--locked -p floe-client --bin floe-client"; };
            floe-smoke = mkPkg { pname = "floe-smoke"; cargoExtraArgs = "--locked -p floe-client --bin floe-smoke"; };
            checks = {
              inherit chainsync-probe seed-probe chain-store-probe floe floe-client floe-smoke;
              clippy = craneLib.cargoClippy (commonArgs // {
                inherit cargoArtifacts;
                cargoClippyExtraArgs = "--all-targets -- --deny warnings";
              });
            };
          };

        native = mkCrateSet {
          craneLib = (crane.mkLib pkgs).overrideToolchain fenix.packages.${system}.default.toolchain;
        };

        wasmCraneLib = (crane.mkLib pkgs).overrideToolchain (fenix.packages.${system}.combine [
          fenix.packages.${system}.default.toolchain
          fenix.packages.${system}.targets.wasm32-unknown-unknown.latest.rust-std
        ]);
        wasmCommonArgs = native.commonArgs // {
          pname = "floe-client-wasm";
          version = "0.1.1";
          CARGO_BUILD_TARGET = "wasm32-unknown-unknown";
          cargoExtraArgs = "--locked -p floe-client --lib --no-default-features --features http-json,http-cbor";
          doCheck = false;
        };
        wasmCargoArtifacts = wasmCraneLib.buildDepsOnly wasmCommonArgs;
        floe-client-wasm-raw = wasmCraneLib.buildPackage (wasmCommonArgs // revEnv // {
          cargoArtifacts = wasmCargoArtifacts;
        });
        floe-client-wasm = pkgs.runCommand "floe-client-wasm" { nativeBuildInputs = [ pkgs.wasm-bindgen-cli ]; } ''
          wasm-bindgen --target web --out-dir "$out" "${floe-client-wasm-raw}/lib/floe_client.wasm"
        '';

        floe-web-dashboard = pkgs.runCommand "floe-web-dashboard" { } ''
          mkdir -p "$out"
          cp ${./web/shared.css} "$out/shared.css"
          cp -r ${./web/dashboard}/. "$out/"
        '';
        floe-web-demo = pkgs.runCommand "floe-web-demo" { } ''
          mkdir -p "$out/pkg"
          cp ${./web/shared.css} "$out/shared.css"
          cp -r ${./web/demo}/. "$out/"
          cp -r ${floe-client-wasm}/. "$out/pkg/"
        '';

        # Shared by both dev shells; only the toolchain differs.
        devShellArgs = {
          checks = self.checks.${system};
          packages = [ pkgs.rust-analyzer pkgs.sqlite  pkgs.wasm-bindgen-cli ];
          # jemalloc's bundled `configure` probes compile at -O0 (debug
          # profile) under `-Werror`; glibc's features.h treats
          # _FORTIFY_SOURCE at -O0 as a hard warning, which then aborts
          # every configure check (first symptom: "cannot determine
          # return type of strerror_r"). Nix's cc-wrapper injects
          # _FORTIFY_SOURCE unconditionally via NIX_HARDENING_ENABLE, so
          # disable just that flag here -- `nix build`'s release profile
          # compiles at -O3 and never hits this, so it's left alone.
          hardeningDisable = [ "fortify" "fortify3" ];
        };
      in
      {
        packages = {
          default = native.floe;
          inherit (native) chainsync-probe seed-probe chain-store-probe floe floe-client floe-smoke;
          inherit floe-client-wasm floe-web-dashboard floe-web-demo;
        };

        apps.default = {
          type = "app";
          program = "${native.floe}/bin/floe";
        };

        checks = native.checks // {
          fmt = (crane.mkLib pkgs).cargoFmt { inherit src; };
          # Was packages-only; add so CI actually builds the wasm32 target.
          inherit floe-client-wasm;
        };

        devShells.default = native.craneLib.devShell devShellArgs;

        # `nix develop .#wasm`: the same shell on the wasm-capable
        # toolchain (native plus wasm32's rust-std, as `floe-client-wasm`
        # builds with), so `cargo check --target wasm32-unknown-unknown`
        # works. Native builds in it are unaffected.
        devShells.wasm = wasmCraneLib.devShell devShellArgs;
      }))
    // {
      lib.mkArgs = (import ./nix/lib.nix { inherit (nixpkgs) lib; }).mkArgs;
      lib.mkSmokeArgs = (import ./nix/lib.nix { inherit (nixpkgs) lib; }).mkSmokeArgs;
      nixosModules.default = import ./nix/modules/floe.nix;
      nixosModules.floe = self.nixosModules.default;
    };
}
