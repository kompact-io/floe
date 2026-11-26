//! floe-build-info: which build this is, in one place.
//!
//! Every floe executable answers `-v`/`--version` with
//! `<name> <VERSION_LINE>`, e.g. `floe 0.1.0 (abc1234-dirty)`. The
//! server reports the same build in `/health` (`version`, `rev`) and in
//! a [`HEADER`] on every response, so a client can tell which build
//! answered it, errors included.
//!
//! The commit comes from the flake (`FLOE_REV`: `self.rev`, or
//! `self.dirtyRev` when the tree is dirty), else from `git`, else it's
//! unknown -- see `build.rs`. `-dirty` follows git's `describe --dirty`
//! convention: tracked files differ from the commit.
//!
//! For logs and display only. Clients shouldn't branch on it: what a
//! server supports shows in its responses (typed errors, optional
//! fields), not its version.

/// The workspace version (`Cargo.toml`).
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The full git commit, with `-dirty` appended if the tree had
/// uncommitted changes to tracked files. `None` when unknown.
pub const REV: Option<&str> = option_env!("FLOE_REV");

/// `VERSION` plus the abbreviated commit: `0.1.0 (abc1234)`,
/// `0.1.0 (abc1234-dirty)`, or `0.1.0 (unknown)`.
pub const VERSION_LINE: &str = env!("FLOE_VERSION_LINE");

/// The response header (HTTP) and metadata key (gRPC) carrying
/// `VERSION_LINE` on every floe-server response.
pub const HEADER: &str = "floe-build";

/// For executables that don't use clap: if the first argument is `-v`
/// or `--version`, print `<name> <VERSION_LINE>` and exit.
pub fn exit_if_version_requested(name: &str) {
    if let Some(arg) = std::env::args().nth(1)
        && (arg == "-v" || arg == "--version")
    {
        println!("{name} {VERSION_LINE}");
        std::process::exit(0);
    }
}

/// `P::parse()`, with floe's version flag: `-v`/`--version` prints
/// `<name> <VERSION_LINE>`. Replaces clap's own `-V`, so every floe
/// executable answers the same way.
#[cfg(feature = "clap")]
pub fn parse<P: clap::Parser>() -> P {
    use clap::{Arg, ArgAction};

    let mut cmd = P::command()
        .version(VERSION_LINE)
        .disable_version_flag(true)
        .arg(
            Arg::new("version")
                .short('v')
                .long("version")
                .action(ArgAction::Version)
                .help("Print version"),
        );
    let matches = cmd.get_matches_mut();
    P::from_arg_matches(&matches).unwrap_or_else(|e| e.format(&mut cmd).exit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_line_has_the_version_and_a_commit() {
        assert!(VERSION_LINE.starts_with(VERSION));
        let inner = VERSION_LINE
            .strip_prefix(&format!("{VERSION} ("))
            .and_then(|s| s.strip_suffix(')'))
            .expect("VERSION (commit)");
        match REV {
            Some(rev) => {
                let hash = rev.trim_end_matches("-dirty");
                assert!(rev.starts_with(&inner[..7.min(hash.len())]));
                assert_eq!(rev.ends_with("-dirty"), inner.ends_with("-dirty"));
            }
            None => assert_eq!(inner, "unknown"),
        }
    }
}
