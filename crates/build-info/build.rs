//! Resolves the git commit this build is from, for `src/lib.rs`.
//!
//! In order:
//! 1. `FLOE_REV`, if set. The flake sets it from `self.rev`, or
//!    `self.dirtyRev` (`<rev>-dirty`) for a dirty tree. A Nix build has
//!    no `.git` to ask.
//! 2. `git rev-parse HEAD`, with `-dirty` appended when tracked files
//!    differ from `HEAD` -- the same rule as `git describe --dirty`
//!    (untracked files don't count).
//! 3. Neither: unknown.
//!
//! Emits `FLOE_REV` (when known) and `FLOE_VERSION_LINE`, the one
//! human-readable form every executable prints.

use std::path::{Path, PathBuf};
use std::process::Command;

/// Abbreviated commit length -- git's and Nix's (`shortRev`) default.
const SHORT: usize = 7;

fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn rev_from_git(dir: &Path) -> Option<String> {
    let rev = git(dir, &["rev-parse", "HEAD"])?;
    // `git diff-index` only compares against what the index knows; a
    // `update-index --refresh` first stops a touched-but-unchanged file
    // from reading as dirty.
    let _ = git(dir, &["update-index", "-q", "--refresh"]);
    let clean = Command::new("git")
        .current_dir(dir)
        .args(["diff-index", "--quiet", "HEAD", "--"])
        .status()
        .ok()?
        .success();
    Some(if clean { rev } else { format!("{rev}-dirty") })
}

/// Reruns when the commit or the working tree may have changed. The
/// workspace's own sources are watched so the dirty flag follows edits;
/// `target/` is outside them.
fn watch_git(dir: &Path, workspace: &Path) {
    if let Some(git_dir) = git(dir, &["rev-parse", "--absolute-git-dir"]) {
        let git_dir = PathBuf::from(git_dir);
        println!("cargo:rerun-if-changed={}", git_dir.join("HEAD").display());
        println!("cargo:rerun-if-changed={}", git_dir.join("index").display());
        if let Some(r) = git(dir, &["symbolic-ref", "-q", "HEAD"]) {
            println!("cargo:rerun-if-changed={}", git_dir.join(r).display());
        }
        println!(
            "cargo:rerun-if-changed={}",
            git_dir.join("packed-refs").display()
        );
    }
    for p in ["crates", "nix", "Cargo.toml", "Cargo.lock", "flake.nix"] {
        println!("cargo:rerun-if-changed={}", workspace.join(p).display());
    }
}

fn main() {
    println!("cargo:rerun-if-env-changed=FLOE_REV");
    let manifest = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let workspace = manifest.join("../..");

    let rev = match std::env::var("FLOE_REV") {
        Ok(r) if !r.is_empty() => Some(r),
        _ => {
            watch_git(&manifest, &workspace);
            rev_from_git(&manifest)
        }
    };

    let version = std::env::var("CARGO_PKG_VERSION").unwrap();
    let line = match &rev {
        Some(r) => {
            let (hash, dirty) = match r.strip_suffix("-dirty") {
                Some(h) => (h, "-dirty"),
                None => (r.as_str(), ""),
            };
            let short = &hash[..hash.len().min(SHORT)];
            format!("{version} ({short}{dirty})")
        }
        None => format!("{version} (unknown)"),
    };
    if let Some(r) = &rev {
        println!("cargo:rustc-env=FLOE_REV={r}");
    }
    println!("cargo:rustc-env=FLOE_VERSION_LINE={line}");
}
