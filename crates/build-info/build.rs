//! Resolves the git commit this build is from, for `src/lib.rs`.
//!
//! In order:
//! 1. `FLOE_REV`, if set. The flake sets it from `self.rev`, or
//!    `self.dirtyRev` (`<rev>-dirty`) for a dirty tree. A Nix build has
//!    no `.git` to ask.
//! 2. `git rev-parse HEAD`, if this is floe's own checkout. No `-dirty`:
//!    detecting it means rebuilding on every source edit. Nix supplies it.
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

/// Whether `dir` is inside floe's own checkout. A vendored copy has no
/// repo, or sits inside the consumer's, whose commit isn't ours.
fn in_own_checkout(dir: &Path, workspace: &Path) -> bool {
    let top =
        git(dir, &["rev-parse", "--show-toplevel"]).and_then(|t| Path::new(&t).canonicalize().ok());
    top.is_some() && top == workspace.canonicalize().ok()
}

/// Reruns when the checked-out commit may have changed, not on source
/// edits. `--git-path` resolves to the common dir in a linked worktree.
/// `refs/heads` rather than the one ref: a ref may be packed or loose,
/// and cargo treats a missing path as always changed.
fn watch_git(dir: &Path) {
    for p in ["HEAD", "packed-refs", "refs/heads"] {
        if let Some(path) = git(dir, &["rev-parse", "--git-path", p]) {
            let path = dir.join(path);
            if path.exists() {
                println!("cargo:rerun-if-changed={}", path.display());
            }
        }
    }
}

fn main() {
    println!("cargo:rerun-if-env-changed=FLOE_REV");
    let manifest = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let workspace = manifest.join("../..");

    let rev = match std::env::var("FLOE_REV") {
        Ok(r) if !r.is_empty() => Some(r),
        _ => {
            if in_own_checkout(&manifest, &workspace) {
                watch_git(&manifest);
                git(&manifest, &["rev-parse", "HEAD"])
            } else {
                None
            }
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
