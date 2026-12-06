//! reject: what amaru's submit-api reply means for the tx.
//!
//! amaru answers `POST /api/submit/tx` with a status and a **plain-text**
//! body. Its validation errors are flattened to strings *inside* amaru
//! (`TransactionValidationError(String)`, built with `format!("{error:#}")`,
//! so causes arrive joined by `": "`), so floe cannot get them typed from
//! the node. This module is the one place floe reads that wording; the
//! rest of floe, and every client, sees `Rejected` / `Busy` / `Unavailable`
//! and the typed facts in [`Rejected`].
//!
//! amaru will change. This module is built to be debugged and maintained:
//!
//! # How a reply is classified ([`classify`])
//!
//! 1. **By status** -- the only typed signal amaru gives
//!    (`amaru-node/src/submit_api.rs`): 409 duplicate; 503 mempool full or
//!    mempool unavailable; 5xx failure.
//! 2. **By wording** -- for the rest, the [`RULES`] table, tried in
//!    order, first hit wins. Each rule is named, says which amaru source
//!    produces its wording, and carries its own `examples`, which a test
//!    runs. A hit is either `Typed` (a [`Rejected`] with facts) or
//!    `Untyped` (recognised, but nothing a client can act on).
//! 3. **Otherwise `unrecognized`**: still a rejection (so a client does
//!    not retry blindly), with no typed detail, logged at `warn` with the
//!    full body. That log line is the signal that amaru's wording drifted.
//!
//! Every classification returns the name of what decided it
//! ([`Classified::rule`]), logged by `Ctx::submit` for every non-2xx.
//!
//! # Debugging
//!
//! - Grep the server log for `target=floe::submit` -- each line has
//!   `status`, `rule`, and `body` (the raw amaru text).
//! - `rule = "unrecognized"` with a body you expected to match: amaru's
//!   wording changed. Find the new text in amaru (the `source` of the
//!   rule that should have matched says where), then:
//! - Fix: edit that rule's parser and **add the new body to its
//!   `examples`**, keeping the old ones (older amaru versions in the
//!   wild). `every_rule_example_classifies_as_declared` runs them all.
//!
//! # Adding a rule
//!
//! Append a `Rule` to [`RULES`] (order matters only where wordings
//! overlap), with at least one example. If it adds a kind of fact for
//! clients, it also needs a `RejectionKind` in `floe-dto-http`, a field
//! mapping in `From<&Rejected> for RejectionDetail` below, and a case in
//! the client's `submit_tx` decoder; wire changes are additive.
//!
//! Checked against amaru `b919ce4` (floe's `Cargo.lock`).

use floe_dto_http::{RejectionDetail, RejectionKind};

/// What floe recognised about a rejected tx: the facts, not the wording.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejected {
    /// The node already has this exact tx.
    AlreadyKnown,
    /// A named input is unknown to the node: spent, or not yet visible
    /// to it. Evidence, not a verdict.
    MissingInput { tx_hash: [u8; 32], index: u64 },
    /// The validity interval starts ahead of the node's slot, and waiting
    /// would cure it -- the incurable cases are `Untyped`, never this.
    NotYetValid {
        current_slot: u64,
        valid_from: u64,
        valid_until: Option<u64>,
    },
    /// Over a size or budget limit; the numbers are in bytes, when the
    /// node said them.
    Oversize {
        supplied: Option<u64>,
        limit: Option<u64>,
    },
}

impl From<&Rejected> for RejectionDetail {
    fn from(r: &Rejected) -> Self {
        match *r {
            Rejected::AlreadyKnown => RejectionDetail::new(RejectionKind::AlreadyKnown),
            Rejected::MissingInput { tx_hash, index } => RejectionDetail {
                tx_hash: Some(tx_hash),
                index: Some(index),
                ..RejectionDetail::new(RejectionKind::MissingInput)
            },
            Rejected::NotYetValid {
                current_slot,
                valid_from,
                valid_until,
            } => RejectionDetail {
                current_slot: Some(current_slot),
                valid_from: Some(valid_from),
                valid_until,
                ..RejectionDetail::new(RejectionKind::NotYetValid)
            },
            Rejected::Oversize { supplied, limit } => RejectionDetail {
                supplied,
                limit,
                ..RejectionDetail::new(RejectionKind::Oversize)
            },
        }
    }
}

/// What the reply means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// The node decided against the tx. `Some` when floe recognised why.
    Rejected(Option<Rejected>),
    /// The node is full; retry later.
    Busy,
    /// The node, or floe's path to it, failed; nothing was decided.
    Unavailable,
}

/// A [`Verdict`] and what decided it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Classified {
    pub verdict: Verdict,
    /// `status:...` for the status stage, a [`RULES`] name for the
    /// wording stage, or [`UNRECOGNIZED`].
    pub rule: &'static str,
}

/// The `rule` of a non-2xx reply nothing matched. Log at `warn`.
pub const UNRECOGNIZED: &str = "unrecognized";

/// Classify a non-2xx amaru submit-api reply.
pub fn classify(status: u16, body: &str) -> Classified {
    let by = |verdict, rule| Classified { verdict, rule };
    match status {
        409 => by(
            Verdict::Rejected(Some(Rejected::AlreadyKnown)),
            "status:409-duplicate",
        ),
        503 if body.contains("Mempool is full") => by(Verdict::Busy, "status:503-mempool-full"),
        503 => by(Verdict::Unavailable, "status:503-mempool-unavailable"),
        500..=599 => by(Verdict::Unavailable, "status:5xx-node-failure"),
        _ => {
            for rule in RULES {
                if let Some(parsed) = (rule.parse)(body) {
                    return by(
                        Verdict::Rejected(match parsed {
                            Parsed::Typed(r) => Some(r),
                            Parsed::Untyped => None,
                        }),
                        rule.name,
                    );
                }
            }
            by(Verdict::Rejected(None), UNRECOGNIZED)
        }
    }
}

/// What a rule made of a body it recognised.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Parsed {
    Typed(Rejected),
    /// Recognised, but there is nothing a client can act on.
    Untyped,
}

/// One piece of amaru wording floe understands.
pub struct Rule {
    pub name: &'static str,
    /// Where amaru produces this text, at the commit this was checked
    /// against. Start here when it stops matching.
    pub source: &'static str,
    /// `Some` if the body is this rule's wording. Match on substrings:
    /// amaru prefixes causes with their contexts.
    pub parse: fn(&str) -> Option<Parsed>,
    /// Bodies as amaru sends them, and what they must classify as.
    /// Keep old wordings when adding new ones.
    pub examples: &'static [(&'static str, Parsed)],
}

const HASH: [u8; 32] = [
    0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0,
    0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0,
];

pub static RULES: &[Rule] = &[
    Rule {
        name: "unknown-input",
        source: "amaru-ledger/src/context.rs `ContextHydratationError::UnknownInput`; \
                 TransactionInput's Display is `<tx id>#<index>`",
        parse: unknown_input,
        examples: &[(
            "unknown (but required) transaction input or reference input: \
             123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0#3",
            Parsed::Typed(Rejected::MissingInput {
                tx_hash: HASH,
                index: 3,
            }),
        )],
    },
    Rule {
        name: "validity-interval",
        source: "amaru-ledger/src/rules/transaction/phase_one/validity_interval.rs \
                 `OutsideValidityInterval`; amaru-kernel ValidityInterval's Display is \
                 `[lower, upper)` with `-∞` / `+∞` for open ends",
        parse: validity_interval,
        examples: &[
            // Early: waiting cures it.
            (
                "invalid transaction validity interval: current slot 100 not within \
                 transaction validity interval [160, +∞)",
                Parsed::Typed(Rejected::NotYetValid {
                    current_slot: 100,
                    valid_from: 160,
                    valid_until: None,
                }),
            ),
            (
                "invalid transaction validity interval: current slot 100 not within \
                 transaction validity interval [160, 400)",
                Parsed::Typed(Rejected::NotYetValid {
                    current_slot: 100,
                    valid_from: 160,
                    valid_until: Some(400),
                }),
            ),
            // Late: already past, waiting never cures it.
            (
                "invalid transaction validity interval: current slot 500 not within \
                 transaction validity interval [-∞, 400)",
                Parsed::Untyped,
            ),
            // Empty interval (upper <= lower): never valid.
            (
                "invalid transaction validity interval: current slot 100 not within \
                 transaction validity interval [160, 160)",
                Parsed::Untyped,
            ),
        ],
    },
    Rule {
        name: "forecast-horizon",
        source: "amaru-ledger/src/rules/transaction/phase_one/validity_interval.rs \
                 `OutsideForecast`",
        parse: |body| {
            body.contains("is past the forecast horizon")
                .then_some(Parsed::Untyped)
        },
        examples: &[(
            "invalid transaction validity interval: upper validity bound 9999999 is past \
             the forecast horizon",
            Parsed::Untyped,
        )],
    },
    Rule {
        name: "tx-too-large",
        source: "amaru-ledger/src/rules/transaction/phase_one/mod.rs `PhaseOneError::TooLarge`",
        parse: tx_too_large,
        examples: &[(
            "transaction too large: provided 20000 bytes, maximum 16384 bytes",
            Parsed::Typed(Rejected::Oversize {
                supplied: Some(20000),
                limit: Some(16384),
            }),
        )],
    },
    Rule {
        name: "ex-units-exceeded",
        source: "amaru-ledger/src/rules/transaction/phase_one/scripts.rs \
                 `InvalidScripts::TooManyExUnits` (the numbers are `{:?}` of a struct, \
                 so they are not read)",
        parse: |body| {
            body.contains("transaction execution units exceeded")
                .then_some(Parsed::Typed(Rejected::Oversize {
                    supplied: None,
                    limit: None,
                }))
        },
        examples: &[(
            "transaction execution units exceeded: provided ExUnits { mem: 1, steps: 2 }, \
             max ExUnits { mem: 1, steps: 1 }",
            Parsed::Typed(Rejected::Oversize {
                supplied: None,
                limit: None,
            }),
        )],
    },
    Rule {
        name: "script-out-of-budget",
        source: "amaru-uplc/src/machine/error.rs `MachineError::OutOfExError` -- a script \
                 ran out of its declared budget during evaluation",
        parse: |body| {
            body.contains("Out of budget")
                .then_some(Parsed::Typed(Rejected::Oversize {
                    supplied: None,
                    limit: None,
                }))
        },
        examples: &[(
            "script failed: Out of budget",
            Parsed::Typed(Rejected::Oversize {
                supplied: None,
                limit: None,
            }),
        )],
    },
    Rule {
        name: "input-too-large",
        source: "amaru-node/src/mempool.rs `MempoolError::InputTooLarge` (status 413)",
        parse: input_too_large,
        examples: &[(
            "transaction input is too large: 20000 bytes exceeds the 16384-byte limit",
            Parsed::Typed(Rejected::Oversize {
                supplied: Some(20000),
                limit: Some(16384),
            }),
        )],
    },
    Rule {
        name: "invalid-cbor",
        source: "amaru-node/src/mempool.rs `MempoolError::InvalidCbor` -- floe decodes \
                 first, so this is only a node that disagrees with floe's decoder",
        parse: |body| {
            body.contains("Invalid CBOR transaction")
                .then_some(Parsed::Untyped)
        },
        examples: &[(
            "Invalid CBOR transaction: unexpected end of input",
            Parsed::Untyped,
        )],
    },
];

// --- parsers ------------------------------------------------------------

/// One end of an interval: `Some(None)` for an open end (`-∞`/`+∞`),
/// `Some(Some(slot))` for a slot, `None` for anything else.
fn bound(s: &str) -> Option<Option<u64>> {
    match s.trim() {
        "-∞" | "+∞" => Some(None),
        n => n.parse().ok().map(Some),
    }
}

/// The text after the first `marker`, if present.
fn after<'a>(text: &'a str, marker: &str) -> Option<&'a str> {
    text.find(marker).map(|i| &text[i + marker.len()..])
}

/// The decimal number at the start of `text`.
fn leading_u64(text: &str) -> Option<u64> {
    let digits: String = text.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

fn unknown_input(body: &str) -> Option<Parsed> {
    let rest = after(body, "transaction input or reference input: ")?;
    let mut tx_hash = [0u8; 32];
    hex::decode_to_slice(rest.get(..64)?, &mut tx_hash).ok()?;
    if rest.as_bytes().get(64) != Some(&b'#') {
        return None;
    }
    let index = leading_u64(rest.get(65..)?)?;
    Some(Parsed::Typed(Rejected::MissingInput { tx_hash, index }))
}

/// `[lower, upper)`; each end a slot or `-∞`/`+∞`.
fn validity_interval(body: &str) -> Option<Parsed> {
    let current_slot = leading_u64(after(body, "current slot ")?)?;
    let bounds = after(body, "transaction validity interval [")?;
    let (lower, rest) = bounds.split_once(", ")?;
    let (upper, _) = rest.split_once(')')?;
    let (lower, upper) = (bound(lower)?, bound(upper)?);
    // Curable only by waiting: a lower bound ahead of us, with room to
    // reach it before the upper bound. Already past, or an empty
    // interval, never becomes valid.
    Some(match (lower, upper) {
        (Some(valid_from), valid_until)
            if current_slot < valid_from && valid_until.is_none_or(|u| u > valid_from) =>
        {
            Parsed::Typed(Rejected::NotYetValid {
                current_slot,
                valid_from,
                valid_until,
            })
        }
        _ => Parsed::Untyped,
    })
}

fn tx_too_large(body: &str) -> Option<Parsed> {
    let rest = after(body, "transaction too large: provided ")?;
    let supplied = leading_u64(rest)?;
    let limit = leading_u64(after(rest, "maximum ")?)?;
    Some(Parsed::Typed(Rejected::Oversize {
        supplied: Some(supplied),
        limit: Some(limit),
    }))
}

fn input_too_large(body: &str) -> Option<Parsed> {
    let rest = after(body, "transaction input is too large: ")?;
    let supplied = leading_u64(rest)?;
    let limit = leading_u64(after(rest, "exceeds the ")?)?;
    Some(Parsed::Typed(Rejected::Oversize {
        supplied: Some(supplied),
        limit: Some(limit),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_rule_example_classifies_as_declared() {
        for rule in RULES {
            assert!(!rule.examples.is_empty(), "{} has no example", rule.name);
            for (body, want) in rule.examples {
                // Through `classify`, so ordering between rules is tested
                // too: an earlier rule must not steal a later one's body.
                let got = classify(400, body);
                assert_eq!(got.rule, rule.name, "{body:?}");
                let verdict = Verdict::Rejected(match want {
                    Parsed::Typed(r) => Some(*r),
                    Parsed::Untyped => None,
                });
                assert_eq!(got.verdict, verdict, "{}: {body:?}", rule.name);
            }
        }
    }

    #[test]
    fn rule_names_are_unique() {
        let mut names: Vec<_> = RULES.iter().map(|r| r.name).collect();
        names.sort();
        let n = names.len();
        names.dedup();
        assert_eq!(names.len(), n);
    }

    #[test]
    fn a_context_prefix_does_not_hide_the_wording() {
        // `{:#}` joins causes with ": "; outer contexts come first.
        let got = classify(
            400,
            "phase one: invalid inputs: unknown (but required) transaction input or \
             reference input: \
             123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0#0 (while validating)",
        );
        assert_eq!(got.rule, "unknown-input");
    }

    #[test]
    fn unrecognised_wording_is_a_rejection_without_detail() {
        let got = classify(400, "something amaru has never said");
        assert_eq!(got.rule, UNRECOGNIZED);
        assert_eq!(got.verdict, Verdict::Rejected(None));
    }

    #[test]
    fn a_malformed_input_reference_is_unrecognised_not_misread() {
        for body in [
            "transaction input or reference input: nothex#1",
            "transaction input or reference input: 12#1",
            // Valid hash, no index.
            "transaction input or reference input: \
             123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0",
        ] {
            assert_eq!(classify(400, body).rule, UNRECOGNIZED, "{body:?}");
        }
    }

    #[test]
    fn status_decides_before_wording() {
        assert_eq!(
            classify(409, "Transaction is a duplicate").verdict,
            Verdict::Rejected(Some(Rejected::AlreadyKnown))
        );
        assert_eq!(classify(503, "Mempool is full").verdict, Verdict::Busy);
        assert_eq!(
            classify(503, "mempool unavailable").verdict,
            Verdict::Unavailable
        );
        assert_eq!(
            classify(503, "mempool timed out").verdict,
            Verdict::Unavailable
        );
        assert_eq!(
            classify(500, "mempool unavailable").verdict,
            Verdict::Unavailable
        );
        // Wording that looks like a rejection, but under a 5xx: the node
        // failed, it did not decide.
        assert_eq!(
            classify(
                502,
                "transaction too large: provided 2 bytes, maximum 1 bytes"
            )
            .verdict,
            Verdict::Unavailable
        );
    }

    #[test]
    fn an_oversize_status_without_known_wording_is_still_unrecognised() {
        // 413 isn't special-cased: if amaru rewords `InputTooLarge`, the
        // log says so rather than a guess being made from the status.
        assert_eq!(classify(413, "too big").rule, UNRECOGNIZED);
    }

    #[test]
    fn rejected_maps_to_the_wire_detail() {
        let d = RejectionDetail::from(&Rejected::NotYetValid {
            current_slot: 1,
            valid_from: 5,
            valid_until: Some(9),
        });
        assert_eq!(d.kind, RejectionKind::NotYetValid);
        assert_eq!(
            (d.current_slot, d.valid_from, d.valid_until),
            (Some(1), Some(5), Some(9))
        );
        let d = RejectionDetail::from(&Rejected::MissingInput {
            tx_hash: HASH,
            index: 2,
        });
        assert_eq!(
            (d.kind, d.tx_hash, d.index),
            (RejectionKind::MissingInput, Some(HASH), Some(2))
        );
    }
}
