# floe-devnet-seed

Writes the genesis of a private Amaru + Floe chain, so a client can test against a
network it controls, with a funded wallet, and without a faucet.

## Why this exists

Amaru can forge blocks but has no way to start a chain from nothing: it needs a ledger db,
a chain db with an anchor, and a pool that holds stake. Floe needs the same chain's UTxOs as
a seed in its own format. Neither project ships that, so every downstream that wants a
devnet writes it, against internals that change.

This tool is the one place that knows both formats. Give it a pool's keys and an address;
it writes everything `amaru node run` and `floe run --seed` start from, and a
`profile.json` with what a client needs to build transactions (protocol parameters, anchor,
the funded output).

It is its own crate, not a member of Floe's workspace, because it depends on Amaru's
ledger and store crates. Those link jemalloc 0.6, Floe's server links 0.7, and cargo allows
one copy per lockfile. It tracks `nix-proper`'s dependencies, and is meant to live with
Amaru.

## Use

```sh
amaru pool create --network testnet_42 \
  --cold-signing-key pool/cold.skey --cold-verification-key pool/cold.vkey \
  --counter pool/opcert.counter \
  --stake-signing-key pool/stake.skey --stake-verification-key pool/stake.vkey \
  --payment-signing-key pool/pay.skey --payment-verification-key pool/pay.vkey
# prints the payment address; also make kes.skey, vrf.skey, opcert.cert
# (`amaru pool kes|vrf|cert create`) in pool/

floe-devnet-seed --pool pool --out state --address addr_test1...
```

`state/` then holds `amaru-chain/`, `amaru-ledger/`, `era-history.json`, `profile.json` and
`<slot>.<hash>.tar.zst`. Start Amaru on the first three, forging with the pool's keys, and
Floe with `--seed` on the archive. `profile.json`'s `global_parameters` are Amaru's flags.

The address gets one output (`--lovelace`, a billion ADA by default) of a synthetic
transaction, reported as `genesis_output`. Spend it to split the funds.

## Constraints

- Network magic 42, Conway, 1 s slots, active slot coefficient 1/2, k = 10.
- The chain is anchored to start now, and Amaru can only forge on it for a while. Seed a
  fresh one per run.
- Building needs libclang (rocksdb's bindgen).

## Tests

`cargo test` writes a seed and reads it back with Floe's own reader (`ingest/tvar.rs` and
`mempack.rs`, included by path), so a change to Floe's seed format fails here. That path
include goes when the crate leaves this repo.
