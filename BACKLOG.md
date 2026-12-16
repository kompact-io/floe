# Backlog

Accepted changes not yet made. Each is additive on the wire, so the server deploys first
(see `CLAUDE.md`, "Wire changes and deploys"). When a client change needs a server change,
note it here. Delete an item when it lands; `CHANGELOG.md` is the record.

## 1. `spent_at`: the spending block on a utxo

`Utxo.spent_by` is the spending tx's hash only. Its block is a `ReadTx` away
(`dto-http/src/query.rs`, `query.proto` `AnyUtxoData.spent_by`). A client that needs the
block of each spend pays one full-tx `ReadTx` per spent utxo, to read one point.

Measured on preprod, 2026-11-26, indexing one script's history from `SearchUtxos`: 68,309
rows, 448 sequential `ReadTx` calls at about 3.4/s, 134s cold start, nearly all of it
round trips. Another client measured 1,504 `ReadTx` requests and 48 MB for one history. The
count grows with every closed line, so warm-up grows with chain history without bound.

**Change.** Add the spending tx's block point to every utxo row:

- HTTP (`dto-http` `query::Utxo`): `spent_at: Option<ChainPoint>` next to `spent_by`. JSON:
  optional, omitted when `None`. CBOR: `n(4)`.
- gRPC (`AnyUtxoData`): `optional ChainPoint spent_at = 6;`.
- Invariant: `spent_at.is_some() == spent_by.is_some()`. Zero-valued when the spending
  block has been pruned, exactly as `block_ref` already is.

**Server cost: small.** `utxo.spent_slot` is already stored (`index/store.rs`) and selected
on every resolve (`RESOLVE_SELECT` in `serve/ctx/query.rs`). `block_ref` is built from
`utxo.slot` by a join on `block`; `spent_at` is the same join on `spent_slot`. No new
column, index or write path.

**Not a stale copy.** `query.proto` says a separate spent slot "would just be a stale copy".
It can't be: `spent_slot` and `spent_by` are set in one `UPDATE` (`mark_spent`) and cleared
by one trigger on rollback (`utxo_unspend_on_tx_delete`). Today the join just moves to the
client.

**Fallback if rejected:** a batched light lookup, `ReadTxBlocks { hashes } ->
Vec<Option<ChainPoint>>`: one request per page of spends, no tx bodies. Still an extra
round trip and a new route, so `spent_at` is preferred.

## 2. Retention horizon and page cap in health

The only way to learn how far back a `since` is accepted is to send one and get 410 /
`OUT_OF_RANGE`. The typed error now carries the horizon (reactive); this item makes it
known beforehand (proactive). Hardcoding `k` doesn't work:

- `k` is a deploy setting (`--k`, `server/src/main.rs`), default 32,400, 15x the consensus
  2160. A client can't see what a deploy uses.
- Pruning runs every `--prune-interval` blocks (default 100), so the retained window is
  between `k` and `k + prune_interval` blocks deep.
- What decides 410 versus 409 is `MIN(slot) FROM block` (`check_point`), not `k`. The same
  horizon is where `block_ref` (and `spent_at`, #1) falls back to the zero-valued sentinel.

**Change.**

- `RunHealth.oldest_retained: Option<ChainPoint>`. HTTP: CBOR `n(5)`, `None` before any
  block is retained. gRPC (`health.proto`): `optional ChainPoint oldest_retained = 6;`;
  `ChainPoint` lives in `query.proto`, so import it or move it to `cardano.proto`.
- `RunHealth.max_page_size` (`--max-page-size`, default 1000). `SearchUtxos` silently
  clamps a larger `page_size` (`serve/ctx.rs`); a client that sizes batches, or treats a
  short page as the end, needs the real cap.
- Export `k` as a Prometheus gauge, for operators only.

Semantics: a `since` at `oldest_retained` or later is judged against retained history, so
it is valid or rolled back (409), never too old. The point itself is a valid `since`. The
horizon covers block history and spent utxos (`prune` deletes both at one cutoff); unspent
utxos and their creating txs are kept regardless of age, so it is not "the oldest data
Floe holds".

**Server cost: small.** `block.slot` is the primary key, so `SELECT slot, hash FROM block
ORDER BY slot LIMIT 1` is one seek. `prune` already computes `cutoff_slot`; update `Health`
after each prune and once at startup (a `Mutex<Option<(u64, [u8; 32])>>` beside `tip_hash`).
Rollback only removes blocks above its target, so it never moves the horizon.
`max_page_size` is static.

## 3. Protocol parameters and network id

- `ReadParams` returns `Status::unimplemented` (`serve/scheme/grpc.rs`, `read_params`), so
  clients ship a per-network snapshot of protocol parameters; a hard fork means a manual
  bump and redeploy.
- Floe doesn't say which network it serves, so a client finds a mismatch only when a tx
  fails. `ReadGenesis` is also unimplemented; the network magic in the health response
  would do.

**Change.** Implement `ReadParams`, at least the fields tx building needs: fees, sizes,
execution prices, cost models. Report the network in `GetHealth`. Lower priority than #1
and #2.

## 4. Observable versioning

What a client can see today: floe's build (`VERSION`, git rev) in `RunHealth.build`, the
`floe_build_info` metric, and the `floe-build` header or metadata key on every response.
`floe_client::build` re-exports the client's own build.

Gaps, all fixable additively:

1. **amaru is invisible.** amaru's submit API has one route (`POST /api/submit/tx`), so floe
   can't ask the node its version. It *can* report the amaru commit it was built against
   (from `Cargo.lock`, at build time) as `amaru_rev` in `BuildInfo` (`health.proto`,
   `floe_dto_http::health::BuildInfo`, the metrics page). That is the library, not the
   running node: say so in the field doc, and leave room for a node version if amaru ever
   exposes one. The submit rejection rules are checked against the library commit, so this
   is the mismatch to be able to see.
2. **The client drops the server build on success.** `Error::server_build()` exists only
   for out-of-scope errors. Keeping the `floe-build` header from every response (e.g.
   `Backend::last_server_build()`) widens the `Backend` trait, so decide before doing it.
3. **The `rule=unrecognized` log line** (`floe::submit`, `serve/reject.rs`) should include
   the amaru rev, so a drift report says which wording era it came from.
4. **`VERSION` is always `0.1.x`;** the git rev is the only real identifier. Nix builds
   carry it (`FLOE_REV`); a plain `cargo build` carries it only inside floe's own checkout.

Version stays for logs and display only. Clients don't branch on it.

## 5. A stable readiness signal

A client or probe deciding "ready to serve" currently reads `/health`'s `run.phase`,
`run.block_no` and `run.peer_tip_block_no` and guesses. Either document those fields as a
stable contract or add a `ready` boolean to `RunHealth`, so no one infers readiness from
them.
