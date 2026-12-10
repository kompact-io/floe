//! `floe-devnet-seed`: the genesis of a private Amaru + Floe devnet.
//!
//! Given a pool's operator keys (from `amaru pool ...`) and one address, writes into `--out`:
//!
//!   amaru-chain/, amaru-ledger/   what `amaru node run --db-chain --db-ledger` starts from
//!   era-history.json              `amaru node run --era-history`
//!   <slot>.<hash>.tar.zst         `floe run --seed`
//!   profile.json                  the node's global parameters, the protocol parameters a
//!                                 client builds transactions with, the anchor, and the
//!                                 genesis output
//!
//! Chain-specific: network magic 42, Conway, 1 s slots, active slot coefficient 1/2, k = 10.
//! The chain is anchored so it starts now, and Amaru can only forge on it for a while:
//! seed a fresh one for each run.

mod floe_seed;
mod genesis;

use std::{
    fs::{self, File},
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use amaru_kernel::{
    Address, Hasher, Network, PREPROD_DEFAULT_PROTOCOL_PARAMETERS, TransactionInput,
    protocol_version,
};
use anyhow::{Context, ensure};
use clap::Parser;
use serde_json::json;

const MAGIC: u32 = 42;

#[derive(Parser)]
#[command(version, about = "Write the genesis of a private Amaru + Floe devnet")]
struct Cli {
    /// Directory holding the pool's `kes.skey`, `vrf.skey`, `opcert.cert` and `stake.vkey`.
    #[arg(long)]
    pool: PathBuf,
    /// Directory to write into. Created if missing; must hold no earlier seed.
    #[arg(long)]
    out: PathBuf,
    /// The wallet: a testnet bech32 address. It starts with one output, and spends it to
    /// split the funds as it likes.
    #[arg(long, value_parser = parse_address)]
    address: Address,
    /// Lovelace in that output. The default is a billion ADA.
    #[arg(long, default_value_t = 1_000_000_000_000_000)]
    lovelace: u64,
    /// Ledger protocol version to start at.
    #[arg(long, default_value_t = 11, value_parser = clap::value_parser!(u8).range(11..=12))]
    protocol_version: u8,
}

fn parse_address(s: &str) -> Result<Address, String> {
    let address =
        Address::from_bech32(s).ok_or_else(|| format!("{s:?} is not a bech32 address"))?;
    match &address {
        Address::Shelley(a) if a.network() == Network::Testnet => Ok(address),
        _ => Err(format!("{s:?} is not a testnet Shelley address")),
    }
}

fn main() -> anyhow::Result<()> {
    seed(Cli::parse())
}

fn seed(cli: Cli) -> anyhow::Result<()> {
    let chain_dir = cli.out.join("amaru-chain");
    let ledger_dir = cli.out.join("amaru-ledger");
    let era_file = cli.out.join("era-history.json");
    let profile_file = cli.out.join("profile.json");
    for path in [&chain_dir, &ledger_dir, &era_file, &profile_file] {
        ensure!(!path.exists(), "refusing to overwrite {}", path.display());
    }
    fs::create_dir_all(&cli.out)?;

    let mut globals = genesis::globals();
    let era = genesis::era_history(&globals)?;
    let mut protocol = PREPROD_DEFAULT_PROTOCOL_PARAMETERS.clone();
    protocol.protocol_version = match cli.protocol_version {
        12 => protocol_version::PROTOCOL_VERSION_12,
        _ => protocol_version::DEFAULT,
    };
    let credentials = genesis::credentials(&cli.pool, &globals, &protocol)?;
    let anchor = genesis::chain(&chain_dir, &globals, &era, &protocol, &credentials)?;

    ensure!(cli.lovelace > 0, "--lovelace must be positive");
    // Output 0 of a transaction no block contains.
    let tx_id = Hasher::<256>::hash(anchor.hash().as_ref());
    let utxo = floe_seed::Utxo {
        tx_id: *tx_id,
        index: 0,
        address: cli.address.to_vec(),
        lovelace: cli.lovelace,
    };
    let ledger_outputs = vec![(
        TransactionInput {
            transaction_id: tx_id,
            index: 0,
        },
        cli.address.clone(),
        cli.lovelace,
    )];
    let stake_key = fs::read(cli.pool.join("stake.vkey")).context("read stake.vkey")?;
    genesis::ledger(
        &ledger_dir,
        &globals,
        &era,
        &protocol,
        &credentials,
        &stake_key,
        &anchor,
        ledger_outputs,
    )?;
    drop(credentials);

    let start_slot = genesis::start_slot(&globals);
    globals.system_start = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_secs()
        .checked_mul(1_000)
        .and_then(|now| now.checked_sub(start_slot * genesis::SLOT_LENGTH_MS))
        .context("system clock cannot anchor the devnet seed")?;

    let anchor_slot = u64::from(anchor.slot_or_default());
    let archive = cli
        .out
        .join(format!("{anchor_slot}.{}.tar.zst", anchor.hash()));
    floe_seed::write_archive(&archive, &floe_seed::tvar(&[utxo]))?;
    serde_json::to_writer_pretty(File::create(&era_file)?, &era)?;
    serde_json::to_writer_pretty(
        File::create(&profile_file)?,
        &json!({
            "devnet_profile_version": 2,
            "network": format!("testnet_{MAGIC}"),
            "global_parameters": globals,
            "era": {
                "name": "Conway",
                "slot_length_ms": genesis::SLOT_LENGTH_MS,
                "epoch_length": globals.epoch_length(),
            },
            "protocol_parameters": protocol_parameters(&protocol),
            "anchor": { "slot": anchor_slot, "hash": anchor.hash().to_string() },
            "genesis_output": {
                "transaction_id": tx_id.to_string(),
                "index": 0,
                "address": cli.address.to_bech32(),
                "lovelace": cli.lovelace,
            },
        }),
    )?;
    println!("{}", archive.display());
    Ok(())
}

/// The ledger view a client builds transactions against. Exported whole, including ordered
/// cost models and execution limits, though some clients read only a subset.
fn protocol_parameters(p: &amaru_kernel::ProtocolParameters) -> serde_json::Value {
    json!({
        "protocol_version": p.protocol_version.to_string(),
        "max_block_body_size": p.max_block_body_size,
        "max_transaction_size": p.max_transaction_size,
        "max_block_header_size": p.max_block_header_size,
        "max_tx_ex_units": p.max_tx_ex_units,
        "max_block_ex_units": p.max_block_ex_units,
        "max_value_size": p.max_value_size,
        "max_collateral_inputs": p.max_collateral_inputs,
        "min_fee_a": p.min_fee_a,
        "min_fee_b": p.min_fee_b,
        "stake_credential_deposit": p.stake_credential_deposit,
        "stake_pool_deposit": p.stake_pool_deposit,
        "monetary_expansion_rate": p.monetary_expansion_rate,
        "treasury_expansion_rate": p.treasury_expansion_rate,
        "min_pool_cost": p.min_pool_cost,
        "lovelace_per_utxo_byte": p.lovelace_per_utxo_byte,
        "prices": p.prices,
        "collateral_percentage": p.collateral_percentage,
        "cost_models": p.cost_models,
        "min_fee_ref_script_lovelace_per_byte": p.min_fee_ref_script_lovelace_per_byte,
        "max_ref_script_size_per_tx": p.max_ref_script_size_per_tx,
        "max_ref_script_size_per_block": p.max_ref_script_size_per_block,
        "ref_script_cost_stride": p.ref_script_cost_stride,
        "ref_script_cost_multiplier": p.ref_script_cost_multiplier,
        "stake_pool_max_retirement_epoch": p.stake_pool_max_retirement_epoch,
        "optimal_stake_pools_count": p.optimal_stake_pools_count,
        "pledge_influence": p.pledge_influence,
        "pool_voting_thresholds": p.pool_voting_thresholds,
        "drep_voting_thresholds": p.drep_voting_thresholds,
        "min_committee_size": p.min_committee_size,
        "max_committee_term_length": p.max_committee_term_length,
        "gov_action_lifetime": p.gov_action_lifetime,
        "gov_action_deposit": p.gov_action_deposit,
        "drep_deposit": p.drep_deposit,
        "drep_expiry": p.drep_expiry,
    })
}

/// Floe's seed reader, compiled in for the tests: they read back what `floe_seed` writes.
/// Both files need only `anyhow`. Until this crate leaves floe's tree these are the
/// reader's own source, so format drift fails here.
#[cfg(test)]
#[path = "../../server/src/ingest/mempack.rs"]
mod mempack;
#[cfg(test)]
#[path = "../../server/src/ingest/tvar.rs"]
mod tvar;
/// The reader's own tests name its modules as `crate::ingest::*`.
#[cfg(test)]
mod ingest {
    pub(crate) use super::{mempack, tvar};
}
