//! The Amaru side of the seed: a chain and ledger db that Amaru can forge on from.
//!
//! Adapted from Amaru's test-only `amaru-node/src/tests/world/minting.rs`. Two synthetic
//! blocks anchor the chain at the start of epoch 4; the ledger holds one pool, whose stake
//! snapshots (epochs 0 to 2) make it the only leader, and the genesis outputs. Everything
//! after the anchor is forged normally.

use std::{
    collections::{BTreeMap, BTreeSet},
    iter,
    path::Path,
    str::FromStr,
    time::Duration,
};

use amaru_kernel::{
    Address, Anchor, BlockBodyBuilder, CertificatePointer, Constitution,
    ConstitutionalCommitteeStatus, Credential, Epoch, EraBound, EraHistory, EraName, EraParams,
    EraSummary, GlobalParameters, Hash, Hasher, Header, IsHeader, KesPeriod, MaxString128,
    MemoizedDatum, MemoizedTransactionOutput, Network, Nonce, Point, PoolParams, Pots,
    ProposalsRoots, ProtocolParameters, RewardAccount, Slot, TransactionInput, TransactionPointer,
    UnitRationalNumber, Value, VrfCert,
};
use amaru_ledger::{
    epoch_transition::GovernanceActivity,
    state::volatile::Resettable,
    store::{Columns, Store, TransactionalContext, columns::accounts},
};
use amaru_ouroboros::{
    BaseReadChainStore, ForgingCredentials, HeaderDraft, Nonces, WriteChainStore,
    credentials::InProcessCredentials, kes_message,
};
use amaru_stores::rocksdb::{RocksDB, RocksDbConfig, consensus::RocksDBStore};
use anyhow::{Context, ensure};

/// What the pool holds to be a leader. Not spendable.
pub const POOL_STAKE: u64 = 100_000_000_000;
pub const SLOT_LENGTH_MS: u64 = 1_000;

pub fn globals() -> GlobalParameters {
    GlobalParameters {
        system_start: 0,
        consensus_security_param: 10,
        epoch_length_scale_factor: 10,
        active_slot_coeff_inverse: 2,
        max_lovelace_supply: 45_000_000_000_000_000,
        slots_per_kes_period: 129_600,
        max_kes_evolution: 60,
    }
}

/// First slot of epoch 4.
pub fn start_slot(globals: &GlobalParameters) -> u64 {
    4 * globals.epoch_length()
}

pub fn era_history(globals: &GlobalParameters) -> anyhow::Result<EraHistory> {
    Ok(EraHistory::new(
        &[EraSummary {
            start: EraBound {
                time: Duration::ZERO,
                slot: Slot::from(0),
                epoch: Epoch::from(0),
            },
            end: None,
            params: EraParams::new(
                globals.epoch_length(),
                Duration::from_millis(SLOT_LENGTH_MS),
                EraName::Conway,
            )
            .context("invalid devnet era parameters")?,
        }],
        globals.stability_window(),
    ))
}

pub fn credentials(
    pool: &Path,
    globals: &GlobalParameters,
    protocol: &ProtocolParameters,
) -> anyhow::Result<InProcessCredentials> {
    Ok(InProcessCredentials::from_files(
        pool.join("kes.skey"),
        pool.join("vrf.skey"),
        pool.join("opcert.cert"),
        u64::from(globals.max_kes_evolution),
        protocol.protocol_version,
    )?)
}

/// Stores the two anchor blocks and returns the second, the tip Floe and Amaru start from.
pub fn chain(
    dir: &Path,
    globals: &GlobalParameters,
    era: &EraHistory,
    protocol: &ProtocolParameters,
    credentials: &InProcessCredentials,
) -> anyhow::Result<Point> {
    let start = start_slot(globals);
    let store = RocksDBStore::create(RocksDbConfig::new(dir.to_path_buf()))?;
    let issuer = credentials.issuer_fields();
    let mut previous = None;
    let nonce = Nonce::from([9u8; 32]);
    for (height, slot) in [start - 2, start - 1].into_iter().enumerate() {
        let slot = Slot::from(slot);
        let (body, _) = BlockBodyBuilder::default().finalize()?;
        let commitment = body.commitment();
        let draft = HeaderDraft {
            block_number: height as u64,
            slot,
            prev_hash: previous,
            vrf_result: VrfCert {
                output: amaru_kernel::Bytes::default(),
                proof: amaru_kernel::cardano::fixed_bytes::FixedBytes::<80>::zeroes(),
            },
            block_body_size: commitment.size,
            block_body_hash: commitment.hash,
            protocol_version: protocol.protocol_version,
        };
        let fields = draft.body(&issuer);
        let header = Header::new(
            fields.clone(),
            credentials.sign(KesPeriod::from(0), &kes_message(&fields))?,
        );
        let hash = header.hash();
        store.store_block(&hash, &body.try_into_block(&header, era)?)?;
        if height == 0 {
            store.store_header(&header)?;
            store.set_anchor_point(&header.point())?;
        } else {
            let epoch = era.slot_to_epoch(slot, slot)?;
            store.store_validated_header(
                &header,
                &Nonces {
                    active: nonce,
                    evolving: nonce,
                    candidate: nonce,
                    tail: hash,
                    epoch,
                },
            )?;
        }
        store.set_block_valid(&hash, true)?;
        store.roll_forward_chain(&header.point())?;
        previous = Some(hash);
    }
    let anchor = store.get_best_chain_tip();
    ensure!(
        anchor.slot_or_default() == Slot::from(start - 1),
        "seed chain tip was not stored"
    );
    Ok(anchor)
}

/// The ledger at `anchor`: protocol parameters, the pool and its stake, and `outputs`.
#[allow(clippy::too_many_arguments)]
pub fn ledger(
    dir: &Path,
    globals: &GlobalParameters,
    era: &EraHistory,
    protocol: &ProtocolParameters,
    credentials: &InProcessCredentials,
    stake_key: &[u8],
    anchor: &Point,
    outputs: Vec<(TransactionInput, Address, u64)>,
) -> anyhow::Result<()> {
    let funds = outputs
        .iter()
        .try_fold(0u64, |sum, (_, _, lovelace)| sum.checked_add(*lovelace))
        .context("outputs overflow u64")?;
    let deposit = protocol.stake_pool_deposit;
    let reserves = globals
        .max_lovelace_supply
        .checked_sub(POOL_STAKE + deposit)
        .and_then(|rest| rest.checked_sub(funds))
        .context("outputs exceed what the devnet's supply leaves after the pool")?;

    let ledger = RocksDB::empty(&RocksDbConfig::new(dir.to_path_buf()))?;
    let transaction = ledger.create_transaction();
    transaction.set_protocol_parameters(protocol)?;
    transaction.set_constitution(&Constitution {
        anchor: Anchor {
            url: MaxString128::from_str("https://example.invalid/devnet")
                .map_err(anyhow::Error::msg)?,
            content_hash: Hash::new([0; 32]),
        },
        guardrail_script: None,
    })?;
    transaction.set_governance_activity(GovernanceActivity {
        consecutive_dormant_epochs: 0,
    })?;
    transaction.set_proposals_roots(&ProposalsRoots::default())?;
    transaction.update_constitutional_committee(
        &ConstitutionalCommitteeStatus::NoConfidence,
        &BTreeMap::new(),
        &BTreeSet::new(),
    )?;
    transaction.with_pots(|mut row| {
        *row.borrow_mut() = Pots {
            treasury: 0,
            reserves,
            fees: 0,
            donations: 0,
        };
    })?;
    transaction.commit()?;

    let pointer = CertificatePointer {
        transaction: TransactionPointer {
            slot: Slot::from(0),
            transaction_index: 0,
        },
        certificate_index: 0,
    };
    let id = credentials.pool_id();
    let reward = Credential::KeyHash(Hasher::<224>::hash(stake_key));
    let issuer = credentials.issuer_fields();
    let params = PoolParams {
        id,
        vrf: Hasher::<256>::hash(issuer.vrf_verification_key.as_slice()),
        pledge: 0,
        cost: 0,
        margin: UnitRationalNumber::zero(),
        reward_account: RewardAccount::new(Network::Testnet, reward),
        owners: Default::default(),
        relays: Vec::new(),
        metadata: None,
    };
    let account = accounts::Value::Create {
        pool: Resettable::Set((id, pointer)),
        drep: Resettable::Unchanged,
        deposit: 0,
        rewards: POOL_STAKE,
    };
    let utxo = outputs.into_iter().map(|(input, address, lovelace)| {
        (
            input,
            MemoizedTransactionOutput::new(
                address,
                Value::Coin(lovelace),
                MemoizedDatum::None,
                None,
            ),
        )
    });
    let transaction = ledger.create_transaction();
    transaction.save(
        era,
        protocol,
        Default::default(),
        None,
        anchor,
        Some(&id),
        Columns {
            utxo,
            pools: iter::once((params, pointer, deposit)),
            accounts: iter::once((reward, account)),
            dreps: iter::empty(),
            cc_members: iter::empty(),
            proposals: iter::empty(),
            votes: iter::empty(),
        },
        Columns::empty(),
        iter::empty(),
    )?;
    transaction.commit()?;
    // At epoch 4, epoch 2's stake distribution is the one leadership uses.
    for epoch in 0..3 {
        ledger.next_snapshot(Epoch::from(epoch))?;
    }
    Ok(())
}
