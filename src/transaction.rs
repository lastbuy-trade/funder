use crate::{config::Config, ledger::Operation};
use lastbuy_sdk::{
    accounts::GlobalConfig,
    bonding_curve::{CurveState, CurveStatus, derive_curve},
    instructions::{
        ClaimCreatorFeeInstruction, ClaimCreatorFeeInstructionCtx, FundMigrationInstruction,
        FundMigrationInstructionCtx,
    },
};
use solana_instruction::Instruction;
use solana_keypair::{Keypair, Signer};
use solana_message::{
    VersionedMessage,
    v1::{Message, TransactionConfig},
};
use solana_pubkey::Pubkey;
use solana_transaction::versioned::VersionedTransaction;
use thiserror::Error;

const FUND_CURVE_ACCOUNT_INDEX: usize = 1;
const FUND_MINT_ACCOUNT_INDEX: usize = 3;
const CLAIM_CURVE_ACCOUNT_INDEX: usize = 8;
const CLAIM_MINT_ACCOUNT_INDEX: usize = 11;

/// Check the stable LastBuy instruction ABI shared by journaling and settlement validation.
pub(crate) fn matches_application_instruction(
    tx: &VersionedTransaction,
    payer: &Pubkey,
    curve: &Pubkey,
    mint: &Pubkey,
    operation: Operation,
) -> bool {
    let keys = tx.message.static_account_keys();
    let (discriminator, curve_index, mint_index) = match operation {
        Operation::Fund => (
            lastbuy_sdk::FUND_MIGRATION_DISCRIMINATOR.as_slice(),
            FUND_CURVE_ACCOUNT_INDEX,
            FUND_MINT_ACCOUNT_INDEX,
        ),
        Operation::Claim => (
            lastbuy_sdk::CLAIM_CREATOR_FEE_DISCRIMINATOR.as_slice(),
            CLAIM_CURVE_ACCOUNT_INDEX,
            CLAIM_MINT_ACCOUNT_INDEX,
        ),
    };
    let instructions = tx.message.instructions();
    let Some(ix) = instructions.first() else {
        return false;
    };
    instructions.len() == 1
        && keys.get(ix.program_id_index as usize) == Some(&lastbuy_sdk::PROGRAM_ID)
        && ix.data.as_slice() == discriminator
        && ix.accounts.first().and_then(|i| keys.get(*i as usize)) == Some(payer)
        && ix
            .accounts
            .get(curve_index)
            .and_then(|i| keys.get(*i as usize))
            == Some(curve)
        && ix
            .accounts
            .get(mint_index)
            .and_then(|i| keys.get(*i as usize))
            == Some(mint)
}

#[derive(Debug, Error)]
pub enum BuildError {
    #[error("curve address does not match its mint")]
    CurveMismatch,
    #[error("curve is not graduated and unfunded")]
    Ineligible,
    #[error("claim is disabled")]
    ClaimDisabled,
    #[error("payer and migration funder differ")]
    PayerMismatch,
    #[error("transaction resource policy is invalid")]
    InvalidPolicy,
    #[error("serialized transaction exceeds the v1 transaction size limit")]
    TransactionTooLarge,
    #[error("could not measure serialized signed transaction")]
    Serialization(#[source] wincode::WriteError),
    #[error("could not compile v1 message: {0}")]
    Compile(#[source] solana_message::CompileError),
    #[error("could not sign transaction: {0}")]
    Sign(#[source] solana_signer::SignerError),
}

#[derive(Debug, Clone, Copy)]
pub struct ResourcePolicy {
    pub compute_unit_limit: u32,
    pub loaded_accounts_data_size_limit: u32,
    pub priority_fee_lamports: u64,
    pub max_priority_fee_lamports: u64,
}

pub(crate) fn funding_resource_policy(config: &Config) -> ResourcePolicy {
    ResourcePolicy {
        compute_unit_limit: config.compute_unit_limit,
        loaded_accounts_data_size_limit: config.loaded_accounts_data_size_limit,
        priority_fee_lamports: config.priority_fee_lamports,
        max_priority_fee_lamports: config.max_priority_fee_lamports,
    }
}

pub fn funding_instruction(
    payer: Pubkey,
    state: &CurveState,
    curve: Pubkey,
) -> Result<Instruction, BuildError> {
    if derive_curve(&state.mint).0 != curve {
        return Err(BuildError::CurveMismatch);
    }
    if state.status != CurveStatus::Graduated || state.migration_funder != Pubkey::default() {
        return Err(BuildError::Ineligible);
    }
    Ok(FundMigrationInstruction::new(FundMigrationInstructionCtx {
        user: payer,
        mint: state.mint,
    }))
}

pub fn claim_instruction(
    payer: Pubkey,
    state: &CurveState,
    curve: Pubkey,
    config: &GlobalConfig,
) -> Result<Instruction, BuildError> {
    if derive_curve(&state.mint).0 != curve {
        return Err(BuildError::CurveMismatch);
    }
    if state.status != CurveStatus::Migrated {
        return Err(BuildError::Ineligible);
    }
    if state.migration_funder != payer {
        return Err(BuildError::PayerMismatch);
    }
    if config.admin.is_claim_creator_fee_disabled {
        return Err(BuildError::ClaimDisabled);
    }
    Ok(ClaimCreatorFeeInstruction::new(
        ClaimCreatorFeeInstructionCtx {
            user: payer,
            mint: state.mint,
            raydium_amm_config: config.raydium.raydium_amm_config,
            raydium_cpmm_program: config.raydium.raydium_cpmm_program,
            raydium_lock_program: config.raydium.raydium_lock_program,
            fee_recipient_1: config.fees.fee_recipient_1,
            fee_recipient_2: config.fees.fee_recipient_2,
        },
    ))
}

pub fn sign_v1(
    instructions: &[Instruction],
    payer: &Keypair,
    recent_blockhash: solana_hash::Hash,
    policy: ResourcePolicy,
) -> Result<VersionedTransaction, BuildError> {
    let message = compile_v1_message(payer.pubkey(), instructions, recent_blockhash, policy)?;
    let tx = VersionedTransaction::try_new(VersionedMessage::V1(message), &[payer])
        .map_err(BuildError::Sign)?;
    let signed_size = wincode::serialized_size(&tx).map_err(BuildError::Serialization)?;
    if signed_size > solana_message::v1::MAX_TRANSACTION_SIZE as u64 {
        return Err(BuildError::TransactionTooLarge);
    }
    Ok(tx)
}

/// Compile a v1 message with the same resource settings used by signed fund transactions.
pub(crate) fn compile_v1_message(
    payer: Pubkey,
    instructions: &[Instruction],
    recent_blockhash: solana_hash::Hash,
    policy: ResourcePolicy,
) -> Result<solana_message::v1::Message, BuildError> {
    if policy.compute_unit_limit == 0
        || policy.loaded_accounts_data_size_limit == 0
        || policy.priority_fee_lamports > policy.max_priority_fee_lamports
    {
        return Err(BuildError::InvalidPolicy);
    }
    let config = TransactionConfig::empty()
        .with_compute_unit_limit(policy.compute_unit_limit)
        .with_loaded_accounts_data_size_limit(policy.loaded_accounts_data_size_limit)
        .with_priority_fee(policy.priority_fee_lamports);
    Message::try_compile_with_config(&payer, instructions, recent_blockhash, config)
        .map_err(BuildError::Compile)
}

#[cfg(test)]
mod tests {
    use super::*;
    use lastbuy_sdk::AccountCounts;
    use lastbuy_sdk::{
        bonding_curve::derive_curve,
        types::{AdminConfig, FeeConfig, ProtocolConfig, RaydiumConfig},
    };

    fn fixture() -> (CurveState, GlobalConfig) {
        let mint = Pubkey::new_unique();
        let state = CurveState {
            bump: 0,
            status: CurveStatus::Graduated,
            migration_funder: Pubkey::default(),
            creator: Pubkey::new_unique(),
            mint,
            last_buyer: Pubkey::default(),
            last_buy_sol: 0,
            last_buy_ts: 0,
            max_hold_duration_secs: 0,
            max_duration_holder: Pubkey::default(),
            real_reserves_sol: 0,
            real_reserves_tokens: 0,
            virtual_reserves_sol: 0,
            virtual_reserves_tokens: 0,
            last_buy_timer_secs_snapshot: 0,
            migration_threshold_sol_snapshot: 0,
        };
        let config = GlobalConfig {
            protocol_version: 1,
            bump: 0,
            fees: FeeConfig {
                protocol_curve_fee_bps: 0,
                protocol_claim_creator_fee_bps: 0,
                creator_fee_bps: 0,
                last_buyer_fee_bps: 0,
                fee_recipient_1: Pubkey::new_unique(),
                fee_recipient_2: Pubkey::new_unique(),
            },
            protocol: ProtocolConfig {
                last_buy_timer_secs: 0,
                migration_threshold_sol: 0,
                protocol_authority: Pubkey::default(),
            },
            raydium: RaydiumConfig {
                raydium_cpmm_program: Pubkey::new_unique(),
                raydium_lock_program: Pubkey::new_unique(),
                raydium_amm_config: Pubkey::new_unique(),
                raydium_fee_account: Pubkey::new_unique(),
                raydium_cpmm_migration_coverage_sol: 1,
            },
            admin: AdminConfig::default(),
        };
        (state, config)
    }

    #[test]
    fn fund_builder_matches_sdk_and_requires_empty_funder() {
        let (mut state, _) = fixture();
        let payer = Pubkey::new_unique();
        let curve = derive_curve(&state.mint).0;
        let ix = funding_instruction(payer, &state, curve).unwrap();
        assert_eq!(ix.program_id, lastbuy_sdk::bonding_curve::PROGRAM_ID);
        assert_eq!(ix.data, lastbuy_sdk::FUND_MIGRATION_DISCRIMINATOR);
        assert_eq!(ix.accounts[0].pubkey, payer);
        assert!(ix.accounts[0].is_signer);
        state.migration_funder = Pubkey::new_unique();
        assert!(matches!(
            funding_instruction(payer, &state, curve),
            Err(BuildError::Ineligible)
        ));
    }

    #[test]
    fn claim_builder_preserves_sdk_remaining_accounts_and_payer() {
        let (mut state, config) = fixture();
        let payer = Pubkey::new_unique();
        let curve = derive_curve(&state.mint).0;
        state.status = CurveStatus::Migrated;
        state.migration_funder = payer;
        let ix = claim_instruction(payer, &state, curve, &config).unwrap();
        assert_eq!(ix.data, lastbuy_sdk::CLAIM_CREATOR_FEE_DISCRIMINATOR);
        assert_eq!(ix.accounts[0].pubkey, payer);
        assert_eq!(
            ix.accounts.len(),
            lastbuy_sdk::instructions::ClaimCreatorFeeInstruction::TOTAL_ACCOUNTS
        );
        let remaining =
            &ix.accounts[lastbuy_sdk::instructions::ClaimCreatorFeeInstruction::ACCOUNTS..];
        assert_eq!(
            remaining.len(),
            lastbuy_sdk::instructions::ClaimCreatorFeeInstruction::REMAINING_ACCOUNTS
        );
        assert_eq!(remaining[7].pubkey, config.fees.fee_recipient_1);
        assert_eq!(remaining[8].pubkey, config.fees.fee_recipient_2);
        assert!(remaining[7].is_writable && remaining[8].is_writable);
    }

    #[test]
    fn signed_transaction_is_v1_and_round_trips() {
        let payer = Keypair::new();
        let ix = solana_system_interface::instruction::transfer(
            &payer.pubkey(),
            &Pubkey::new_unique(),
            1,
        );
        let tx = sign_v1(
            &[ix],
            &payer,
            solana_hash::Hash::default(),
            ResourcePolicy {
                compute_unit_limit: 1_000_000,
                loaded_accounts_data_size_limit: 1_000_000,
                priority_fee_lamports: 1,
                max_priority_fee_lamports: 10,
            },
        )
        .unwrap();
        assert!(matches!(tx.message, VersionedMessage::V1(_)));
        let bytes = wincode::serialize(&tx).unwrap();
        assert_eq!(
            wincode::deserialize::<VersionedTransaction>(&bytes).unwrap(),
            tx
        );
    }

    #[test]
    fn actual_funding_and_claim_instructions_fit_and_sign_as_v1() {
        let payer = Keypair::new();
        let (mut state, config) = fixture();
        let curve = derive_curve(&state.mint).0;
        let fund = funding_instruction(payer.pubkey(), &state, curve).unwrap();
        let policy = ResourcePolicy {
            compute_unit_limit: 1_400_000,
            loaded_accounts_data_size_limit: 64 * 1024 * 1024,
            priority_fee_lamports: 1_000,
            max_priority_fee_lamports: 10_000,
        };
        let tx = sign_v1(&[fund], &payer, solana_hash::Hash::default(), policy).unwrap();
        assert!(matches!(tx.message, VersionedMessage::V1(_)));
        let bytes = wincode::serialize(&tx).unwrap();
        assert!(bytes.len() <= solana_message::v1::MAX_TRANSACTION_SIZE);
        assert_eq!(
            wincode::deserialize::<VersionedTransaction>(&bytes).unwrap(),
            tx
        );
        state.status = CurveStatus::Migrated;
        state.migration_funder = payer.pubkey();
        let claim = claim_instruction(payer.pubkey(), &state, curve, &config).unwrap();
        let tx = sign_v1(&[claim], &payer, solana_hash::Hash::default(), policy).unwrap();
        assert!(matches!(tx.message, VersionedMessage::V1(_)));
        let bytes = wincode::serialize(&tx).unwrap();
        assert!(bytes.len() <= solana_message::v1::MAX_TRANSACTION_SIZE);
        assert_eq!(
            wincode::deserialize::<VersionedTransaction>(&bytes).unwrap(),
            tx
        );
    }
}
