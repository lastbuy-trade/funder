//! Funding budget arithmetic and representative transaction cost quotes.
use crate::{
    config::Config,
    transaction::{compile_v1_message, funding_resource_policy},
};
use solana_commitment_config::CommitmentConfig;
use solana_pubkey::Pubkey;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Snapshot of the configured limit and finalized funding spend.
pub struct FundingBudget {
    pub limit_lamports: u64,
    pub spent_lamports: u64,
}

impl FundingBudget {
    pub fn remaining(self) -> u64 {
        self.limit_lamports.saturating_sub(self.spent_lamports)
    }

    pub fn exhausted(self) -> bool {
        self.spent_lamports >= self.limit_lamports
    }

    pub fn cannot_afford(self, next_cost_lamports: Option<u128>) -> bool {
        // An unavailable quote is inconclusive; the ordinary send preflight remains authoritative.
        self.exhausted()
            || next_cost_lamports.is_some_and(|cost| cost > u128::from(self.remaining()))
    }
}

pub(crate) fn funding_cost(coverage_lamports: u64, fee_lamports: u64) -> u128 {
    u128::from(coverage_lamports) + u128::from(fee_lamports)
}

pub(crate) fn fee_is_valid(config: &Config, fee_lamports: u64) -> bool {
    fee_lamports >= config.priority_fee_lamports && fee_lamports <= config.max_total_fee_lamports
}

pub(crate) fn funding_coverage(global: &lastbuy_sdk::bonding_curve::GlobalConfig) -> Option<u64> {
    (!global.admin.is_fund_migration_disabled)
        .then_some(global.raydium.raydium_cpmm_migration_coverage_sol)
        .filter(|coverage| *coverage > 0)
}

/// Return `None` when RPC or policy data cannot provide a reliable estimate.
pub(crate) async fn quote(
    config: &Config,
    rpc: &RpcClient,
    payer: Pubkey,
    global: &lastbuy_sdk::bonding_curve::GlobalConfig,
) -> Option<u128> {
    let coverage = funding_coverage(global)?;
    let (blockhash, _) = rpc
        .get_latest_blockhash_with_commitment(CommitmentConfig::confirmed())
        .await
        .ok()?;
    let instruction = lastbuy_sdk::instructions::FundMigrationInstruction::new(
        lastbuy_sdk::instructions::FundMigrationInstructionCtx {
            user: payer,
            mint: Pubkey::new_unique(),
        },
    );
    let message = compile_v1_message(
        payer,
        &[instruction],
        blockhash,
        funding_resource_policy(config),
    )
    .ok()?;
    let fee = rpc.get_fee_for_message(&message).await.ok()?;
    if !fee_is_valid(config, fee) {
        return None;
    }
    Some(funding_cost(coverage, fee))
}
