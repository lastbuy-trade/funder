use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AccountingError {
    #[error("balance metadata is incomplete or inconsistent")]
    InvalidEvidence,
    #[error("balance delta overflow")]
    Overflow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettlementEvidence {
    pub success: bool,
    pub fee_lamports: u64,
    pub payer_pre: u64,
    pub payer_post: u64,
    pub delta_lamports: i128,
    pub curve_pre: Option<u64>,
    pub curve_post: Option<u64>,
}

/// Validate finalized metadata against the exact v1 transaction and its application instruction.
pub fn verify_finalized_transaction(
    tx: &solana_transaction::versioned::VersionedTransaction,
    meta: &solana_transaction_status_client_types::UiTransactionStatusMeta,
    payer: &solana_pubkey::Pubkey,
    curve: &solana_pubkey::Pubkey,
    mint: &solana_pubkey::Pubkey,
    operation: crate::ledger::Operation,
) -> Result<SettlementEvidence, AccountingError> {
    use lastbuy_sdk::{PROGRAM_ID, pda::derive_curve};
    use solana_message::VersionedMessage;
    if !matches!(tx.message, VersionedMessage::V1(_))
        || tx.verify_and_hash_message().is_err()
        || tx.message.static_account_keys().first() != Some(payer)
        || derive_curve(mint).0 != *curve
    {
        return Err(AccountingError::InvalidEvidence);
    }
    let keys = tx.message.static_account_keys();
    let (discriminator, curve_index, mint_index) = match operation {
        crate::ledger::Operation::Fund => {
            (lastbuy_sdk::FUND_MIGRATION_DISCRIMINATOR.as_slice(), 1, 3)
        }
        crate::ledger::Operation::Claim => (
            lastbuy_sdk::CLAIM_CREATOR_FEE_DISCRIMINATOR.as_slice(),
            8,
            11,
        ),
    };
    let instructions = tx.message.instructions();
    let ix = instructions
        .first()
        .ok_or(AccountingError::InvalidEvidence)?;
    if instructions.len() != 1
        || keys.get(ix.program_id_index as usize) != Some(&PROGRAM_ID)
        || ix.data.as_slice() != discriminator
        || ix.accounts.first().and_then(|i| keys.get(*i as usize)) != Some(payer)
        || ix
            .accounts
            .get(curve_index)
            .and_then(|i| keys.get(*i as usize))
            != Some(curve)
        || ix
            .accounts
            .get(mint_index)
            .and_then(|i| keys.get(*i as usize))
            != Some(mint)
    {
        return Err(AccountingError::InvalidEvidence);
    }
    let pre = &meta.pre_balances;
    let post = &meta.post_balances;
    if pre.len() != keys.len() || post.len() != keys.len() {
        return Err(AccountingError::InvalidEvidence);
    }
    let payer_index = keys
        .iter()
        .position(|key| key == payer)
        .ok_or(AccountingError::InvalidEvidence)?;
    let payer_pre = *pre
        .get(payer_index)
        .ok_or(AccountingError::InvalidEvidence)?;
    let payer_post = *post
        .get(payer_index)
        .ok_or(AccountingError::InvalidEvidence)?;
    let (curve_pre, curve_post) = if operation == crate::ledger::Operation::Fund {
        let i = keys
            .iter()
            .position(|key| key == curve)
            .ok_or(AccountingError::InvalidEvidence)?;
        (
            Some(*pre.get(i).ok_or(AccountingError::InvalidEvidence)?),
            Some(*post.get(i).ok_or(AccountingError::InvalidEvidence)?),
        )
    } else {
        (None, None)
    };
    if operation == crate::ledger::Operation::Fund
        && meta.err.is_none()
        && curve_post
            .zip(curve_pre)
            .is_some_and(|(after, before)| after < before)
    {
        return Err(AccountingError::InvalidEvidence);
    }
    Ok(SettlementEvidence {
        success: meta.err.is_none(),
        fee_lamports: meta.fee,
        payer_pre,
        payer_post,
        delta_lamports: payer_delta(&[payer_pre], &[payer_post], 0)?,
        curve_pre,
        curve_post,
    })
}

pub fn payer_delta(pre: &[u64], post: &[u64], index: usize) -> Result<i128, AccountingError> {
    if pre.len() != post.len() {
        return Err(AccountingError::InvalidEvidence);
    }
    let before = *pre.get(index).ok_or(AccountingError::InvalidEvidence)?;
    let after = *post.get(index).ok_or(AccountingError::InvalidEvidence)?;
    Ok(i128::from(after) - i128::from(before))
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Success,
    Failure,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Totals {
    pub successful_claim_count: u64,
    pub claim_delta_lamports: i128,
}

impl Totals {
    pub fn add_claim(&mut self, delta: i128) -> Result<(), AccountingError> {
        self.claim_delta_lamports = self
            .claim_delta_lamports
            .checked_add(delta)
            .ok_or(AccountingError::Overflow)?;
        self.successful_claim_count = self
            .successful_claim_count
            .checked_add(1)
            .ok_or(AccountingError::Overflow)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn signed_deltas_include_losses() {
        assert_eq!(payer_delta(&[10], &[3], 0).unwrap(), -7);
        assert!(payer_delta(&[1], &[], 0).is_err());
    }
}
