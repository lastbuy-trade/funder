use crate::ledger::Operation;
use crate::transaction::matches_application_instruction;
use lastbuy_sdk::pda::derive_curve;
use serde::{Deserialize, Serialize};
use solana_message::VersionedMessage;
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
    operation: Operation,
) -> Result<SettlementEvidence, AccountingError> {
    if !matches!(tx.message, VersionedMessage::V1(_))
        || tx.verify_and_hash_message().is_err()
        || tx.message.static_account_keys().first() != Some(payer)
        || derive_curve(mint).0 != *curve
    {
        return Err(AccountingError::InvalidEvidence);
    }
    let keys = tx.message.static_account_keys();
    if !matches_application_instruction(tx, payer, curve, mint, operation) {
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
    let (curve_pre, curve_post) = if operation == Operation::Fund {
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
    if operation == Operation::Fund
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
