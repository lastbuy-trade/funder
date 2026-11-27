//! Durable submission boundaries shared by funding and claim workflows.
use crate::ledger::{Attempt, Ledger, LedgerError, Operation, Record};
use std::str::FromStr;
use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum SubmissionError {
    #[error("ledger operation failed: {0}")]
    Ledger(#[from] LedgerError),
    #[error("signed transaction does not match its journal identity")]
    InvalidAttempt,
    #[error("another unresolved signature blocks submissions")]
    PendingAttempt,
    #[error("transaction fee or resource policy must be revalidated before retransmit")]
    PolicyRequired,
    #[error("RPC request failed; attempt remains unresolved")]
    Rpc(#[from] solana_rpc_client::api::client_error::Error),
    #[error("RPC request timed out; attempt remains unresolved")]
    Timeout,
    #[error("finalized transaction evidence is unavailable or inconsistent")]
    FinalizedEvidence,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryResult {
    Pending,
    Sent,
    Settled,
    ExpiredUnresolved,
    NeverSubmitted,
}

/// Submit an already policy-checked new attempt. The intent is synced before the RPC call.
pub async fn submit_initial(
    rpc: &solana_rpc_client::nonblocking::rpc_client::RpcClient,
    ledger: &mut Ledger,
    attempt: Attempt,
    timeout: Duration,
) -> Result<RecoveryResult, SubmissionError> {
    validate_attempt(&attempt)?;
    let genesis = tokio::time::timeout(timeout, rpc.get_genesis_hash())
        .await
        .map_err(|_| SubmissionError::Timeout)??;
    if genesis.to_string() != attempt.genesis_hash {
        return Err(SubmissionError::InvalidAttempt);
    }
    persist_attempt(ledger, attempt.clone())?;
    persist_send_intent(ledger, &attempt.signature)?;
    send_exact(rpc, &attempt, timeout).await?;
    log::info!("{} submitted; curve={} mint={} signature={}", attempt.operation, attempt.curve, attempt.mint, attempt.signature);
    Ok(RecoveryResult::Sent)
}

/// Reconcile one signature. Set `allow_resend` only after a fresh operation-specific
/// simulation and funding/balance policy check by the workflow.
pub async fn recover_attempt(
    rpc: &solana_rpc_client::nonblocking::rpc_client::RpcClient,
    ledger: &mut Ledger,
    signature_text: &str,
    timeout: Duration,
    allow_resend: bool,
) -> Result<RecoveryResult, SubmissionError> {
    use solana_commitment_config::CommitmentConfig;
    use solana_rpc_client::api::request::RpcRequest;
    use solana_rpc_client_types::config::RpcTransactionConfig;
    use solana_transaction_status_client_types::UiTransactionEncoding;

    let attempt = ledger
        .replay
        .unresolved_attempts()
        .find(|a| a.signature == signature_text)
        .cloned()
        .ok_or(SubmissionError::InvalidAttempt)?;
    validate_attempt(&attempt)?;
    let genesis = tokio::time::timeout(timeout, rpc.get_genesis_hash())
        .await
        .map_err(|_| SubmissionError::Timeout)??;
    if genesis.to_string() != attempt.genesis_hash {
        return Err(SubmissionError::InvalidAttempt);
    }

    if !ledger.replay.send_intents.contains(signature_text) {
        ledger.append(Record::NeverSubmitted {
            signature: signature_text.to_owned(),
        })?;
        return Ok(RecoveryResult::NeverSubmitted);
    }

    let sig = solana_signature::Signature::from_str(signature_text)
        .map_err(|_| SubmissionError::InvalidAttempt)?;
    let statuses = tokio::time::timeout(timeout, rpc.get_signature_statuses_with_history(&[sig]))
        .await
        .map_err(|_| SubmissionError::Timeout)??
        .value;
    if statuses.len() != 1 {
        return Err(SubmissionError::InvalidAttempt);
    }
    let status = statuses.into_iter().next().flatten();
    let config = RpcTransactionConfig {
        encoding: Some(UiTransactionEncoding::Base64),
        commitment: Some(CommitmentConfig::finalized()),
        max_supported_transaction_version: Some(1),
        min_context_slot: status.as_ref().map(|s| s.slot),
    };
    let response: Option<
        solana_transaction_status_client_types::EncodedConfirmedTransactionWithStatusMeta,
    > = tokio::time::timeout(
        timeout,
        rpc.send(
            RpcRequest::GetTransaction,
            serde_json::json!([signature_text, config]),
        ),
    )
    .await
    .map_err(|_| SubmissionError::Timeout)??;
    if let Some(response) = response {
        let Some(meta) = response.transaction.meta.as_ref() else {
            return Ok(RecoveryResult::Pending);
        };
        let Some(tx) = response.transaction.transaction.decode() else {
            return Ok(RecoveryResult::Pending);
        };
        let payer = solana_pubkey::Pubkey::from_str(&attempt.payer)
            .map_err(|_| SubmissionError::InvalidAttempt)?;
        let curve = solana_pubkey::Pubkey::from_str(&attempt.curve)
            .map_err(|_| SubmissionError::InvalidAttempt)?;
        let mint = solana_pubkey::Pubkey::from_str(&attempt.mint)
            .map_err(|_| SubmissionError::InvalidAttempt)?;
        if status.as_ref().is_some_and(|status| {
            response.slot != status.slot
                || status.err.as_ref().map(ToString::to_string)
                    != meta.err.as_ref().map(ToString::to_string)
        }) || wincode::serialize(&tx).map_err(|_| SubmissionError::FinalizedEvidence)?
            != attempt.signed_bytes
        {
            return Err(SubmissionError::FinalizedEvidence);
        }
        let ev = crate::accounting::verify_finalized_transaction(
            &tx,
            meta,
            &payer,
            &curve,
            &mint,
            attempt.operation,
        )
        .map_err(|_| SubmissionError::FinalizedEvidence)?;
        ledger.append(Record::Finalized {
            settlement: crate::ledger::Settlement {
                signature: attempt.signature.clone(),
                slot: response.slot,
                success: ev.success,
                fee_lamports: ev.fee_lamports,
                payer_pre: ev.payer_pre,
                payer_post: ev.payer_post,
                delta_lamports: ev.delta_lamports,
                curve_pre: ev.curve_pre,
                curve_post: ev.curve_post,
                evidence: "finalized signed transaction and complete metadata".into(),
            },
        })?;
        if ev.success {
            if attempt.operation == Operation::Claim {
                log::info!("claim finalized successfully; curve={} mint={} signature={} net_delta_lamports={}", attempt.curve, attempt.mint, attempt.signature, ev.delta_lamports);
            } else {
                log::info!("{} finalized successfully; curve={} mint={} signature={}", attempt.operation, attempt.curve, attempt.mint, attempt.signature);
            }
        } else {
            log::warn!("{} finalized with on-chain failure; curve={} mint={} signature={}", attempt.operation, attempt.curve, attempt.mint, attempt.signature);
        }
        return Ok(RecoveryResult::Settled);
    }

    if status.is_some()
        || ledger
            .replay
            .expired_unresolved
            .contains_key(&attempt.signature)
    {
        return Ok(RecoveryResult::Pending);
    }

    let epoch = tokio::time::timeout(
        timeout,
        rpc.get_epoch_info_with_commitment(CommitmentConfig::finalized()),
    )
    .await
    .map_err(|_| SubmissionError::Timeout)??;
    if ledger
        .replay
        .expired_unresolved
        .contains_key(&attempt.signature)
    {
        return Ok(RecoveryResult::ExpiredUnresolved);
    }
    if epoch.block_height > attempt.last_valid_block_height {
        if !ledger
            .replay
            .expired_unresolved
            .contains_key(&attempt.signature)
        {
            ledger.append(Record::ExpiredUnresolved {
                signature: attempt.signature.clone(),
                finalized_height: epoch.block_height,
            })?;
        }
        return Ok(RecoveryResult::ExpiredUnresolved);
    }
    if !allow_resend {
        return Ok(RecoveryResult::Pending);
    }
    let height = tokio::time::timeout(
        timeout,
        rpc.get_block_height_with_commitment(CommitmentConfig::confirmed()),
    )
    .await
    .map_err(|_| SubmissionError::Timeout)??;
    if height > attempt.last_valid_block_height {
        return Ok(RecoveryResult::Pending);
    }
    send_exact(rpc, &attempt, timeout).await?;
    log::info!("{} same-signed transaction resent; curve={} mint={} signature={}", attempt.operation, attempt.curve, attempt.mint, attempt.signature);
    Ok(RecoveryResult::Sent)
}

async fn send_exact(
    rpc: &solana_rpc_client::nonblocking::rpc_client::RpcClient,
    attempt: &Attempt,
    timeout: Duration,
) -> Result<(), SubmissionError> {
    use solana_commitment_config::CommitmentConfig;
    use solana_rpc_client::api::config::RpcSendTransactionConfig;
    let tx: solana_transaction::versioned::VersionedTransaction =
        wincode::deserialize_exact(&attempt.signed_bytes)
            .map_err(|_| SubmissionError::InvalidAttempt)?;
    let expected = solana_signature::Signature::from_str(&attempt.signature)
        .map_err(|_| SubmissionError::InvalidAttempt)?;
    let config = RpcSendTransactionConfig {
        preflight_commitment: Some(CommitmentConfig::confirmed().commitment),
        max_retries: Some(0),
        ..Default::default()
    };
    let sent = tokio::time::timeout(timeout, rpc.send_transaction_with_config(&tx, config))
        .await
        .map_err(|_| SubmissionError::Timeout)??;
    if sent != expected {
        return Err(SubmissionError::InvalidAttempt);
    }
    Ok(())
}

/// Validate exact durable bytes and append the attempt before any RPC send.
pub fn persist_attempt(ledger: &mut Ledger, attempt: Attempt) -> Result<(), SubmissionError> {
    validate_attempt(&attempt)?;
    if ledger
        .replay
        .unresolved_attempts()
        .any(|prior| prior.operation == attempt.operation && prior.curve == attempt.curve)
    {
        return Err(SubmissionError::PendingAttempt);
    }
    ledger.append(Record::Attempt { attempt })?;
    Ok(())
}

/// Append and sync intent immediately before the first network send.
pub fn persist_send_intent(ledger: &mut Ledger, signature: &str) -> Result<(), SubmissionError> {
    ledger.append(Record::SendIntent {
        signature: signature.to_owned(),
    })?;
    Ok(())
}

/// Retransmission must use the journaled bytes and pass the operation policy again.
pub fn retransmission_bytes(
    attempt: &Attempt,
    current_height: u64,
) -> Result<&[u8], SubmissionError> {
    validate_attempt(attempt)?;
    if current_height > attempt.last_valid_block_height {
        return Err(SubmissionError::PolicyRequired);
    }
    Ok(&attempt.signed_bytes)
}

pub fn validate_attempt(attempt: &Attempt) -> Result<(), SubmissionError> {
    use solana_message::VersionedMessage;
    use solana_signature::Signature;
    use solana_transaction::versioned::VersionedTransaction;

    let tx: VersionedTransaction = wincode::deserialize_exact(&attempt.signed_bytes)
        .map_err(|_| SubmissionError::InvalidAttempt)?;
    let signature =
        Signature::from_str(&attempt.signature).map_err(|_| SubmissionError::InvalidAttempt)?;
    let payer = solana_pubkey::Pubkey::from_str(&attempt.payer)
        .map_err(|_| SubmissionError::InvalidAttempt)?;
    let blockhash = solana_hash::Hash::from_str(&attempt.blockhash)
        .map_err(|_| SubmissionError::InvalidAttempt)?;
    let mint = solana_pubkey::Pubkey::from_str(&attempt.mint)
        .map_err(|_| SubmissionError::InvalidAttempt)?;
    let curve = solana_pubkey::Pubkey::from_str(&attempt.curve)
        .map_err(|_| SubmissionError::InvalidAttempt)?;
    let keys = tx.message.static_account_keys();
    let (discriminator, curve_index, mint_index) = match attempt.operation {
        Operation::Fund => (lastbuy_sdk::FUND_MIGRATION_DISCRIMINATOR.as_slice(), 1, 3),
        Operation::Claim => (
            lastbuy_sdk::CLAIM_CREATOR_FEE_DISCRIMINATOR.as_slice(),
            8,
            11,
        ),
    };
    let instructions = tx.message.instructions();
    let ix = instructions
        .first()
        .ok_or(SubmissionError::InvalidAttempt)?;
    if !matches!(tx.message, VersionedMessage::V1(_))
        || tx.signatures.first() != Some(&signature)
        || tx.message.static_account_keys().first() != Some(&payer)
        || *tx.message.recent_blockhash() != blockhash
        || lastbuy_sdk::pda::derive_curve(&mint).0 != curve
        || instructions.len() != 1
        || keys.get(ix.program_id_index as usize) != Some(&lastbuy_sdk::PROGRAM_ID)
        || ix.data.as_slice() != discriminator
        || ix.accounts.first().and_then(|i| keys.get(*i as usize)) != Some(&payer)
        || ix
            .accounts
            .get(curve_index)
            .and_then(|i| keys.get(*i as usize))
            != Some(&curve)
        || ix
            .accounts
            .get(mint_index)
            .and_then(|i| keys.get(*i as usize))
            != Some(&mint)
        || tx.verify_and_hash_message().is_err()
        || wincode::serialize(&tx).map_err(|_| SubmissionError::InvalidAttempt)?
            != attempt.signed_bytes
    {
        return Err(SubmissionError::InvalidAttempt);
    }
    // Keep operation identity explicit even though instruction identity is validated by the
    // transaction builder and the finalized accounting verifier.
    match attempt.operation {
        Operation::Fund | Operation::Claim => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transaction::{ResourcePolicy, sign_v1};
    use lastbuy_sdk::instructions::{FundMigrationInstruction, FundMigrationInstructionCtx};
    use solana_keypair::{Keypair, Signer};

    #[test]
    fn retransmission_uses_the_validated_signed_bytes_and_refuses_expiry() {
        let payer = Keypair::new();
        let mint = solana_pubkey::Pubkey::new_unique();
        let curve = lastbuy_sdk::pda::derive_curve(&mint).0;
        let hash = solana_hash::Hash::new_unique();
        let ix = FundMigrationInstruction::new(FundMigrationInstructionCtx {
            user: payer.pubkey(),
            mint,
        });
        let tx = sign_v1(
            &[ix],
            &payer,
            hash,
            ResourcePolicy {
                compute_unit_limit: 300_000,
                loaded_accounts_data_size_limit: 1_000_000,
                priority_fee_lamports: 5,
                max_priority_fee_lamports: 10,
            },
        )
        .unwrap();
        let a = Attempt {
            operation: Operation::Fund,
            mint: mint.to_string(),
            curve: curve.to_string(),
            signature: tx.signatures[0].to_string(),
            genesis_hash: "g".into(),
            payer: payer.pubkey().to_string(),
            blockhash: hash.to_string(),
            last_valid_block_height: 4,
            signed_bytes: wincode::serialize(&tx).unwrap(),
        };
        assert_eq!(retransmission_bytes(&a, 4).unwrap(), a.signed_bytes);
        assert!(matches!(
            retransmission_bytes(&a, 5),
            Err(SubmissionError::PolicyRequired)
        ));
    }
}
