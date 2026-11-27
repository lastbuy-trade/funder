//! Funder discovery and operation orchestration.
use crate::{config::Config, ledger::Ledger};
use solana_keypair::{EncodableKey, Keypair};
use solana_rpc_client::{api::config::CommitmentConfig, nonblocking::rpc_client::RpcClient};
use solana_signer::Signer;
use std::{
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("could not read configured keypair")]
    Keypair,
    #[error("RPC request timed out")]
    Timeout,
    #[error("RPC request failed")]
    Rpc(#[from] solana_rpc_client::api::client_error::Error),
    #[error("ledger error: {0}")]
    Ledger(#[from] crate::ledger::LedgerError),
    #[error("curve or transaction data was invalid")]
    InvalidData,
    #[error("ledger identity could not be parsed")]
    Identity,
    #[error("curve validation failed")]
    Curve(#[from] crate::chain::CurveError),
    #[error("submission or settlement failed: {0}")]
    Submission(#[from] crate::submission::SubmissionError),
}

fn open_keypair(config: &Config) -> Result<Keypair, RuntimeError> {
    Keypair::read_from_file(&config.keypair_path).map_err(|_| RuntimeError::Keypair)
}

async fn open_ledger(
    config: &Config,
    payer: &Keypair,
) -> Result<(RpcClient, String, Ledger), RuntimeError> {
    let rpc = RpcClient::new_with_commitment(config.rpc_url.clone(), CommitmentConfig::confirmed());
    let genesis = tokio::time::timeout(config.confirmation_timeout(), rpc.get_genesis_hash())
        .await
        .map_err(|_| RuntimeError::Timeout)??;
    let ledger = Ledger::open(
        &config.state_dir,
        &genesis.to_string(),
        &payer.pubkey().to_string(),
    )?;
    Ok((rpc, genesis.to_string(), ledger))
}

/// Start Yellowstone monitoring and reconcile graduated candidates from confirmed RPC snapshots.
pub async fn run(config: Config) -> Result<(), RuntimeError> {
    let payer = open_keypair(&config)?;
    let (rpc, _genesis, mut ledger) = open_ledger(&config, &payer).await?;
    let mut retransmitted = std::collections::HashMap::<String, usize>::new();
    recover_all(&config, &rpc, &mut ledger, &payer, &mut retransmitted).await?;
    let (tx, mut events) = tokio::sync::mpsc::channel(config.monitor_queue_capacity.max(1));
    let (connected, mut connection) = tokio::sync::watch::channel(false);
    let reconcile_needed = Arc::new(AtomicBool::new(true));
    let monitor = tokio::spawn(crate::monitor::run(
        crate::monitor::MonitorConfig {
            endpoint: config.grpc_url.clone(),
            token: config.grpc_x_token.clone(),
            global_config: lastbuy_sdk::pda::derive_global_config().0.to_string(),
            idle_timeout: config.grpc_idle_timeout(),
            replay_overlap: config.replay_overlap,
        },
        tx,
        connected,
        reconcile_needed.clone(),
    ));
    let mut scan_interval = tokio::time::interval(
        config
            .scan_interval()
            .max(std::time::Duration::from_secs(1)),
    );
    let mut recovery_interval = tokio::time::interval(
        config
            .attempt_backoff()
            .max(std::time::Duration::from_secs(1)),
    );
    recovery_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut attempted_recent = std::collections::HashMap::<String, tokio::time::Instant>::new();
    let mut scan_failures = 0u32;
    let mut scan_not_before = tokio::time::Instant::now();
    let mut last_slot = 0;
    let outcome = 'runtime: loop {
        tokio::select! {
            signal = tokio::signal::ctrl_c() => { signal.map_err(|_| RuntimeError::InvalidData)?; break Ok(()); }
            _ = scan_interval.tick() => { reconcile_needed.store(true, Ordering::Release); }
            _ = recovery_interval.tick() => recover_all(&config, &rpc, &mut ledger, &payer, &mut retransmitted).await?,
            changed = connection.changed() => {
                if changed.is_err() { break Err(RuntimeError::InvalidData); }
                let _ = connection.borrow_and_update();
                reconcile_needed.store(true, Ordering::Release);
            }
            event = events.recv() => match event {
                Some(crate::monitor::MonitorEvent::Slot(slot)) => last_slot = last_slot.max(slot),
                Some(crate::monitor::MonitorEvent::Account(update)) => {
                    last_slot = last_slot.max(update.slot);
                    if let Some(account) = update.account
                        && let (Ok(key), Ok(owner)) = (solana_pubkey::Pubkey::try_from(account.pubkey.as_slice()), solana_pubkey::Pubkey::try_from(account.owner.as_slice()))
                        && let Ok(state) = crate::chain::decode_curve(&key, &owner, &account.data)
                        && crate::chain::fundable(&state)
                        && !attempted_recent.get(&key.to_string()).is_some_and(|when| when.elapsed() < config.attempt_backoff()) {
                            if let Err(error) = fund_one(&config, &rpc, &payer, &mut ledger, key, state, last_slot).await {
                                if let RuntimeError::Ledger(error) = error { break 'runtime Err(RuntimeError::Ledger(error)); }
                                log::warn!("curve={key} funding deferred");
                            }
                            attempted_recent.insert(key.to_string(), tokio::time::Instant::now());
                    }
                }
                None => break Err(RuntimeError::InvalidData),
            }
        }
        if reconcile_needed.load(Ordering::Acquire)
            && tokio::time::Instant::now() >= scan_not_before
        {
            reconcile_needed.store(false, Ordering::Release);
            match crate::reconcile::scan(&rpc, Some(last_slot), config.confirmation_timeout()).await
            {
                Ok(snapshot) => {
                    scan_failures = 0;
                    scan_not_before = tokio::time::Instant::now();
                    last_slot = last_slot.max(snapshot.slot);
                    // Fold queued stream observations into the freshness fence before acting on
                    // a scan candidate; a scan snapshot must never trigger a read older than a
                    // newer Yellowstone update already buffered during the RPC request.
                    while let Ok(event) = events.try_recv() {
                        match event {
                            crate::monitor::MonitorEvent::Slot(slot) => {
                                last_slot = last_slot.max(slot)
                            }
                            crate::monitor::MonitorEvent::Account(update) => {
                                last_slot = last_slot.max(update.slot);
                                reconcile_needed.store(true, Ordering::Release);
                            }
                        }
                    }
                    for (curve, state) in snapshot.accounts {
                        if crate::chain::fundable(&state)
                            && !attempted_recent
                                .get(&curve.to_string())
                                .is_some_and(|when| when.elapsed() < config.attempt_backoff())
                        {
                            if let Err(error) = fund_one(
                                &config,
                                &rpc,
                                &payer,
                                &mut ledger,
                                curve,
                                state,
                                last_slot,
                            )
                            .await
                            {
                                if let RuntimeError::Ledger(error) = error {
                                    break 'runtime Err(RuntimeError::Ledger(error));
                                }
                                log::warn!("curve={curve} funding deferred");
                            }
                            attempted_recent.insert(curve.to_string(), tokio::time::Instant::now());
                        }
                    }
                }
                Err(error) => {
                    scan_failures = scan_failures.saturating_add(1);
                    let multiplier = 1u32.checked_shl(scan_failures.min(16)).unwrap_or(u32::MAX);
                    scan_not_before = tokio::time::Instant::now()
                        + config
                            .retry_initial_backoff()
                            .saturating_mul(multiplier)
                            .min(config.retry_max_backoff());
                    log::warn!("reconciliation failed; class={:?}", error.class());
                    reconcile_needed.store(true, Ordering::Release);
                }
            }
        }
    };
    monitor.abort();
    let _ = monitor.await;
    outcome
}

async fn recover_all(
    config: &Config,
    rpc: &RpcClient,
    ledger: &mut Ledger,
    payer: &Keypair,
    retransmitted: &mut std::collections::HashMap<String, usize>,
) -> Result<(), RuntimeError> {
    let signatures: Vec<String> = ledger
        .replay
        .unresolved_attempts()
        .map(|attempt| attempt.signature.clone())
        .collect();
    for signature in signatures {
        let can_retry = match crate::submission::recover_attempt(
            rpc,
            ledger,
            &signature,
            config.confirmation_timeout(),
            false,
        )
        .await
        {
            Err(crate::submission::SubmissionError::Ledger(error)) => {
                return Err(RuntimeError::Ledger(error));
            }
            Err(_) => {
                log::warn!("attempt recovery failed; signature={signature}");
                false
            }
            Ok(crate::submission::RecoveryResult::Pending) => true,
            Ok(result) => {
                log::info!("attempt recovery result={result:?}; signature={signature}");
                false
            }
        };
        if !can_retry {
            continue;
        }
        if ledger
            .replay
            .unresolved_attempts()
            .any(|attempt| attempt.signature == signature)
            && !ledger.replay.expired_unresolved.contains_key(&signature)
            && retransmitted.get(&signature).copied().unwrap_or(0)
                < config.max_attempts.saturating_sub(1)
        {
            let attempt = ledger
                .replay
                .attempts
                .get(&signature)
                .cloned()
                .ok_or(RuntimeError::InvalidData)?;
            match preflight_retransmission(config, rpc, payer, &attempt).await {
                Err(RuntimeError::Ledger(error)) => return Err(RuntimeError::Ledger(error)),
                Err(_) => {
                    log::warn!("attempt policy recheck unavailable; signature={signature}");
                    continue;
                }
                Ok(false) => continue,
                Ok(true) => {}
            }
            {
                *retransmitted.entry(signature.clone()).or_default() += 1;
                match crate::submission::recover_attempt(
                    rpc,
                    ledger,
                    &signature,
                    config.confirmation_timeout(),
                    true,
                )
                .await
                {
                    Err(crate::submission::SubmissionError::Ledger(error)) => {
                        return Err(RuntimeError::Ledger(error));
                    }
                    Err(_) => log::warn!(
                        "exact transaction retransmission remains unresolved; signature={signature}"
                    ),
                    Ok(crate::submission::RecoveryResult::Sent) => {}
                    Ok(_) => {}
                }
            }
        }
    }
    Ok(())
}

async fn preflight_retransmission(
    config: &Config,
    rpc: &RpcClient,
    payer: &Keypair,
    attempt: &crate::ledger::Attempt,
) -> Result<bool, RuntimeError> {
    let tx: solana_transaction::versioned::VersionedTransaction =
        wincode::deserialize_exact(&attempt.signed_bytes).map_err(|_| RuntimeError::InvalidData)?;
    let curve =
        solana_pubkey::Pubkey::from_str(&attempt.curve).map_err(|_| RuntimeError::Identity)?;
    let mint =
        solana_pubkey::Pubkey::from_str(&attempt.mint).map_err(|_| RuntimeError::Identity)?;
    let accounts = tokio::time::timeout(
        config.confirmation_timeout(),
        rpc.get_multiple_ui_accounts_with_config(
            &[curve, lastbuy_sdk::pda::derive_global_config().0],
            solana_rpc_client::api::config::RpcAccountInfoConfig {
                commitment: Some(CommitmentConfig::confirmed()),
                ..Default::default()
            },
        ),
    )
    .await
    .map_err(|_| RuntimeError::Timeout)??;
    let [Some(curve_ui), Some(global_ui)] = accounts.value.as_slice() else {
        return Ok(false);
    };
    let curve_account = curve_ui.to_account().ok_or(RuntimeError::InvalidData)?;
    let global_account = global_ui.to_account().ok_or(RuntimeError::InvalidData)?;
    let state = crate::chain::decode_curve(&curve, &curve_account.owner, &curve_account.data)?;
    let global = decode_global_config(&global_account.owner, &global_account.data)?;
    match attempt.operation {
        crate::ledger::Operation::Fund => {
            if payer.pubkey().to_string() != attempt.payer
                || state.mint != mint
                || !crate::chain::fundable(&state)
                || global.admin.is_fund_migration_disabled
                || global.raydium.raydium_cpmm_migration_coverage_sol == 0
            {
                return Ok(false);
            }
            preflight_funding(
                config,
                rpc,
                &tx,
                payer.pubkey(),
                curve,
                global.raydium.raydium_cpmm_migration_coverage_sol,
                accounts.context.slot,
            )
            .await?;
        }
        crate::ledger::Operation::Claim => {
            if payer.pubkey().to_string() != attempt.payer
                || state.mint != mint
                || !crate::chain::claimable_by(&state, &payer.pubkey())
                || global.admin.is_claim_creator_fee_disabled
            {
                return Ok(false);
            }
            preflight_claim(config, rpc, &tx).await?;
        }
    }
    Ok(true)
}

async fn fund_one(
    config: &Config,
    rpc: &RpcClient,
    payer: &Keypair,
    ledger: &mut Ledger,
    curve: solana_pubkey::Pubkey,
    observed: lastbuy_sdk::bonding_curve::CurveState,
    slot: u64,
) -> Result<(), RuntimeError> {
    use solana_commitment_config::CommitmentConfig as RpcCommitment;
    use solana_rpc_client::api::config::RpcAccountInfoConfig;
    // The send-time account fetch is context-pinned to the observation that caused this work.
    let context = RpcAccountInfoConfig {
        commitment: Some(RpcCommitment::confirmed()),
        min_context_slot: Some(slot),
        ..Default::default()
    };
    let curve_response = tokio::time::timeout(config.confirmation_timeout(), async {
        rpc.get_multiple_ui_accounts_with_config(
            &[
                curve,
                lastbuy_sdk::pda::derive_global_config().0,
                payer.pubkey(),
            ],
            context,
        )
        .await
    })
    .await
    .map_err(|_| RuntimeError::Timeout)??;
    if curve_response.context.slot < slot {
        return Err(RuntimeError::InvalidData);
    }
    let [Some(curve_ui), Some(global_ui), Some(_payer_ui)] = curve_response.value.as_slice() else {
        return Err(RuntimeError::InvalidData);
    };
    let account = curve_ui.to_account().ok_or(RuntimeError::InvalidData)?;
    let global_account = global_ui.to_account().ok_or(RuntimeError::InvalidData)?;
    let state = crate::chain::decode_curve(&curve, &account.owner, &account.data)?;
    if state.mint != observed.mint || !crate::chain::fundable(&state) {
        return Ok(());
    }
    if ledger.replay.funded.contains_key(&curve.to_string()) {
        return Ok(());
    }
    if ledger
        .replay
        .attempts_for_curve(&curve.to_string())
        .filter(|attempt| attempt.operation == crate::ledger::Operation::Fund)
        .count()
        >= config.max_attempts
    {
        return Ok(());
    }
    let global = decode_global_config(&global_account.owner, &global_account.data)?;
    if global.admin.is_fund_migration_disabled
        || global.raydium.raydium_cpmm_migration_coverage_sol == 0
    {
        return Ok(());
    }
    if ledger
        .replay
        .attempts_for_curve(&curve.to_string())
        .any(|a| {
            a.operation == crate::ledger::Operation::Fund
                && !ledger.replay.settlements.contains_key(&a.signature)
                && !ledger.replay.never_submitted.contains(&a.signature)
        })
    {
        return Ok(());
    }
    let ix = crate::transaction::funding_instruction(payer.pubkey(), &state, curve)
        .map_err(|_| RuntimeError::InvalidData)?;
    let (blockhash, last_valid_block_height) = rpc
        .get_latest_blockhash_with_commitment(CommitmentConfig::confirmed())
        .await?;
    let policy = crate::transaction::ResourcePolicy {
        compute_unit_limit: config.compute_unit_limit,
        loaded_accounts_data_size_limit: config.loaded_accounts_data_size_limit,
        priority_fee_lamports: config.priority_fee_lamports,
        max_priority_fee_lamports: config.max_priority_fee_lamports,
        max_transaction_size_bytes: config.max_transaction_size_bytes,
    };
    let tx = crate::transaction::sign_v1(&[ix], payer, blockhash, policy)
        .map_err(|_| RuntimeError::InvalidData)?;
    preflight_funding(
        config,
        rpc,
        &tx,
        payer.pubkey(),
        curve,
        global.raydium.raydium_cpmm_migration_coverage_sol,
        curve_response.context.slot,
    )
    .await?;
    let signature = tx
        .signatures
        .first()
        .ok_or(RuntimeError::InvalidData)?
        .to_string();
    let attempt = crate::ledger::Attempt {
        operation: crate::ledger::Operation::Fund,
        mint: state.mint.to_string(),
        curve: curve.to_string(),
        signature: signature.clone(),
        genesis_hash: ledger.replay.genesis_hash.clone(),
        payer: payer.pubkey().to_string(),
        blockhash: blockhash.to_string(),
        last_valid_block_height,
        signed_bytes: wincode::serialize(&tx).map_err(|_| RuntimeError::InvalidData)?,
    };
    match crate::submission::submit_initial(rpc, ledger, attempt, config.confirmation_timeout())
        .await
    {
        Ok(_) => {
            match crate::submission::recover_attempt(
                rpc,
                ledger,
                &signature,
                config.confirmation_timeout(),
                false,
            )
            .await
            {
                Err(crate::submission::SubmissionError::Ledger(error)) => {
                    return Err(RuntimeError::Ledger(error));
                }
                Err(_) => {
                    log::warn!("funding settlement remains unresolved; signature={signature}")
                }
                Ok(_) => {}
            }
        }
        Err(crate::submission::SubmissionError::Ledger(error)) => {
            return Err(RuntimeError::Ledger(error));
        }
        Err(_) => log::warn!("funding submission uncertain; signature={signature}"),
    }
    Ok(())
}

async fn preflight_funding(
    config: &Config,
    rpc: &RpcClient,
    tx: &solana_transaction::versioned::VersionedTransaction,
    payer: solana_pubkey::Pubkey,
    curve: solana_pubkey::Pubkey,
    coverage_lamports: u64,
    min_slot: u64,
) -> Result<(), RuntimeError> {
    use solana_message::VersionedMessage;
    use solana_rpc_client::api::config::RpcSimulateTransactionConfig;
    let VersionedMessage::V1(message) = &tx.message else {
        return Err(RuntimeError::InvalidData);
    };
    let fee = tokio::time::timeout(
        config.confirmation_timeout(),
        rpc.get_fee_for_message(message),
    )
    .await
    .map_err(|_| RuntimeError::Timeout)??;
    let fee_cap = config.max_total_fee_lamports;
    if fee < config.priority_fee_lamports || fee > fee_cap {
        return Err(RuntimeError::InvalidData);
    }
    let result = tokio::time::timeout(
        config.confirmation_timeout(),
        rpc.simulate_transaction_with_config(
            tx,
            RpcSimulateTransactionConfig {
                sig_verify: true,
                min_context_slot: Some(min_slot),
                commitment: Some(CommitmentConfig::confirmed()),
                ..Default::default()
            },
        ),
    )
    .await
    .map_err(|_| RuntimeError::Timeout)??;
    if result.context.slot < min_slot
        || result.value.err.is_some()
        || result
            .value
            .units_consumed
            .is_none_or(|used| used > u64::from(config.compute_unit_limit))
        || result
            .value
            .loaded_accounts_data_size
            .is_none_or(|used| used > config.loaded_accounts_data_size_limit)
    {
        return Err(RuntimeError::InvalidData);
    }
    let keys = &message.account_keys;
    let payer_index = keys
        .iter()
        .position(|key| *key == payer)
        .ok_or(RuntimeError::InvalidData)?;
    let curve_index = keys
        .iter()
        .position(|key| *key == curve)
        .ok_or(RuntimeError::InvalidData)?;
    let pre = result
        .value
        .pre_balances
        .as_deref()
        .ok_or(RuntimeError::InvalidData)?;
    let post = result
        .value
        .post_balances
        .as_deref()
        .ok_or(RuntimeError::InvalidData)?;
    if pre.len() != keys.len() || post.len() != keys.len() {
        return Err(RuntimeError::InvalidData);
    }
    let payer_before = *pre.get(payer_index).ok_or(RuntimeError::InvalidData)?;
    let payer_after = *post.get(payer_index).ok_or(RuntimeError::InvalidData)?;
    let curve_before = *pre.get(curve_index).ok_or(RuntimeError::InvalidData)?;
    let curve_after = *post.get(curve_index).ok_or(RuntimeError::InvalidData)?;
    let spending = payer_before.saturating_sub(payer_after);
    if payer_after > payer_before
        || curve_after <= curve_before
        || spending > coverage_lamports.saturating_add(fee)
    {
        return Err(RuntimeError::InvalidData);
    }
    Ok(())
}

async fn preflight_claim(
    config: &Config,
    rpc: &RpcClient,
    tx: &solana_transaction::versioned::VersionedTransaction,
) -> Result<(), RuntimeError> {
    use solana_message::VersionedMessage;
    use solana_rpc_client::api::config::RpcSimulateTransactionConfig;
    let VersionedMessage::V1(message) = &tx.message else {
        return Err(RuntimeError::InvalidData);
    };
    let fee = tokio::time::timeout(
        config.confirmation_timeout(),
        rpc.get_fee_for_message(message),
    )
    .await
    .map_err(|_| RuntimeError::Timeout)??;
    if fee < config.priority_fee_lamports || fee > config.max_total_fee_lamports {
        return Err(RuntimeError::InvalidData);
    }
    let result = tokio::time::timeout(
        config.confirmation_timeout(),
        rpc.simulate_transaction_with_config(
            tx,
            RpcSimulateTransactionConfig {
                sig_verify: true,
                commitment: Some(CommitmentConfig::confirmed()),
                ..Default::default()
            },
        ),
    )
    .await
    .map_err(|_| RuntimeError::Timeout)??;
    if result.value.err.is_some()
        || result
            .value
            .units_consumed
            .is_none_or(|used| used > u64::from(config.compute_unit_limit))
        || result
            .value
            .loaded_accounts_data_size
            .is_none_or(|used| used > config.loaded_accounts_data_size_limit)
    {
        return Err(RuntimeError::InvalidData);
    }
    let keys = &message.account_keys;
    if result
        .value
        .pre_balances
        .as_ref()
        .is_none_or(|balances| balances.len() != keys.len())
        || result
            .value
            .post_balances
            .as_ref()
            .is_none_or(|balances| balances.len() != keys.len())
    {
        return Err(RuntimeError::InvalidData);
    }
    Ok(())
}

fn decode_global_config(
    owner: &solana_pubkey::Pubkey,
    data: &[u8],
) -> Result<lastbuy_sdk::accounts::GlobalConfig, RuntimeError> {
    use borsh::BorshDeserialize;
    let (discriminator, mut payload) = data
        .split_at_checked(lastbuy_sdk::ANCHOR_DISCRIMINATOR_SIZE)
        .ok_or(RuntimeError::InvalidData)?;
    if *owner != lastbuy_sdk::bonding_curve::PROGRAM_ID
        || discriminator != lastbuy_sdk::bonding_curve::GLOBAL_CONFIG_DISCRIMINATOR
    {
        return Err(RuntimeError::InvalidData);
    }
    lastbuy_sdk::accounts::GlobalConfig::deserialize(&mut payload)
        .map_err(|_| RuntimeError::InvalidData)
}

#[derive(Debug, Default, Clone)]
pub struct ClaimSummary {
    pub claimed: usize,
    pub deferred: usize,
    pub failed: usize,
}

fn claim_candidates(
    funded: &[crate::ledger::FundedRecord],
    attempted_this_invocation: &std::collections::HashSet<String>,
) -> Vec<crate::ledger::FundedRecord> {
    funded
        .iter()
        .filter(|item| !attempted_this_invocation.contains(&item.curve))
        .cloned()
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimOutcome {
    Claimed,
    Deferred,
    Failed,
}

fn record_claim_outcome(summary: &mut ClaimSummary, outcome: ClaimOutcome) {
    match outcome {
        ClaimOutcome::Claimed => summary.claimed += 1,
        ClaimOutcome::Deferred => summary.deferred += 1,
        ClaimOutcome::Failed => summary.failed += 1,
    }
}

/// Process one bounded pass. Curves are sourced exclusively from successfully funded ledger records.
pub async fn claim_rewards(config: Config) -> Result<ClaimSummary, RuntimeError> {
    let payer = open_keypair(&config)?;
    let (rpc, _genesis, mut ledger) = open_ledger(&config, &payer).await?;
    // Recover every prior operation first. A curve with a claim attempt at invocation start is
    // excluded below even if its prior signature settles during this recovery.
    let initial_claim_attempts: Vec<(String, String)> = ledger
        .replay
        .unresolved_attempts()
        .filter(|attempt| attempt.operation == crate::ledger::Operation::Claim)
        .map(|attempt| (attempt.signature.clone(), attempt.curve.clone()))
        .collect();
    let attempted_at_start: std::collections::HashSet<String> = initial_claim_attempts
        .iter()
        .map(|(_, curve)| curve.clone())
        .collect();
    let mut retransmitted = std::collections::HashMap::new();
    recover_all(&config, &rpc, &mut ledger, &payer, &mut retransmitted).await?;
    let funded: Vec<_> = ledger.replay.funded_items().cloned().collect();
    let mut summary = ClaimSummary::default();
    for (signature, curve) in &initial_claim_attempts {
        if funded.iter().any(|item| &item.curve == curve) {
            match ledger
                .replay
                .settlements
                .get(signature)
                .map(|settlement| settlement.success)
            {
                Some(true) => summary.claimed += 1,
                Some(false) => summary.failed += 1,
                None => summary.deferred += 1,
            }
        }
    }
    for item in claim_candidates(&funded, &attempted_at_start) {
        match claim_one(&config, &rpc, &payer, &mut ledger, &item).await {
            Ok(outcome) => record_claim_outcome(&mut summary, outcome),
            Err(RuntimeError::Ledger(error)) => return Err(RuntimeError::Ledger(error)),
            Err(RuntimeError::Submission(error)) => {
                if matches!(
                    error,
                    crate::submission::SubmissionError::Timeout
                        | crate::submission::SubmissionError::Rpc(_)
                ) {
                    summary.deferred += 1;
                } else {
                    summary.failed += 1;
                }
            }
            Err(_) => summary.failed += 1,
        }
    }
    Ok(summary)
}

async fn claim_one(
    config: &Config,
    rpc: &RpcClient,
    payer: &Keypair,
    ledger: &mut Ledger,
    item: &crate::ledger::FundedRecord,
) -> Result<ClaimOutcome, RuntimeError> {
    use borsh::BorshDeserialize;
    use solana_commitment_config::CommitmentConfig as RpcCommitment;
    use solana_rpc_client::api::config::RpcAccountInfoConfig;
    let mint = solana_pubkey::Pubkey::from_str(&item.mint).map_err(|_| RuntimeError::Identity)?;
    let curve = solana_pubkey::Pubkey::from_str(&item.curve).map_err(|_| RuntimeError::Identity)?;
    let config_key = lastbuy_sdk::pda::derive_global_config().0;
    let accounts = tokio::time::timeout(
        config.confirmation_timeout(),
        rpc.get_multiple_ui_accounts_with_config(
            &[curve, config_key],
            RpcAccountInfoConfig {
                commitment: Some(RpcCommitment::confirmed()),
                ..Default::default()
            },
        ),
    )
    .await
    .map_err(|_| RuntimeError::Timeout)??;
    let [Some(curve_ui), Some(config_ui)] = accounts.value.as_slice() else {
        return Ok(ClaimOutcome::Deferred);
    };
    let curve_account = curve_ui.to_account().ok_or(RuntimeError::InvalidData)?;
    let config_account = config_ui.to_account().ok_or(RuntimeError::InvalidData)?;
    let state = crate::chain::decode_curve(&curve, &curve_account.owner, &curve_account.data)?;
    if !crate::chain::claimable_by(&state, &payer.pubkey()) {
        return Ok(ClaimOutcome::Deferred);
    }
    let global = decode_global_config(&config_account.owner, &config_account.data)?;
    if global.admin.is_claim_creator_fee_disabled {
        return Ok(ClaimOutcome::Deferred);
    }

    let pool_creator = lastbuy_sdk::pda::derive_pool_creator(&payer.pubkey(), &curve).0;
    let pool_state = lastbuy_sdk::pda::derive_pool_state(&curve).0;
    let pool_creator_state = lastbuy_sdk::pda::derive_pool_creator_state(&pool_creator).0;
    let nft_mint = lastbuy_sdk::pda::derive_nft_mint(&curve).0;
    let readiness = tokio::time::timeout(
        config.confirmation_timeout(),
        rpc.get_multiple_ui_accounts_with_config(
            &[pool_creator_state, pool_state, nft_mint],
            RpcAccountInfoConfig {
                commitment: Some(RpcCommitment::confirmed()),
                ..Default::default()
            },
        ),
    )
    .await
    .map_err(|_| RuntimeError::Timeout)??;
    let [Some(pool_creator_state_ui), Some(pool_ui), Some(nft_ui)] = readiness.value.as_slice()
    else {
        return Ok(ClaimOutcome::Deferred);
    };
    let pool_creator_state_account = pool_creator_state_ui
        .to_account()
        .ok_or(RuntimeError::InvalidData)?;
    let (discriminator, mut payload) = pool_creator_state_account
        .data
        .split_at_checked(lastbuy_sdk::ANCHOR_DISCRIMINATOR_SIZE)
        .ok_or(RuntimeError::InvalidData)?;
    if pool_creator_state_account.owner != lastbuy_sdk::bonding_curve::PROGRAM_ID
        || discriminator != lastbuy_sdk::bonding_curve::POOL_CREATOR_STATE_DISCRIMINATOR
    {
        return Err(RuntimeError::InvalidData);
    }
    let pool_state_data = lastbuy_sdk::accounts::PoolCreatorState::deserialize(&mut payload)
        .map_err(|_| RuntimeError::InvalidData)?;
    if pool_state_data.bump != lastbuy_sdk::pda::derive_pool_creator_state(&pool_creator).1 {
        return Err(RuntimeError::InvalidData);
    }
    let pool_account = pool_ui.to_account().ok_or(RuntimeError::InvalidData)?;
    let nft_account = nft_ui.to_account().ok_or(RuntimeError::InvalidData)?;
    if pool_state_data.is_fee_claim_locked
        || pool_account.data.is_empty()
        || nft_account.data.is_empty()
        || pool_account.owner != global.raydium.raydium_cpmm_program
        || nft_account.owner != lastbuy_sdk::SPL_TOKEN_PROGRAM_ID
    {
        return Ok(ClaimOutcome::Deferred);
    }

    let ix = crate::transaction::claim_instruction(payer.pubkey(), &state, curve, &global)
        .map_err(|_| RuntimeError::InvalidData)?;
    let (blockhash, last_valid_block_height) = rpc
        .get_latest_blockhash_with_commitment(CommitmentConfig::confirmed())
        .await?;
    let tx = crate::transaction::sign_v1(
        &[ix],
        payer,
        blockhash,
        crate::transaction::ResourcePolicy {
            compute_unit_limit: config.compute_unit_limit,
            loaded_accounts_data_size_limit: config.loaded_accounts_data_size_limit,
            priority_fee_lamports: config.priority_fee_lamports,
            max_priority_fee_lamports: config.max_priority_fee_lamports,
            max_transaction_size_bytes: config.max_transaction_size_bytes,
        },
    )
    .map_err(|_| RuntimeError::InvalidData)?;
    preflight_claim(config, rpc, &tx).await?;
    let attempt = crate::ledger::Attempt {
        operation: crate::ledger::Operation::Claim,
        mint: mint.to_string(),
        curve: curve.to_string(),
        signature: tx
            .signatures
            .first()
            .ok_or(RuntimeError::InvalidData)?
            .to_string(),
        genesis_hash: ledger.replay.genesis_hash.clone(),
        payer: payer.pubkey().to_string(),
        blockhash: blockhash.to_string(),
        last_valid_block_height,
        signed_bytes: wincode::serialize(&tx).map_err(|_| RuntimeError::InvalidData)?,
    };
    let signature = attempt.signature.clone();
    if let Err(error) =
        crate::submission::submit_initial(rpc, ledger, attempt, config.confirmation_timeout()).await
    {
        if let crate::submission::SubmissionError::Ledger(error) = error {
            return Err(RuntimeError::Ledger(error));
        }
        return match crate::submission::recover_attempt(
            rpc,
            ledger,
            &signature,
            config.confirmation_timeout(),
            false,
        )
        .await
        {
            Ok(crate::submission::RecoveryResult::Settled)
                if ledger
                    .replay
                    .settlements
                    .get(&signature)
                    .is_some_and(|s| s.success) =>
            {
                Ok(ClaimOutcome::Claimed)
            }
            Ok(crate::submission::RecoveryResult::Settled) => Ok(ClaimOutcome::Failed),
            Err(crate::submission::SubmissionError::Ledger(error)) => {
                Err(RuntimeError::Ledger(error))
            }
            _ => Ok(ClaimOutcome::Deferred),
        };
    }
    let deadline = tokio::time::Instant::now() + config.confirmation_timeout();
    while tokio::time::Instant::now() < deadline {
        match crate::submission::recover_attempt(
            rpc,
            ledger,
            &signature,
            config.confirmation_timeout(),
            false,
        )
        .await?
        {
            crate::submission::RecoveryResult::Settled => {
                return Ok(
                    if ledger
                        .replay
                        .settlements
                        .get(&signature)
                        .is_some_and(|s| s.success)
                    {
                        ClaimOutcome::Claimed
                    } else {
                        ClaimOutcome::Failed
                    },
                );
            }
            crate::submission::RecoveryResult::ExpiredUnresolved
            | crate::submission::RecoveryResult::NeverSubmitted => {
                return Ok(ClaimOutcome::Deferred);
            }
            crate::submission::RecoveryResult::Pending
            | crate::submission::RecoveryResult::Sent => {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await
            }
        }
    }
    Ok(ClaimOutcome::Deferred)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_flag_survives_until_a_successful_scan_clears_it() {
        let needed = std::sync::atomic::AtomicBool::new(true);
        assert!(needed.swap(false, std::sync::atomic::Ordering::AcqRel));
        needed.store(true, std::sync::atomic::Ordering::Release);
        assert!(needed.load(std::sync::atomic::Ordering::Acquire));
    }

    #[test]
    fn claim_pass_skips_only_entries_attempted_this_invocation() {
        let funded = vec![
            crate::ledger::FundedRecord {
                mint: "m1".into(),
                curve: "c1".into(),
                signature: "f1".into(),
                slot: 1,
            },
            crate::ledger::FundedRecord {
                mint: "m2".into(),
                curve: "c2".into(),
                signature: "f2".into(),
                slot: 1,
            },
        ];
        let attempted = std::collections::HashSet::from(["c1".to_owned()]);
        assert_eq!(
            claim_candidates(&funded, &attempted)
                .iter()
                .map(|item| item.curve.as_str())
                .collect::<Vec<_>>(),
            vec!["c2"]
        );
        // A later command gets a fresh per-invocation set and can collect new fees again.
        assert_eq!(
            claim_candidates(&funded, &std::collections::HashSet::new()).len(),
            2
        );
    }

    #[test]
    fn one_claim_failure_does_not_hide_independent_results() {
        let mut summary = ClaimSummary::default();
        record_claim_outcome(&mut summary, ClaimOutcome::Failed);
        record_claim_outcome(&mut summary, ClaimOutcome::Claimed);
        record_claim_outcome(&mut summary, ClaimOutcome::Deferred);
        assert_eq!(
            (summary.claimed, summary.deferred, summary.failed),
            (1, 1, 1)
        );
    }
}
