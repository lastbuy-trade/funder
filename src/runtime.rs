//! Funder discovery and operation orchestration.
use crate::{
    chain::{CurveError, claimable_by, decode_curve, fundable},
    config::Config,
    ledger::{Attempt, FundedRecord, Ledger, LedgerError, Operation},
    monitor::{self, ConnectionState, MonitorEvent},
    reconcile::{self, FailureClass, ScanError, Snapshot},
    submission::{self, RecoveryResult, SubmissionError},
    transaction::{
        ResourcePolicy, claim_instruction, compile_v1_message, funding_instruction, sign_v1,
    },
};
use borsh::BorshDeserialize;
use lastbuy_sdk::bonding_curve::CurveState;
use solana_commitment_config::CommitmentConfig as RpcCommitment;
use solana_keypair::{EncodableKey, Keypair};
use solana_message::VersionedMessage;
use solana_pubkey::Pubkey;
use solana_rpc_client::{
    api::config::{CommitmentConfig, RpcAccountInfoConfig, RpcSimulateTransactionConfig},
    nonblocking::rpc_client::RpcClient,
};
use solana_rpc_client_types::config::UiAccountEncoding;
use solana_signer::Signer;
use solana_transaction::versioned::VersionedTransaction;
use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use thiserror::Error;
use tokio::time::Instant;

const MIN_SCAN_PERIOD: Duration = Duration::from_secs(1);
const MIN_RECOVERY_PERIOD: Duration = Duration::from_secs(1);
const MAX_BACKOFF_SHIFT: u32 = 16;
const CLAIM_CONFIRMATION_POLL_PERIOD: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReconnectFence {
    generation: u64,
    slot: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PendingRebase {
    generation: u64,
    floor: u64,
    fence_slot: u64,
}

type ScanTask = tokio::task::JoinHandle<Result<ScanSuccess, ScanFailure>>;

struct ScanSuccess {
    snapshot: Snapshot<CurveState>,
    rebase: Option<PendingRebase>,
    generation: u64,
}

struct ScanFailure {
    error: ScanError,
    requested_floor: u64,
    rebase: Option<PendingRebase>,
    generation: u64,
}

enum LoopAction {
    Continue,
    Proceed,
}

struct RuntimeContext<'a> {
    config: &'a Config,
    payer: &'a Keypair,
    rpc: Arc<RpcClient>,
    ledger_genesis: String,
    events: tokio::sync::mpsc::Receiver<MonitorEvent>,
    connection: tokio::sync::watch::Receiver<ConnectionState>,
    reconcile_needed: Arc<AtomicBool>,
    replay_cursor: Arc<std::sync::Mutex<Option<u64>>>,
    force_live_generation: Arc<std::sync::atomic::AtomicU64>,
    state: RuntimeState,
    monitor: tokio::task::JoinHandle<()>,
}

struct RuntimeState {
    ledger: Ledger,
    retransmitted: HashMap<String, usize>,
    attempted_recent: HashMap<String, Instant>,
    scan_interval: tokio::time::Interval,
    recovery_interval: tokio::time::Interval,
    scan_failures: u32,
    scan_not_before: Instant,
    last_slot: u64,
    active_generation: u64,
    live_slot: Option<u64>,
    pre_reconnect_fence: Option<ReconnectFence>,
    fence_generation: u64,
    identity_verified: bool,
    stale_floor: Option<u64>,
    pending_rebase: Option<PendingRebase>,
    scan_task: Option<ScanTask>,
}

impl RuntimeState {
    fn observe_generation(&mut self, generation: u64) {
        if needs_rebase_fence(generation, self.fence_generation, self.last_slot) {
            self.pre_reconnect_fence = Some(ReconnectFence {
                generation,
                slot: self.last_slot,
            });
        }
        self.active_generation = generation;
        self.live_slot = None;
        self.pending_rebase = None;
    }

    fn record_slot(&mut self, generation: u64, slot: u64) {
        if slot > self.last_slot {
            self.last_slot = slot;
            self.fence_generation = generation;
        }
    }

    fn schedule_retry(&mut self, config: &Config) {
        self.scan_failures = self.scan_failures.saturating_add(1);
        self.scan_not_before = retry_not_before(config, self.scan_failures);
    }

    fn accept_scan(
        &mut self,
        snapshot_slot: u64,
        rebase: Option<PendingRebase>,
        generation: u64,
        current_generation: u64,
    ) -> Option<bool> {
        if !self.identity_verified
            || generation != current_generation
            || generation != self.active_generation
        {
            return None;
        }
        if let Some(rebase) = rebase {
            if rebase.generation != current_generation
                || self.live_slot.is_none_or(|slot| slot >= rebase.fence_slot)
            {
                return None;
            }
        }
        self.stale_floor = None;
        self.pending_rebase = None;
        self.scan_failures = 0;
        self.scan_not_before = Instant::now();
        if rebase.is_some() {
            self.last_slot = snapshot_slot.max(self.live_slot.unwrap_or(0));
            self.fence_generation = self.active_generation;
            self.pre_reconnect_fence = None;
            self.live_slot = None;
            self.attempted_recent.clear();
        } else if snapshot_slot > self.last_slot {
            self.last_slot = snapshot_slot;
            self.fence_generation = self.active_generation;
        }
        Some(rebase.is_some())
    }

    fn start_scan(
        &mut self,
        rpc: &Arc<RpcClient>,
        connection: ConnectionState,
        force_live_generation: &Arc<std::sync::atomic::AtomicU64>,
        timeout: Duration,
    ) {
        let min_slot = self.stale_floor.unwrap_or(self.last_slot);
        let generation = self.active_generation;
        let candidate_rebase = self.pending_rebase.filter(|candidate| {
            candidate.generation == generation
                && self.pre_reconnect_fence
                    == Some(ReconnectFence {
                        generation: candidate.generation,
                        slot: candidate.fence_slot,
                    })
                && self.fence_generation < candidate.generation
                && self
                    .live_slot
                    .is_some_and(|slot| slot < candidate.fence_slot)
        });
        let scan_floor = candidate_rebase.map_or(min_slot, |candidate| candidate.floor);
        self.scan_task = Some(spawn_scan(
            rpc.clone(),
            scan_floor,
            min_slot,
            candidate_rebase,
            generation,
            self.live_slot,
            self.pre_reconnect_fence,
            self.fence_generation,
            connection,
            force_live_generation.clone(),
            timeout,
        ));
    }

    async fn transition_generation(
        &mut self,
        generation: u64,
        rpc: &RpcClient,
        ledger_genesis: &str,
        config: &Config,
        reconcile_needed: &AtomicBool,
    ) -> Result<(), RuntimeError> {
        if generation == self.active_generation {
            return Ok(());
        }
        self.observe_generation(generation);
        match verify_genesis(rpc, ledger_genesis, config.confirmation_timeout()).await {
            Ok(()) => self.identity_verified = true,
            Err(RuntimeError::GenesisMismatch) => return Err(RuntimeError::GenesisMismatch),
            Err(_) => {
                self.identity_verified = false;
                reconcile_needed.store(true, Ordering::Release);
            }
        }
        Ok(())
    }

    async fn handle_monitor_event(
        &mut self,
        event: MonitorEvent,
        config: &Config,
        rpc: &RpcClient,
        payer: &Keypair,
        ledger_genesis: &str,
        connection: &tokio::sync::watch::Receiver<ConnectionState>,
        reconcile_needed: &AtomicBool,
    ) -> Result<LoopAction, RuntimeError> {
        match event {
            MonitorEvent::Slot {
                generation,
                live,
                slot,
            } => {
                let current_generation = connection.borrow().generation;
                if current_generation > self.active_generation {
                    self.transition_generation(
                        current_generation,
                        rpc,
                        ledger_genesis,
                        config,
                        reconcile_needed,
                    )
                    .await?;
                }
                if generation == current_generation {
                    if live {
                        self.live_slot = Some(self.live_slot.unwrap_or(0).max(slot));
                    }
                    self.record_slot(generation, slot);
                }
                Ok(LoopAction::Proceed)
            }
            MonitorEvent::Account { generation, update } => {
                let current_generation = connection.borrow().generation;
                if current_generation > self.active_generation {
                    self.transition_generation(
                        current_generation,
                        rpc,
                        ledger_genesis,
                        config,
                        reconcile_needed,
                    )
                    .await?;
                }
                if generation != current_generation
                    || !self.identity_verified
                    || self.pending_rebase.is_some()
                {
                    return Ok(LoopAction::Continue);
                }
                self.record_slot(generation, update.slot);
                handle_account_update(
                    config,
                    rpc,
                    payer,
                    &mut self.ledger,
                    update,
                    self.last_slot,
                    &mut self.attempted_recent,
                )
                .await?;
                Ok(LoopAction::Proceed)
            }
        }
    }

    async fn handle_scan_success(
        &mut self,
        success: ScanSuccess,
        config: &Config,
        rpc: &RpcClient,
        payer: &Keypair,
        connection: &tokio::sync::watch::Receiver<ConnectionState>,
        events: &mut tokio::sync::mpsc::Receiver<MonitorEvent>,
        reconcile_needed: &AtomicBool,
        replay_cursor: &std::sync::Mutex<Option<u64>>,
    ) -> Result<LoopAction, RuntimeError> {
        let ScanSuccess {
            snapshot,
            rebase,
            generation,
        } = success;
        let Some(rebased) = self.accept_scan(
            snapshot.slot,
            rebase,
            generation,
            connection.borrow().generation,
        ) else {
            reconcile_needed.store(true, Ordering::Release);
            return Ok(LoopAction::Continue);
        };
        if rebased {
            if let Ok(mut cursor) = replay_cursor.lock() {
                *cursor = Some(self.last_slot);
            }
            log::info!(
                "reconciliation recovered after same-genesis context rebase; confirmed_snapshot_slot={} fence_slot={}",
                snapshot.slot,
                self.last_slot
            );
        }

        // Preserve queued observations and advance the freshness fence before acting on the snapshot.
        let queued = events.len();
        let mut queued_accounts = Vec::new();
        let current_generation = connection.borrow().generation;
        if current_generation != self.active_generation {
            reconcile_needed.store(true, Ordering::Release);
            return Ok(LoopAction::Continue);
        }
        for _ in 0..queued {
            let Ok(event) = events.try_recv() else { break };
            match event {
                MonitorEvent::Slot {
                    generation,
                    live,
                    slot,
                } if generation == current_generation => {
                    if live {
                        self.live_slot = Some(self.live_slot.unwrap_or(0).max(slot));
                    }
                    self.last_slot = self.last_slot.max(slot);
                }
                MonitorEvent::Account { generation, update }
                    if generation == current_generation =>
                {
                    if update.slot > self.last_slot {
                        self.last_slot = update.slot;
                        self.fence_generation = generation;
                    }
                    queued_accounts.push(update);
                }
                _ => {}
            }
        }
        for update in queued_accounts {
            handle_account_update(
                config,
                rpc,
                payer,
                &mut self.ledger,
                update,
                self.last_slot,
                &mut self.attempted_recent,
            )
            .await?;
        }
        for (curve, curve_state) in snapshot.accounts {
            fund_candidate(
                config,
                rpc,
                payer,
                &mut self.ledger,
                curve,
                curve_state,
                self.last_slot,
                &mut self.attempted_recent,
            )
            .await?;
        }
        Ok(LoopAction::Proceed)
    }

    fn handle_scan_failure(
        &mut self,
        failure: ScanFailure,
        current_generation: u64,
        reconcile_needed: &AtomicBool,
        config: &Config,
    ) -> LoopAction {
        if failure.generation != current_generation || failure.generation != self.active_generation
        {
            reconcile_needed.store(true, Ordering::Release);
            return LoopAction::Continue;
        }
        if failure.error.class() == FailureClass::StaleContext {
            self.stale_floor.get_or_insert(failure.requested_floor);
            self.pending_rebase = failure.rebase;
        }
        self.schedule_retry(config);
        if failure.error.class() != FailureClass::StaleContext {
            log::warn!("reconciliation failed; class={:?}", failure.error.class());
        }
        reconcile_needed.store(true, Ordering::Release);
        LoopAction::Proceed
    }
}

fn retry_not_before(config: &Config, failures: u32) -> Instant {
    let multiplier = 1u32
        .checked_shl(failures.min(MAX_BACKOFF_SHIFT))
        .unwrap_or(u32::MAX);
    Instant::now()
        + config
            .retry_initial_backoff()
            .saturating_mul(multiplier)
            .min(config.retry_max_backoff())
}

fn log_budget_stop(ledger: &Ledger, config: &Config) {
    log::info!(
        "funding budget stop; spent_lamports={} limit_lamports={}",
        ledger.replay.successful_funding_spent_lamports(),
        config.funding_budget_lamports
    );
}

fn needs_rebase_fence(generation: u64, fence_generation: u64, last_slot: u64) -> bool {
    generation > 1 && fence_generation < generation && last_slot > 0
}

fn spawn_scan(
    rpc: Arc<RpcClient>,
    scan_floor: u64,
    min_slot: u64,
    candidate_rebase: Option<PendingRebase>,
    generation: u64,
    confirmed_live_slot: Option<u64>,
    reconnect_fence: Option<ReconnectFence>,
    old_fence_generation: u64,
    connection_state: ConnectionState,
    force_live_generation: Arc<std::sync::atomic::AtomicU64>,
    timeout: Duration,
) -> ScanTask {
    tokio::spawn(async move {
        match reconcile::scan(&rpc, Some(scan_floor), timeout).await {
            Ok(snapshot) => Ok(ScanSuccess {
                snapshot,
                rebase: candidate_rebase,
                generation,
            }),
            Err(error) if error.class() == FailureClass::StaleContext => {
                match tokio::time::timeout(
                    timeout,
                    rpc.get_slot_with_commitment(CommitmentConfig::confirmed()),
                )
                .await
                {
                    Ok(Ok(confirmed_slot)) if confirmed_slot < scan_floor => {
                        if let Some(fence) = reconnect_fence.filter(|fence| {
                            fence.generation == generation
                                && old_fence_generation < fence.generation
                                && confirmed_live_slot.is_some_and(|slot| slot < fence.slot)
                        }) {
                            let stream_slot = confirmed_live_slot.unwrap_or(0);
                            if fence.generation != generation {
                                return Err(ScanFailure {
                                    error,
                                    requested_floor: min_slot,
                                    rebase: None,
                                    generation,
                                });
                            }
                            log::warn!(
                                "stale reconciliation context; requested_min_slot={min_slot} rpc_confirmed_slot={confirmed_slot}; scheduling same-chain live stream rebase from slot={stream_slot}"
                            );
                            return Err(ScanFailure {
                                error,
                                requested_floor: min_slot,
                                rebase: Some(PendingRebase {
                                    generation,
                                    floor: confirmed_slot,
                                    fence_slot: fence.slot,
                                }),
                                generation,
                            });
                        }
                        if connection_state.is_connected()
                            && connection_state.generation == generation
                            && !connection_state.is_live()
                            && reconnect_fence.is_some_and(|fence| {
                                fence.generation == generation && old_fence_generation < generation
                            })
                        {
                            force_live_generation.store(generation, Ordering::Release);
                            log::warn!(
                                "stale reconciliation context; requested_min_slot={min_slot} rpc_confirmed_slot={confirmed_slot}; requesting live Yellowstone progress before rebase"
                            );
                            return Err(ScanFailure {
                                error,
                                requested_floor: min_slot,
                                rebase: None,
                                generation,
                            });
                        }
                        log::warn!(
                            "stale reconciliation context; requested_min_slot={scan_floor} rpc_confirmed_slot={confirmed_slot}; preserving fence until live stream progress"
                        );
                    }
                    Ok(Ok(confirmed_slot)) => log::warn!(
                        "stale reconciliation context; requested_min_slot={scan_floor} rpc_confirmed_slot={confirmed_slot}; preserving fence"
                    ),
                    _ => log::warn!(
                        "stale reconciliation context; requested_min_slot={scan_floor} rpc_confirmed_slot=unavailable; preserving fence"
                    ),
                }
                Err(ScanFailure {
                    error,
                    requested_floor: scan_floor,
                    rebase: None,
                    generation,
                })
            }
            Err(error) => Err(ScanFailure {
                error,
                requested_floor: scan_floor,
                rebase: None,
                generation,
            }),
        }
    })
}

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("funding budget exhausted or insufficient for the next eligible curve")]
    BudgetExhausted,
    #[error("could not obtain a reliable funding cost quote")]
    QuoteUnavailable,
    #[error(
        "funding_budget_lamports must be a positive value for `funder run`; set it in funder.toml or FUNDER_FUNDING_BUDGET_LAMPORTS"
    )]
    MissingFundingBudget,
    #[error("could not read configured keypair")]
    Keypair,
    #[error("RPC request timed out")]
    Timeout,
    #[error("RPC request failed")]
    Rpc(#[from] solana_rpc_client::api::client_error::Error),
    #[error("ledger error: {0}")]
    Ledger(#[from] LedgerError),
    #[error("curve or transaction data was invalid")]
    InvalidData,
    #[error("ledger identity could not be parsed")]
    Identity,
    #[error("RPC genesis hash differs from the open ledger; refusing to continue on another chain")]
    GenesisMismatch,
    #[error("curve validation failed")]
    Curve(#[from] CurveError),
    #[error("submission or settlement failed: {0}")]
    Submission(#[from] SubmissionError),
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

async fn verify_genesis(
    rpc: &RpcClient,
    expected: &str,
    timeout: Duration,
) -> Result<(), RuntimeError> {
    let actual = tokio::time::timeout(timeout, rpc.get_genesis_hash())
        .await
        .map_err(|_| RuntimeError::Timeout)??;
    if actual.to_string() != expected {
        return Err(RuntimeError::GenesisMismatch);
    }
    Ok(())
}

/// Start Yellowstone monitoring and reconcile graduated candidates from confirmed RPC snapshots.
pub async fn run(config: Config) -> Result<(), RuntimeError> {
    if config.funding_budget_lamports == 0 {
        return Err(RuntimeError::MissingFundingBudget);
    }
    log::info!("funder run starting; opening payer, RPC, and ledger");
    let payer = open_keypair(&config)?;
    let (rpc, ledger_genesis, mut ledger) = open_ledger(&config, &payer).await?;
    if ledger.replay.successful_funding_spent_lamports() >= config.funding_budget_lamports {
        log_budget_stop(&ledger, &config);
        return Ok(());
    }
    let rpc = Arc::new(rpc);
    let unresolved = ledger.replay.unresolved_attempts().count();
    if unresolved > 0 {
        log::info!("recovering {unresolved} unresolved ledger attempt(s) before funding");
    }
    let mut retransmitted = HashMap::<String, usize>::new();
    let recovered_funds =
        recover_all(&config, &rpc, &mut ledger, &payer, &mut retransmitted).await?;
    let cannot_fund = check_budget_after_funding(
        &config,
        &rpc,
        &ledger,
        recovered_funds.as_deref(),
        payer.pubkey(),
        true,
    )
    .await;
    if cannot_fund {
        log_budget_stop(&ledger, &config);
        return Ok(());
    }
    let (tx, events) = tokio::sync::mpsc::channel(config.monitor_queue_capacity.max(1));
    let (connected, connection) = tokio::sync::watch::channel(ConnectionState::default());
    let reconcile_needed = Arc::new(AtomicBool::new(true));
    let replay_cursor = Arc::new(std::sync::Mutex::new(None));
    let force_live_generation = Arc::new(std::sync::atomic::AtomicU64::new(0));
    log::info!("starting Yellowstone gRPC listener");
    let monitor = tokio::spawn(monitor::run(
        monitor::MonitorConfig {
            endpoint: config.grpc_url.clone(),
            token: config.grpc_x_token.clone(),
            global_config: lastbuy_sdk::pda::derive_global_config().0.to_string(),
            idle_timeout: config.grpc_idle_timeout(),
            replay_overlap: config.replay_overlap,
        },
        tx,
        connected,
        reconcile_needed.clone(),
        replay_cursor.clone(),
        force_live_generation.clone(),
    ));
    let scan_period = config.scan_interval().max(MIN_SCAN_PERIOD);
    let recovery_period = config.attempt_backoff().max(MIN_RECOVERY_PERIOD);
    let mut scan_interval = tokio::time::interval_at(Instant::now() + scan_period, scan_period);
    scan_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut recovery_interval =
        tokio::time::interval_at(Instant::now() + recovery_period, recovery_period);
    recovery_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let state = RuntimeState {
        ledger,
        retransmitted,
        attempted_recent: HashMap::new(),
        scan_interval,
        recovery_interval,
        scan_failures: 0,
        scan_not_before: Instant::now(),
        last_slot: 0,
        active_generation: 0,
        live_slot: None,
        pre_reconnect_fence: None,
        fence_generation: 0,
        identity_verified: true,
        stale_floor: None,
        pending_rebase: None,
        scan_task: None,
    };
    RuntimeContext {
        config: &config,
        payer: &payer,
        rpc,
        ledger_genesis,
        events,
        connection,
        reconcile_needed,
        replay_cursor,
        force_live_generation,
        state,
        monitor,
    }
    .run()
    .await
}

impl RuntimeContext<'_> {
    async fn run(self) -> Result<(), RuntimeError> {
        let Self {
            config,
            payer,
            rpc,
            ledger_genesis,
            mut events,
            mut connection,
            reconcile_needed,
            replay_cursor,
            force_live_generation,
            mut state,
            monitor,
        } = self;
        let outcome = 'runtime: loop {
            tokio::select! {
                signal = tokio::signal::ctrl_c() => { break if signal.is_ok() { Ok(()) } else { Err(RuntimeError::InvalidData) }; }
                _ = state.scan_interval.tick() => { reconcile_needed.store(true, Ordering::Release); }
                _ = tokio::time::sleep_until(state.scan_not_before), if state.scan_task.is_none() && reconcile_needed.load(Ordering::Acquire) => {}
                _ = state.recovery_interval.tick() => {
                    let unresolved_funds_before = state.ledger.replay.unresolved_attempts()
                        .filter(|attempt| attempt.operation == Operation::Fund).count();
                    if state.ledger.replay.unresolved_attempts().next().is_some() {
                        match verify_genesis(&rpc, &ledger_genesis, config.confirmation_timeout()).await {
                            Ok(()) => state.identity_verified = true,
                            Err(RuntimeError::GenesisMismatch) => break Err(RuntimeError::GenesisMismatch),
                            Err(_) => { state.identity_verified = false; log::warn!("RPC genesis verification unavailable; deferring recovery and funding"); continue; }
                        }
                    }
                    let recovered_funds = match recover_all(&config, &rpc, &mut state.ledger, &payer, &mut state.retransmitted).await {
                        Ok(signatures) => signatures,
                        Err(error) => break Err(error),
                    };
                    let cannot_fund = check_budget_after_funding(config, &rpc, &state.ledger, recovered_funds.as_deref(), payer.pubkey(), false).await;
                    let unresolved_funds_after = state.ledger.replay.unresolved_attempts()
                        .filter(|attempt| attempt.operation == Operation::Fund).count();
                    if unresolved_funds_before > 0 && unresolved_funds_after == 0 {
                        reconcile_needed.store(true, Ordering::Release);
                    }
                    if cannot_fund {
                        log_budget_stop(&state.ledger, config);
                        break Ok(());
                    }
                }
                changed = connection.changed() => {
                    if changed.is_err() { break Err(RuntimeError::InvalidData); }
                    let connection_state = *connection.borrow_and_update();
                    let generation = connection_state.generation;
                    if let Err(error) = state.transition_generation(
                        generation, &rpc, &ledger_genesis, &config, &reconcile_needed,
                    ).await {
                        break Err(error);
                    }
                    if !connection_state.is_connected() { reconcile_needed.store(true, Ordering::Release); }
                }
                event = events.recv() => match event {
                    Some(event) => match state.handle_monitor_event(
                        event, config, &rpc, payer, &ledger_genesis, &connection, &reconcile_needed,
                    ).await {
                        Ok(LoopAction::Continue) => continue,
                        Ok(LoopAction::Proceed) => {}
                        Err(RuntimeError::BudgetExhausted) => {
                            log_budget_stop(&state.ledger, config);
                            break 'runtime Ok(());
                        }
                        Err(error) => break 'runtime Err(error),
                    },
                    None => break Err(RuntimeError::InvalidData),
                },
                result = async { match &mut state.scan_task { Some(task) => Some(task.await), None => std::future::pending().await } } => {
                    state.scan_task = None;
                    match result {
                        Some(Ok(Ok(success))) => match state.handle_scan_success(
                            success, config, &rpc, payer, &connection, &mut events, &reconcile_needed, &replay_cursor,
                        ).await {
                            Ok(LoopAction::Continue) => continue,
                            Ok(LoopAction::Proceed) => {}
                            Err(RuntimeError::BudgetExhausted) => {
                                log_budget_stop(&state.ledger, config);
                                break 'runtime Ok(());
                            }
                            Err(error) => break 'runtime Err(error),
                        },
                        Some(Ok(Err(failure))) => match state.handle_scan_failure(
                            failure, connection.borrow().generation, &reconcile_needed, config,
                        ) {
                            LoopAction::Continue => continue,
                            LoopAction::Proceed => {}
                        },
                        _ => break Err(RuntimeError::InvalidData),
                    }
                }
            }
            if state.scan_task.is_none()
                && Instant::now() >= state.scan_not_before
                && reconcile_needed.swap(false, Ordering::AcqRel)
            {
                match verify_genesis(&rpc, &ledger_genesis, config.confirmation_timeout()).await {
                    Ok(()) => state.identity_verified = true,
                    Err(RuntimeError::GenesisMismatch) => break Err(RuntimeError::GenesisMismatch),
                    Err(_) => {
                        state.identity_verified = false;
                        log::warn!(
                            "RPC genesis verification unavailable; deferring reconciliation and retrying with backoff"
                        );
                        state.schedule_retry(&config);
                        reconcile_needed.store(true, Ordering::Release);
                        continue;
                    }
                }
                state.start_scan(
                    &rpc,
                    *connection.borrow(),
                    &force_live_generation,
                    config.confirmation_timeout(),
                );
            }
        };
        if let Some(task) = state.scan_task {
            task.abort();
            let _ = task.await;
        }
        monitor.abort();
        let _ = monitor.await;
        outcome
    }
}

async fn handle_account_update(
    config: &Config,
    rpc: &RpcClient,
    payer: &Keypair,
    ledger: &mut Ledger,
    update: yellowstone_grpc_proto::geyser::SubscribeUpdateAccount,
    min_context_slot: u64,
    attempted_recent: &mut HashMap<String, Instant>,
) -> Result<(), RuntimeError> {
    let Some(account) = update.account else {
        return Ok(());
    };
    let (Ok(key), Ok(owner)) = (
        Pubkey::try_from(account.pubkey.as_slice()),
        Pubkey::try_from(account.owner.as_slice()),
    ) else {
        return Ok(());
    };
    let Ok(state) = decode_curve(&key, &owner, &account.data) else {
        return Ok(());
    };
    fund_candidate(
        config,
        rpc,
        payer,
        ledger,
        key,
        state,
        min_context_slot,
        attempted_recent,
    )
    .await
}

async fn fund_candidate(
    config: &Config,
    rpc: &RpcClient,
    payer: &Keypair,
    ledger: &mut Ledger,
    key: Pubkey,
    state: CurveState,
    min_context_slot: u64,
    attempted_recent: &mut HashMap<String, Instant>,
) -> Result<(), RuntimeError> {
    let budget = config.funding_budget_lamports;
    let spent = ledger.replay.successful_funding_spent_lamports();
    let key_string = key.to_string();
    if !fundable(&state)
        || attempted_recent
            .get(&key_string)
            .is_some_and(|when| when.elapsed() < config.attempt_backoff())
    {
        return Ok(());
    }
    if spent >= budget {
        return Err(RuntimeError::BudgetExhausted);
    }
    if ledger.replay.unresolved_attempts().any(|attempt| {
        attempt.operation == Operation::Fund
            && ledger.replay.send_intents.contains(&attempt.signature)
    }) {
        return Ok(());
    }
    if let Err(error) = fund_one(config, rpc, payer, ledger, key, state, min_context_slot).await {
        match error {
            RuntimeError::Ledger(error) => return Err(RuntimeError::Ledger(error)),
            RuntimeError::BudgetExhausted => return Err(RuntimeError::BudgetExhausted),
            _ => {}
        }
        log::warn!("curve={key} funding deferred");
    }
    let newly_funded_signature = if ledger.replay.successful_funding_spent_lamports() > spent {
        ledger
            .replay
            .funded
            .get(&key_string)
            .map(|record| record.signature.as_str())
    } else {
        None
    };
    if check_budget_after_funding(
        config,
        rpc,
        ledger,
        newly_funded_signature,
        payer.pubkey(),
        false,
    )
    .await
    {
        return Err(RuntimeError::BudgetExhausted);
    }
    attempted_recent.insert(key_string, Instant::now());
    Ok(())
}

/// After new successful spend, estimate whether an equivalent funding transaction still fits.
/// An unavailable quote is inconclusive and leaves the ordinary preflight guard in control.
async fn check_budget_after_funding(
    config: &Config,
    rpc: &RpcClient,
    ledger: &Ledger,
    signature: Option<&str>,
    payer: Pubkey,
    quote_without_signature: bool,
) -> bool {
    let spent = ledger.replay.successful_funding_spent_lamports();
    if spent >= config.funding_budget_lamports {
        return true;
    }
    if signature.is_none() && !quote_without_signature {
        return funding_budget_insufficient(config.funding_budget_lamports, spent, None);
    }
    let min_slot = signature.and_then(|signature| {
        ledger
            .replay
            .attempts
            .get(signature)
            .and_then(|attempt| ledger.replay.funded.get(&attempt.curve))
            .filter(|funded| funded.signature == signature)
            .map(|funded| funded.slot)
    });
    if signature.is_some() && min_slot.is_none() {
        return funding_budget_insufficient(config.funding_budget_lamports, spent, None);
    }
    let next_cost = tokio::time::timeout(config.confirmation_timeout(), async {
        let global = fetch_global_config(rpc, min_slot).await?;
        estimate_funding_cost(config, rpc, payer, &global).await
    })
    .await
    .ok()
    .and_then(Result::ok);
    funding_budget_insufficient(config.funding_budget_lamports, spent, next_cost)
}

/// Return the configured migration coverage plus the RPC fee for a representative fund v1 message.
pub async fn estimate_funding_cost(
    config: &Config,
    rpc: &RpcClient,
    payer: Pubkey,
    global: &lastbuy_sdk::bonding_curve::GlobalConfig,
) -> Result<u128, RuntimeError> {
    if global.admin.is_fund_migration_disabled
        || global.raydium.raydium_cpmm_migration_coverage_sol == 0
    {
        return Err(RuntimeError::QuoteUnavailable);
    }
    let (blockhash, _) = rpc
        .get_latest_blockhash_with_commitment(CommitmentConfig::confirmed())
        .await
        .map_err(|_| RuntimeError::QuoteUnavailable)?;
    let mint = Pubkey::new_unique();
    let instruction = lastbuy_sdk::instructions::FundMigrationInstruction::new(
        lastbuy_sdk::instructions::FundMigrationInstructionCtx { user: payer, mint },
    );
    let policy = ResourcePolicy {
        compute_unit_limit: config.compute_unit_limit,
        loaded_accounts_data_size_limit: config.loaded_accounts_data_size_limit,
        priority_fee_lamports: config.priority_fee_lamports,
        max_priority_fee_lamports: config.max_priority_fee_lamports,
    };
    let message = compile_v1_message(payer, &[instruction], blockhash, policy)
        .map_err(|_| RuntimeError::QuoteUnavailable)?;
    let fee = rpc
        .get_fee_for_message(&message)
        .await
        .map_err(|_| RuntimeError::QuoteUnavailable)?;
    if !funding_fee_is_valid(config, fee) {
        return Err(RuntimeError::QuoteUnavailable);
    }
    Ok(funding_cost(
        global.raydium.raydium_cpmm_migration_coverage_sol,
        fee,
    ))
}

async fn fetch_global_config(
    rpc: &RpcClient,
    min_context_slot: Option<u64>,
) -> Result<lastbuy_sdk::bonding_curve::GlobalConfig, RuntimeError> {
    let response = rpc
        .get_ui_account_with_config(
            &lastbuy_sdk::pda::derive_global_config().0,
            RpcAccountInfoConfig {
                commitment: Some(CommitmentConfig::confirmed()),
                encoding: Some(UiAccountEncoding::Base64),
                min_context_slot,
                ..Default::default()
            },
        )
        .await
        .map_err(|_| RuntimeError::QuoteUnavailable)?;
    if min_context_slot.is_some_and(|slot| response.context.slot < slot) {
        return Err(RuntimeError::QuoteUnavailable);
    }
    let account = response
        .value
        .and_then(|account| account.to_account())
        .ok_or(RuntimeError::QuoteUnavailable)?;
    let global = decode_global_config(&account.owner, &account.data)
        .map_err(|_| RuntimeError::QuoteUnavailable)?;
    if global.admin.is_fund_migration_disabled
        || global.raydium.raydium_cpmm_migration_coverage_sol == 0
    {
        return Err(RuntimeError::QuoteUnavailable);
    }
    Ok(global)
}

fn funding_cost(coverage_lamports: u64, fee_lamports: u64) -> u128 {
    u128::from(coverage_lamports) + u128::from(fee_lamports)
}

fn funding_fee_is_valid(config: &Config, fee_lamports: u64) -> bool {
    fee_lamports >= config.priority_fee_lamports && fee_lamports <= config.max_total_fee_lamports
}

/// Whether the next transaction cannot fit within the remaining funding budget.
pub fn funding_budget_insufficient(
    limit_lamports: u64,
    spent_lamports: u64,
    next_cost_lamports: Option<u128>,
) -> bool {
    if spent_lamports >= limit_lamports {
        return true;
    }
    next_cost_lamports.is_some_and(|cost| cost > u128::from(limit_lamports - spent_lamports))
}

async fn recover_all(
    config: &Config,
    rpc: &RpcClient,
    ledger: &mut Ledger,
    payer: &Keypair,
    retransmitted: &mut HashMap<String, usize>,
) -> Result<Option<String>, RuntimeError> {
    let signatures: Vec<String> = ledger
        .replay
        .unresolved_attempts()
        .map(|attempt| attempt.signature.clone())
        .collect();
    let recovery_candidates = signatures.clone();
    for signature in signatures {
        let can_retry = match submission::recover_attempt(
            rpc,
            ledger,
            &signature,
            config.confirmation_timeout(),
            false,
        )
        .await
        {
            Err(SubmissionError::Ledger(error)) => {
                return Err(RuntimeError::Ledger(error));
            }
            Err(_) => {
                if let Some(attempt) = ledger.replay.attempts.get(&signature) {
                    log::warn!(
                        "{} recovery unavailable; curve={} mint={} signature={}",
                        attempt.operation,
                        attempt.curve,
                        attempt.mint,
                        signature
                    );
                }
                false
            }
            Ok(RecoveryResult::Pending) => true,
            Ok(RecoveryResult::Settled) => false,
            Ok(RecoveryResult::NeverSubmitted) => {
                if let Some(attempt) = ledger.replay.attempts.get(&signature) {
                    log::info!(
                        "{} was never submitted; curve={} mint={} signature={}",
                        attempt.operation,
                        attempt.curve,
                        attempt.mint,
                        signature
                    );
                }
                false
            }
            Ok(RecoveryResult::ExpiredUnresolved) => {
                if let Some(attempt) = ledger.replay.attempts.get(&signature) {
                    log::info!(
                        "{} expired unresolved; curve={} mint={} signature={}",
                        attempt.operation,
                        attempt.curve,
                        attempt.mint,
                        signature
                    );
                }
                false
            }
            Ok(RecoveryResult::Sent) => false,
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
                < config.max_transaction_attempts.saturating_sub(1)
        {
            let attempt = ledger
                .replay
                .attempts
                .get(&signature)
                .ok_or(RuntimeError::InvalidData)?;
            if attempt.operation == Operation::Fund
                && !funding_retransmission_allowed(config, ledger)
            {
                log::warn!(
                    "funding retransmission held by budget or unresolved funding; signature={signature}"
                );
                continue;
            }
            let budget_remaining = config
                .funding_budget_lamports
                .saturating_sub(ledger.replay.successful_funding_spent_lamports());
            match preflight_retransmission(config, rpc, payer, attempt, budget_remaining).await {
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
                match submission::recover_attempt(
                    rpc,
                    ledger,
                    &signature,
                    config.confirmation_timeout(),
                    true,
                )
                .await
                {
                    Err(SubmissionError::Ledger(error)) => {
                        return Err(RuntimeError::Ledger(error));
                    }
                    Err(_) => log::warn!(
                        "exact transaction retransmission remains unresolved; signature={signature}"
                    ),
                    Ok(RecoveryResult::Sent) => {}
                    Ok(_) => {}
                }
            }
        }
    }
    Ok(recovery_candidates
        .into_iter()
        .filter(|signature| {
            ledger
                .replay
                .attempts
                .get(signature)
                .is_some_and(|attempt| {
                    attempt.operation == Operation::Fund
                        && ledger
                            .replay
                            .funded
                            .get(&attempt.curve)
                            .is_some_and(|funded| funded.signature == *signature)
                })
        })
        .max_by_key(|signature| {
            ledger
                .replay
                .settlements
                .get(signature)
                .map_or(0, |settlement| settlement.slot)
        }))
}

fn funding_retransmission_allowed(config: &Config, ledger: &Ledger) -> bool {
    let unresolved_funds = ledger
        .replay
        .unresolved_attempts()
        .filter(|pending| pending.operation == Operation::Fund)
        .count();
    if unresolved_funds > 1 || config.funding_budget_lamports == 0 {
        return false;
    }
    let spent = ledger.replay.successful_funding_spent_lamports();
    if spent >= config.funding_budget_lamports {
        return false;
    }
    true
}

async fn preflight_retransmission(
    config: &Config,
    rpc: &RpcClient,
    payer: &Keypair,
    attempt: &Attempt,
    funding_budget_remaining: u64,
) -> Result<bool, RuntimeError> {
    let tx: VersionedTransaction =
        wincode::deserialize_exact(&attempt.signed_bytes).map_err(|_| RuntimeError::InvalidData)?;
    let curve = Pubkey::from_str(&attempt.curve).map_err(|_| RuntimeError::Identity)?;
    let mint = Pubkey::from_str(&attempt.mint).map_err(|_| RuntimeError::Identity)?;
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
    let state = decode_curve(&curve, &curve_account.owner, &curve_account.data)?;
    let global = decode_global_config(&global_account.owner, &global_account.data)?;
    match attempt.operation {
        Operation::Fund => {
            if payer.pubkey().to_string() != attempt.payer
                || state.mint != mint
                || !fundable(&state)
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
                funding_budget_remaining,
            )
            .await?;
        }
        Operation::Claim => {
            if payer.pubkey().to_string() != attempt.payer
                || state.mint != mint
                || !claimable_by(&state, &payer.pubkey())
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
    curve: Pubkey,
    observed: CurveState,
    slot: u64,
) -> Result<(), RuntimeError> {
    let budget = config.funding_budget_lamports;
    let spent = ledger.replay.successful_funding_spent_lamports();
    if spent >= budget {
        return Err(RuntimeError::BudgetExhausted);
    }
    let curve_id = curve.to_string();
    if ledger.replay.funded.contains_key(&curve_id) {
        return Ok(());
    }
    let mut fund_attempts = 0usize;
    let mut unresolved = false;
    for attempt in ledger.replay.attempts_for_curve(&curve_id) {
        if attempt.operation == Operation::Fund {
            fund_attempts += 1;
            unresolved |= !ledger.replay.settlements.contains_key(&attempt.signature)
                && !ledger.replay.never_submitted.contains(&attempt.signature);
        }
    }
    if fund_attempts >= config.max_transaction_attempts || unresolved {
        return Ok(());
    }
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
    let state = decode_curve(&curve, &account.owner, &account.data)?;
    if state.mint != observed.mint || !fundable(&state) {
        return Ok(());
    }
    let global = decode_global_config(&global_account.owner, &global_account.data)?;
    if global.admin.is_fund_migration_disabled
        || global.raydium.raydium_cpmm_migration_coverage_sol == 0
    {
        return Ok(());
    }
    let ix = funding_instruction(payer.pubkey(), &state, curve)
        .map_err(|_| RuntimeError::InvalidData)?;
    let (blockhash, last_valid_block_height) = rpc
        .get_latest_blockhash_with_commitment(CommitmentConfig::confirmed())
        .await?;
    let policy = ResourcePolicy {
        compute_unit_limit: config.compute_unit_limit,
        loaded_accounts_data_size_limit: config.loaded_accounts_data_size_limit,
        priority_fee_lamports: config.priority_fee_lamports,
        max_priority_fee_lamports: config.max_priority_fee_lamports,
    };
    let tx = sign_v1(&[ix], payer, blockhash, policy).map_err(|_| RuntimeError::InvalidData)?;
    preflight_funding(
        config,
        rpc,
        &tx,
        payer.pubkey(),
        curve,
        global.raydium.raydium_cpmm_migration_coverage_sol,
        curve_response.context.slot,
        budget - spent,
    )
    .await?;
    let signature = tx
        .signatures
        .first()
        .ok_or(RuntimeError::InvalidData)?
        .to_string();
    let attempt = Attempt {
        operation: Operation::Fund,
        mint: state.mint.to_string(),
        curve: curve.to_string(),
        signature: signature.clone(),
        genesis_hash: ledger.replay.genesis_hash.clone(),
        payer: payer.pubkey().to_string(),
        blockhash: blockhash.to_string(),
        last_valid_block_height,
        signed_bytes: wincode::serialize(&tx).map_err(|_| RuntimeError::InvalidData)?,
    };
    match submission::submit_initial(rpc, ledger, attempt, config.confirmation_timeout()).await {
        Ok(_) => {
            match submission::recover_attempt(
                rpc,
                ledger,
                &signature,
                config.confirmation_timeout(),
                false,
            )
            .await
            {
                Err(SubmissionError::Ledger(error)) => {
                    return Err(RuntimeError::Ledger(error));
                }
                Err(_) => {
                    log::warn!(
                        "fund settlement remains unresolved; curve={} mint={} signature={}",
                        curve,
                        state.mint,
                        signature
                    )
                }
                Ok(_) => {}
            }
        }
        Err(SubmissionError::Ledger(error)) => {
            return Err(RuntimeError::Ledger(error));
        }
        Err(_) => log::warn!(
            "fund submission uncertain; curve={} mint={} signature={}",
            curve,
            state.mint,
            signature
        ),
    }
    Ok(())
}

async fn preflight_funding(
    config: &Config,
    rpc: &RpcClient,
    tx: &VersionedTransaction,
    payer: Pubkey,
    curve: Pubkey,
    coverage_lamports: u64,
    min_slot: u64,
    budget_remaining: u64,
) -> Result<(), RuntimeError> {
    let VersionedMessage::V1(message) = &tx.message else {
        return Err(RuntimeError::InvalidData);
    };
    let fee = tokio::time::timeout(
        config.confirmation_timeout(),
        rpc.get_fee_for_message(message),
    )
    .await
    .map_err(|_| RuntimeError::Timeout)??;
    if !funding_fee_is_valid(config, fee) {
        return Err(RuntimeError::InvalidData);
    }
    if funding_budget_insufficient(
        budget_remaining,
        0,
        Some(funding_cost(coverage_lamports, fee)),
    ) {
        return Err(RuntimeError::BudgetExhausted);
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
    tx: &VersionedTransaction,
) -> Result<(), RuntimeError> {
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
    owner: &Pubkey,
    data: &[u8],
) -> Result<lastbuy_sdk::accounts::GlobalConfig, RuntimeError> {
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
    funded: &[FundedRecord],
    attempted_this_invocation: &HashSet<String>,
) -> Vec<FundedRecord> {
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

fn log_claim_deferred(item: &FundedRecord, reason: &str, signature: Option<&str>) {
    if let Some(signature) = signature {
        log::info!(
            "claim deferred; curve={} mint={} reason={} signature={}",
            item.curve,
            item.mint,
            reason,
            signature
        );
    } else {
        log::info!(
            "claim deferred; curve={} mint={} reason={}",
            item.curve,
            item.mint,
            reason
        );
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
        .filter(|attempt| attempt.operation == Operation::Claim)
        .map(|attempt| (attempt.signature.clone(), attempt.curve.clone()))
        .collect();
    let attempted_at_start: HashSet<String> = initial_claim_attempts
        .iter()
        .map(|(_, curve)| curve.clone())
        .collect();
    let mut retransmitted = HashMap::new();
    let _ = recover_all(&config, &rpc, &mut ledger, &payer, &mut retransmitted).await?;
    let funded: Vec<_> = ledger.replay.funded_items().cloned().collect();
    let mut summary = ClaimSummary::default();
    for (signature, curve) in &initial_claim_attempts {
        if let Some(item) = ledger.replay.funded.get(curve) {
            match ledger
                .replay
                .settlements
                .get(signature)
                .map(|settlement| settlement.success)
            {
                Some(true) => summary.claimed += 1,
                Some(false) => {
                    summary.failed += 1;
                }
                None => {
                    summary.deferred += 1;
                    let reason = if ledger.replay.never_submitted.contains(signature) {
                        "prior_attempt_never_submitted"
                    } else {
                        "prior_attempt_unresolved"
                    };
                    log_claim_deferred(item, reason, Some(signature));
                }
            }
        }
    }
    for item in claim_candidates(&funded, &attempted_at_start) {
        match claim_one(&config, &rpc, &payer, &mut ledger, &item).await {
            Ok(outcome) => record_claim_outcome(&mut summary, outcome),
            Err(RuntimeError::Ledger(error)) => return Err(RuntimeError::Ledger(error)),
            Err(RuntimeError::Submission(error)) => {
                if matches!(error, SubmissionError::Timeout | SubmissionError::Rpc(_)) {
                    summary.deferred += 1;
                    log::info!(
                        "claim deferred; curve={} mint={} reason=rpc_or_timeout",
                        item.curve,
                        item.mint
                    );
                } else {
                    summary.failed += 1;
                    log::warn!(
                        "claim failed; curve={} mint={} reason=submission_policy_or_evidence",
                        item.curve,
                        item.mint
                    );
                }
            }
            Err(_) => {
                summary.failed += 1;
                log::warn!(
                    "claim failed; curve={} mint={} reason=invalid_data_or_rpc",
                    item.curve,
                    item.mint
                );
            }
        }
    }
    Ok(summary)
}

async fn claim_one(
    config: &Config,
    rpc: &RpcClient,
    payer: &Keypair,
    ledger: &mut Ledger,
    item: &FundedRecord,
) -> Result<ClaimOutcome, RuntimeError> {
    let mint = Pubkey::from_str(&item.mint).map_err(|_| RuntimeError::Identity)?;
    let curve = Pubkey::from_str(&item.curve).map_err(|_| RuntimeError::Identity)?;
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
        log_claim_deferred(item, "curve_or_global_config_unavailable", None);
        return Ok(ClaimOutcome::Deferred);
    };
    let curve_account = curve_ui.to_account().ok_or(RuntimeError::InvalidData)?;
    let config_account = config_ui.to_account().ok_or(RuntimeError::InvalidData)?;
    let state = decode_curve(&curve, &curve_account.owner, &curve_account.data)?;
    if !claimable_by(&state, &payer.pubkey()) {
        log_claim_deferred(item, "not_claimable_by_payer", None);
        return Ok(ClaimOutcome::Deferred);
    }
    let global = decode_global_config(&config_account.owner, &config_account.data)?;
    if global.admin.is_claim_creator_fee_disabled {
        log_claim_deferred(item, "claiming_disabled", None);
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
        log_claim_deferred(item, "pool_readiness_accounts_unavailable", None);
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
        log_claim_deferred(item, "pool_not_ready_or_fee_locked", None);
        return Ok(ClaimOutcome::Deferred);
    }

    let ix = claim_instruction(payer.pubkey(), &state, curve, &global)
        .map_err(|_| RuntimeError::InvalidData)?;
    let (blockhash, last_valid_block_height) = rpc
        .get_latest_blockhash_with_commitment(CommitmentConfig::confirmed())
        .await?;
    let tx = sign_v1(
        &[ix],
        payer,
        blockhash,
        ResourcePolicy {
            compute_unit_limit: config.compute_unit_limit,
            loaded_accounts_data_size_limit: config.loaded_accounts_data_size_limit,
            priority_fee_lamports: config.priority_fee_lamports,
            max_priority_fee_lamports: config.max_priority_fee_lamports,
        },
    )
    .map_err(|_| RuntimeError::InvalidData)?;
    preflight_claim(config, rpc, &tx).await?;
    let attempt = Attempt {
        operation: Operation::Claim,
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
    let claim_mint = attempt.mint.clone();
    if let Err(error) =
        submission::submit_initial(rpc, ledger, attempt, config.confirmation_timeout()).await
    {
        if let SubmissionError::Ledger(error) = error {
            return Err(RuntimeError::Ledger(error));
        }
        log::warn!(
            "claim submission uncertain; curve={} mint={} signature={}",
            curve,
            claim_mint,
            signature
        );
        return match submission::recover_attempt(
            rpc,
            ledger,
            &signature,
            config.confirmation_timeout(),
            false,
        )
        .await
        {
            Ok(RecoveryResult::Settled)
                if ledger
                    .replay
                    .settlements
                    .get(&signature)
                    .is_some_and(|s| s.success) =>
            {
                Ok(ClaimOutcome::Claimed)
            }
            Ok(RecoveryResult::Settled) => Ok(ClaimOutcome::Failed),
            Err(SubmissionError::Ledger(error)) => Err(RuntimeError::Ledger(error)),
            _ => {
                log_claim_deferred(item, "submission_unconfirmed", Some(&signature));
                Ok(ClaimOutcome::Deferred)
            }
        };
    }
    let deadline = Instant::now() + config.confirmation_timeout();
    while Instant::now() < deadline {
        let recovery = match submission::recover_attempt(
            rpc,
            ledger,
            &signature,
            config.confirmation_timeout(),
            false,
        )
        .await
        {
            Ok(result) => result,
            Err(SubmissionError::Ledger(error)) => {
                return Err(RuntimeError::Ledger(error));
            }
            Err(error) => {
                let deferred = matches!(error, SubmissionError::Timeout | SubmissionError::Rpc(_));
                if deferred {
                    log_claim_deferred(item, "rpc_or_timeout", Some(&signature));
                    return Ok(ClaimOutcome::Deferred);
                }
                log::warn!(
                    "claim failed; curve={} mint={} reason=submission_recovery_evidence signature={}",
                    curve,
                    mint,
                    signature
                );
                return Ok(ClaimOutcome::Failed);
            }
        };
        match recovery {
            RecoveryResult::Settled => {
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
            RecoveryResult::ExpiredUnresolved | RecoveryResult::NeverSubmitted => {
                log_claim_deferred(item, "signature_not_finalized", Some(&signature));
                return Ok(ClaimOutcome::Deferred);
            }
            RecoveryResult::Pending | RecoveryResult::Sent => {
                tokio::time::sleep(CLAIM_CONFIRMATION_POLL_PERIOD).await
            }
        }
    }
    log_claim_deferred(item, "confirmation_timeout", Some(&signature));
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
            FundedRecord {
                mint: "m1".into(),
                curve: "c1".into(),
                signature: "f1".into(),
                slot: 1,
            },
            FundedRecord {
                mint: "m2".into(),
                curve: "c2".into(),
                signature: "f2".into(),
                slot: 1,
            },
        ];
        let attempted = HashSet::from(["c1".to_owned()]);
        assert_eq!(
            claim_candidates(&funded, &attempted)
                .iter()
                .map(|item| item.curve.as_str())
                .collect::<Vec<_>>(),
            vec!["c2"]
        );
        // A later command gets a fresh per-invocation set and can collect new fees again.
        assert_eq!(claim_candidates(&funded, &HashSet::new()).len(), 2);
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
