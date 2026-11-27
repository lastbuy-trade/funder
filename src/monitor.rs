use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use crate::chain::{CURVE_STATUS_OFFSET, GRADUATED_STATUS_TAG};
use futures_util::{SinkExt, StreamExt};
use lastbuy_sdk::bonding_curve::constants::{CURVE_STATE_DISCRIMINATOR, PROGRAM_ID};
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};
use yellowstone_grpc_client::{
    ClientTlsConfig, GeyserGrpcClient, GeyserGrpcClientError, GeyserStream, SubscribeRequestSink,
};
use yellowstone_grpc_proto::geyser::{
    CommitmentLevel, SubscribeRequest, SubscribeRequestFilterAccounts,
    SubscribeRequestFilterAccountsFilter, SubscribeRequestFilterAccountsFilterMemcmp,
    SubscribeRequestFilterSlots, SubscribeRequestPing, SubscribeUpdateAccount,
    subscribe_request_filter_accounts_filter::Filter,
    subscribe_request_filter_accounts_filter_memcmp::Data, subscribe_update::UpdateOneof,
};

const INITIAL_RECONNECT_DELAY: Duration = Duration::from_secs(1);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(30);
const RECONNECT_JITTER_MAX_MILLIS: u64 = 251;
const REPLAY_REOPEN_INTERVAL: Duration = Duration::from_secs(1);
const SUBSCRIPTION_PING_ID: i32 = 0;

pub struct MonitorConfig {
    pub endpoint: String,
    pub token: Option<String>,
    pub global_config: String,
    pub idle_timeout: Duration,
    pub replay_overlap: u64,
}

pub enum MonitorEvent {
    Account {
        generation: u64,
        update: SubscribeUpdateAccount,
    },
    Slot {
        generation: u64,
        live: bool,
        slot: u64,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SubscriptionMode {
    #[default]
    Disconnected,
    Replay,
    Live,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ConnectionState {
    pub generation: u64,
    pub mode: SubscriptionMode,
}

impl ConnectionState {
    pub fn is_connected(self) -> bool {
        self.mode != SubscriptionMode::Disconnected
    }

    pub fn is_live(self) -> bool {
        self.mode == SubscriptionMode::Live
    }
}

fn memcmp(offset: u64, bytes: Vec<u8>) -> SubscribeRequestFilterAccountsFilter {
    SubscribeRequestFilterAccountsFilter {
        filter: Some(Filter::Memcmp(SubscribeRequestFilterAccountsFilterMemcmp {
            offset,
            data: Some(Data::Bytes(bytes)),
        })),
    }
}

pub fn subscription_request(global_config: &str, from_slot: Option<u64>) -> SubscribeRequest {
    let mut accounts = HashMap::new();
    accounts.insert(
        "graduated".to_owned(),
        SubscribeRequestFilterAccounts {
            owner: vec![PROGRAM_ID.to_string()],
            filters: vec![
                memcmp(0, CURVE_STATE_DISCRIMINATOR.to_vec()),
                memcmp(CURVE_STATUS_OFFSET, vec![GRADUATED_STATUS_TAG]),
            ],
            ..Default::default()
        },
    );
    accounts.insert(
        "global_config".to_owned(),
        SubscribeRequestFilterAccounts {
            account: vec![global_config.to_owned()],
            ..Default::default()
        },
    );
    let mut slots = HashMap::new();
    slots.insert(
        "confirmed".to_owned(),
        SubscribeRequestFilterSlots {
            filter_by_commitment: Some(true),
            ..Default::default()
        },
    );
    SubscribeRequest {
        accounts,
        slots,
        commitment: Some(CommitmentLevel::Confirmed as i32),
        from_slot,
        ..Default::default()
    }
}

/// A full channel sets `reconcile_needed`; discovery must remain degraded until a scan succeeds.
/// Pings are handled on this task and never wait for downstream processing.
pub async fn run(
    config: MonitorConfig,
    sender: mpsc::Sender<MonitorEvent>,
    connection: watch::Sender<ConnectionState>,
    reconcile_needed: Arc<AtomicBool>,
    replay_cursor: Arc<Mutex<Option<u64>>>,
    force_live_generation: Arc<AtomicU64>,
) {
    let mut reconnect = ReconnectState::default();
    loop {
        if sender.is_closed() {
            return;
        }
        if let Ok(cursor) = replay_cursor.lock() {
            reconnect.last_slot = *cursor;
        }
        let from_slot = if reconnect.mode == ReconnectMode::Replay {
            reconnect
                .last_slot
                .map(|slot| slot.saturating_sub(config.replay_overlap))
        } else {
            None
        };
        let outcome = consume(
            &config,
            &sender,
            &connection,
            &mut reconnect.generation,
            &reconcile_needed,
            from_slot,
            &mut reconnect.last_slot,
            &replay_cursor,
            &force_live_generation,
        )
        .await;
        let state = *connection.borrow();
        if state.generation == reconnect.generation && state.is_connected() {
            reconcile_needed.store(true, Ordering::Release);
            set_connection(
                &connection,
                reconnect.generation,
                SubscriptionMode::Disconnected,
            );
        }
        // Retry live after a rejected or unavailable replay; a full scan provides recovery.
        reconnect.mode = if from_slot.is_none() {
            ReconnectMode::Replay
        } else {
            ReconnectMode::Live
        };
        if outcome.resets_backoff() {
            reconnect.delay = INITIAL_RECONNECT_DELAY;
        }
        let jitter = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| u64::from(d.subsec_millis()) % RECONNECT_JITTER_MAX_MILLIS)
            .unwrap_or(0);
        tokio::time::sleep(reconnect.delay + Duration::from_millis(jitter)).await;
        reconnect.delay = (reconnect.delay * 2).min(MAX_RECONNECT_DELAY);
    }
}

struct ReconnectState {
    last_slot: Option<u64>,
    generation: u64,
    delay: Duration,
    mode: ReconnectMode,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReconnectMode {
    Replay,
    Live,
}

impl ReconnectState {
    fn new() -> Self {
        Self {
            last_slot: None,
            generation: 0,
            delay: INITIAL_RECONNECT_DELAY,
            mode: ReconnectMode::Replay,
        }
    }
}

impl Default for ReconnectState {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConsumeOutcome {
    Ended { progressed: bool },
    ReplayRecoveredToLive,
}

impl ConsumeOutcome {
    fn resets_backoff(self) -> bool {
        match self {
            Self::Ended { progressed } => progressed,
            Self::ReplayRecoveredToLive => true,
        }
    }
}

fn set_connection(
    connection: &watch::Sender<ConnectionState>,
    generation: u64,
    mode: SubscriptionMode,
) {
    connection.send_replace(ConnectionState { generation, mode });
}

struct SlotProgress {
    highest: Option<u64>,
    deadline: Instant,
    timeout: Duration,
}

struct ActiveStream {
    generation: u64,
    replay_requested: bool,
    progress: SlotProgress,
    _client: GeyserGrpcClient,
    sink: SubscribeRequestSink,
    stream: GeyserStream,
}

impl ActiveStream {
    fn new(
        generation: u64,
        replay_requested: bool,
        timeout: Duration,
        client: GeyserGrpcClient,
        sink: SubscribeRequestSink,
        stream: GeyserStream,
    ) -> Self {
        Self {
            generation,
            replay_requested,
            progress: SlotProgress::new(timeout, Instant::now()),
            _client: client,
            sink,
            stream,
        }
    }

    fn is_live(&self) -> bool {
        !self.replay_requested
    }

    fn ended(&self) -> ConsumeOutcome {
        ConsumeOutcome::Ended {
            progressed: self.progress.highest.is_some(),
        }
    }
}

impl SlotProgress {
    fn new(timeout: Duration, now: Instant) -> Self {
        Self {
            highest: None,
            deadline: now + timeout,
            timeout,
        }
    }

    fn observe(&mut self, slot: u64, now: Instant) -> bool {
        if self.highest.is_none_or(|highest| slot > highest) {
            self.highest = Some(slot);
            self.deadline = now + self.timeout;
            true
        } else {
            false
        }
    }
}

fn grpc_status_code(error: &GeyserGrpcClientError) -> Option<tonic::Code> {
    match error {
        GeyserGrpcClientError::TonicStatus(status) => Some(status.code()),
        GeyserGrpcClientError::TransportError(_) => None,
    }
}

async fn consume(
    config: &MonitorConfig,
    sender: &mpsc::Sender<MonitorEvent>,
    connection: &watch::Sender<ConnectionState>,
    generation: &mut u64,
    reconcile_needed: &AtomicBool,
    from_slot: Option<u64>,
    last_slot: &mut Option<u64>,
    replay_cursor: &Arc<Mutex<Option<u64>>>,
    force_live_generation: &Arc<AtomicU64>,
) -> ConsumeOutcome {
    let replay_requested = from_slot.is_some();
    let Some((client, sink, stream)) = establish_subscription(config, from_slot).await else {
        return ConsumeOutcome::Ended { progressed: false };
    };
    reconcile_needed.store(true, Ordering::Release);
    *generation = generation.saturating_add(1);
    let connection_generation = *generation;
    set_connection(
        connection,
        connection_generation,
        if replay_requested {
            SubscriptionMode::Replay
        } else {
            SubscriptionMode::Live
        },
    );
    log::info!(
        "Yellowstone gRPC subscription established; replay_requested={replay_requested}; from_slot={from_slot:?}"
    );
    let mut active = ActiveStream::new(
        connection_generation,
        replay_requested,
        config.idle_timeout,
        client,
        sink,
        stream,
    );
    read_stream(
        &mut active,
        sender,
        reconcile_needed,
        replay_cursor,
        last_slot,
        force_live_generation,
    )
    .await
}

async fn establish_subscription(
    config: &MonitorConfig,
    from_slot: Option<u64>,
) -> Option<(GeyserGrpcClient, SubscribeRequestSink, GeyserStream)> {
    let replay_requested = from_slot.is_some();
    let builder = match GeyserGrpcClient::build_from_shared(config.endpoint.clone())
        .and_then(|b| b.x_token(config.token.clone()))
        .and_then(|b| b.tls_config(ClientTlsConfig::new().with_enabled_roots()))
    {
        Ok(builder) => builder,
        Err(_) => {
            log::warn!("monitor configuration rejected; replay_requested={replay_requested}");
            return None;
        }
    };
    let mut client = match tokio::time::timeout(config.idle_timeout, builder.connect()).await {
        Ok(Ok(client)) => client,
        _ => {
            log::warn!(
                "monitor transport connection failed or timed out; replay_requested={replay_requested}"
            );
            return None;
        }
    };
    let (sink, stream) = match tokio::time::timeout(
        config.idle_timeout,
        client.subscribe_with_request(Some(subscription_request(&config.global_config, from_slot))),
    )
    .await
    {
        Ok(Ok(stream)) => stream,
        Ok(Err(error)) => {
            log::warn!(
                "monitor subscription failed; grpc_code={:?} replay_requested={replay_requested}",
                grpc_status_code(&error)
            );
            return None;
        }
        Err(_) => {
            log::warn!("monitor subscription timed out; replay_requested={replay_requested}");
            return None;
        }
    };
    Some((client, sink, stream))
}

async fn read_stream(
    active: &mut ActiveStream,
    sender: &mpsc::Sender<MonitorEvent>,
    reconcile_needed: &AtomicBool,
    replay_cursor: &Arc<Mutex<Option<u64>>>,
    last_slot: &mut Option<u64>,
    force_live_generation: &Arc<AtomicU64>,
) -> ConsumeOutcome {
    let replay_requested = active.replay_requested;
    loop {
        if active.replay_requested
            && force_live_generation.load(Ordering::Acquire) == active.generation
        {
            let _ = force_live_generation.compare_exchange(
                active.generation,
                0,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
            log::info!(
                "monitor reopening replay subscription as live after stale-context recovery request"
            );
            return ConsumeOutcome::ReplayRecoveredToLive;
        }
        if Instant::now() >= active.progress.deadline {
            log::warn!(
                "monitor confirmed slot progress stalled; replay_requested={replay_requested}"
            );
            return active.ended();
        }
        let update = match tokio::select! {
            _ = async { if active.replay_requested { tokio::time::sleep(REPLAY_REOPEN_INTERVAL).await } else { std::future::pending().await } } => continue,
            result = tokio::time::timeout_at(active.progress.deadline, active.stream.next()) => result,
        } {
            Ok(Some(Ok(update))) => update,
            Ok(Some(Err(status))) => {
                log::warn!(
                    "monitor stream failed; grpc_code={:?} replay_requested={replay_requested}",
                    status.code()
                );
                return active.ended();
            }
            Ok(None) => {
                log::warn!("monitor stream ended; replay_requested={replay_requested}");
                return active.ended();
            }
            Err(_) => {
                log::warn!(
                    "monitor confirmed slot progress stalled; replay_requested={replay_requested}"
                );
                return active.ended();
            }
        };
        let event = match update.update_oneof {
            Some(UpdateOneof::Ping(_)) => {
                if !matches!(
                    tokio::time::timeout_at(
                        active.progress.deadline,
                        active.sink.send(SubscribeRequest {
                            ping: Some(SubscribeRequestPing {
                                id: SUBSCRIPTION_PING_ID
                            }),
                            ..Default::default()
                        })
                    )
                    .await,
                    Ok(Ok(()))
                ) {
                    log::warn!(
                        "monitor ping response failed or slot progress stalled; replay_requested={replay_requested}"
                    );
                    return active.ended();
                }
                continue;
            }
            Some(UpdateOneof::Account(account)) => Some(MonitorEvent::Account {
                generation: active.generation,
                update: account,
            }),
            Some(UpdateOneof::Slot(slot)) => {
                active.progress.observe(slot.slot, Instant::now());
                Some(MonitorEvent::Slot {
                    generation: active.generation,
                    live: active.is_live(),
                    slot: slot.slot,
                })
            }
            _ => None,
        };
        if let Some(event) = event {
            let slot = match &event {
                MonitorEvent::Account { update, .. } => update.slot,
                MonitorEvent::Slot { slot, .. } => *slot,
            };
            match sender.try_send(event) {
                Ok(()) => {
                    if let Ok(mut cursor) = replay_cursor.lock() {
                        let next = (*cursor).unwrap_or(0).max(slot);
                        *cursor = Some(next);
                        *last_slot = Some(next);
                    }
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    if !reconcile_needed.swap(true, Ordering::AcqRel) {
                        log::warn!(
                            "monitor event queue full; reconciliation required; replay_requested={replay_requested}"
                        );
                    }
                }
                Err(mpsc::error::TrySendError::Closed(_)) => return active.ended(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn reconnect_state_is_delivered_when_event_queue_is_full() {
        let (events, mut event_rx) = mpsc::channel(1);
        events
            .try_send(MonitorEvent::Slot {
                generation: 1,
                live: true,
                slot: 1,
            })
            .unwrap();
        let (connection, mut state) = watch::channel(ConnectionState::default());
        set_connection(&connection, 1, SubscriptionMode::Live);
        state.changed().await.unwrap();
        assert_eq!(
            *state.borrow_and_update(),
            ConnectionState {
                generation: 1,
                mode: SubscriptionMode::Live
            }
        );
        set_connection(&connection, 2, SubscriptionMode::Live);
        state.changed().await.unwrap();
        assert_eq!(
            *state.borrow_and_update(),
            ConnectionState {
                generation: 2,
                mode: SubscriptionMode::Live
            }
        );
        assert!(matches!(
            event_rx.try_recv(),
            Ok(MonitorEvent::Slot { slot: 1, .. })
        ));
    }
    #[test]
    fn status_diagnostics_extract_only_code() {
        let error = GeyserGrpcClientError::TonicStatus(tonic::Status::permission_denied(
            "secret token and endpoint",
        ));
        assert_eq!(
            grpc_status_code(&error),
            Some(tonic::Code::PermissionDenied)
        );
    }
    #[test]
    fn only_advancing_slots_extend_deadline() {
        let now = Instant::now();
        let mut progress = SlotProgress::new(Duration::from_secs(5), now);
        assert!(progress.observe(10, now + Duration::from_secs(1)));
        let deadline = progress.deadline;
        assert!(!progress.observe(10, now + Duration::from_secs(2)));
        assert!(!progress.observe(9, now + Duration::from_secs(3)));
        assert_eq!(progress.deadline, deadline);
        assert!(progress.observe(11, now + Duration::from_secs(4)));
        assert_eq!(progress.deadline, now + Duration::from_secs(9));
    }
    #[test]
    fn filters_are_confirmed_full_account_and_disjoint_statuses() {
        let req = subscription_request("config", Some(42));
        assert_eq!(req.commitment, Some(CommitmentLevel::Confirmed as i32));
        assert!(req.accounts_data_slice.is_empty());
        assert_eq!(req.from_slot, Some(42));
        let filter = &req.accounts["graduated"];
        assert_eq!(filter.owner, vec![PROGRAM_ID.to_string()]);
        assert_eq!(
            filter.filters,
            vec![
                memcmp(0, CURVE_STATE_DISCRIMINATOR.to_vec()),
                memcmp(CURVE_STATUS_OFFSET, vec![GRADUATED_STATUS_TAG])
            ]
        );
        assert_eq!(req.accounts["global_config"].account, vec!["config"]);
        assert_eq!(req.slots["confirmed"].filter_by_commitment, Some(true));
    }
}
