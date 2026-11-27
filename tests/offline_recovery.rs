use funder::{
    ledger::{Attempt, Ledger, Operation, Record},
    submission::{self, RecoveryResult},
    transaction::{ResourcePolicy, sign_v1},
};
use lastbuy_sdk::instructions::{FundMigrationInstruction, FundMigrationInstructionCtx};
use serde_json::{Value, json};
use solana_keypair::{Keypair, Signer};
use solana_rpc_client::{
    api::{client_error::Result as RpcResult, request::RpcRequest},
    nonblocking::rpc_client::RpcClient,
    rpc_client::RpcClientConfig,
    rpc_sender::{RpcSender, RpcTransportStats},
};
use solana_transaction::versioned::VersionedTransaction;
use solana_transaction_status_client_types::{
    EncodedConfirmedTransactionWithStatusMeta, EncodedTransaction,
    EncodedTransactionWithStatusMeta, TransactionBinaryEncoding,
};
use std::{
    future::Future,
    pin::Pin,
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

#[derive(Clone)]
struct State {
    genesis: String,
    status: Arc<Mutex<Value>>,
    transaction: Arc<Mutex<Value>>,
    finalized_height: Arc<AtomicU64>,
    sent: Arc<Mutex<Vec<Value>>>,
    signature: String,
}

struct FakeSender(State);

impl RpcSender for FakeSender {
    fn send<'life0, 'async_trait>(
        &'life0 self,
        request: RpcRequest,
        params: Value,
    ) -> Pin<Box<dyn Future<Output = RpcResult<Value>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let value = match request {
                RpcRequest::GetGenesisHash => json!(self.0.genesis),
                RpcRequest::GetSignatureStatuses => json!({
                    "context": {"slot": 20, "apiVersion": null},
                    "value": [self.0.status.lock().unwrap().clone()]
                }),
                RpcRequest::GetTransaction => self.0.transaction.lock().unwrap().clone(),
                RpcRequest::GetEpochInfo => json!({
                    "epoch": 0, "slotIndex": 0, "slotsInEpoch": 32,
                    "absoluteSlot": 20,
                    "blockHeight": self.0.finalized_height.load(Ordering::Relaxed),
                    "transactionCount": null
                }),
                RpcRequest::GetBlockHeight => json!(5),
                RpcRequest::SendTransaction => {
                    self.0.sent.lock().unwrap().push(params);
                    json!(self.0.signature)
                }
                other => panic!("unexpected offline RPC request: {other:?}"),
            };
            Ok(value)
        })
    }

    fn get_transport_stats(&self) -> RpcTransportStats {
        RpcTransportStats::default()
    }

    fn url(&self) -> String {
        "offline-fake".into()
    }
}

fn client(state: State) -> RpcClient {
    RpcClient::new_sender(FakeSender(state), RpcClientConfig::default())
}

fn fixture() -> (Attempt, VersionedTransaction) {
    let payer = Keypair::new();
    let mint = solana_pubkey::Pubkey::new_unique();
    let curve = lastbuy_sdk::pda::derive_curve(&mint).0;
    let blockhash = solana_hash::Hash::new_unique();
    let ix = FundMigrationInstruction::new(FundMigrationInstructionCtx {
        user: payer.pubkey(),
        mint,
    });
    let tx = sign_v1(
        &[ix],
        &payer,
        blockhash,
        ResourcePolicy {
            compute_unit_limit: 300_000,
            loaded_accounts_data_size_limit: 1_000_000,
            priority_fee_lamports: 5,
            max_priority_fee_lamports: 10,
            max_transaction_size_bytes: 1232,
        },
    )
    .unwrap();
    let attempt = Attempt {
        operation: Operation::Fund,
        mint: mint.to_string(),
        curve: curve.to_string(),
        signature: tx.signatures[0].to_string(),
        genesis_hash: solana_hash::Hash::new_unique().to_string(),
        payer: payer.pubkey().to_string(),
        blockhash: blockhash.to_string(),
        last_valid_block_height: 10,
        signed_bytes: wincode::serialize(&tx).unwrap(),
    };
    (attempt, tx)
}

fn state(attempt: &Attempt, finalized_height: u64) -> State {
    State {
        genesis: attempt.genesis_hash.clone(),
        status: Arc::new(Mutex::new(Value::Null)),
        transaction: Arc::new(Mutex::new(Value::Null)),
        finalized_height: Arc::new(AtomicU64::new(finalized_height)),
        sent: Arc::new(Mutex::new(Vec::new())),
        signature: attempt.signature.clone(),
    }
}

fn ledger(dir: &std::path::Path, attempt: &Attempt) -> Ledger {
    let mut ledger = Ledger::open(dir, &attempt.genesis_hash, &attempt.payer).unwrap();
    ledger
        .append(Record::Attempt {
            attempt: attempt.clone(),
        })
        .unwrap();
    submission::persist_send_intent(&mut ledger, &attempt.signature).unwrap();
    ledger
}

fn encode_base64(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let a = chunk[0];
        let b = *chunk.get(1).unwrap_or(&0);
        let c = *chunk.get(2).unwrap_or(&0);
        out.push(TABLE[(a >> 2) as usize] as char);
        out.push(TABLE[(((a & 3) << 4) | (b >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(((b & 15) << 2) | (c >> 6)) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(c & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn complete_meta(tx: &VersionedTransaction, attempt: &Attempt, curve_after: u64) -> Value {
    let keys = tx.message.static_account_keys();
    let payer = solana_pubkey::Pubkey::from_str(&attempt.payer).unwrap();
    let curve = solana_pubkey::Pubkey::from_str(&attempt.curve).unwrap();
    let mut pre = vec![1000u64; keys.len()];
    let mut post = pre.clone();
    let payer_index = keys.iter().position(|key| *key == payer).unwrap();
    pre[payer_index] = 100_000;
    post[payer_index] = 90_000;
    let curve_index = keys.iter().position(|key| *key == curve).unwrap();
    pre[curve_index] = 50;
    post[curve_index] = curve_after;
    json!({
        "err": null, "status": {"Ok": null}, "fee": 5000,
        "preBalances": pre, "postBalances": post,
        "innerInstructions": null, "logMessages": null,
        "preTokenBalances": null, "postTokenBalances": null,
        "rewards": null, "loadedAddresses": null, "returnData": null,
        "computeUnitsConsumed": 100000, "costUnits": null
    })
}

fn get_transaction(
    _attempt: &Attempt,
    tx: &VersionedTransaction,
    meta: Option<Value>,
    slot: u64,
) -> Value {
    let bytes = wincode::serialize(tx).unwrap();
    serde_json::to_value(EncodedConfirmedTransactionWithStatusMeta {
        slot,
        transaction: EncodedTransactionWithStatusMeta {
            transaction: EncodedTransaction::Binary(
                encode_base64(&bytes),
                TransactionBinaryEncoding::Base64,
            ),
            meta: meta.map(|value| serde_json::from_value(value).unwrap()),
            version: None,
        },
        block_time: None,
        transaction_index: None,
    })
    .unwrap()
}

fn status(confirmation: &str, slot: u64) -> Value {
    json!({
        "slot": slot, "confirmations": null, "status": {"Ok": null},
        "err": null, "confirmationStatus": confirmation
    })
}

fn temp_state(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("funder-recovery-{label}-{}", std::process::id()))
}

#[tokio::test]
async fn recovery_resends_the_exact_signature_only_when_allowed_and_valid() {
    let (attempt, _) = fixture();
    let dir = temp_state("resend");
    let _ = std::fs::remove_dir_all(&dir);
    let mut journal = ledger(&dir, &attempt);
    let fake = state(&attempt, 2);
    let rpc = client(fake.clone());

    assert_eq!(
        submission::recover_attempt(
            &rpc,
            &mut journal,
            &attempt.signature,
            Duration::from_secs(1),
            false
        )
        .await
        .unwrap(),
        RecoveryResult::Pending
    );
    assert!(fake.sent.lock().unwrap().is_empty());
    assert_eq!(
        submission::recover_attempt(
            &rpc,
            &mut journal,
            &attempt.signature,
            Duration::from_secs(1),
            true
        )
        .await
        .unwrap(),
        RecoveryResult::Sent
    );
    let sends = fake.sent.lock().unwrap();
    assert_eq!(sends.len(), 1);
    assert_eq!(
        sends[0][0].as_str().unwrap(),
        encode_base64(&attempt.signed_bytes)
    );
    drop(sends);
    drop(journal);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn confirmed_status_and_missing_metadata_remain_pending_then_restart_settles() {
    let (attempt, tx) = fixture();
    let dir = temp_state("restart");
    let _ = std::fs::remove_dir_all(&dir);
    let mut journal = ledger(&dir, &attempt);
    let fake = state(&attempt, 2);
    *fake.status.lock().unwrap() = status("confirmed", 20);
    let rpc = client(fake.clone());
    assert_eq!(
        submission::recover_attempt(
            &rpc,
            &mut journal,
            &attempt.signature,
            Duration::from_secs(1),
            true
        )
        .await
        .unwrap(),
        RecoveryResult::Pending
    );
    assert!(fake.sent.lock().unwrap().is_empty());

    *fake.status.lock().unwrap() = status("finalized", 20);
    *fake.transaction.lock().unwrap() = get_transaction(&attempt, &tx, None, 20);
    assert_eq!(
        submission::recover_attempt(
            &rpc,
            &mut journal,
            &attempt.signature,
            Duration::from_secs(1),
            true
        )
        .await
        .unwrap(),
        RecoveryResult::Pending
    );
    assert_eq!(journal.replay.unresolved_attempts().count(), 1);
    drop(journal);

    let mut journal = Ledger::open(&dir, &attempt.genesis_hash, &attempt.payer).unwrap();
    *fake.transaction.lock().unwrap() =
        get_transaction(&attempt, &tx, Some(complete_meta(&tx, &attempt, 60)), 20);
    assert_eq!(
        submission::recover_attempt(
            &rpc,
            &mut journal,
            &attempt.signature,
            Duration::from_secs(1),
            false
        )
        .await
        .unwrap(),
        RecoveryResult::Settled
    );
    assert_eq!(journal.replay.funded_items().count(), 1);
    drop(journal);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn ambiguous_expiry_survives_restart_and_finalized_no_effect_does_not_fund() {
    let (attempt, tx) = fixture();
    let dir = temp_state("expiry");
    let _ = std::fs::remove_dir_all(&dir);
    let mut journal = ledger(&dir, &attempt);
    let fake = state(&attempt, 20);
    let rpc = client(fake.clone());
    assert_eq!(
        submission::recover_attempt(
            &rpc,
            &mut journal,
            &attempt.signature,
            Duration::from_secs(1),
            true
        )
        .await
        .unwrap(),
        RecoveryResult::ExpiredUnresolved
    );
    assert!(fake.sent.lock().unwrap().is_empty());
    assert!(
        journal
            .replay
            .expired_unresolved
            .contains_key(&attempt.signature)
    );
    drop(journal);

    let mut journal = Ledger::open(&dir, &attempt.genesis_hash, &attempt.payer).unwrap();
    *fake.transaction.lock().unwrap() =
        get_transaction(&attempt, &tx, Some(complete_meta(&tx, &attempt, 50)), 21);
    fake.finalized_height.store(1, Ordering::Relaxed); // A lagging endpoint cannot clear stored ambiguity.
    assert_eq!(
        submission::recover_attempt(
            &rpc,
            &mut journal,
            &attempt.signature,
            Duration::from_secs(1),
            true
        )
        .await
        .unwrap(),
        RecoveryResult::Settled
    );
    assert!(journal.replay.funded_items().next().is_none());
    drop(journal);
    let _ = std::fs::remove_dir_all(dir);
}
