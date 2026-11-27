use crate::accounting::{self, AccountingError, Totals};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Seek, SeekFrom, Write},
    path::Path,
};
use thiserror::Error;

const SCHEMA: u32 = 1;
const DATA: &str = "funder-ledger.jsonl";
const LOCK: &str = "funder-ledger.lock";
#[derive(Debug, Error)]
pub enum LedgerError {
    #[error("ledger I/O: {0}")]
    Io(#[from] io::Error),
    #[error("ledger JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid ledger header")]
    Header,
    #[error("ledger has an incomplete trailing record")]
    Incomplete,
    #[error("ledger identity mismatch")]
    Identity,
    #[error("invalid journal transition")]
    Transition,
    #[error("non-contiguous journal sequence")]
    Sequence,
    #[error("state path is not a directory")]
    NotDirectory,
    #[error("writer lock unavailable: {0}")]
    Lock(#[source] std::fs::TryLockError),
    #[error("accounting: {0}")]
    Accounting(#[from] AccountingError),
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Fund,
    Claim,
}
impl std::fmt::Display for Operation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Fund => "fund",
            Self::Claim => "claim",
        })
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Attempt {
    pub operation: Operation,
    pub mint: String,
    pub curve: String,
    pub signature: String,
    pub genesis_hash: String,
    pub payer: String,
    pub blockhash: String,
    pub last_valid_block_height: u64,
    pub signed_bytes: Vec<u8>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Settlement {
    pub signature: String,
    pub slot: u64,
    pub success: bool,
    pub fee_lamports: u64,
    pub payer_pre: u64,
    pub payer_post: u64,
    #[serde(with = "i128_string")]
    pub delta_lamports: i128,
    pub curve_pre: Option<u64>,
    pub curve_post: Option<u64>,
    pub evidence: String,
}

mod i128_string {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};
    pub fn serialize<S: Serializer>(value: &i128, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&value.to_string())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i128, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(D::Error::custom)
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Record {
    Header {
        schema: u32,
        genesis_hash: String,
        payer: String,
    },
    Attempt {
        attempt: Attempt,
    },
    SendIntent {
        signature: String,
    },
    NeverSubmitted {
        signature: String,
    },
    ExpiredUnresolved {
        signature: String,
        finalized_height: u64,
    },
    Finalized {
        settlement: Settlement,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Line {
    sequence: u64,
    #[serde(flatten)]
    record: Record,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FundedRecord {
    pub mint: String,
    pub curve: String,
    pub signature: String,
    pub slot: u64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingAttempt {
    pub signature: String,
    pub operation: Operation,
    pub curve: String,
    pub status: PendingAttemptStatus,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingAttemptStatus {
    Pending,
    ExpiredUnresolved,
}
impl std::fmt::Display for PendingAttemptStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Pending => "pending",
            Self::ExpiredUnresolved => "expired_unresolved",
        })
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Summary {
    pub funded_count: u64,
    pub successful_claim_count: u64,
    pub claim_delta_lamports: i128,
    pub pending: Vec<PendingAttempt>,
}
#[derive(Debug, Default, Clone)]
pub struct Replay {
    pub genesis_hash: String,
    pub payer: String,
    pub last_sequence: u64,
    pub attempts: BTreeMap<String, Attempt>,
    pub send_intents: BTreeSet<String>,
    pub never_submitted: BTreeSet<String>,
    pub expired_unresolved: BTreeMap<String, u64>,
    pub settlements: BTreeMap<String, Settlement>,
    pub funded: BTreeMap<String, FundedRecord>,
    pub totals: Totals,
    funding_spent_lamports: u64,
}
impl Replay {
    pub fn successful_funding_spent_lamports(&self) -> u64 {
        self.funding_spent_lamports
    }

    pub fn unresolved_attempts(&self) -> impl Iterator<Item = &Attempt> {
        self.attempts.values().filter(|a| {
            !self.settlements.contains_key(&a.signature)
                && !self.never_submitted.contains(&a.signature)
        })
    }
    pub fn funded_items(&self) -> impl Iterator<Item = &FundedRecord> {
        self.funded.values()
    }
    pub fn attempts_for_curve(&self, c: &str) -> impl Iterator<Item = &Attempt> {
        self.attempts.values().filter(move |a| a.curve == c)
    }
    pub fn claim_attempted_curves(&self) -> impl Iterator<Item = &str> {
        self.attempts
            .values()
            .filter(|a| a.operation == Operation::Claim)
            .map(|a| a.curve.as_str())
    }
    fn apply(&mut self, l: Line) -> Result<(), LedgerError> {
        if l.sequence
            != self
                .last_sequence
                .checked_add(1)
                .ok_or(LedgerError::Sequence)?
        {
            return Err(LedgerError::Sequence);
        }
        match l.record {
            Record::Header {
                schema,
                genesis_hash,
                payer,
            } if l.sequence == 1
                && schema == SCHEMA
                && !genesis_hash.is_empty()
                && !payer.is_empty() =>
            {
                self.genesis_hash = genesis_hash;
                self.payer = payer
            }
            Record::Header { .. } => return Err(LedgerError::Header),
            Record::Attempt { attempt } => {
                if let Some(old) = self.attempts.get(&attempt.signature) {
                    if old != &attempt {
                        return Err(LedgerError::Transition);
                    }
                    self.last_sequence = l.sequence;
                    return Ok(());
                }
                if attempt.genesis_hash != self.genesis_hash
                    || attempt.payer != self.payer
                    || attempt.signature.is_empty()
                    || attempt.curve.is_empty()
                    || attempt.mint.is_empty()
                    || attempt.signed_bytes.is_empty()
                {
                    return Err(LedgerError::Transition);
                }
                if self.attempts.values().any(|prior| {
                    prior.operation == attempt.operation
                        && prior.curve == attempt.curve
                        && !self.settlements.contains_key(&prior.signature)
                        && !self.never_submitted.contains(&prior.signature)
                }) {
                    return Err(LedgerError::Transition);
                }
                if attempt.operation == Operation::Claim
                    && !self.funded.contains_key(&attempt.curve)
                {
                    return Err(LedgerError::Transition);
                }
                if attempt.operation == Operation::Fund && self.funded.contains_key(&attempt.curve)
                {
                    return Err(LedgerError::Transition);
                }
                self.attempts.insert(attempt.signature.clone(), attempt);
            }
            Record::SendIntent { signature } => {
                if !self.attempts.contains_key(&signature)
                    || self.send_intents.contains(&signature)
                    || self.settlements.contains_key(&signature)
                    || self.expired_unresolved.contains_key(&signature)
                {
                    return Err(LedgerError::Transition);
                }
                self.send_intents.insert(signature);
            }
            Record::NeverSubmitted { signature } => {
                if !self.attempts.contains_key(&signature)
                    || self.send_intents.contains(&signature)
                    || self.settlements.contains_key(&signature)
                {
                    return Err(LedgerError::Transition);
                }
                self.never_submitted.insert(signature);
            }
            Record::ExpiredUnresolved {
                signature,
                finalized_height,
            } => {
                if !self.attempts.contains_key(&signature)
                    || self.settlements.contains_key(&signature)
                    || self.never_submitted.contains(&signature)
                    || self.expired_unresolved.contains_key(&signature)
                {
                    return Err(LedgerError::Transition);
                }
                self.expired_unresolved.insert(signature, finalized_height);
            }
            Record::Finalized { settlement } => {
                let a = self
                    .attempts
                    .get(&settlement.signature)
                    .ok_or(LedgerError::Transition)?;
                if !self.send_intents.contains(&settlement.signature)
                    || settlement.evidence.is_empty()
                    || settlement.delta_lamports
                        != accounting::payer_delta(
                            &[settlement.payer_pre],
                            &[settlement.payer_post],
                            0,
                        )?
                {
                    return Err(LedgerError::Transition);
                }
                if a.operation == Operation::Fund
                    && (settlement.curve_pre.is_none() || settlement.curve_post.is_none())
                {
                    return Err(LedgerError::Transition);
                }
                if a.operation == Operation::Fund
                    && settlement.success
                    && settlement
                        .curve_post
                        .zip(settlement.curve_pre)
                        .is_some_and(|(after, before)| after < before)
                {
                    return Err(LedgerError::Transition);
                }
                if let Some(prev) = self.settlements.get(&settlement.signature) {
                    if prev != &settlement {
                        return Err(LedgerError::Transition);
                    }
                } else {
                    if a.operation == Operation::Fund
                        && settlement.success
                        && settlement.curve_post > settlement.curve_pre
                    {
                        self.funding_spent_lamports = self.funding_spent_lamports.saturating_add(
                            settlement.payer_pre.saturating_sub(settlement.payer_post),
                        );
                        self.funded.insert(
                            a.curve.clone(),
                            FundedRecord {
                                mint: a.mint.clone(),
                                curve: a.curve.clone(),
                                signature: a.signature.clone(),
                                slot: settlement.slot,
                            },
                        );
                    }
                    if a.operation == Operation::Claim && settlement.success {
                        if !self.funded.contains_key(&a.curve) {
                            return Err(LedgerError::Transition);
                        }
                        self.totals.add_claim(settlement.delta_lamports)?
                    }
                    self.settlements
                        .insert(settlement.signature.clone(), settlement);
                }
            }
        }
        self.last_sequence = l.sequence;
        Ok(())
    }
}
fn replay_file(f: &mut File) -> Result<(Replay, u64, Vec<u8>), LedgerError> {
    f.seek(SeekFrom::Start(0))?;
    let mut r = Replay::default();
    let mut reader = BufReader::new(f);
    let mut offset = 0;
    loop {
        let mut bytes = Vec::new();
        if reader.read_until(b'\n', &mut bytes)? == 0 {
            return Ok((r, offset, vec![]));
        }
        if bytes.last() != Some(&b'\n') {
            return Ok((r, offset, bytes));
        }
        let l: Line = serde_json::from_slice(&bytes)?;
        r.apply(l)?;
        offset += bytes.len() as u64
    }
}
fn acquire(dir: &Path) -> Result<File, LedgerError> {
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(LOCK))?;
    f.try_lock().map_err(LedgerError::Lock)?;
    Ok(f)
}
pub fn read_summary(dir: &Path) -> Result<Summary, LedgerError> {
    let mut f = File::open(dir.join(DATA))?;
    let (r, _, _) = replay_file(&mut f)?;
    if r.last_sequence == 0 {
        return Err(LedgerError::Header);
    }
    let pending = r
        .unresolved_attempts()
        .map(|a| PendingAttempt {
            signature: a.signature.clone(),
            operation: a.operation,
            curve: a.curve.clone(),
            status: if r.expired_unresolved.contains_key(&a.signature) {
                PendingAttemptStatus::ExpiredUnresolved
            } else {
                PendingAttemptStatus::Pending
            },
        })
        .collect();
    Ok(Summary {
        funded_count: r.funded.len() as u64,
        successful_claim_count: r.totals.successful_claim_count,
        claim_delta_lamports: r.totals.claim_delta_lamports,
        pending,
    })
}
/// Read finalized funding spend without opening the writer lock or repairing the ledger.
/// A missing ledger is a new ledger and therefore has no recorded spend.
pub fn read_funding_spent(dir: &Path, genesis: &str, payer: &str) -> Result<u64, LedgerError> {
    let mut file = match File::open(dir.join(DATA)) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    let (replay, _, tail) = replay_file(&mut file)?;
    if replay.last_sequence == 0 {
        return Err(LedgerError::Header);
    }
    if !tail.is_empty() {
        return Err(LedgerError::Incomplete);
    }
    if replay.genesis_hash != genesis || replay.payer != payer {
        return Err(LedgerError::Identity);
    }
    Ok(replay.successful_funding_spent_lamports())
}
pub fn reset(dir: &Path) -> Result<bool, LedgerError> {
    match fs::metadata(dir) {
        Ok(m) if m.is_dir() => {}
        Ok(_) => return Err(LedgerError::NotDirectory),
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e.into()),
    }
    let _guard = acquire(dir)?;
    match fs::remove_file(dir.join(DATA)) {
        Ok(()) => {
            File::open(dir)?.sync_all()?;
            Ok(true)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}
pub struct Ledger {
    file: File,
    _lock: File,
    pub replay: Replay,
    poisoned: bool,
    dir: std::path::PathBuf,
}
impl Ledger {
    pub fn open(dir: &Path, genesis: &str, payer: &str) -> Result<Self, LedgerError> {
        fs::create_dir_all(dir)?;
        let guard = acquire(dir)?;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(DATA))?;
        let (replay, offset, tail) = replay_file(&mut file)?;
        if replay.last_sequence > 0 && (replay.genesis_hash != genesis || replay.payer != payer) {
            return Err(LedgerError::Identity);
        }
        if !tail.is_empty() {
            let mut i = 0;
            loop {
                let p = dir.join(format!("funder-ledger.corrupt-tail.{i}"));
                match OpenOptions::new().write(true).create_new(true).open(&p) {
                    Ok(mut b) => {
                        b.write_all(&tail)?;
                        b.sync_all()?;
                        File::open(dir)?.sync_all()?;
                        break;
                    }
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => i += 1,
                    Err(e) => return Err(e.into()),
                }
            }
            file.set_len(offset)?;
            file.sync_all()?
        }
        file.seek(SeekFrom::End(0))?;
        let mut out = Self {
            file,
            _lock: guard,
            replay: Replay::default(),
            poisoned: false,
            dir: dir.into(),
        };
        if replay.last_sequence == 0 {
            out.append(Record::Header {
                schema: SCHEMA,
                genesis_hash: genesis.into(),
                payer: payer.into(),
            })?
        } else {
            out.replay = replay
        }
        Ok(out)
    }
    pub fn append(&mut self, record: Record) -> Result<(), LedgerError> {
        if self.poisoned {
            return Err(LedgerError::Transition);
        }
        let l = Line {
            sequence: self
                .replay
                .last_sequence
                .checked_add(1)
                .ok_or(LedgerError::Sequence)?,
            record,
        };
        let mut next = self.replay.clone();
        next.apply(l.clone())?;
        let mut bytes = serde_json::to_vec(&l)?;
        bytes.push(b'\n');
        self.poisoned = true;
        self.file.write_all(&bytes)?;
        self.file.sync_all()?;
        File::open(&self.dir)?.sync_all()?;
        self.replay = next;
        self.poisoned = false;
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn durable_identity_funding_and_claim_delta() {
        let d = std::env::temp_dir().join(format!("funder-ledger-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let mut l = Ledger::open(&d, "gen", "pay").unwrap();
        let a = Attempt {
            operation: Operation::Fund,
            mint: "m".into(),
            curve: "c".into(),
            signature: "s".into(),
            genesis_hash: "gen".into(),
            payer: "pay".into(),
            blockhash: "b".into(),
            last_valid_block_height: 4,
            signed_bytes: vec![1],
        };
        l.append(Record::Attempt { attempt: a }).unwrap();
        l.append(Record::SendIntent {
            signature: "s".into(),
        })
        .unwrap();
        l.append(Record::Finalized {
            settlement: Settlement {
                signature: "s".into(),
                slot: 1,
                success: true,
                fee_lamports: 2,
                payer_pre: 10,
                payer_post: 8,
                delta_lamports: -2,
                curve_pre: Some(0),
                curve_post: Some(9),
                evidence: "verified".into(),
            },
        })
        .unwrap();
        assert_eq!(l.replay.funded.len(), 1);
        let claim = Attempt {
            operation: Operation::Claim,
            mint: "m".into(),
            curve: "c".into(),
            signature: "claim".into(),
            genesis_hash: "gen".into(),
            payer: "pay".into(),
            blockhash: "b2".into(),
            last_valid_block_height: 5,
            signed_bytes: vec![2],
        };
        l.append(Record::Attempt { attempt: claim }).unwrap();
        l.append(Record::SendIntent {
            signature: "claim".into(),
        })
        .unwrap();
        let claim_result = Record::Finalized {
            settlement: Settlement {
                signature: "claim".into(),
                slot: 2,
                success: true,
                fee_lamports: 1,
                payer_pre: 8,
                payer_post: 7,
                delta_lamports: -1,
                curve_pre: None,
                curve_post: None,
                evidence: "verified".into(),
            },
        };
        l.append(claim_result.clone()).unwrap();
        l.append(claim_result).unwrap();
        assert_eq!(l.replay.totals.successful_claim_count, 1);
        assert_eq!(l.replay.totals.claim_delta_lamports, -1);
        drop(l);
        match Ledger::open(&d, "wrong", "pay") {
            Err(LedgerError::Identity) => {}
            Err(error) => panic!("unexpected reopen error: {error:?}"),
            Ok(_) => panic!("wrong journal identity was accepted"),
        }
        let _ = fs::remove_dir_all(d);
    }

    #[test]
    fn finalized_funding_without_curve_effect_is_terminal_but_retryable() {
        let d = std::env::temp_dir().join(format!("funder-no-effect-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let mut l = Ledger::open(&d, "gen", "pay").unwrap();
        let attempt = |signature: &str| Attempt {
            operation: Operation::Fund,
            mint: "mint".into(),
            curve: "curve".into(),
            signature: signature.into(),
            genesis_hash: "gen".into(),
            payer: "pay".into(),
            blockhash: "hash".into(),
            last_valid_block_height: 10,
            signed_bytes: vec![1],
        };
        l.append(Record::Attempt {
            attempt: attempt("first"),
        })
        .unwrap();
        l.append(Record::SendIntent {
            signature: "first".into(),
        })
        .unwrap();
        l.append(Record::Finalized {
            settlement: Settlement {
                signature: "first".into(),
                slot: 1,
                success: true,
                fee_lamports: 2,
                payer_pre: 10,
                payer_post: 8,
                delta_lamports: -2,
                curve_pre: Some(50),
                curve_post: Some(50),
                evidence: "complete".into(),
            },
        })
        .unwrap();
        assert!(l.replay.funded_items().next().is_none());
        l.append(Record::Attempt {
            attempt: attempt("retry"),
        })
        .unwrap();
        assert_eq!(l.replay.unresolved_attempts().count(), 1);
        drop(l);
        let _ = fs::remove_dir_all(d);
    }
}
