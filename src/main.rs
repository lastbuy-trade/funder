use borsh::BorshDeserialize;
use clap::Parser;
use funder::{
    config::{Cli, Command, Config, LocalOptions, Options},
    ledger,
};
use solana_signer::Signer;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::{fs::OpenOptions, io::Write, path::Path, process::ExitCode, time::Duration};

const CHECK_TIMEOUT: Duration = Duration::from_secs(10);
#[cfg(unix)]
const PRIVATE_FILE_MODE: u32 = 0o600;
const LAMPORTS_PER_SOL: u128 = 1_000_000_000;

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    match Cli::parse().command {
        Command::Init => init_config(),
        Command::Profit(options) => profit(options),
        Command::ResetLedger(options) => reset_ledger(options),
        Command::Check(options) => check(options).await,
        Command::Run(options) => {
            let config = Config::load(&options.config, options.log.as_deref())?;
            init_logger(&config)?;
            funder::runtime::run(config).await?;
            Ok(())
        }
        Command::ClaimRewards(options) => {
            let config = Config::load_claim(&options.config, options.log.as_deref())?;
            init_logger(&config)?;
            let summary = funder::runtime::claim_rewards(config).await?;
            println!(
                "Claimed: {}; deferred: {}; failed: {}",
                summary.claimed, summary.deferred, summary.failed
            );
            if summary.failed > 0 {
                return Err("one or more reward claims failed".into());
            }
            Ok(())
        }
    }
}

fn init_logger(config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    let mut logger = env_logger::Builder::new();
    logger.parse_filters(&config.log);
    if config.log_format == funder::config::LogFormat::Json {
        logger.format(|buf, record| {
            writeln!(
                buf,
                "{}",
                serde_json::json!({
                    "level": record.level().to_string(),
                    "message": record.args().to_string()
                })
            )
        });
    }
    logger.try_init()?;
    Ok(())
}

fn profit(options: LocalOptions) -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load_local(&options.config)?;
    let report = match ledger::read_summary(&config.state_dir) {
        Ok(report) => report,
        Err(ledger::LedgerError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            ledger::Summary::default()
        }
        Err(error) => return Err(error.into()),
    };
    println!("Successful claims: {}", report.successful_claim_count);
    println!(
        "Claim net: {} SOL ({} lamports)",
        format_sol(report.claim_delta_lamports),
        report.claim_delta_lamports
    );
    println!("Funded curves: {}", report.funded_count);
    println!("Unresolved attempts: {}", report.pending.len());
    for pending in report.pending {
        println!(
            "{} {:?} {} {}",
            pending.signature, pending.operation, pending.curve, pending.status
        );
    }
    Ok(())
}

fn reset_ledger(options: LocalOptions) -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load_local(&options.config)?;
    if ledger::reset(&config.state_dir)? {
        println!(
            "Removed active funder ledger at {}. The next run will initialize a fresh ledger.",
            config.state_dir.join("funder-ledger.jsonl").display()
        );
    } else {
        println!(
            "No active funder ledger at {}; nothing was removed.",
            config.state_dir.join("funder-ledger.jsonl").display()
        );
    }
    Ok(())
}

async fn check(options: Options) -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load(&options.config, options.log.as_deref())?;
    let payer =
        solana_keypair::read_keypair_file(&config.keypair_path).map_err(|_| CheckError::Keypair)?;
    let rpc = solana_rpc_client::nonblocking::rpc_client::RpcClient::new_with_commitment(
        config.rpc_url.clone(),
        solana_commitment_config::CommitmentConfig::confirmed(),
    );
    let genesis = tokio::time::timeout(CHECK_TIMEOUT, rpc.get_genesis_hash())
        .await
        .map_err(|_| CheckError::Rpc)?
        .map_err(|_| CheckError::Rpc)?;
    let program = tokio::time::timeout(CHECK_TIMEOUT, rpc.get_account(&lastbuy_sdk::PROGRAM_ID))
        .await
        .map_err(|_| CheckError::Program)?
        .map_err(|_| CheckError::Program)?;
    if !program.executable {
        return Err(CheckError::Program.into());
    }
    let global_address = lastbuy_sdk::pda::derive_global_config().0;
    let account = tokio::time::timeout(CHECK_TIMEOUT, rpc.get_account(&global_address))
        .await
        .map_err(|_| CheckError::Global)?
        .map_err(|_| CheckError::Global)?;
    if account.owner != lastbuy_sdk::PROGRAM_ID {
        return Err(CheckError::Global.into());
    }
    let (discriminator, config_data) = account
        .data
        .split_at_checked(lastbuy_sdk::ANCHOR_DISCRIMINATOR_SIZE)
        .ok_or(CheckError::Global)?;
    if discriminator != lastbuy_sdk::bonding_curve::GLOBAL_CONFIG_DISCRIMINATOR {
        return Err(CheckError::Global.into());
    }
    let global = lastbuy_sdk::bonding_curve::GlobalConfig::try_from_slice(config_data)
        .map_err(|_| CheckError::Global)?;

    let budget_result = check_funding_budget(&config, &rpc, &payer, &genesis, &global).await;
    println!("RPC genesis: {genesis}; payer: {}", payer.pubkey());
    let builder =
        yellowstone_grpc_client::GeyserGrpcClient::build_from_shared(config.grpc_url.clone())
            .and_then(|b| {
                if let Some(token) = config.grpc_x_token.clone() {
                    b.x_token(Some(token))
                } else {
                    Ok(b)
                }
            })
            .and_then(|b| {
                b.tls_config(yellowstone_grpc_client::ClientTlsConfig::new().with_enabled_roots())
            });
    let grpc_result = match builder {
        Ok(builder) => match tokio::time::timeout(CHECK_TIMEOUT, builder.connect()).await {
            Ok(Ok(_)) => Ok(()),
            _ => Err(CheckError::Grpc),
        },
        Err(_) => Err(CheckError::Grpc),
    };
    match (budget_result, grpc_result) {
        (Ok(()), Ok(())) => {
            println!("Yellowstone gRPC connection checked.");
            println!(
                "RPC program, GlobalConfig owner, gRPC, and funding budget checked; no state was changed."
            );
            Ok(())
        }
        (Err(error), Ok(())) => {
            println!("Yellowstone gRPC connection checked.");
            Err(error.into())
        }
        (Ok(()), Err(error)) => Err(error.into()),
        (Err(budget), Err(grpc)) => Err(format!("{budget}; {grpc}").into()),
    }
}

async fn check_funding_budget(
    config: &Config,
    rpc: &solana_rpc_client::nonblocking::rpc_client::RpcClient,
    payer: &solana_keypair::Keypair,
    genesis: &solana_hash::Hash,
    global: &lastbuy_sdk::bonding_curve::GlobalConfig,
) -> Result<(), CheckError> {
    let spent = ledger::read_funding_spent(
        &config.state_dir,
        &genesis.to_string(),
        &payer.pubkey().to_string(),
    )
    .map_err(|error| {
        CheckError::Budget(format!(
            "readiness is unknown; limit {} lamports, spend and remaining unknown, estimated next funding not checked; ledger diagnostic: {error}",
            config.funding_budget_lamports
        ))
    })?;
    let quote = tokio::time::timeout(
        CHECK_TIMEOUT,
        funder::runtime::estimate_funding_cost(config, rpc, payer.pubkey(), global),
    )
    .await;
    let (next_cost, quote_issue) = match quote {
        Ok(Ok(cost)) => (Some(cost), None),
        Ok(Err(error)) => (None, Some(format!("RPC quote diagnostic: {error}"))),
        Err(_) => (None, Some("RPC quote timed out".to_owned())),
    };
    let budget = funder::funding_budget::FundingBudget {
        limit_lamports: config.funding_budget_lamports,
        spent_lamports: spent,
    };
    let remaining = budget.remaining();
    let next = next_cost.map_or_else(|| "unknown".to_owned(), |cost| format!("{cost} lamports"));
    let (readiness, result) = if budget.cannot_afford(next_cost) {
        (
            "insufficient",
            Err(CheckError::Budget(
                "configured funding budget cannot cover one further funding transaction".into(),
            )),
        )
    } else if next_cost.is_none() {
        (
            "unknown",
            Err(CheckError::Budget(
                "funding budget readiness is unknown".into(),
            )),
        )
    } else {
        ("ready", Ok(()))
    };
    println!(
        "Funding budget: limit {} lamports; finalized spend {} lamports; remaining {} lamports; estimated next funding {}; readiness: {}{}.",
        config.funding_budget_lamports,
        spent,
        remaining,
        next,
        readiness,
        quote_issue.map_or_else(String::new, |issue| format!(" ({issue})")),
    );
    result
}

fn init_config() -> Result<(), Box<dyn std::error::Error>> {
    create_if_missing(
        Path::new("funder.toml"),
        include_bytes!("../funder.example.toml"),
        false,
    )?;
    create_if_missing(
        Path::new("funder.secrets.toml"),
        include_bytes!("../funder.secrets.example.toml"),
        true,
    )?;
    println!(
        "Created funder configuration templates if missing. Edit funder.secrets.toml, then run `funder check`."
    );
    Ok(())
}
fn create_if_missing(path: &Path, contents: &[u8], private: bool) -> std::io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    if private {
        options.mode(PRIVATE_FILE_MODE);
    }
    match options.open(path) {
        Ok(mut file) => file.write_all(contents),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(e),
    }
}
#[derive(Debug, thiserror::Error)]
enum CheckError {
    #[error("could not read the configured Solana keypair")]
    Keypair,
    #[error("RPC connection or genesis lookup failed")]
    Rpc,
    #[error("LastBuy executable program was not found on RPC")]
    Program,
    #[error("LastBuy GlobalConfig was not found or has the wrong owner")]
    Global,
    #[error("Yellowstone gRPC connection failed")]
    Grpc,
    #[error("funding budget check failed: {0}")]
    Budget(String),
}
fn format_sol(lamports: i128) -> String {
    let amount = lamports.unsigned_abs();
    format!(
        "{}{}.{:09}",
        if lamports < 0 { "-" } else { "" },
        amount / LAMPORTS_PER_SOL,
        amount % LAMPORTS_PER_SOL
    )
}
