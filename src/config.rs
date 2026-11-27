use serde::Deserialize;
use std::{
    env, fs,
    path::{Path, PathBuf},
    time::Duration,
};
use thiserror::Error;
use url::Url;

const MAX_DURATION_SECONDS: u64 = 31_536_000;

#[derive(Debug, clap::Parser)]
#[command(version, about = "LastBuy migration funder")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}
#[derive(Debug, clap::Subcommand)]
pub enum Command {
    #[command(about = "Run the migration funder")]
    Run(Options),
    #[command(about = "Check key, RPC, program, GlobalConfig, gRPC, and funding budget readiness")]
    Check(Options),
    #[command(about = "Claim rewards for funded curves")]
    ClaimRewards(Options),
    #[command(about = "Show realized claim profit and unresolved attempts")]
    Profit(LocalOptions),
    #[command(about = "Delete the active funder ledger and its accounting history")]
    ResetLedger(LocalOptions),
    #[command(about = "Create default configuration files")]
    Init,
}
#[derive(Debug, clap::Args)]
pub struct Options {
    #[arg(long, default_value = "funder.toml")]
    pub config: PathBuf,
    #[arg(long)]
    pub log: Option<String>,
}
#[derive(Debug, clap::Args)]
pub struct LocalOptions {
    #[arg(long, default_value = "funder.toml")]
    pub config: PathBuf,
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("cannot read configuration: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid configuration file syntax")]
    Toml,
    #[error("invalid configuration: {0} must be a valid HTTP(S) URL")]
    Url(&'static str),
    #[error("invalid configuration: {0} is not UTF-8")]
    Utf8(&'static str),
    #[error("invalid configuration: invalid {0}")]
    Number(&'static str),
    #[error(
        "invalid configuration: rpc_url is required; configure funder.secrets.toml or FUNDER_RPC_URL"
    )]
    MissingRpc,
    #[error(
        "invalid configuration: grpc_url is required; configure funder.secrets.toml or FUNDER_GRPC_URL"
    )]
    MissingGrpc,
    #[error("invalid configuration: {0} must be positive and no more than one year")]
    InvalidDuration(&'static str),
    #[error("invalid configuration: {0} must be positive")]
    InvalidLimit(&'static str),
    #[error(
        "invalid configuration: retry_initial_backoff_seconds exceeds retry_max_backoff_seconds"
    )]
    InvalidRetryRange,
    #[error("invalid configuration: priority fee exceeds configured cap")]
    PriorityFeeExceedsCap,
    #[error("invalid configuration: log_format must be text or json")]
    InvalidLogFormat,
    #[error("invalid advanced configuration file syntax")]
    AdvancedToml,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}
impl std::str::FromStr for LogFormat {
    type Err = ();
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "text" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            _ => Err(()),
        }
    }
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct AdvancedConfig {
    monitor_queue_capacity: Option<usize>,
    grpc_idle_timeout_seconds: Option<u64>,
    retry_initial_backoff_seconds: Option<u64>,
    retry_max_backoff_seconds: Option<u64>,
    replay_overlap: Option<u64>,
    compute_unit_limit: Option<u32>,
    loaded_accounts_data_size_limit: Option<u32>,
    confirmation_timeout_seconds: Option<u64>,
    attempt_backoff_seconds: Option<u64>,
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub rpc_url: String,
    pub grpc_url: String,
    pub keypair_path: PathBuf,
    pub state_dir: PathBuf,
    pub log: String,
    pub log_format: LogFormat,
    pub monitor_queue_capacity: usize,
    pub scan_interval_seconds: u64,
    pub grpc_idle_timeout_seconds: u64,
    pub retry_initial_backoff_seconds: u64,
    pub retry_max_backoff_seconds: u64,
    pub replay_overlap: u64,
    pub compute_unit_limit: u32,
    pub loaded_accounts_data_size_limit: u32,
    pub priority_fee_lamports: u64,
    pub max_priority_fee_lamports: u64,
    pub max_total_fee_lamports: u64,
    pub confirmation_timeout_seconds: u64,
    pub attempt_backoff_seconds: u64,
    pub max_transaction_attempts: usize,
    pub funding_budget_lamports: u64,
    #[serde(skip)]
    pub grpc_x_token: Option<String>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            rpc_url: String::new(),
            grpc_url: String::new(),
            keypair_path: "~/.config/solana/id.json".into(),
            state_dir: "~/.local/state/lastbuy-funder".into(),
            log: "info".into(),
            log_format: LogFormat::Text,
            monitor_queue_capacity: 1024,
            scan_interval_seconds: 300,
            grpc_idle_timeout_seconds: 30,
            retry_initial_backoff_seconds: 2,
            retry_max_backoff_seconds: 60,
            replay_overlap: 32,
            compute_unit_limit: 1_400_000,
            loaded_accounts_data_size_limit: 67_108_864,
            priority_fee_lamports: 1000,
            max_priority_fee_lamports: 10000,
            max_total_fee_lamports: 15_000,
            confirmation_timeout_seconds: 150,
            attempt_backoff_seconds: 10,
            max_transaction_attempts: 3,
            funding_budget_lamports: 0,
            grpc_x_token: None,
        }
    }
}
impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("rpc_url", &"[secret]")
            .field("grpc_url", &"[secret]")
            .field("keypair_path", &self.keypair_path)
            .field("state_dir", &self.state_dir)
            .field("log", &self.log)
            .field("log_format", &self.log_format)
            .field(
                "grpc_x_token",
                &self.grpc_x_token.as_ref().map(|_| "[secret]"),
            )
            .finish_non_exhaustive()
    }
}
impl Config {
    pub fn load(path: &Path, log_override: Option<&str>) -> Result<Self, ConfigError> {
        Self::load_for(path, log_override, false, true)
    }
    pub fn load_local(path: &Path) -> Result<Self, ConfigError> {
        Self::load_for(path, None, true, false)
    }
    pub fn load_claim(path: &Path, log_override: Option<&str>) -> Result<Self, ConfigError> {
        Self::load_for(path, log_override, false, false)
    }
    fn load_for(
        path: &Path,
        log_override: Option<&str>,
        local: bool,
        require_grpc: bool,
    ) -> Result<Self, ConfigError> {
        let contents = fs::read_to_string(path)?;
        let mut input: toml::Table = toml::from_str(&contents).map_err(|_| ConfigError::Toml)?;
        input.remove("max_transaction_size_bytes");
        let mut config: Self = toml::Value::Table(input)
            .try_into()
            .map_err(|_| ConfigError::Toml)?;
        if !local {
            load_advanced(path, &mut config)?;
        }
        env_path("FUNDER_STATE_DIR", &mut config.state_dir)?;
        env_string("FUNDER_LOG", &mut config.log)?;
        if let Some(value) = env::var_os("FUNDER_LOG_FORMAT") {
            let value = value
                .into_string()
                .map_err(|_| ConfigError::Utf8("FUNDER_LOG_FORMAT"))?;
            config.log_format = value.parse().map_err(|_| ConfigError::InvalidLogFormat)?;
        }
        if !local {
            let secrets_path = path.with_file_name("funder.secrets.toml");
            if secrets_path.exists() {
                #[derive(Deserialize, Default)]
                #[serde(default, deny_unknown_fields)]
                struct Secrets {
                    rpc_url: Option<String>,
                    grpc_url: Option<String>,
                    grpc_x_token: Option<String>,
                }
                let secrets_contents = fs::read_to_string(secrets_path)?;
                let s: Secrets =
                    toml::from_str(&secrets_contents).map_err(|_| ConfigError::Toml)?;
                if let Some(v) = s.rpc_url {
                    config.rpc_url = v;
                }
                if let Some(v) = s.grpc_url {
                    config.grpc_url = v;
                }
                config.grpc_x_token = s.grpc_x_token;
            }
            env_string("FUNDER_RPC_URL", &mut config.rpc_url)?;
            env_string("FUNDER_GRPC_URL", &mut config.grpc_url)?;
            env_path("FUNDER_KEYPAIR_PATH", &mut config.keypair_path)?;
            env_string(
                "FUNDER_GRPC_X_TOKEN",
                config.grpc_x_token.get_or_insert_with(String::new),
            )?;
            if config.grpc_x_token.as_deref() == Some("") {
                config.grpc_x_token = None;
            }
            env_number(
                "FUNDER_MONITOR_QUEUE_CAPACITY",
                &mut config.monitor_queue_capacity,
            )?;
            env_number(
                "FUNDER_SCAN_INTERVAL_SECONDS",
                &mut config.scan_interval_seconds,
            )?;
            env_number(
                "FUNDER_GRPC_IDLE_TIMEOUT_SECONDS",
                &mut config.grpc_idle_timeout_seconds,
            )?;
            env_number(
                "FUNDER_RETRY_INITIAL_BACKOFF_SECONDS",
                &mut config.retry_initial_backoff_seconds,
            )?;
            env_number(
                "FUNDER_RETRY_MAX_BACKOFF_SECONDS",
                &mut config.retry_max_backoff_seconds,
            )?;
            env_number("FUNDER_REPLAY_OVERLAP", &mut config.replay_overlap)?;
            env_number("FUNDER_COMPUTE_UNIT_LIMIT", &mut config.compute_unit_limit)?;
            env_number(
                "FUNDER_LOADED_ACCOUNTS_DATA_SIZE_LIMIT",
                &mut config.loaded_accounts_data_size_limit,
            )?;
            env_number(
                "FUNDER_PRIORITY_FEE_LAMPORTS",
                &mut config.priority_fee_lamports,
            )?;
            env_number(
                "FUNDER_MAX_PRIORITY_FEE_LAMPORTS",
                &mut config.max_priority_fee_lamports,
            )?;
            env_number(
                "FUNDER_MAX_TOTAL_FEE_LAMPORTS",
                &mut config.max_total_fee_lamports,
            )?;
            env_number(
                "FUNDER_CONFIRMATION_TIMEOUT_SECONDS",
                &mut config.confirmation_timeout_seconds,
            )?;
            env_number(
                "FUNDER_ATTEMPT_BACKOFF_SECONDS",
                &mut config.attempt_backoff_seconds,
            )?;
            env_number(
                "FUNDER_MAX_TRANSACTION_ATTEMPTS",
                &mut config.max_transaction_attempts,
            )?;
            env_number(
                "FUNDER_FUNDING_BUDGET_LAMPORTS",
                &mut config.funding_budget_lamports,
            )?;
        }
        if let Some(log) = log_override {
            config.log = log.into();
        }
        config.keypair_path = expand_home(&config.keypair_path);
        config.state_dir = expand_home(&config.state_dir);
        if !local {
            config.validate_online()?;
            if config.rpc_url.is_empty() {
                return Err(ConfigError::MissingRpc);
            }
            if require_grpc && config.grpc_url.is_empty() {
                return Err(ConfigError::MissingGrpc);
            }
            let mut services = vec![("rpc_url", &config.rpc_url)];
            if require_grpc {
                services.push(("grpc_url", &config.grpc_url));
            }
            for (name, value) in services {
                let parsed = Url::parse(value).map_err(|_| ConfigError::Url(name))?;
                if !matches!(parsed.scheme(), "http" | "https") || parsed.host().is_none() {
                    return Err(ConfigError::Url(name));
                }
            }
        }
        Ok(config)
    }
    pub fn scan_interval(&self) -> Duration {
        Duration::from_secs(self.scan_interval_seconds)
    }
    pub fn grpc_idle_timeout(&self) -> Duration {
        Duration::from_secs(self.grpc_idle_timeout_seconds)
    }
    pub fn retry_initial_backoff(&self) -> Duration {
        Duration::from_secs(self.retry_initial_backoff_seconds)
    }
    pub fn retry_max_backoff(&self) -> Duration {
        Duration::from_secs(self.retry_max_backoff_seconds)
    }
    pub fn confirmation_timeout(&self) -> Duration {
        Duration::from_secs(self.confirmation_timeout_seconds)
    }
    pub fn attempt_backoff(&self) -> Duration {
        Duration::from_secs(self.attempt_backoff_seconds)
    }

    fn validate_online(&self) -> Result<(), ConfigError> {
        for (name, value) in [
            ("scan_interval_seconds", self.scan_interval_seconds),
            ("grpc_idle_timeout_seconds", self.grpc_idle_timeout_seconds),
            (
                "retry_initial_backoff_seconds",
                self.retry_initial_backoff_seconds,
            ),
            ("retry_max_backoff_seconds", self.retry_max_backoff_seconds),
            (
                "confirmation_timeout_seconds",
                self.confirmation_timeout_seconds,
            ),
            ("attempt_backoff_seconds", self.attempt_backoff_seconds),
        ] {
            if value == 0 || value > MAX_DURATION_SECONDS {
                return Err(ConfigError::InvalidDuration(name));
            }
        }
        for (name, value) in [
            ("monitor_queue_capacity", self.monitor_queue_capacity),
            ("compute_unit_limit", self.compute_unit_limit as usize),
            (
                "loaded_accounts_data_size_limit",
                self.loaded_accounts_data_size_limit as usize,
            ),
            ("max_transaction_attempts", self.max_transaction_attempts),
        ] {
            if value == 0 {
                return Err(ConfigError::InvalidLimit(name));
            }
        }
        if self.retry_initial_backoff_seconds > self.retry_max_backoff_seconds {
            return Err(ConfigError::InvalidRetryRange);
        }
        if self.priority_fee_lamports > self.max_total_fee_lamports {
            return Err(ConfigError::PriorityFeeExceedsCap);
        }
        Ok(())
    }
}
fn env_number<T: std::str::FromStr>(name: &'static str, target: &mut T) -> Result<(), ConfigError> {
    if let Some(v) = env::var_os(name) {
        let raw = v.to_str().ok_or(ConfigError::Utf8(name))?;
        *target = raw.parse().map_err(|_| ConfigError::Number(name))?;
    }
    Ok(())
}
fn env_string(name: &'static str, target: &mut String) -> Result<(), ConfigError> {
    if let Some(v) = env::var_os(name) {
        *target = v.into_string().map_err(|_| ConfigError::Utf8(name))?;
    }
    Ok(())
}
fn env_path(name: &'static str, target: &mut PathBuf) -> Result<(), ConfigError> {
    if let Some(v) = env::var_os(name) {
        *target = v.into_string().map_err(|_| ConfigError::Utf8(name))?.into();
    }
    Ok(())
}
fn expand_home(path: &Path) -> PathBuf {
    if let Ok(rest) = path.strip_prefix("~") {
        env::var_os("HOME")
            .map(PathBuf::from)
            .unwrap_or_default()
            .join(rest)
    } else {
        path.into()
    }
}

fn load_advanced(path: &Path, config: &mut Config) -> Result<(), ConfigError> {
    let contents = match fs::read_to_string(path.with_file_name("funder.advanced.toml")) {
        Ok(contents) => contents,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let advanced: AdvancedConfig =
        toml::from_str(&contents).map_err(|_| ConfigError::AdvancedToml)?;
    macro_rules! apply {
        ($($field:ident),* $(,)?) => {
            $(
                if let Some(value) = advanced.$field {
                    config.$field = value;
                }
            )*
        };
    }
    apply!(
        monitor_queue_capacity,
        grpc_idle_timeout_seconds,
        retry_initial_backoff_seconds,
        retry_max_backoff_seconds,
        replay_overlap,
        compute_unit_limit,
        loaded_accounts_data_size_limit,
        confirmation_timeout_seconds,
        attempt_backoff_seconds
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn total_fee_cap_is_named_and_bounds_priority_fee() {
        let mut config = Config::default();
        assert_eq!(config.max_total_fee_lamports, 15_000);
        assert!(config.validate_online().is_ok());
        config.max_total_fee_lamports = config.priority_fee_lamports - 1;
        assert!(matches!(
            config.validate_online(),
            Err(ConfigError::PriorityFeeExceedsCap)
        ));
    }
}
