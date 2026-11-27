#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
    fs,
    process::Command,
    time::{SystemTime, UNIX_EPOCH},
};

fn temp_dir() -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "funder-cli-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

#[test]
fn help_lists_the_six_supported_commands() {
    let output = Command::new(env!("CARGO_BIN_EXE_funder"))
        .arg("--help")
        .output()
        .unwrap();
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).unwrap();
    for command in [
        "run",
        "check",
        "claim-rewards",
        "profit",
        "reset-ledger",
        "init",
    ] {
        assert!(help.contains(command), "missing {command} in help: {help}");
    }
    let command_block = help
        .split("Commands:\n")
        .nth(1)
        .unwrap()
        .split("\n\n")
        .next()
        .unwrap();
    let commands: Vec<_> = command_block
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .collect();
    let mut application_commands: Vec<_> = commands
        .into_iter()
        .filter(|name| *name != "help")
        .collect();
    application_commands.sort_unstable();
    assert_eq!(
        application_commands,
        [
            "check",
            "claim-rewards",
            "init",
            "profit",
            "reset-ledger",
            "run"
        ]
    );
}

#[test]
fn init_is_idempotent_and_creates_private_secrets() {
    let dir = temp_dir();
    fs::create_dir_all(&dir).unwrap();
    let exe = env!("CARGO_BIN_EXE_funder");
    assert!(
        Command::new(exe)
            .arg("init")
            .current_dir(&dir)
            .status()
            .unwrap()
            .success()
    );
    let config = dir.join("funder.toml");
    let secrets = dir.join("funder.secrets.toml");
    let original = fs::read(&config).unwrap();
    fs::write(&config, b"user edit").unwrap();
    assert!(
        Command::new(exe)
            .arg("init")
            .current_dir(&dir)
            .status()
            .unwrap()
            .success()
    );
    assert_eq!(fs::read(&config).unwrap(), b"user edit");
    assert_eq!(
        fs::read(&secrets).unwrap(),
        include_bytes!("../funder.secrets.example.toml")
    );
    assert!(!original.is_empty());
    #[cfg(unix)]
    {
        assert_eq!(
            fs::metadata(secrets).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn local_commands_do_not_require_online_credentials() {
    let dir = temp_dir();
    fs::create_dir_all(&dir).unwrap();
    let state = dir.join("state");
    let keeper_history = dir.join("keeper-ledger.jsonl");
    fs::write(&keeper_history, b"keeper-owned history").unwrap();
    fs::write(
        dir.join("funder.toml"),
        format!("state_dir = '{}'\n", state.display()),
    )
    .unwrap();
    let exe = env!("CARGO_BIN_EXE_funder");
    assert!(
        Command::new(exe)
            .args(["reset-ledger", "--config"])
            .arg(dir.join("funder.toml"))
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new(exe)
            .args(["profit", "--config"])
            .arg(dir.join("funder.toml"))
            .status()
            .unwrap()
            .success()
    );
    let lock_dir = state.join("funder-ledger.lock");
    fs::create_dir_all(&state).unwrap();
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(lock_dir)
        .unwrap();
    lock.try_lock().unwrap();
    assert!(
        !Command::new(exe)
            .args(["reset-ledger", "--config"])
            .arg(dir.join("funder.toml"))
            .output()
            .unwrap()
            .status
            .success()
    );
    assert_eq!(fs::read(&keeper_history).unwrap(), b"keeper-owned history");
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn state_environment_override_is_shared_by_local_commands() {
    let dir = temp_dir();
    fs::create_dir_all(&dir).unwrap();
    let configured = dir.join("configured-state");
    let overridden = dir.join("override-state");
    fs::create_dir_all(&overridden).unwrap();
    fs::write(overridden.join("funder-ledger.jsonl"), b"local ledger").unwrap();
    fs::write(
        dir.join("funder.toml"),
        format!("state_dir = '{}'\n", configured.display()),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_funder"))
        .args(["reset-ledger", "--config"])
        .arg(dir.join("funder.toml"))
        .env("FUNDER_STATE_DIR", &overridden)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!overridden.join("funder-ledger.jsonl").exists());
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn malformed_secrets_are_reported_without_echoing_values() {
    let dir = temp_dir();
    fs::create_dir_all(&dir).unwrap();
    let marker = "do-not-print-provider-secret";
    fs::write(dir.join("funder.toml"), "").unwrap();
    fs::write(
        dir.join("funder.secrets.toml"),
        format!("rpc_url = \\\"{marker}\n"),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_funder"))
        .args(["check", "--config"])
        .arg(dir.join("funder.toml"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains(marker));
    fs::remove_dir_all(dir).unwrap();
}
