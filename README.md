# LastBuy Funder

Funder is a standalone Rust service that funds eligible LastBuy migration curves and later claims creator rewards. It uses its own configuration, ledger, lock, and state directory; it does not depend on a Keeper checkout at build or deployment time. Funding and claims submit on chain and spend the configured payer's SOL.

## Setup

Build with `cargo build --release --locked`. Run `funder init` in a private working directory to create `funder.toml` and `funder.secrets.toml`. Init never replaces existing files; on Unix the secrets file is created with mode `0600`. Put the RPC and Yellowstone URLs in the secrets file, then set `keypair_path` in `funder.toml`. Keep the keypair file private. Run `funder check` before starting the service.

The default state directory is `~/.local/state/lastbuy-funder`. Keep this directory persistent and separate from Keeper state. It contains `funder-ledger.jsonl` and the exclusive writer lock; back it up while the service is stopped.

## Commands

* `funder init` creates missing configuration templates.
* `funder check` reads the key, RPC genesis, LastBuy program and GlobalConfig, and tests a Yellowstone connection. It does not submit transactions or modify state.
* `funder run` monitors and reconciles eligible graduated curves, then submits migration funding according to current on-chain state and configured limits. Stop it cleanly before running another ledger-writing command.
* `funder claim-rewards` performs one pass over curves recorded as funded. Run it after stopping `run`; eligible claims are submitted and not-yet-ready curves remain in the ledger for a future pass. Independent curves continue after an individual failure, and the command returns failure if any claim failed.
* `funder profit` reads the local ledger only. It reports successful finalized claim count, signed payer balance deltas in lamports and SOL, and unresolved attempts. The delta includes the actual transaction fee and rent impact recorded for successful claims. Funding costs, failed claims, and token value are excluded.
* `funder reset-ledger` removes the active funder ledger under its writer lock. Stop `run` and `claim-rewards` first. Reset permanently removes the funded-curve claim list and profit history; make a backup first. An absent ledger is a successful no-op. Keeper data is not touched.

Both `profit` and `reset-ledger` work offline and do not load credentials. `run` and `check` require both RPC and Yellowstone gRPC URLs; `claim-rewards` requires RPC only. `FUNDER_STATE_DIR` applies to local and online commands. Online settings can be overridden with `FUNDER_RPC_URL`, `FUNDER_GRPC_URL`, `FUNDER_GRPC_X_TOKEN`, `FUNDER_KEYPAIR_PATH`, `FUNDER_STATE_DIR`, `FUNDER_LOG`, `FUNDER_LOG_FORMAT`, and corresponding `FUNDER_*` names for fields in `funder.toml`, including `FUNDER_MAX_TOTAL_FEE_LAMPORTS`. The environment takes precedence over the secrets file, which takes precedence over defaults. Config paths are passed with `--config`; `--log` overrides the log filter.

`max_total_fee_lamports` caps the transaction fee, including base signature fees and priority fee. Its default is 15,000 lamports. `priority_fee_lamports` must not exceed this cap; `max_priority_fee_lamports` separately bounds the priority component requested by the client.

## Container

Build from this directory with `docker build -t lastbuy-funder .`. Mount configuration read-only, mount the key read-only at the configured key path, and mount a writable persistent volume at `/state`. For example, after creating local config files and a state directory:

```sh
docker run --rm \
  --mount type=bind,src="$PWD/funder.toml",dst=/config/funder.toml,readonly \
  --mount type=bind,src="$PWD/funder.secrets.toml",dst=/config/funder.secrets.toml,readonly \
  --mount type=bind,src="$HOME/.config/solana/id.json",dst=/run/funder/id.json,readonly \
  --mount type=bind,src="$PWD/state",dst=/state \
  --user "$(id -u):$(id -g)" \
  lastbuy-funder check
```

Create the local state directory first (`mkdir -p state`). Running with your host UID and GID lets the container read owner-only key and secret files while keeping the bind-mounted state writable. The image also has an unprivileged default user for deployments with matching volume ownership. The `/config` mount must include `funder.toml` and `funder.secrets.toml`; the state volume must remain writable. Use the same state volume for all commands that read or update the ledger. Do not run `run`, `claim-rewards`, or `reset-ledger` concurrently.

## Recovery and accounting

The JSONL ledger records signed attempts before submission and reconciles using their original transaction signatures and bytes after restart. Do not delete or edit it to clear an unresolved operation: an ambiguous outcome is deliberately retained to prevent accidental duplicate funding. Inspect unresolved entries with `profit`, preserve a backup, and investigate the recorded signature before taking manual recovery action. A funded curve is claimable only because its funding outcome was confirmed and recorded. Claims may be run again later to collect additional rewards; each successful signature is counted once.

Funder is independent from Keeper in deployment: copy only its repository directory to the build context. The Docker build uses the checked-in lockfile and requires no sibling source directories.

Some operational patterns in Funder adapt LastBuy Keeper source, Copyright 2026 LastBuy, under the Apache License 2.0. The license text is included in `LICENSE`.
