**Earn SOL by running a LastBuy Funder. Claim creator rewards from the bonding curves you fund.**

LastBuy Funder funds eligible bonding curves for migration. Funding and reward claims are on-chain transactions that spend SOL from the configured payer. You can run claims again later to collect additional rewards.

## Basic setup

You need Rust, a funded Solana keypair, a v1-capable Solana RPC endpoint, and a Yellowstone gRPC endpoint.

```sh
# Build the funder.
cargo build --release --locked

# Create funder.toml and funder.secrets.toml in this directory.
./target/release/funder init
```

In `funder.toml`, set `keypair_path` to a dedicated payer with a limited balance and review `funding_budget_lamports` (default 1 SOL). Funder tracks successful funding costs, including fees, across restarts and stops when the budget runs out or the next transaction would exceed it. The budget is in lamports (1 SOL = 1,000,000,000 lamports).

Edit the private `funder.secrets.toml` with your provider endpoints. Add `grpc_x_token` only if your Yellowstone provider requires it. The file can contain these settings.

```toml
rpc_url = "https://YOUR_V1_CAPABLE_RPC_URL"
grpc_url = "https://YOUR_YELLOWSTONE_GRPC_URL"
# grpc_x_token = "YOUR_YELLOWSTONE_TOKEN"
```

The following commands check connectivity and start Funder.

```sh
./target/release/funder check
./target/release/funder run
```

The default state directory is `~/.local/state/lastbuy-funder`. Keep it persistent and separate from any Keeper state. It contains the ledger and its writer lock. Back it up while the funder is stopped.

## Commands

- `funder check` validates the keypair, RPC, LastBuy program, GlobalConfig, Yellowstone connection, and whether the configured budget can cover one more funding transaction. It reads finalized funding spend from the ledger without changing it and submits no transactions.
- `funder run` watches for eligible curves and funds them. It needs RPC and Yellowstone gRPC.
- `funder claim-rewards` makes one claim pass over curves recorded as funded. It needs RPC and can be run again later. Stop `run` before using it.
- `funder profit` reads the local ledger and reports finalized claim net, excluding funding costs, failed claims, and token value. It also lists unresolved attempts and works offline.
- `funder reset-ledger` permanently removes the funder ledger, funded-curve claim list, claim accounting history, and pending attempts. Stop ledger-writing commands first and make a backup. It works offline. An absent ledger is a no-op.

Only one ledger writer can run at a time. Do not run `run`, `claim-rewards`, or `reset-ledger` concurrently. Keep the ledger intact when it contains unresolved attempts; inspect them with `profit` before taking recovery action.

## Advanced setup

Optional runtime tuning lives in `funder.advanced.toml`. Create it by copying `funder.advanced.example.toml` and uncommenting the settings you want. `run`, `check`, and `claim-rewards` read this file. `profit` and `reset-ledger` do not need it.

## Docker

Build the image, then initialize configuration in a writable config directory with the following commands.

```sh
docker build -t lastbuy-funder .
mkdir -p config state
docker run --rm \
  --user "$(id -u):$(id -g)" \
  --mount "type=bind,src=$PWD/config,dst=/config" \
  lastbuy-funder init
```

Edit `config/funder.secrets.toml` with your RPC and Yellowstone endpoints. The image sets the keypair path to `/run/funder/id.json` and the state directory to `/state`, overriding `keypair_path` and `state_dir` from `funder.toml`. Keep the funded keypair outside the image and mount it read-only. Mount config read-only for normal commands. The following command checks connectivity.

```sh
docker run --rm \
  --user "$(id -u):$(id -g)" \
  --mount "type=bind,src=$PWD/config,dst=/config,readonly" \
  --mount "type=bind,src=$PWD/state,dst=/state" \
  --mount "type=bind,src=$HOME/.config/solana/id.json,dst=/run/funder/id.json,readonly" \
  lastbuy-funder check
```

Use the same mounts with `run`, `claim-rewards`, `profit`, or `reset-ledger` in place of `check`. The state directory must be writable and persistent. Running with your host UID and GID lets the process read private host files and keeps ledger files owned by your host user. Put optional `funder.advanced.toml` beside the host config files in `config/`.

Some operational patterns in Funder adapt LastBuy Keeper source, Copyright 2026 LastBuy, under the Apache License 2.0. The license text is included in `LICENSE`.
