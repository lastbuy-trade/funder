//! Manual smoke test: `cargo run --locked --example raydium_cpmm_buy -- <MINT>`.

use std::{error::Error, path::Path, str::FromStr};

use borsh::BorshDeserialize;
use funder::{
    config::Config,
    transaction::{ResourcePolicy, sign_v1},
};
use lastbuy_sdk::{SPL_TOKEN_2022_PROGRAM_ID, SPL_TOKEN_PROGRAM_ID, WSOL_ID, pda};
use solana_commitment_config::CommitmentConfig;
use solana_instruction::{AccountMeta, Instruction};
use solana_keypair::read_keypair_file;
use solana_pubkey::Pubkey;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use solana_signer::Signer;
use solana_system_interface::instruction as system_instruction;
use solana_transaction_status_client_types::UiTransactionTokenBalance;
use spl_associated_token_account_interface::{
    address::get_associated_token_address_with_program_id,
    instruction::create_associated_token_account_idempotent,
};

const BUY_LAMPORTS: u64 = 100_000_000; // 0.1 SOL
const SLIPPAGE_BPS: u64 = 100;
const BPS_DENOMINATOR: u64 = 10_000;
const SWAP_DISCRIMINATOR: [u8; 8] = [143, 190, 90, 218, 196, 30, 51, 222];
const POOL_STATE_DISCRIMINATOR: [u8; 8] = [247, 237, 227, 245, 215, 195, 222, 70];
const SYNC_NATIVE_TAG: u8 = 17; // SPL TokenInstruction::SyncNative

#[derive(Clone, Copy)]
struct SwapAccounts {
    program: Pubkey,
    payer: Pubkey,
    authority: Pubkey,
    amm_config: Pubkey,
    pool: Pubkey,
    user_source: Pubkey,
    user_destination: Pubkey,
    source_vault: Pubkey,
    destination_vault: Pubkey,
    source_mint: Pubkey,
    destination_mint: Pubkey,
    observation: Pubkey,
}

impl SwapAccounts {
    fn instruction(self, amount_in: u64, minimum_amount_out: u64) -> Instruction {
        let mut data = SWAP_DISCRIMINATOR.to_vec();
        data.extend_from_slice(&amount_in.to_le_bytes());
        data.extend_from_slice(&minimum_amount_out.to_le_bytes());
        Instruction {
            program_id: self.program,
            accounts: vec![
                AccountMeta::new_readonly(self.payer, true),
                AccountMeta::new_readonly(self.authority, false),
                AccountMeta::new_readonly(self.amm_config, false),
                AccountMeta::new(self.pool, false),
                AccountMeta::new(self.user_source, false),
                AccountMeta::new(self.user_destination, false),
                AccountMeta::new(self.source_vault, false),
                AccountMeta::new(self.destination_vault, false),
                AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false),
                AccountMeta::new_readonly(SPL_TOKEN_2022_PROGRAM_ID, false),
                AccountMeta::new_readonly(self.source_mint, false),
                AccountMeta::new_readonly(self.destination_mint, false),
                AccountMeta::new(self.observation, false),
            ],
            data,
        }
    }
}

fn sync_native(account: Pubkey) -> Instruction {
    Instruction {
        program_id: SPL_TOKEN_PROGRAM_ID,
        accounts: vec![AccountMeta::new(account, false)],
        data: vec![SYNC_NATIVE_TAG],
    }
}

fn token_balance(
    balances: &[UiTransactionTokenBalance],
    index: u8,
    mint: Pubkey,
) -> Result<Option<u64>, Box<dyn Error>> {
    let Some(balance) = balances
        .iter()
        .find(|balance| balance.account_index == index)
    else {
        return Ok(None);
    };
    if balance.mint != mint.to_string() {
        return Err("simulation output ATA mint did not match requested mint".into());
    }
    Ok(Some(balance.ui_token_amount.amount.parse()?))
}

fn simulated_output(
    result: &solana_rpc_client::api::response::RpcSimulateTransactionResult,
    output_index: u8,
    mint: Pubkey,
) -> Result<u64, Box<dyn Error>> {
    let pre = token_balance(
        result
            .pre_token_balances
            .as_deref()
            .ok_or("simulation omitted pre-token balances")?,
        output_index,
        mint,
    )?
    .unwrap_or(0);
    let post = token_balance(
        result
            .post_token_balances
            .as_deref()
            .ok_or("simulation omitted post-token balances")?,
        output_index,
        mint,
    )?
    .ok_or("simulation omitted output ATA post-balance")?;
    post.checked_sub(pre)
        .filter(|amount| *amount > 0)
        .ok_or_else(|| "simulation produced no output tokens".into())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let mint = Pubkey::from_str(
        &args
            .next()
            .ok_or("usage: cargo run --locked --example raydium_cpmm_buy -- <MINT>")?,
    )
    .map_err(|_| "invalid mint address")?;
    if args.next().is_some() {
        return Err("provide exactly one mint address".into());
    }
    if mint == WSOL_ID {
        return Err("target mint cannot be wrapped SOL".into());
    }

    let config = Config::load(Path::new("funder.toml"), None)?;
    let payer = read_keypair_file(&config.keypair_path)
        .map_err(|_| "cannot load configured payer keypair")?;
    let rpc = RpcClient::new_with_commitment(config.rpc_url.clone(), CommitmentConfig::confirmed());
    let global_key = pda::derive_global_config().0;
    let global_account = rpc
        .get_account(&global_key)
        .await
        .map_err(|_| "cannot read LastBuy GlobalConfig")?;
    let (disc, mut global_data) = global_account
        .data
        .split_at_checked(lastbuy_sdk::ANCHOR_DISCRIMINATOR_SIZE)
        .ok_or("invalid LastBuy GlobalConfig data")?;
    if global_account.owner != lastbuy_sdk::PROGRAM_ID
        || disc != lastbuy_sdk::bonding_curve::GLOBAL_CONFIG_DISCRIMINATOR
    {
        return Err("LastBuy GlobalConfig owner or discriminator is invalid".into());
    }
    let global = lastbuy_sdk::accounts::GlobalConfig::deserialize(&mut global_data)
        .map_err(|_| "invalid LastBuy GlobalConfig data")?;
    let program = global.raydium.raydium_cpmm_program;
    let curve = pda::derive_curve(&mint).0;
    let pool = pda::derive_pool_state(&curve).0;
    let pool_account = rpc
        .get_account(&pool)
        .await
        .map_err(|_| "cannot read LastBuy Raydium pool")?;
    let (pool_disc, pool_data) = pool_account
        .data
        .split_at_checked(lastbuy_sdk::ANCHOR_DISCRIMINATOR_SIZE)
        .ok_or("invalid Raydium pool data")?;
    if pool_account.owner != program || pool_disc != POOL_STATE_DISCRIMINATOR {
        return Err("Raydium pool owner or discriminator is invalid".into());
    }
    let amm_config = Pubkey::try_from(
        pool_data
            .get(..32)
            .ok_or("Raydium pool config is missing")?,
    )?;
    if amm_config != global.raydium.raydium_amm_config {
        return Err("Raydium pool AMM config does not match LastBuy GlobalConfig".into());
    }
    let mint_account = rpc
        .get_account(&mint)
        .await
        .map_err(|_| "cannot read target mint")?;
    if mint_account.owner != SPL_TOKEN_2022_PROGRAM_ID {
        return Err("target mint is not owned by Token-2022".into());
    }

    let payer_key = payer.pubkey();
    let input_ata =
        get_associated_token_address_with_program_id(&payer_key, &WSOL_ID, &SPL_TOKEN_PROGRAM_ID);
    let output_ata =
        get_associated_token_address_with_program_id(&payer_key, &mint, &SPL_TOKEN_2022_PROGRAM_ID);
    let (authority, _) = pda::derive_raydium_cpmm_authority(&program);
    let accounts = SwapAccounts {
        program,
        payer: payer_key,
        authority,
        amm_config,
        pool,
        user_source: input_ata,
        user_destination: output_ata,
        source_vault: pda::derive_raydium_cpmm_vault(&program, &pool, &WSOL_ID).0,
        destination_vault: pda::derive_raydium_cpmm_vault(&program, &pool, &mint).0,
        source_mint: WSOL_ID,
        destination_mint: mint,
        observation: pda::derive_raydium_cpmm_observation(&program, &pool).0,
    };
    let setup = vec![
        create_associated_token_account_idempotent(
            &payer_key,
            &payer_key,
            &WSOL_ID,
            &SPL_TOKEN_PROGRAM_ID,
        ),
        create_associated_token_account_idempotent(
            &payer_key,
            &payer_key,
            &mint,
            &SPL_TOKEN_2022_PROGRAM_ID,
        ),
        system_instruction::transfer(&payer_key, &input_ata, BUY_LAMPORTS),
        sync_native(input_ata),
    ];
    let blockhash = rpc
        .get_latest_blockhash_with_commitment(CommitmentConfig::confirmed())
        .await
        .map_err(|_| "cannot read a confirmed blockhash")?
        .0;
    let policy = ResourcePolicy {
        compute_unit_limit: config.compute_unit_limit,
        loaded_accounts_data_size_limit: config.loaded_accounts_data_size_limit,
        priority_fee_lamports: config.priority_fee_lamports,
        max_priority_fee_lamports: config.max_priority_fee_lamports,
    };
    let build_tx = |minimum_out| -> Result<_, Box<dyn Error>> {
        let mut instructions = setup.clone();
        instructions.push(accounts.instruction(BUY_LAMPORTS, minimum_out));
        sign_v1(&instructions, &payer, blockhash, policy)
            .map_err(|error| Box::new(error) as Box<dyn Error>)
    };

    let mut quote_tx = build_tx(1)?;
    quote_tx
        .signatures
        .fill(solana_signature::Signature::default());
    let simulation = rpc
        .simulate_transaction(&quote_tx)
        .await
        .map_err(|_| "swap simulation RPC failed")?
        .value;
    if simulation.err.is_some() {
        return Err("swap simulation failed; no transaction was sent".into());
    }
    let output_index = match &quote_tx.message {
        solana_message::VersionedMessage::V1(message) => message
            .account_keys
            .iter()
            .position(|key| *key == output_ata),
        _ => None,
    }
    .and_then(|index| u8::try_from(index).ok())
    .ok_or("compiled transaction omitted output ATA")?;
    let expected_out = simulated_output(&simulation, output_index, mint)?;
    let minimum_out = ((u128::from(expected_out) * u128::from(BPS_DENOMINATOR - SLIPPAGE_BPS))
        / u128::from(BPS_DENOMINATOR))
    .max(1) as u64;
    let tx = build_tx(minimum_out)?;
    let signature = tx
        .signatures
        .first()
        .ok_or("signed transaction has no signature")?;
    println!(
        "Submitting {} SOL Raydium CPMM buy; new ATAs may require rent; signature: {signature}",
        BUY_LAMPORTS as f64 / 1_000_000_000f64
    );
    let sent = rpc
        .send_and_confirm_transaction(&tx)
        .await
        .map_err(|_| "swap submission or confirmation failed; check the printed signature")?;
    println!("Confirmed swap: {sent}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn swap_base_input_matches_raydium_abi() {
        let keys: Vec<_> = (0..12).map(|_| Pubkey::new_unique()).collect();
        let ix = SwapAccounts {
            program: keys[0],
            payer: keys[1],
            authority: keys[2],
            amm_config: keys[3],
            pool: keys[4],
            user_source: keys[5],
            user_destination: keys[6],
            source_vault: keys[7],
            destination_vault: keys[8],
            source_mint: keys[9],
            destination_mint: keys[10],
            observation: keys[11],
        }
        .instruction(0x0102030405060708, 0x1112131415161718);
        assert_eq!(ix.program_id, keys[0]);
        assert_eq!(
            ix.data,
            [
                143, 190, 90, 218, 196, 30, 51, 222, 8, 7, 6, 5, 4, 3, 2, 1, 24, 23, 22, 21, 20,
                19, 18, 17
            ]
        );
        assert_eq!(
            ix.accounts,
            vec![
                AccountMeta::new_readonly(keys[1], true),
                AccountMeta::new_readonly(keys[2], false),
                AccountMeta::new_readonly(keys[3], false),
                AccountMeta::new(keys[4], false),
                AccountMeta::new(keys[5], false),
                AccountMeta::new(keys[6], false),
                AccountMeta::new(keys[7], false),
                AccountMeta::new(keys[8], false),
                AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false),
                AccountMeta::new_readonly(SPL_TOKEN_2022_PROGRAM_ID, false),
                AccountMeta::new_readonly(keys[9], false),
                AccountMeta::new_readonly(keys[10], false),
                AccountMeta::new(keys[11], false),
            ]
        );
    }

    #[test]
    fn sync_native_uses_spl_token_tag_17() {
        let account = Pubkey::new_unique();
        let ix = sync_native(account);
        assert_eq!(ix.program_id, SPL_TOKEN_PROGRAM_ID);
        assert_eq!(ix.data, [17]);
        assert_eq!(ix.accounts, [AccountMeta::new(account, false)]);
    }
}
