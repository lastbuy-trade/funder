use borsh::BorshDeserialize;
use lastbuy_sdk::{
    ANCHOR_DISCRIMINATOR_SIZE,
    bonding_curve::{CURVE_STATE_DISCRIMINATOR, CurveState, CurveStatus, PROGRAM_ID, derive_curve},
};
use solana_pubkey::Pubkey;
use thiserror::Error;

pub const CURVE_STATUS_OFFSET: u64 = ANCHOR_DISCRIMINATOR_SIZE as u64 + 1;
// Borsh layout is discriminator, bump, status, then migration_funder Pubkey.
pub const MIGRATION_FUNDER_OFFSET: u64 = CURVE_STATUS_OFFSET + 1;
pub const GRADUATED_STATUS_TAG: u8 = 4;

#[derive(Debug, Error)]
pub enum CurveError {
    #[error("curve account has the wrong owner")]
    Owner,
    #[error("curve account has an invalid discriminator")]
    Discriminator,
    #[error("curve account data is invalid: {0}")]
    Decode(#[source] std::io::Error),
    #[error("curve address does not match its mint")]
    Address,
}

pub fn decode_curve(
    address: &Pubkey,
    owner: &Pubkey,
    data: &[u8],
) -> Result<CurveState, CurveError> {
    if *owner != PROGRAM_ID {
        return Err(CurveError::Owner);
    }
    let (discriminator, mut payload) = data
        .split_at_checked(ANCHOR_DISCRIMINATOR_SIZE)
        .ok_or(CurveError::Discriminator)?;
    if discriminator != CURVE_STATE_DISCRIMINATOR {
        return Err(CurveError::Discriminator);
    }
    let curve = CurveState::deserialize(&mut payload).map_err(CurveError::Decode)?;
    if derive_curve(&curve.mint).0 != *address {
        return Err(CurveError::Address);
    }
    Ok(curve)
}

/// Funding is only allowed once the curve is graduated and has no prior funder.
pub fn fundable(curve: &CurveState) -> bool {
    curve.status == CurveStatus::Graduated && curve.migration_funder == Pubkey::default()
}

pub fn claimable_by(curve: &CurveState, payer: &Pubkey) -> bool {
    curve.status == CurveStatus::Migrated && curve.migration_funder == *payer
}

#[cfg(test)]
mod tests {
    use super::*;
    use lastbuy_sdk::bonding_curve::derive_curve;

    fn fixture(status: CurveStatus, funder: Pubkey) -> CurveState {
        CurveState {
            bump: 0,
            status,
            migration_funder: funder,
            creator: Pubkey::new_unique(),
            mint: Pubkey::new_unique(),
            last_buyer: Pubkey::default(),
            last_buy_sol: 0,
            last_buy_ts: 0,
            max_hold_duration_secs: 0,
            max_duration_holder: Pubkey::default(),
            real_reserves_sol: 0,
            real_reserves_tokens: 0,
            virtual_reserves_sol: 0,
            virtual_reserves_tokens: 0,
            last_buy_timer_secs_snapshot: 0,
            migration_threshold_sol_snapshot: 0,
        }
    }

    #[test]
    fn funding_requires_graduated_and_empty_funder() {
        let graduated = fixture(CurveStatus::Graduated, Pubkey::default());
        assert!(fundable(&graduated));
        let mut serialized = vec![0u8; ANCHOR_DISCRIMINATOR_SIZE];
        serialized.extend(borsh::to_vec(&graduated).unwrap());
        assert_eq!(
            serialized[CURVE_STATUS_OFFSET as usize],
            GRADUATED_STATUS_TAG
        );
        assert!(!fundable(&fixture(
            CurveStatus::Migrating,
            Pubkey::default()
        )));
        assert!(!fundable(&fixture(
            CurveStatus::Graduated,
            Pubkey::new_unique()
        )));
        assert!(!claimable_by(
            &fixture(CurveStatus::Migrated, Pubkey::new_unique()),
            &Pubkey::new_unique()
        ));
    }

    #[test]
    fn decode_rejects_owner_discriminator_and_pda_mismatch() {
        assert!(matches!(
            decode_curve(&Pubkey::default(), &Pubkey::default(), &[]),
            Err(CurveError::Owner)
        ));
        assert!(matches!(
            decode_curve(&Pubkey::default(), &PROGRAM_ID, &[]),
            Err(CurveError::Discriminator)
        ));
        let mut bytes = CURVE_STATE_DISCRIMINATOR.to_vec();
        bytes.extend([0u8; 8]);
        assert!(matches!(
            decode_curve(&Pubkey::default(), &PROGRAM_ID, &bytes),
            Err(CurveError::Decode(_))
        ));
        let state = fixture(CurveStatus::Graduated, Pubkey::default());
        let mut bytes = CURVE_STATE_DISCRIMINATOR.to_vec();
        bytes.extend(borsh::to_vec(&state).unwrap());
        assert!(matches!(
            decode_curve(&Pubkey::default(), &PROGRAM_ID, &bytes),
            Err(CurveError::Address)
        ));
        assert_ne!(derive_curve(&state.mint).0, Pubkey::default());
    }
}
