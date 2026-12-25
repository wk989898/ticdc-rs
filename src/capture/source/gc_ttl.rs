use anyhow::{ensure, Result};

#[derive(Debug)]
pub(crate) struct Exceeded(pub u64);
impl std::fmt::Display for Exceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[CDC:ErrGCTTLExceeded]checkpoint {} has exceeded the GC TTL",
            self.0
        )
    }
}
impl std::error::Error for Exceeded {}

// Match gc.checkStaleCheckpointTs: age matters only when this coordinator's
// aggregate service is holding the global minimum. Use PD's physical clock.
pub(crate) fn check(
    checkpoint: u64,
    now_ms: i64,
    blocking: bool,
    minimum: u64,
    ttl: i64,
) -> Result<()> {
    let upper = checkpoint
        .checked_sub(1)
        .ok_or_else(|| anyhow::anyhow!("zero GC checkpoint"))?;
    if blocking {
        ensure!(now_ms > 0, "invalid PD GC clock");
        let age = i128::from(now_ms) - i128::from(upper >> 18);
        if age > i128::from(ttl) * 1000 {
            return Err(Exceeded(checkpoint).into());
        }
    } else if upper < minimum {
        return Err(crate::catalog::SnapshotLostByGc::new(checkpoint, minimum).into());
    }
    Ok(())
}

pub(crate) fn fast_fail_code(code: &str) -> bool {
    matches!(
        code,
        "CDC:ErrGCTTLExceeded" | "CDC:ErrSnapshotLostByGC" | "CDC:ErrStartTsBeforeGC"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gc_ttl_uses_upper_bound_and_strict_pd_age_boundary() {
        let checkpoint = (10_000 << 18) + 1;
        assert!(check(checkpoint, 15_000, true, checkpoint - 1, 5).is_ok());
        let error = check(checkpoint, 15_001, true, checkpoint - 1, 5).unwrap_err();
        assert_eq!(error.downcast_ref::<Exceeded>().unwrap().0, checkpoint);
        assert_eq!(
            crate::server::running_error_code(&error),
            "CDC:ErrGCTTLExceeded"
        );
        assert!(crate::retry::terminal(&error));
        assert!(check(checkpoint, 9_000, true, checkpoint - 1, 5).is_ok());
        // Subtract the logical component before extracting physical time.
        assert!(check(10_000 << 18, 15_000, true, 0, 5).is_err());
        assert!(check(checkpoint, 10_000, true, 0, -1).is_err());
        assert!(check(0, 15_000, true, 0, 5).is_err());
    }

    #[test]
    fn another_service_can_keep_an_old_checkpoint_alive() {
        let checkpoint = (10_000 << 18) + 1;
        assert!(check(checkpoint, 100_000, false, checkpoint - 1, 5).is_ok());
        assert!(check(checkpoint, 100_000, false, checkpoint - 2, 5).is_ok());
        let error = check(checkpoint, 100_000, false, checkpoint, 5).unwrap_err();
        assert!(error.is::<crate::catalog::SnapshotLostByGc>());
    }
}
