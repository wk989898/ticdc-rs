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
#[path = "gc_ttl/tests.rs"]
mod tests;
