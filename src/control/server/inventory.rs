//! Retry a complete native inventory only when its revision proof changed.
use anyhow::Result;
use std::{fmt, future::Future, time::Duration};

#[derive(Debug)]
pub(super) struct Changed(pub(super) &'static str);
impl fmt::Display for Changed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} dispatcher inventory changed during the read", self.0)
    }
}
impl std::error::Error for Changed {}

pub(super) async fn read<T, F, Fut>(mut snapshot: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    for attempt in 0..5 {
        match snapshot().await {
            Err(error) if error.is::<Changed>() && attempt < 4 => {
                // Discard every partial observation. The next attempt reloads
                // the layout, parent, actors and final revision comparisons.
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            result => return result,
        }
    }
    unreachable!()
}

#[cfg(test)]
#[path = "inventory/tests.rs"]
mod tests;
