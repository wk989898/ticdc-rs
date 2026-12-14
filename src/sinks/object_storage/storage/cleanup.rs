//! Expiration follows the published checkpoint and native path-date matching.
use super::*;
use chrono::{DateTime, Duration as CalendarDuration};
use chrono_tz::Tz;
use std::sync::{atomic::AtomicBool, OnceLock};
use tokio::{sync::watch, task::JoinHandle};
use tokio_stream::StreamExt;

pub(super) const DEFAULT_CRON: &str = "0 0 2 * * *";
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub file_expiration_days: i64,
    pub file_cleanup_cron_spec: String,
}
impl Policy {
    pub(super) fn validate(&self) -> Result<()> {
        super::cron::Schedule::parse(&self.file_cleanup_cron_spec)?;
        Ok(())
    }
}
pub(super) fn cutoff(checkpoint: u64, days: i64, zone: Tz) -> Result<String> {
    // Native uses time.Duration(days)*24h, including Go's int64 arithmetic.
    let ttl = days.wrapping_mul(86_400_000_000_000);
    let clock = DateTime::from_timestamp_millis((checkpoint >> 18) as i64)
        .context("cleanup checkpoint outside date range")?
        .with_timezone(&zone);
    Ok(clock
        .checked_sub_signed(CalendarDuration::nanoseconds(ttl))
        .context("cleanup expiration outside date range")?
        .format("%Y-%m-%d")
        .to_string())
}
pub(super) fn expired(path: &str, cutoff: &str) -> bool {
    static DATE: OnceLock<regex::Regex> = OnceLock::new();
    DATE.get_or_init(|| regex::Regex::new(r"[0-9]{4}-[0-9]{2}-[0-9]{2}").unwrap())
        .find(path)
        .is_some_and(|date| date.as_str() < cutoff)
}
pub(super) struct Service {
    stop: watch::Sender<bool>,
    cancelled: Arc<AtomicBool>,
    task: JoinHandle<()>,
}
impl Drop for Service {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        self.stop.send_replace(true);
        self.task.abort();
    }
}
fn now() -> Result<i64> {
    Ok(i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?)
}
async fn remove_expired(
    backend: &Backend,
    prefix: &str,
    cutoff: &str,
    cancelled: Arc<AtomicBool>,
) -> Result<usize> {
    match backend {
        Backend::File(store) => store.expire(cutoff.to_owned(), cancelled).await,
        Backend::Object(store) => {
            let base = format!("{prefix}/");
            let list_prefix = Path::from(prefix);
            let mut objects = store.list(Some(&list_prefix));
            let mut count = 0;
            while let Some(object) = objects.next().await {
                if cancelled.load(Ordering::Acquire) {
                    break;
                }
                let object = object?;
                // S3 lexical listings may include a sibling prefix.
                if object
                    .location
                    .as_ref()
                    .strip_prefix(&base)
                    .is_some_and(|p| expired(p, cutoff))
                {
                    if let Err(error) = store.delete(&object.location).await {
                        if !matches!(error, object_store::Error::NotFound { .. }) {
                            return Err(error.into());
                        }
                    }
                    count += 1;
                }
            }
            Ok(count)
        }
    }
}
pub(super) fn start(
    policy: Option<&Policy>,
    separator: &str,
    backend: Backend,
    prefix: String,
    published: Arc<AtomicU64>,
    feed: String,
) -> Result<Option<Service>> {
    let Some(policy) = policy.filter(|p| p.file_expiration_days > 0 && separator == "day") else {
        return Ok(None);
    };
    let schedule = super::cron::Schedule::parse(&policy.file_cleanup_cron_spec)?;
    let days = policy.file_expiration_days;
    let zone = crate::sql_timestamp::zone("SYSTEM")?;
    let (stop, mut stopped) = watch::channel(false);
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = cancelled.clone();
    let task = tokio::spawn(async move {
        let running = Arc::new(AtomicBool::new(false));
        loop {
            let deadline = match now().and_then(|time| schedule.deadline(time, zone)) {
                Ok(Some(deadline)) => deadline,
                Ok(None) => break,
                Err(error) => {
                    log::warn!("storage cleanup clock failed feed={feed}: {error:#}");
                    break;
                }
            };
            let delay = Duration::from_millis(
                deadline.saturating_sub(now().unwrap_or(deadline)).max(0) as u64,
            );
            tokio::select! { biased;
                _=crate::presence::fenced(&mut stopped)=>break,
                _=tokio::time::sleep(delay)=>{}
            }
            if running
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                continue;
            }
            let (backend, prefix, published, feed, running, flag, mut stopped) = (
                backend.clone(),
                prefix.clone(),
                published.clone(),
                feed.clone(),
                running.clone(),
                flag.clone(),
                stopped.clone(),
            );
            tokio::spawn(async move {
                let checkpoint = published.load(Ordering::Acquire);
                let job = async {
                    let before = cutoff(checkpoint, days, zone)?;
                    let removed = remove_expired(&backend, &prefix, &before, flag).await?;
                    log::info!("cleanup expired files feed={feed} checkpointTs={checkpoint} expiredBefore={before} removed={removed}");
                    Ok::<_, anyhow::Error>(())
                };
                let result = tokio::select! { biased;
                    _=crate::presence::fenced(&mut stopped)=>Ok(()),
                    result=job=>result,
                };
                if let Err(error) = result {
                    log::warn!("failed to cleanup expired storage files feed={feed}: {error:#}");
                }
                running.store(false, Ordering::Release);
            });
        }
    });
    Ok(Some(Service {
        stop,
        cancelled,
        task,
    }))
}

#[cfg(test)]
#[path = "cleanup/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "cleanup/runtime_tests.rs"]
mod runtime_tests;
