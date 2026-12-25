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
mod tests {
    use super::*;
    #[test]
    fn native_checkpoint_ttl_timezone_and_first_path_date_selection() {
        let samples: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/storage-cleanup-native.json"
        ))
        .unwrap();
        let mut count = 0;
        for v in samples.iter().filter(|v| v["kind"] == "cleanup") {
            count += 1;
            assert_eq!(v["valid"], true);
            let before = cutoff(
                v["checkpoint"].as_u64().unwrap(),
                v["days"].as_i64().unwrap_or(0),
                v["zone"].as_str().unwrap().parse().unwrap(),
            )
            .unwrap();
            let kept = v["files"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|path| v["separator"] != "day" || !expired(path.as_str().unwrap(), &before))
                .cloned()
                .collect::<Vec<_>>();
            assert_eq!(json!(kept), v["kept"], "{v}");
        }
        assert_eq!(count, 45);
    }
}

#[cfg(test)]
mod runtime_tests {
    use super::*;
    use object_store::memory::InMemory;
    use std::fs;

    #[tokio::test]
    async fn object_cleanup_preserves_cutoff_sibling_and_undated_objects() {
        let store = Arc::new(InMemory::new());
        let paths = [
            "data/t/2020-01-01/old.csv",
            "data/t/2020-01-02/boundary.csv",
            "data/metadata",
            "data-sibling/t/2020-01-01/keep.csv",
        ];
        for path in paths {
            store.put(&Path::from(path), vec![1].into()).await.unwrap();
        }
        let removed = remove_expired(
            &Backend::Object(store.clone()),
            "data",
            "2020-01-02",
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .unwrap();
        assert_eq!(removed, 1);
        assert!(store.head(&Path::from(paths[0])).await.is_err());
        for path in &paths[1..] {
            assert!(store.head(&Path::from(*path)).await.is_ok());
        }
    }

    #[tokio::test]
    async fn scheduler_follows_checkpoint_retries_backend_errors_and_stops_on_drop() {
        let directory =
            std::env::temp_dir().join(format!("ticdc-cleanup-{}", uuid::Uuid::new_v4()));
        let store = super::super::file::Store::open(&format!("file://{}", directory.display()))
            .await
            .unwrap();
        let folder = directory.join("test/table/2020-01-01");
        fs::create_dir_all(&folder).unwrap();
        let data = folder.join("old.csv");
        fs::write(&data, "retained").unwrap();
        let tso = |day| {
            (chrono::NaiveDate::from_ymd_opt(2020, 1, day)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap()
                .and_utc()
                .timestamp_millis() as u64)
                << 18
        };
        let published = Arc::new(AtomicU64::new(tso(2)));
        let mut policy = Policy {
            file_expiration_days: 0,
            file_cleanup_cron_spec: "@every 1s".into(),
        };
        for days in [0, -1, 1] {
            policy.file_expiration_days = days;
            let separator = if days == 1 { "month" } else { "day" };
            assert!(start(
                Some(&policy),
                separator,
                Backend::File(store.clone()),
                String::new(),
                published.clone(),
                "disabled".into()
            )
            .unwrap()
            .is_none());
        }
        let service = start(
            Some(&policy),
            "day",
            Backend::File(store),
            String::new(),
            published.clone(),
            "checkpoint".into(),
        )
        .unwrap()
        .unwrap();
        // Even though the wall clock is years later, the checkpoint retains
        // the boundary date. Leave enough time for at least one real tick.
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(data.is_file());
        let lock = directory.join("_ticdc_rs/file.lock");
        let unavailable = directory.join("_ticdc_rs/offline.lock");
        fs::rename(&lock, &unavailable).unwrap();
        published.store(tso(3), Ordering::Release);
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(
            data.is_file(),
            "a failed cleanup must preserve files for retry"
        );
        fs::rename(&unavailable, &lock).unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while data.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("cleanup must retry the recovered backend");
        drop(service);
        fs::create_dir_all(&folder).unwrap();
        fs::write(&data, "after stop").unwrap();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(
            data.is_file(),
            "dropping the sink must cancel future cleanup"
        );
        fs::remove_dir_all(directory).unwrap();
    }
}
