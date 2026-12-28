//! Observe a real running ADD INDEX while its submitting SQL still waits.
//! No timer or missing job authorizes acceptance or resubmission.
use super::*;
use crate::sql_control::Session;
use sqlx::mysql::MySqlQueryResult;

enum Outcome {
    Finished(sqlx::Result<MySqlQueryResult>),
    Running(Box<Session>),
}

async fn observe(
    open: impl std::future::Future<Output = Result<Session>>,
    feed: &str,
    job: &mut Job,
    table: &crate::codec::Table,
    authority: &crate::presence::Authority,
    tag: &str,
) -> Result<Option<Session>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut status = open.await?;
    loop {
        match state(&mut status, feed, job, false, Some(table), Some(tag)).await {
            Ok(value) if value == "running" => {
                ensure!(
                    job.id.is_some() && !job.done,
                    "missing running index identity"
                );
                #[cfg(test)]
                super::replay_tests::after_missing(feed).await;
                authority.check().await?;
                return Ok(Some(status));
            }
            Ok(_) if job.done => {
                status.finish().await?;
                return Ok(None);
            }
            Ok(_) => (),
            Err(error) if error.is::<MissingJob>() => (),
            Err(error) => return Err(error),
        }
        authority.check().await?;
        if tokio::time::Instant::now() >= deadline {
            status.finish().await?;
            return Ok(None);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// None means a native running job was durably identified and the unread
/// submission socket was discarded in favor of its independent status role.
pub(super) async fn execute(
    ddl: &Ddl,
    connection: &mut Session,
    feed: &str,
    job: &mut Job,
    authority: Option<&crate::presence::Authority>,
) -> Result<Option<sqlx::Result<MySqlQueryResult>>> {
    #[cfg(test)]
    if let Some(error) = crate::sql_timestamp::native_driver_fault::error(&ddl.query) {
        return Ok(Some(Err(error)));
    }
    let pinned = super::recover::pinned_query(job);
    let sql = crate::worker::ddl_sql(feed, pinned.as_deref().unwrap_or(&ddl.query));
    // Some target versions omit SQL comments from job history. Early
    // observation then yields to the original command and its recovery path.
    let tag = crate::worker::ddl_sql(feed, "");
    let observer = if ddl.job["type"] == 7 && !tag.is_empty() {
        connection.status_observer()
    } else {
        None
    };
    let outcome = if let (Some(open), Some(authority)) = (observer, authority) {
        let command = connection.execute(sql.as_str());
        tokio::pin!(command);
        tokio::select! {
            biased;
            result = &mut command => Outcome::Finished(result),
            observed = Box::pin(observe(open, feed, job, &ddl.table, authority, &tag)) => {
                match observed {
                    Ok(Some(status)) => Outcome::Running(Box::new(status)),
                    Ok(None) => Outcome::Finished(command.await),
                    Err(error) => {
                        // Failed observation does not cancel a valid submitting
                        // command or authorize a guessed successful outcome.
                        log::debug!("index observation unavailable feed={feed} source_ts={}: {error:#}", ddl.ts);
                        Outcome::Finished(command.await)
                    }
                }
            }
        }
    } else {
        Outcome::Finished(connection.execute(sql.as_str()).await)
    };
    match outcome {
        Outcome::Finished(result) => Ok(Some(result)),
        Outcome::Running(status) => {
            connection.adopt_status(*status).await?;
            log::info!(
                "accepted running downstream index feed={feed} source_ts={} job={}",
                ddl.ts,
                job.id.unwrap()
            );
            Ok(None)
        }
    }
}
