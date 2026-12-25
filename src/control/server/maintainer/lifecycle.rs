use super::*;

pub(super) async fn run(
    mut failed: watch::Receiver<bool>,
    mut stopped: watch::Receiver<bool>,
    mut fenced: watch::Receiver<bool>,
    monitor: impl std::future::Future<Output = Result<()>>,
    execution: impl std::future::Future<Output = Result<()>>,
) -> Result<()> {
    tokio::select! {biased;
        _=crate::presence::fenced(&mut failed)=>Err(Lost("capture ownership lost".into()).into()),
        _=crate::presence::fenced(&mut stopped)=>Err(Lost("capture stopping".into()).into()),
        _=crate::presence::fenced(&mut fenced)=>Err(Lost("assignment fenced".into()).into()),
        result=monitor=>result.map_err(|error| Lost(format!("maintainer ownership monitor: {error:#}")).into()),
        result=execution=>result,
    }
}

pub(super) fn report(status: &mut Value, result: Result<()>) {
    status["state"] = json!(match &result {
        Ok(()) => "stopped",
        Err(error) if error.is::<crate::worker::Finished>() => "finished",
        Err(error) if error.is::<Lost>() => "lost",
        Err(_) => "failed",
    });
    if let Err(error) = result {
        status["code"] = json!(super::super::running_error_code(&error));
        status["error"] = json!(format!("{error:#}"));
    }
}

pub(super) fn remote_status(status: &Value, target: &str) -> Result<()> {
    match status["state"].as_str().unwrap_or("lost") {
        "starting" | "running" => Ok(()),
        "finished" => Err(crate::worker::Finished.into()),
        "failed" => Err(Failed {
            code: status["code"]
                .as_str()
                .unwrap_or("CDC:ErrRustWorkerFailed")
                .into(),
            message: status["error"]
                .as_str()
                .unwrap_or("remote maintainer failed")
                .into(),
        }
        .into()),
        _ => Err(Lost(format!("maintainer {target} stopped")).into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::pending;

    #[tokio::test]
    async fn canceled_remote_stop_keeps_the_join_and_completed_status_does_not_count_as_work() {
        let (stop, stopping) = watch::channel(false);
        let finished = Arc::new(tokio::sync::Notify::new());
        let waiting = finished.clone();
        let report = Arc::new(StdMutex::new(json!({"state":"running"})));
        let observed = report.clone();
        let handle = tokio::spawn(async move {
            waiting.notified().await;
            observed.lock().unwrap()["state"] = json!("stopped");
        });
        let mut task = super::super::Task {
            revision: 11,
            stop,
            report: report.clone(),
            handle: Some(handle),
            stats: Arc::default(),
            delivery: None,
        };
        assert!(task.active());
        assert!(tokio::time::timeout(Duration::from_millis(20), task.stop())
            .await
            .is_err());
        assert!(*stopping.borrow());
        assert!(task.handle.is_some() && task.active());
        finished.notify_one();
        task.stop().await.unwrap();
        assert!(task.handle.is_none() && !task.active());
        assert_eq!(task.report.lock().unwrap()["state"], "stopped");
        task.stop().await.unwrap();
        assert!(!task.active());
        // A failed join is also consumed exactly once; a later stop must not
        // poll an already-completed JoinHandle and panic inside the HTTP handler.
        let (stop, _stopping) = watch::channel(false);
        let handle = tokio::spawn(async { panic!("controlled remote maintainer task failure") });
        let mut failed = super::super::Task {
            revision: 12,
            stop,
            report,
            handle: Some(handle),
            stats: Arc::default(),
            delivery: None,
        };
        assert!(failed.stop().await.is_err());
        assert!(failed.handle.is_none() && !failed.active());
        failed.stop().await.unwrap();
    }

    fn wire_result(result: Result<()>) -> (Value, Result<()>) {
        let mut status =
            json!({"state":"running","revision":42,"sorter":{"sink_checkpoint_ts":41}});
        report(&mut status, result);
        let reply: Value = serde_json::from_slice(&serde_json::to_vec(&status).unwrap()).unwrap();
        let result = remote_status(&reply, "leaving-capture");
        (reply, result)
    }

    #[tokio::test]
    async fn capture_shutdown_wins_over_ready_execution_failure() {
        for selected in 0..3 {
            for close_sender in [false, true] {
                let (failed_tx, failed) = watch::channel(false);
                let (stopped_tx, stopped) = watch::channel(false);
                let (fenced_tx, fenced) = watch::channel(false);
                let mut senders = vec![Some(failed_tx), Some(stopped_tx), Some(fenced_tx)];
                if close_sender {
                    drop(senders[selected].take());
                } else {
                    senders[selected].as_ref().unwrap().send_replace(true);
                }
                let result = run(failed, stopped, fenced, pending(), async {
                    Err(crate::ddl::Fatal("business failure ready at shutdown".into()).into())
                })
                .await;
                let (reply, result) = wire_result(result);
                assert_eq!(
                    reply["state"], "lost",
                    "signal={selected}, closed={close_sender}"
                );
                assert!(result.unwrap_err().is::<Lost>());
                assert_eq!(reply["revision"], 42);
                assert_eq!(reply["sorter"]["sink_checkpoint_ts"], 41);
            }
        }
    }

    #[tokio::test]
    async fn shutdown_during_inflight_status_remains_reassignable() {
        let (_failed_tx, failed) = watch::channel(false);
        let (stopped_tx, stopped) = watch::channel(false);
        let (_fenced_tx, fenced) = watch::channel(false);
        let entered = Arc::new(tokio::sync::Notify::new());
        let notify = entered.clone();
        let task = tokio::spawn(run(failed, stopped, fenced, pending(), async move {
            notify.notify_one();
            pending().await
        }));
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .unwrap();
        // The status request has already passed its registration/assignment check.
        // It must remain safe if capture shutdown wins before the report is cloned.
        stopped_tx.send_replace(true);
        let (reply, result) = wire_result(
            tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap(),
        );
        assert_eq!(reply["state"], "lost");
        assert!(result.unwrap_err().is::<Lost>());
    }

    #[tokio::test]
    async fn ownership_monitor_loss_remains_reassignable() {
        let (_failed_tx, failed) = watch::channel(false);
        let (_stopped_tx, stopped) = watch::channel(false);
        let (_fenced_tx, fenced) = watch::channel(false);
        let result = run(
            failed,
            stopped,
            fenced,
            async { anyhow::bail!("assignment revision no longer belongs to this actor") },
            pending(),
        )
        .await;
        let (reply, result) = wire_result(result);
        assert_eq!(reply["state"], "lost");
        assert!(result.unwrap_err().is::<Lost>());
    }

    #[tokio::test]
    async fn business_errors_are_not_classified_by_their_text() {
        let (_failed_tx, failed) = watch::channel(false);
        let (_stopped_tx, stopped) = watch::channel(false);
        let (_fenced_tx, fenced) = watch::channel(false);
        let result = run(failed, stopped, fenced, pending(), async {
            anyhow::bail!("capture stopping")
        })
        .await;
        let (reply, result) = wire_result(result);
        assert_eq!(reply["state"], "failed");
        let error = result.unwrap_err();
        let error = error.downcast_ref::<Failed>().unwrap();
        assert_eq!(error.code, "CDC:ErrRustWorkerFailed");
        assert_eq!(error.message, "capture stopping");
    }

    #[test]
    fn terminal_business_and_graceful_states_keep_their_semantics() {
        let (reply, result) = wire_result(Err(crate::worker::Finished.into()));
        assert_eq!(reply["state"], "finished");
        assert!(result.unwrap_err().is::<crate::worker::Finished>());
        let (reply, result) = wire_result(Err(crate::ddl::Fatal("invalid DDL".into()).into()));
        assert_eq!(reply["state"], "failed");
        let error = result.unwrap_err();
        assert!(error.is::<Failed>());
        assert_eq!(
            error.downcast_ref::<Failed>().unwrap().message,
            "invalid DDL"
        );
        let (reply, result) = wire_result(Ok(()));
        assert_eq!(reply["state"], "stopped");
        assert!(result.unwrap_err().is::<Lost>());
        for state in ["starting", "running"] {
            assert!(remote_status(&json!({"state":state}), "capture").is_ok());
        }
    }

    #[tokio::test]
    async fn coordinator_reaps_lost_assignment_without_persisting_a_feed_failure() {
        let (mut manager, _failure) = crate::server::tests::manager();
        manager.manifest.feeds.insert(
            "test".into(),
            serde_json::from_value(json!({
                "id":"test", "table":"test.t", "snapshot":false, "start_ts":41,
                "target_ts":0, "batch_size":8, "state":"normal"
            }))
            .unwrap(),
        );
        manager.persist(manager.manifest.clone()).await.unwrap();
        let path = manager.directory.join("changefeeds.json");
        let before = fs::read(&path).unwrap();
        let (stop, _rx) = watch::channel(false);
        let task = tokio::spawn(async {
            let (reply, result) = wire_result(Err(Lost("capture stopping".into()).into()));
            assert_eq!(reply["state"], "lost");
            result
        });
        while !task.is_finished() {
            tokio::task::yield_now().await;
        }
        manager.workers.insert(
            "test".into(),
            Running {
                stop,
                task,
                ready: watch::channel(true).1,
                operation: None,
            },
        );
        manager.reap().await.unwrap();
        assert!(!manager.workers.contains_key("test"));
        assert_eq!(manager.manifest.feeds["test"].state, "normal");
        assert!(manager.manifest.feeds["test"].last_error.is_none());
        assert_eq!(fs::read(&path).unwrap(), before);
        fs::remove_dir_all(&manager.directory).unwrap();
    }
}
