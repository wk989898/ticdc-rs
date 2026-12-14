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
#[path = "lifecycle/tests.rs"]
mod tests;
