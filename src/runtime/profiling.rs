//! Per-process CPU profiling shared by the capture and redo HTTP servers.
use anyhow::{Context, Result};
use axum::{
    extract::Query,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use pprof::{protos::Message, ProfilerGuardBuilder};
use std::time::Duration;
use tokio::{net::TcpListener, sync::Semaphore, task::spawn_blocking};
use tokio_util::task::AbortOnDropHandle;

// pprof installs a process-wide SIGPROF handler and timer.
static CPU: Semaphore = Semaphore::const_new(1);

pub(crate) fn router() -> Router {
    Router::new().route(
        "/debug/pprof/profile",
        get(profile).head(|| async { StatusCode::METHOD_NOT_ALLOWED }),
    )
}

pub(crate) async fn serve_redo() -> Result<AbortOnDropHandle<()>> {
    let listener = TcpListener::bind("127.0.0.1:6060")
        .await
        .context("bind redo pprof server on 127.0.0.1:6060")?;
    log::info!("redo pprof listening on {}", listener.local_addr()?);
    Ok(AbortOnDropHandle::new(tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, router()).await {
            log::error!("redo pprof server failed: {error}");
        }
    })))
}

#[derive(serde::Deserialize)]
struct Options {
    seconds: Option<u64>,
    frequency: Option<i32>,
    format: Option<Format>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "lowercase")]
enum Format {
    Svg,
    Protobuf,
}

async fn profile(Query(options): Query<Options>, headers: HeaderMap) -> Response {
    let seconds = options.seconds.unwrap_or(10);
    let frequency = options.frequency.unwrap_or(99);
    if !(1..=300).contains(&seconds) || !(1..=1000).contains(&frequency) {
        return (
            StatusCode::BAD_REQUEST,
            "expected seconds=1..300 and frequency=1..1000",
        )
            .into_response();
    }
    // Match TiKV's Content-Type convention. The query parameter also works
    // with clients such as go tool pprof that cannot set request headers.
    let format = options.format.unwrap_or_else(|| {
        if headers
            .get(header::CONTENT_TYPE)
            .is_some_and(|v| v == "application/protobuf")
        {
            Format::Protobuf
        } else {
            Format::Svg
        }
    });
    let Ok(permit) = CPU.try_acquire() else {
        return (StatusCode::CONFLICT, "CPU profiling already in progress").into_response();
    };
    let content_type = match format {
        Format::Protobuf => "application/octet-stream",
        Format::Svg => "image/svg+xml",
    };
    match collect(seconds, frequency, format, permit).await {
        Ok(bytes) if bytes.is_empty() => StatusCode::NO_CONTENT.into_response(),
        Ok(bytes) => (
            [
                (header::CONTENT_TYPE, content_type),
                (
                    header::CONTENT_DISPOSITION,
                    "attachment; filename=\"cpu_profile\"",
                ),
                (header::CACHE_CONTROL, "no-store"),
            ],
            bytes,
        )
            .into_response(),
        Err(error) => {
            log::error!("CPU profiling failed: {error:#}");
            (StatusCode::INTERNAL_SERVER_ERROR, "CPU profiling failed").into_response()
        }
    }
}

async fn collect(
    seconds: u64,
    frequency: i32,
    format: Format,
    permit: tokio::sync::SemaphorePermit<'static>,
) -> Result<Vec<u8>> {
    // Symbol loading and report generation can block. Keep the permit with
    // the guard even if the client disconnects during a blocking task.
    let (guard, permit) = spawn_blocking(move || {
        let guard = ProfilerGuardBuilder::default()
            .frequency(frequency)
            .blocklist(&["libc", "libgcc", "pthread", "vdso"])
            .build()?;
        Ok::<_, pprof::Error>((guard, permit))
    })
    .await??;
    tokio::time::sleep(Duration::from_secs(seconds)).await;
    spawn_blocking(move || {
        let _permit = permit;
        let report = guard
            .report()
            .frames_post_processor(|stack| {
                // pprof 0.15 removes the signal handler, but its unwinder can
                // remain above the interrupted code and take all flat CPU time.
                let prefix = stack
                    .frames
                    .iter()
                    .take_while(|frame| {
                        frame.iter().all(|symbol| {
                            let name = symbol.name();
                            name.starts_with("backtrace::backtrace::")
                                || name.starts_with("<pprof::backtrace::")
                        })
                    })
                    .count();
                stack.frames.drain(..prefix);
            })
            .build()?;
        drop(guard);
        match format {
            Format::Protobuf => Ok(report.pprof()?.encode_to_vec()),
            Format::Svg => {
                let mut svg = Vec::new();
                report.flamegraph(&mut svg)?;
                Ok(svg)
            }
        }
    })
    .await?
}

#[cfg(test)]
#[path = "profiling/tests.rs"]
mod tests;
