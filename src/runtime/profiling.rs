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
mod tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    async fn request(query: &str, protobuf: bool) -> Response {
        let mut request = Request::get(format!("/debug/pprof/profile?{query}"));
        if protobuf {
            request = request.header(header::CONTENT_TYPE, "application/protobuf");
        }
        router()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn pprof_rejects_invalid_or_overlapping_requests() {
        // Use a reserved slot so this test never starts a process-wide timer.
        let _permit = CPU.try_acquire().unwrap();
        for query in [
            "seconds=0",
            "seconds=301",
            "frequency=-1",
            "frequency=0",
            "frequency=1001",
            "seconds=bad",
            "format=unknown",
        ] {
            assert_eq!(
                request(query, false).await.status(),
                StatusCode::BAD_REQUEST,
                "{query}"
            );
        }
        assert_eq!(request("", false).await.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn pprof_cpu_profiles_decode_and_render() {
        // SIGPROF must never interrupt unrelated tests running in parallel.
        const CHILD: &str = "TICDC_RS_PPROF_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .env(CHILD, "1")
                .args([
                    "--exact",
                    "profiling::tests::pprof_cpu_profiles_decode_and_render",
                ])
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }

        let long = tokio::spawn(request("seconds=300", false));
        tokio::task::yield_now().await;
        assert_eq!(
            request("seconds=1", false).await.status(),
            StatusCode::CONFLICT
        );
        long.abort();
        assert!(long.await.unwrap_err().is_cancelled());
        let released = tokio::time::timeout(Duration::from_secs(60), CPU.acquire())
            .await
            .unwrap()
            .unwrap();
        drop(released);

        // Keep one thread on CPU even on an otherwise idle test machine.
        let (stop, stopped) = std::sync::mpsc::channel::<()>();
        let load = std::thread::spawn(move || {
            while stopped.try_recv() == Err(std::sync::mpsc::TryRecvError::Empty) {
                std::hint::spin_loop();
            }
        });
        let response = request("seconds=1&frequency=100", true).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/octet-stream"
        );
        let bytes = axum::body::to_bytes(response.into_body(), 16 << 20)
            .await
            .unwrap();
        let profile = pprof::protos::Profile::decode(bytes).unwrap();
        assert_eq!(profile.period, 10_000_000);
        assert!(!profile.sample.is_empty());
        assert!(!profile.location.is_empty());
        for sample in &profile.sample {
            if let Some(&leaf) = sample.location_id.first() {
                let line = &profile.location[leaf as usize - 1].line[0];
                let function = &profile.function[line.function_id as usize - 1];
                let name = &profile.string_table[function.name as usize];
                assert!(!name.starts_with("backtrace::backtrace::"), "{name}");
            }
        }

        let response = request("seconds=1", false).await;
        drop(stop);
        load.join().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "image/svg+xml");
        let bytes = axum::body::to_bytes(response.into_body(), 16 << 20)
            .await
            .unwrap();
        assert!(std::str::from_utf8(&bytes).unwrap().contains("<svg"));
    }
}
