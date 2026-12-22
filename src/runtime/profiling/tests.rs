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
