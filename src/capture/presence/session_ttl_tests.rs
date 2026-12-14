use super::*;

#[tokio::test]
async fn capture_session_ttl_rejects_invalid_values_before_connecting() {
    let (failed, _) = watch::channel(false);
    let result = Presence::register_with_ttl(
        "not-a-PD-endpoint",
        "invalid-ttl",
        "127.0.0.1:1",
        failed,
        Default::default(),
        4,
    )
    .await;
    assert!(result
        .err()
        .unwrap()
        .to_string()
        .contains("at least 5 seconds"));
}

async fn granted_ttl(endpoint: &str, lease: i64) -> i64 {
    let response: serde_json::Value = reqwest::Client::new()
        .post(format!("{endpoint}/v3/lease/timetolive"))
        .timeout(Duration::from_secs(3))
        .json(&json!({"ID": lease.to_string()}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    response["grantedTTL"].as_str().unwrap().parse().unwrap()
}

#[tokio::test]
#[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
async fn capture_session_ttl_is_used_by_pd_without_changing_admission_ttl() {
    let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
    let cluster = format!("capture-ttl-{}", uuid::Uuid::new_v4());
    let (failed, _) = watch::channel(false);
    let mut custom = Presence::register_with_ttl(
        &endpoint,
        &cluster,
        "127.0.0.1:1",
        failed,
        Default::default(),
        20,
    )
    .await
    .unwrap();
    assert_eq!(granted_ttl(&endpoint, custom.lease).await, 20);
    assert!(custom.try_lead().await.unwrap());
    let authority = custom.authority().unwrap();
    let mut admission = authority
        .admission("capture-ttl", true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(granted_ttl(&endpoint, admission.lease.unwrap()).await, 10);
    let (failed, _) = watch::channel(false);
    let mut default = Presence::register(&endpoint, &cluster, "127.0.0.1:2", failed)
        .await
        .unwrap();
    assert_eq!(granted_ttl(&endpoint, default.lease).await, 10);
    custom.registration().check().await.unwrap();
    authority.check().await.unwrap();
    admission.authority.check().await.unwrap();
    admission.close().await;
    default.close().await;
    custom.close().await;
    println!(
        "NATIVE_CAPTURE_TTL_CONFIG_COMPLETE capture_ttl=20 default_capture_ttl=10 admission_ttl=10"
    );
}
