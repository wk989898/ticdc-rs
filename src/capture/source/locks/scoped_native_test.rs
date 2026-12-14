use super::*;

#[tokio::test]
#[ignore = "requires the genuine owned NextGen stack and independently seeded MVCC locks"]
async fn native_scoped_lock_resolution() {
    let path = std::env::var("TICDC_TEST_NEXTGEN_LOCK_MANIFEST").unwrap();
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let endpoint = manifest["PD"].as_str().unwrap();
    let pd = Pd::connect_keyspace(endpoint, Default::default(), Some("keyspace1"))
        .await
        .unwrap();
    let result = resolve_counted(
        pd.clone(),
        manifest["Region"].as_u64().unwrap(),
        manifest["Cutoff"].as_u64().unwrap(),
    )
    .await
    .unwrap();
    assert!(result.scanned >= 1036, "{result:?}");
    assert!(result.resolved >= 1034, "{result:?}");
    println!(
        "NEXTGEN_SCOPED_LOCKS keyspace_id={:?} scanned={} resolved={}",
        pd.codec().id(),
        result.scanned,
        result.resolved
    );
}
