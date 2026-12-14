use super::*;
use crate::source::scoped_gc_test::Fixture;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

fn configured(name: &str, id: u32, cluster: u64) -> Binding {
    Binding {
        scope: Some(KeyspaceIdentity {
            name: name.into(),
            id,
        }),
        cluster: Some(cluster),
    }
}
#[test]
fn scoped_source_sql_identity_uses_real_codec_name_id_and_cluster_rows() {
    let cases: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/source-identity-native.json"
    ))
    .unwrap();
    let rows = cases["sql_identity"].as_object().unwrap();
    assert_eq!(rows.len(), 5);
    let user = rows["4000"]["stdout"]
        .as_str()
        .unwrap()
        .lines()
        .collect::<Vec<_>>();
    let cluster = user[1].parse::<u64>().unwrap();
    let binding = configured("keyspace1", 1, cluster);
    for (port, row) in rows {
        let text = row["stdout"].as_str().unwrap().lines().collect::<Vec<_>>();
        let (name, id) = text[0].split_once('\t').unwrap();
        assert_eq!(
            binding.check_values(name, id, text[1]).is_ok(),
            matches!(port.as_str(), "4000" | "4001"),
            "port {port}"
        );
    }
    for (name, id, cluster) in [
        ("keyspace1", "0", cluster.to_string()),
        ("keyspace1", "+1", cluster.to_string()),
        ("", "", cluster.to_string()),
        ("keyspace1", "1", "0".into()),
    ] {
        assert!(binding.check_values(name, id, &cluster).is_err());
    }
    assert!(Binding::default().check_values("", "", "").is_ok());
}

struct Http {
    url: String,
    info: Arc<Mutex<Value>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Http {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn http(name: &str) -> Http {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let info = Arc::new(Mutex::new(
        json!({"ddl_id":"node-a","ip":"127.0.0.1","listening_port":4000,"status_port":port,"keyspace":name,"start_timestamp":1}),
    ));
    let current = info.clone();
    let app = axum::Router::new().route(
        "/info",
        axum::routing::get(move || {
            let current = current.clone();
            async move { axum::Json(current.lock().unwrap().clone()) }
        }),
    );
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Http {
        url: format!("http://127.0.0.1:{port}"),
        info,
        task,
    }
}
async fn pd(fixture: &Fixture, name: &str) -> Pd {
    Pd::connect_keyspace(&fixture.url(), Default::default(), Some(name))
        .await
        .unwrap()
}

#[tokio::test]
async fn scoped_source_status_requires_live_registration_in_selected_metadata_namespace() {
    let fixture = Fixture::new().await;
    let http = http("keyspace1").await;
    let pd = pd(&fixture, "keyspace1").await;
    let key = b"/keyspaces/tidb/1/tidb/server/info/node-a";
    fixture.put_metadata(
        key,
        &serde_json::to_vec(&*http.info.lock().unwrap()).unwrap(),
    );
    let binding = configured("keyspace1", 1, pd.cluster_id);
    binding
        .status(&Default::default(), &http.url, &pd)
        .await
        .unwrap();
    assert_eq!(fixture.metadata_requests(), vec![key.to_vec()]);
}

#[tokio::test]
async fn scoped_source_status_rejects_other_keyspace_and_assumed_system_nodes() {
    let fixture = Fixture::new().await;
    let http = http("keyspace1").await;
    let pd = pd(&fixture, "SYSTEM").await;
    let binding = configured("SYSTEM", 0xfffffe, pd.cluster_id);
    assert!(binding
        .status(&Default::default(), &http.url, &pd)
        .await
        .is_err());
    http.info.lock().unwrap()["keyspace"] = json!("SYSTEM");
    http.info.lock().unwrap()["assumed_keyspace"] = json!("SYSTEM");
    assert!(binding
        .status(&Default::default(), &http.url, &pd)
        .await
        .is_err());
    assert!(fixture.metadata_requests().is_empty());
}

#[tokio::test]
async fn scoped_source_metadata_range_normalizes_only_the_selected_scope() {
    let fixture = Fixture::new().await;
    let pd = pd(&fixture, "keyspace1").await;
    fixture.put_metadata(b"/keyspaces/tidb/1/tidb/server/info/node-a", b"registered");
    let rows = pd
        .metadata_range(b"/tidb/server/info/node-a", false)
        .await
        .unwrap();
    assert_eq!(rows.kvs.len(), 1);
    assert_eq!(rows.kvs[0].key, b"/tidb/server/info/node-a");
    assert_eq!(rows.kvs[0].value, b"registered");
    fixture.override_metadata_key(Some(
        b"/keyspaces/tidb/16777214/tidb/server/info/node-a".to_vec(),
    ));
    assert!(pd
        .metadata_range(b"/tidb/server/info/node-a", false)
        .await
        .is_err());
}
