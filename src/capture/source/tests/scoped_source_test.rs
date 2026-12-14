use super::*;

#[tonic::async_trait]
impl crate::keyspacepb::keyspace_server::Keyspace for Rpc {
    async fn load_keyspace(
        &self,
        request: tonic::Request<crate::keyspacepb::LoadKeyspaceRequest>,
    ) -> Result<tonic::Response<crate::keyspacepb::LoadKeyspaceResponse>, tonic::Status> {
        assert_eq!(
            request
                .metadata()
                .get("pd-forwarded-host")
                .unwrap()
                .to_str()
                .unwrap(),
            *self.pd.leader.lock().unwrap()
        );
        let request = request.into_inner();
        assert_eq!(request.header.unwrap().cluster_id, 42);
        let mut response = crate::keyspacepb::LoadKeyspaceResponse {
            header: pd_header(),
            ..Default::default()
        };
        if request.name == "missing" {
            response.header.as_mut().unwrap().error = Some(pdpb::Error {
                r#type: 9,
                message: "ENTRY_NOT_FOUND".into(),
            });
        } else {
            if request.name == "wrong-cluster" {
                response.header.as_mut().unwrap().cluster_id = 43;
            }
            response.keyspace = Some(crate::keyspacepb::KeyspaceMeta {
                id: if request.name == "oversized" {
                    1 << 24
                } else {
                    1
                },
                state: if request.name == "disabled" { 1 } else { 0 },
                name: if request.name == "renamed" {
                    "other".into()
                } else {
                    request.name
                },
                ..Default::default()
            });
        }
        Ok(tonic::Response::new(response))
    }
}

#[tokio::test]
async fn pd_keyspace_loading_binds_metadata_and_rejects_bad_responses() {
    let wire = wire().await;
    let endpoint = format!("http://{}", wire.address);
    let pd = Pd::connect_keyspace(&endpoint, Default::default(), Some("keyspace1"))
        .await
        .unwrap();
    assert_eq!(pd.codec().id(), Some(1));
    assert_eq!(pd.keyspace_meta().unwrap().name, "keyspace1");
    for (name, expected) in [
        ("wrong-cluster", "cluster mismatch"),
        ("oversized", "24 bits"),
        ("renamed", "different keyspace name"),
    ] {
        let error = Pd::connect_keyspace(&endpoint, Default::default(), Some(name))
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains(expected), "{error:#}");
    }
    let error = Pd::connect_keyspace(&endpoint, Default::default(), Some("missing"))
        .await
        .err()
        .unwrap();
    assert_eq!(
        error
            .downcast_ref::<super::super::keyspace::LoadError>()
            .unwrap()
            .code,
        9
    );
    assert_eq!(Pd::connect(&endpoint).await.unwrap().codec().id(), None);
}

#[tokio::test]
async fn scoped_source_translates_requests_rows_and_retry_once() {
    let mut wire = wire().await;
    let endpoint = format!("http://{}", wire.address);
    let mut pd = Pd::connect_keyspace(&endpoint, Default::default(), Some("keyspace1"))
        .await
        .unwrap();
    let codec = pd.codec();
    let table = extension_table(1);
    let key = [table.prefix.clone(), vec![1]].concat();
    let (start, end) = table.spans().remove(0);
    let (wire_start, wire_end) = codec.encode_comparable_range(&start, &end).unwrap();
    *wire.pd.topology.lock().await = vec![discovered(7, &wire_start, &wire_end, &wire)];
    let root = std::env::temp_dir().join(format!("scoped-source-{}", uuid::Uuid::new_v4()));
    let (_stop, mut control) = crate::worker::Control::new(String::new());
    control.sorter_dir = root.clone();
    let mut puller = Puller::connect_local(&mut pd, &[&table], 10, true, "scoped", &control)
        .await
        .unwrap();
    let first = wire.request().await;
    assert_eq!((&first.start_key, &first.end_key), (&wire_start, &wire_end));
    assert_eq!(
        (
            &puller.subscriptions[&7].request.start_key,
            &puller.subscriptions[&7].request.end_key
        ),
        (&start, &end)
    );
    send(
        &wire,
        vec![
            entries(
                7,
                first.request_id,
                vec![
                    committed(&codec.encode_key(&key), 20, b"first"),
                    initialized(),
                ],
            ),
            resolved(7, first.request_id, 25),
        ],
    )
    .await;
    frontier(&mut puller, &mut control, 25).await;
    assert_eq!(
        puller.pipeline.store.batch(20, &[], None).await.unwrap()[0].key,
        key
    );
    send(
        &wire,
        vec![region_error(
            7,
            first.request_id,
            cdcpb::Error {
                epoch_not_match: Some(vec![]),
                ..Default::default()
            },
        )],
    )
    .await;
    let second = registration(&mut wire, &mut puller, &mut control).await;
    assert_eq!(
        (&second.start_key, &second.end_key),
        (&wire_start, &wire_end)
    );
    assert!(second.request_id > first.request_id);
    assert_eq!(second.checkpoint_ts, 25);
    let foreign = crate::keyspace::Codec::txn(2)
        .unwrap()
        .encode_key(&key)
        .into_owned();
    send(
        &wire,
        vec![
            entries(
                7,
                first.request_id,
                vec![committed(&foreign, 30, b"obsolete")],
            ),
            entries(
                7,
                second.request_id,
                vec![
                    committed(&codec.encode_key(&key), 30, b"second"),
                    initialized(),
                ],
            ),
            resolved(7, second.request_id, 35),
        ],
    )
    .await;
    frontier(&mut puller, &mut control, 35).await;
    let mut rows = puller.pipeline.store.batch(20, &[], None).await.unwrap();
    rows.extend(puller.pipeline.store.batch(30, &[], None).await.unwrap());
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.key == key));
    drop(puller);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "requires the genuine owned NextGen PD/CSE/TiDB stack"]
async fn native_scoped_cdc_insert_update_delete_reconnect() {
    use sqlx::{Connection, Executor};
    let result=tokio::time::timeout(Duration::from_secs(90),async {
        let endpoint=std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();let sql_uri=std::env::var("TICDC_TEST_NEXTGEN_SQL").unwrap();
        let mut sql=sqlx::MySqlConnection::connect(&sql_uri).await.unwrap();
        sql.execute("CREATE DATABASE x202_source_probe").await.unwrap();
        sql.execute("CREATE TABLE x202_source_probe.t (id INT PRIMARY KEY, v INT)").await.unwrap();
        let mut pd=Pd::connect_keyspace(&endpoint,Default::default(),Some("keyspace1")).await.unwrap();
        let system=Pd::connect_keyspace(&endpoint,Default::default(),Some("SYSTEM")).await.unwrap();assert_ne!(pd.codec().id(),system.codec().id());
        let now=pd.tso().await.unwrap();let checkpoint=(now.0 as u64)<<18|now.1 as u64;
        let mut snapshot=crate::metadata::Snapshot::open(pd.clone(),checkpoint).await.unwrap();
        let dbs=snapshot.hash(b"DBs").await.unwrap();assert!(dbs.iter().any(|(_,v)|serde_json::from_slice::<serde_json::Value>(v).unwrap()["db_name"]["L"]=="x202_source_probe"));
        let mut sys_snapshot=crate::metadata::Snapshot::open(system.clone(),checkpoint).await.unwrap();let sys_dbs=sys_snapshot.hash(b"DBs").await.unwrap();assert!(!sys_dbs.is_empty());assert!(sys_dbs.iter().all(|(_,v)|serde_json::from_slice::<serde_json::Value>(v).unwrap()["db_name"]["L"]!="x202_source_probe"));
        let table=Table::load(&reqwest::Client::new(),"http://127.0.0.1:10080/schema/x202_source_probe/t","x202_source_probe","t").await.unwrap();
        let root=std::env::temp_dir().join(format!("native-scoped-source-{}",uuid::Uuid::new_v4()));
        let(_stop,mut control)=crate::worker::Control::new(sql_uri);control.sorter_dir=root.clone();
        let mut puller=Puller::connect(&mut pd,&[&table],checkpoint,true,"native-scoped",&mut control).await.unwrap();
        sql.execute("INSERT INTO x202_source_probe.t VALUES (1,10)").await.unwrap();
        let now=pd.tso().await.unwrap();let first=(now.0 as u64)<<18|now.1 as u64;
        while puller.pipeline.frontier()<first {puller.next(&mut control).await.unwrap();}
        assert_eq!(read_through(&mut puller,first).await.len(),1);
        let(address,generation)=puller.stores.iter().map(|(a,s)|(a.clone(),s.generation)).next().unwrap();
        puller.fail_store(StoreFailure{address,generation,error:anyhow::anyhow!("explicit local reconnect probe")}).await.unwrap();
        sql.execute("UPDATE x202_source_probe.t SET v=11 WHERE id=1").await.unwrap();
        sql.execute("DELETE FROM x202_source_probe.t WHERE id=1").await.unwrap();
        let now=pd.tso().await.unwrap();let final_tso=(now.0 as u64)<<18|now.1 as u64;
        while puller.pipeline.frontier()<final_tso {puller.next(&mut control).await.unwrap();}
        let rows=read_through(&mut puller,final_tso).await;assert_eq!(rows.len(),3);
        assert_eq!(rows.iter().map(|r|r.op_type).collect::<Vec<_>>(),vec![1,1,2]);
        assert_eq!(table.stored_values(&rows[0].key,&rows[0].value).unwrap(),vec!["1","10"]);
        assert_eq!(table.stored_values(&rows[1].key,&rows[1].value).unwrap(),vec!["1","11"]);
        assert_eq!(table.stored_values(&rows[1].key,&rows[1].old_value).unwrap(),vec!["1","10"]);
        assert_eq!(table.stored_values(&rows[2].key,&rows[2].old_value).unwrap(),vec!["1","11"]);
        assert!(rows.iter().all(|row|table.matches_key(&row.key)&&row.commit_ts>checkpoint));
        println!("NEXTGEN_SCOPED_CDC_RECONNECT user_id={:?} system_id={:?} checkpoint={} final={} table_id={} rows={} old_values_verified=true",pd.codec().id(),system.codec().id(),checkpoint,final_tso,table.id,rows.len());
        drop(puller);std::fs::remove_dir_all(root).unwrap();
    }).await;
    result.unwrap();
}

async fn read_through(puller: &mut Puller, upper: u64) -> Vec<Row> {
    let mut result = Vec::new();
    let mut stamp = puller.pipeline.store.first(upper).await.unwrap();
    while let Some(ts) = stamp {
        result.extend(puller.pipeline.store.batch(ts, &[], None).await.unwrap());
        stamp = puller.pipeline.store.next_stamp(ts, upper).await.unwrap();
    }
    result
}

#[tokio::test]
async fn keyspace_identity_binds_pd_and_rejects_stale_or_disabled_scopes() {
    let wire = wire().await;
    let pd = Pd::connect(&format!("http://{}", wire.address))
        .await
        .unwrap();
    let identity = super::super::keyspace::Identity {
        name: "keyspace1".into(),
        id: 1,
    };
    let scoped = pd.source_for_keyspace(Some(&identity)).await.unwrap();
    assert_eq!(scoped.keyspace_identity(), Some(identity.clone()));
    assert!(pd.keyspace_meta().is_none());
    let mut stale = identity.clone();
    stale.id = 2;
    assert!(pd
        .source_for_keyspace(Some(&stale))
        .await
        .err()
        .unwrap()
        .to_string()
        .contains("keyspace identity"));
    let disabled = super::super::keyspace::Identity {
        name: "disabled".into(),
        id: 1,
    };
    assert!(pd
        .source_for_keyspace(Some(&disabled))
        .await
        .err()
        .unwrap()
        .to_string()
        .contains("not enabled"));
    assert!(scoped.source_for_keyspace(None).await.is_err());
    assert!(pd
        .source_for_keyspace(None)
        .await
        .unwrap()
        .keyspace_meta()
        .is_none());
}

#[tokio::test]
async fn gc_retirement_binds_disabled_scope_and_rejects_unconfirmed_scope() {
    let wire = wire().await;
    let pd = Pd::connect(&format!("http://{}", wire.address))
        .await
        .unwrap();
    let identity = |name: &str, id| super::super::keyspace::Identity {
        name: name.into(),
        id,
    };
    let disabled = identity("disabled", 1);
    let bound = pd
        .source_for_gc_retirement(Some(&disabled))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bound.keyspace_identity(), Some(disabled.clone()));
    assert!(pd.source_for_keyspace(Some(&disabled)).await.is_err());
    assert!(pd.keyspace_meta().is_none());
    for retired in [identity("missing", 1), identity("keyspace1", 2)] {
        assert!(pd
            .source_for_gc_retirement(Some(&retired))
            .await
            .unwrap()
            .is_none());
    }
    for unknown in [identity("wrong-cluster", 1), identity("oversized", 1)] {
        assert!(pd.source_for_gc_retirement(Some(&unknown)).await.is_err());
    }
    assert!(bound.source_for_gc_retirement(None).await.is_err());
}
