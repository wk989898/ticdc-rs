use super::*;
fn identity(name: &str, id: u32) -> super::super::super::keyspace::Identity {
    super::super::super::keyspace::Identity {
        name: name.into(),
        id,
    }
}

#[tokio::test]
async fn keyspace_identity_keeps_same_feed_and_table_producers_independent() {
    let groups: Groups = Arc::default();
    let mut a = request();
    a.keyspace = Some(identity("a", 1));
    let mut b = a.clone();
    b.keyspace = Some(identity("b", 2));
    let (first, mut first_retired) = GroupOwner::replace(&groups, &a, "first", &[14]);
    let (other, mut other_retired) = GroupOwner::replace(&groups, &b, "other", &[14]);
    assert!(
        matches!(
            first_retired.as_mut().unwrap().try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ),
        "another keyspace retired the producer"
    );
    let (retry, mut retry_retired) = GroupOwner::replace(&groups, &a, "retry", &[14]);
    tokio::time::timeout(Duration::from_secs(1), first_retired.unwrap())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        other_retired.as_mut().unwrap().try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(matches!(
        retry_retired.as_mut().unwrap().try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    drop(first);
    assert_eq!(groups.lock().unwrap().len(), 2);
    drop((other, retry));
    assert!(groups.lock().unwrap().is_empty());
}

#[tokio::test]
async fn keyspace_identity_rejects_a_legacy_response_before_rows_or_watermarks() {
    let mut scoped = request();
    scoped.keyspace = Some(identity("a", 1));
    let (error, frames, stats) = receive_for(scoped, vec![committed_frame(20)]).await;
    assert!(error.to_string().contains("keyspace identity"), "{error:#}");
    assert!(frames.is_empty());
    assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
}

#[test]
fn keyspace_identity_wire_omits_classic_and_preserves_zero_as_api_v2() {
    let legacy = serde_json::to_value(request()).unwrap();
    assert!(legacy.get("keyspace").is_none());
    assert!(serde_json::from_value::<Subscribe>(legacy.clone())
        .unwrap()
        .keyspace
        .is_none());
    let mut scoped = legacy;
    scoped["keyspace"] = json!({"name":"zero","id":0});
    let request: Subscribe = serde_json::from_value(scoped.clone()).unwrap();
    assert_eq!(request.keyspace, Some(identity("zero", 0)));
    assert_eq!(serde_json::to_value(request).unwrap(), scoped);
}

#[tokio::test]
async fn keyspace_identity_header_is_required_and_must_match_on_every_connection() {
    for (scope, header, valid) in [
        (Some(1), Some("1"), true),
        (Some(0), Some("0"), true),
        (Some(1), Some("2"), false),
        (None, Some("1"), false),
        (Some(1), Some("01"), false),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = Router::new().route(
            PATH,
            post(move || async move {
                let mut response = (
                    [
                        ("x-ticdc-rs-capture-id", "worker"),
                        ("x-ticdc-rs-event-protocol", "1"),
                    ],
                    Body::from(committed_frame(20)),
                )
                    .into_response();
                if let Some(header) = header {
                    response.headers_mut().insert(
                        "x-ticdc-rs-keyspace-id",
                        axum::http::HeaderValue::from_static(header),
                    );
                }
                response
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut subscription = request();
        subscription.keyspace = scope.map(|id| identity("test", id));
        let (sender, mut receiver) = mpsc::channel(8);
        let result = receive_remote(
            address.to_string(),
            subscription,
            7,
            sender,
            drop_flow(),
            Default::default(),
        )
        .await;
        let mut frames = Vec::new();
        while let Some(frame) = receiver.recv().await {
            frames.push(frame.unwrap());
        }
        assert!(result.is_err());
        assert_eq!(frames.len(), usize::from(valid));
        if !valid {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("keyspace identity"));
        }
        server.abort();
        let _ = server.await;
    }
}

#[tokio::test]
#[ignore = "requires a genuine owned NextGen PD/CSE/TiDB stack with PD etcd"]
async fn native_scoped_managed_collector_and_retained_prefix() {
    use sqlx::{Connection, Executor};
    let result=tokio::time::timeout(Duration::from_secs(90),async {
        let endpoint=std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();
        let sql_uri=std::env::var("TICDC_TEST_NEXTGEN_SQL").unwrap();
        let mut sql=sqlx::MySqlConnection::connect(&sql_uri).await.unwrap();
        sql.execute("CREATE DATABASE x204_remote_probe").await.unwrap();
        sql.execute("CREATE TABLE x204_remote_probe.t (id INT PRIMARY KEY,v INT)").await.unwrap();
        let table=Table::load(&reqwest::Client::new(),"http://127.0.0.1:10080/schema/x204_remote_probe/t","x204_remote_probe","t").await.unwrap();
        let pd=Pd::connect(&endpoint).await.unwrap();
        let mut scoped=Pd::connect_keyspace(&endpoint,Default::default(),Some("keyspace1")).await.unwrap();
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let address=listener.local_addr().unwrap();
        let token=uuid::Uuid::new_v4().to_string();let cluster=format!("scoped-remote-{token}");
        let (failed,failure)=watch::channel(false);let (stop,stopped)=watch::channel(false);
        let mut presence=crate::presence::Presence::register(&endpoint,&cluster,&address.to_string(),failed).await.unwrap();
        assert!(presence.try_lead().await.unwrap());let authority=presence.authority().unwrap();
        let root=std::env::temp_dir().join(format!("native-scoped-remote-{token}"));
        let mut base=crate::worker::Config::from_env().unwrap();base.pd=endpoint.clone();base.upstream=sql_uri.clone();base.sorter=crate::sorter::Spec{memory_quota_bytes:8<<20,disk_quota_bytes:64<<20};
        let service=Service::new(base,presence.registration(),pd.clone(),root.join("service"),stopped,failure).unwrap();let inspect=service.clone();
        let server=tokio::spawn(async move{axum::serve(listener,service.router()).await.unwrap()});
        let (_cancel,mut control)=crate::worker::Control::new(sql_uri);
        control.downstream="mysql://root@127.0.0.1:4000".into();control.authority=Some(authority.clone());control.sorter_dir=root.join("client");control.sorter=crate::sorter::Spec{memory_quota_bytes:8<<20,disk_quota_bytes:64<<20};
        let now=scoped.tso().await.unwrap();let checkpoint=(now.0 as u64)<<18|now.1 as u64;
        let feed=format!("{}:managed:{token}:scoped",pd.cluster_id);
        let mut puller=Puller::connect(&mut scoped,&[&table],checkpoint,true,&feed,&mut control).await.unwrap();
        assert!(puller.collector.is_some()&&!puller.source_ranges.is_empty());
        sql.execute("INSERT INTO x204_remote_probe.t VALUES(1,10)").await.unwrap();
        let now=scoped.tso().await.unwrap();let first=(now.0 as u64)<<18|now.1 as u64;
        while puller.pipeline.frontier()<first {puller.next(&mut control).await.unwrap();}
        assert_eq!(native_rows(&mut puller,first).await.len(),1);
        let scopes=inspect.sessions.lock().unwrap().values().map(|v|v["keyspace"].clone()).collect::<Vec<_>>();
        assert_eq!(scopes,vec![serde_json::to_value(scoped.keyspace_identity().unwrap()).unwrap()]);assert!(inspect.pd.keyspace_meta().is_none());
        // A forged name/ID pair is rejected before replacing the live producer.
        let mut forged=request();forged.source=pd.cluster_id;forged.capture=authority.capture_id.clone();forged.coordinator=authority.capture_id.clone();forged.epoch=authority.coordinator_epoch;forged.feed=feed.clone();forged.checkpoint=checkpoint;forged.tables=vec![serde_json::from_str(&table.fingerprint).unwrap()];forged.keyspace=Some(identity("keyspace1",2));
        let response=reqwest::Client::new().post(format!("http://{address}{PATH}")).json(&forged).send().await.unwrap();assert_eq!(response.status(),503);assert!(response.text().await.unwrap().contains("keyspace identity"));
        assert_eq!(inspect.sessions.lock().unwrap().len(),1);
        let resume=Resume::retain(puller,&[&table],&control).expect("complete managed prefix must be retained");let retained=resume.frontier();assert!(retained>=first);
        let mut puller=Puller::connect_cached(&mut scoped,&[&table],checkpoint,true,&feed,&mut control,Some(resume)).await.unwrap();
        assert_eq!(puller.cached_through,retained);assert_eq!(puller.pipeline.checkpoint,checkpoint);
        sql.execute("UPDATE x204_remote_probe.t SET v=11 WHERE id=1").await.unwrap();sql.execute("DELETE FROM x204_remote_probe.t WHERE id=1").await.unwrap();
        let now=scoped.tso().await.unwrap();let final_tso=(now.0 as u64)<<18|now.1 as u64;
        while puller.pipeline.frontier()<final_tso {puller.next(&mut control).await.unwrap();}
        let rows=native_rows(&mut puller,final_tso).await;assert_eq!(rows.len(),3);assert_eq!(rows.iter().map(|r|r.op_type).collect::<Vec<_>>(),vec![1,1,2]);
        assert_eq!(table.stored_values(&rows[0].key,&rows[0].value).unwrap(),vec!["1","10"]);assert_eq!(table.stored_values(&rows[1].key,&rows[1].value).unwrap(),vec!["1","11"]);assert_eq!(table.stored_values(&rows[1].key,&rows[1].old_value).unwrap(),vec!["1","10"]);assert_eq!(table.stored_values(&rows[2].key,&rows[2].old_value).unwrap(),vec!["1","11"]);
        assert!(rows.iter().all(|row|table.matches_key(&row.key)&&row.commit_ts>checkpoint));
        println!("NEXTGEN_MANAGED_REMOTE keyspace_id={:?} checkpoint={} retained={} final={} rows={} old_values_verified=true forged_scope_rejected=true",scoped.codec().id(),checkpoint,retained,final_tso,rows.len());
        drop(puller);stop.send_replace(true);
        tokio::time::timeout(Duration::from_secs(5),async{while !inspect.sessions.lock().unwrap().is_empty(){tokio::time::sleep(Duration::from_millis(20)).await;}}).await.unwrap();
        presence.close().await;server.abort();let _=server.await;drop(inspect);std::fs::remove_dir_all(root).unwrap();
    }).await;
    result.unwrap();
}

async fn native_rows(puller: &mut Puller, upper: u64) -> Vec<cdcpb::event::Row> {
    let mut rows = Vec::new();
    let mut stamp = puller.pipeline.store.first(upper).await.unwrap();
    while let Some(ts) = stamp {
        rows.extend(puller.pipeline.store.batch(ts, &[], None).await.unwrap());
        stamp = puller.pipeline.store.next_stamp(ts, upper).await.unwrap();
    }
    rows
}
