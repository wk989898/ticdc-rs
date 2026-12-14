use super::*;

#[derive(serde::Deserialize)]
struct Member {
    url: String,
    pid: u32,
    start_ticks: u64,
}

fn signal(member: &Member, name: &str) {
    let stat = std::fs::read_to_string(format!("/proc/{}/stat", member.pid)).unwrap();
    let fields = stat
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .collect::<Vec<_>>();
    assert_eq!(
        fields[19].parse::<u64>().unwrap(),
        member.start_ticks,
        "owned PD process changed"
    );
    assert!(std::process::Command::new("kill")
        .args([name, &member.pid.to_string()])
        .status()
        .unwrap()
        .success());
}

async fn records(endpoint: &str, prefix: &[u8]) -> Vec<crate::mvccpb::KeyValue> {
    let channel = crate::tls::Transport::default()
        .channel(endpoint)
        .await
        .unwrap();
    KvClient::new(channel)
        .range(RangeRequest {
            key: prefix.to_vec(),
            range_end: crate::discovery::prefix_end(prefix),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .kvs
}

async fn timestamp(pd: &mut crate::source::Pd) {
    // PD can reject a request while the selected member is shutting down.
    // Check read availability within the existing PD RPC deadline; never let
    // this test's recovery loop extend a caller's Region refresh operation.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if pd.tso().await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires three owned PD members, one foreign PD and exact process identities"]
async fn capture_and_admission_keep_their_leases_across_pd_member_loss_and_fence_after_deadline() {
    let members: Vec<Member> =
        serde_json::from_str(&std::env::var("BLACKHOLE_TEST_PD_MEMBERS").unwrap()).unwrap();
    assert_eq!(members.len(), 3);
    let foreign = std::env::var("BLACKHOLE_TEST_FOREIGN_PD").unwrap();
    let down = std::env::var("BLACKHOLE_TEST_DOWN_PD").unwrap();
    let discovery = crate::source::Pd::connect(&members[0].url).await.unwrap();
    let mut client = crate::pdpb::pd_client::PdClient::new(discovery.etcd_channel());
    let response = client
        .get_members(crate::pdpb::GetMembersRequest::default())
        .await
        .unwrap()
        .into_inner();
    let leader = response.leader.unwrap();
    let target = members
        .iter()
        .find(|member| {
            !leader.client_urls.iter().any(|url| {
                reqwest::Url::parse(url).unwrap() == reqwest::Url::parse(&member.url).unwrap()
            })
        })
        .unwrap();
    let endpoints = format!("{down},{},{foreign}", target.url);
    let mut config = crate::worker::Config::from_env().unwrap();
    config.pd = endpoints;
    let mut pd = config.connect_pd().await.unwrap();
    assert_eq!(pd.cluster_id, discovery.cluster_id);
    let foreign_pd = crate::source::Pd::connect(&foreign).await.unwrap();
    assert_ne!(pd.cluster_id, foreign_pd.cluster_id);
    let cluster = format!("pd-failover-{}", uuid::Uuid::new_v4());
    let prefix = format!("/tidb/cdc/{cluster}/");
    assert!(records(&foreign, prefix.as_bytes()).await.is_empty());
    let (fatal, failed) = watch::channel(false);
    let mut presence = Presence::register_bound_with_ttl(
        pd.connections.clone(),
        &cluster,
        "127.0.0.1:1",
        fatal,
        Default::default(),
        20,
    )
    .await
    .unwrap();
    assert!(presence.try_lead().await.unwrap());
    let authority = presence.authority().unwrap();
    let mut admission = authority
        .admission("pd-failover", true)
        .await
        .unwrap()
        .unwrap();
    let lease = presence.lease;
    let admission_lease = admission.lease.unwrap();
    let revision = presence.epoch;
    assert_eq!(
        reqwest::Url::parse(&pd.connections.connected().unwrap()).unwrap(),
        reqwest::Url::parse(&target.url).unwrap()
    );
    signal(target, "-TERM");
    // More than the original capture TTL: the same native records must have
    // been renewed through another member, without re-registering the capture.
    let until = Instant::now() + Duration::from_secs(23);
    while Instant::now() < until {
        authority.check().await.unwrap();
        admission.authority.check().await.unwrap();
        timestamp(&mut pd).await;
        let reopened = config.clone().connect_pd().await.unwrap();
        assert_eq!(reopened.cluster_id, discovery.cluster_id);
        assert!(!*failed.borrow());
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(presence.lease, lease);
    assert_eq!(admission.lease, Some(admission_lease));
    assert_ne!(
        reqwest::Url::parse(&pd.connections.connected().unwrap()).unwrap(),
        reqwest::Url::parse(&target.url).unwrap()
    );
    let survivor = members
        .iter()
        .find(|member| member.pid != target.pid)
        .unwrap();
    let rows = records(&survivor.url, prefix.as_bytes()).await;
    assert!(rows
        .iter()
        .any(|row| row.key.ends_with(presence.capture_id.as_bytes())
            && row.lease == lease
            && row.create_revision as u64 == revision));
    assert!(records(&foreign, prefix.as_bytes()).await.is_empty());
    config
        .connect_pd()
        .await
        .unwrap()
        .label_metadata()
        .await
        .unwrap();
    let mut foreign_config = config.clone();
    foreign_config.pd = foreign.clone();
    assert!(foreign_config
        .connect_pd()
        .await
        .err()
        .unwrap()
        .to_string()
        .contains("changed after source binding"));
    let lost_at = Instant::now();
    for member in members.iter().filter(|member| member.pid != target.pid) {
        signal(member, "-STOP");
    }
    let mut capture_failed = failed.clone();
    let mut admission_failed = admission.authority.subscribe();
    tokio::time::timeout(Duration::from_secs(22), async {
        tokio::join!(fenced(&mut capture_failed), fenced(&mut admission_failed));
    })
    .await
    .unwrap();
    assert!(lost_at.elapsed() <= Duration::from_secs(22));
    for member in members.iter().filter(|member| member.pid != target.pid) {
        signal(member, "-CONT");
    }
    // Successful connectivity cannot revive either of the fenced authorities.
    let restored = Instant::now() + Duration::from_secs(20);
    while pd.tso().await.is_err() {
        assert!(Instant::now() < restored, "PD quorum did not recover");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(authority.check().await.is_err());
    assert!(admission.authority.check().await.is_err());
    assert!(*failed.borrow());
    assert!(records(&foreign, prefix.as_bytes()).await.is_empty());
    admission.close().await;
    presence.close().await;
    println!("NATIVE_PD_FAILOVER_COMPLETE unavailable_first_seed=true killed_active_follower=true same_capture_lease=true same_admission_lease=true renewed_beyond_capture_ttl=true foreign_cluster_unmodified=true deadline_fenced=true authority_never_revived=true");
    println!("NATIVE_PD_SOURCE_BINDING_COMPLETE new_worker_clients_keep_source=true changed_seed_list_rejected=true metadata_HTTP_uses_bound_cluster=true");
}
