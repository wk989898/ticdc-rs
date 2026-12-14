    use super::*;
    use sqlx::Connection;

    #[tokio::test]
    #[ignore = "requires owned SQL target and real PD via OWNER_RESIGN_TEST_TARGET/PD"]
    async fn coordinator_resignation_fences_live_sql_and_stale_reconnects() {
        let target = std::env::var("OWNER_RESIGN_TEST_TARGET").unwrap();
        let pd = std::env::var("OWNER_RESIGN_TEST_PD").unwrap();
        let cluster = format!("sql-resign-{}", uuid::Uuid::new_v4());
        let (failed_a, failure_a) = tokio::sync::watch::channel(false);
        let (failed_b, failure_b) = tokio::sync::watch::channel(false);
        let mut a = crate::presence::Presence::register(&pd, &cluster, "127.0.0.1:1", failed_a)
            .await
            .unwrap();
        let mut b = crate::presence::Presence::register(&pd, &cluster, "127.0.0.1:2", failed_b)
            .await
            .unwrap();
        assert!(a.try_lead().await.unwrap());
        assert!(!b.try_lead().await.unwrap());
        let registration = a.registration();
        let old = a.authority().unwrap();
        let feed = format!("1:managed:{cluster}:fencing");
        let mut first = crate::sql_sink::connect(&target).await.unwrap();
        let first_id = claim_with_id(&mut first, Some(&old), &feed, None)
            .await
            .unwrap()
            .unwrap();
        a.resign().await.unwrap();
        assert!(b.try_lead().await.unwrap());
        assert!(!a.try_lead().await.unwrap());
        let next = b.authority().unwrap();
        let mut second = crate::sql_sink::connect(&target).await.unwrap();
        let second_id = claim_with_id(&mut second, Some(&next), &feed, None)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(first_id, second_id);
        assert!(first.execute("SELECT 1").await.is_err());
        let mut stale = crate::sql_sink::connect(&target).await.unwrap();
        assert!(claim(&mut stale, Some(&old), &feed, None).await.is_err());
        assert_eq!(
            sqlx::query_scalar::<_, u64>(
                "SELECT session_id FROM tidb_cdc.worker_sessions WHERE feed=?"
            )
            .bind(&feed)
            .fetch_one(&mut second)
            .await
            .unwrap(),
            second_id
        );
        assert_eq!(
            sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(&mut second)
                .await
                .unwrap(),
            1
        );
        b.resign().await.unwrap();
        assert!(a.try_lead().await.unwrap());
        let current = a.authority().unwrap();
        assert!(current.epoch > next.epoch && next.epoch > old.epoch);
        let mut third = crate::sql_sink::connect(&target).await.unwrap();
        let third_id = claim_with_id(&mut third, Some(&current), &feed, None)
            .await
            .unwrap()
            .unwrap();
        assert!(second.execute("SELECT 1").await.is_err());
        assert!(claim(&mut stale, Some(&next), &feed, None).await.is_err());
        assert_eq!(
            sqlx::query_scalar::<_, u64>(
                "SELECT session_id FROM tidb_cdc.worker_sessions WHERE feed=?"
            )
            .bind(&feed)
            .fetch_one(&mut third)
            .await
            .unwrap(),
            third_id
        );
        registration.check().await.unwrap();
        assert!(!*failure_a.borrow() && !*failure_b.borrow());
        release(&mut third, &feed).await.unwrap();
        sqlx::query("DELETE FROM tidb_cdc.worker_sessions WHERE feed=?")
            .bind(&feed)
            .execute(&mut third)
            .await
            .unwrap();
        a.close().await;
        b.close().await;
        println!("PASS: real coordinator resignation kills old SQL holders and rejects stale reconnects without killing captures");
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL target and real PD via DDL_GATE_TEST_TARGET/PD"]
    async fn current_parent_admits_after_a_newer_child_ddl_gate() {
        let target = std::env::var("DDL_GATE_TEST_TARGET").unwrap();
        let pd = std::env::var("DDL_GATE_TEST_PD").unwrap();
        let id = uuid::Uuid::new_v4().simple().to_string();
        let cluster = format!("ddl-gate-{id}");
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&pd, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let source = crate::source::Pd::connect(&pd).await.unwrap().cluster_id;
        let feed = format!("{source}:managed:{id}:gate");
        let slot = crate::dispatcher::slot(&feed);
        let parent = root
            .assign(&feed, b"parent".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let child = parent
            .assign(&slot, b"child".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(child.epoch > parent.epoch);
        let mut job = crate::sql_sink::connect(&target).await.unwrap();
        let job_role = format!("{feed}/ddl/1/accepted");
        claim(&mut job, Some(&child), &job_role, None)
            .await
            .unwrap();
        let job_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut job)
            .await
            .unwrap();
        let mut down = crate::sql_sink::connect(&target).await.unwrap();
        fence_ddl(&mut down, Some(&child), &feed, &[job_id])
            .await
            .unwrap();
        parent.check().await.unwrap();
        let gate = Role::DdlGate.key(&feed);
        let previous: u64 =
            sqlx::query_scalar("SELECT epoch FROM tidb_cdc.worker_sessions WHERE feed=?")
                .bind(&gate)
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert!(previous >= child.epoch);
        // An exact, still-current parent must remain able to fence this shared
        // gate without changing its feed assignment or killing accepted jobs.
        fence_ddl(&mut down, Some(&parent), &feed, &[job_id])
            .await
            .unwrap();
        parent.check().await.unwrap();
        assert_eq!(
            parent.assignment(&feed).await.unwrap().unwrap().1,
            parent.epoch
        );
        assert!(used(&mut down, &name(&job_role)).await.unwrap().is_some());
        assert_eq!(
            sqlx::query_scalar::<_, u64>("SELECT CONNECTION_ID()")
                .fetch_one(&mut job)
                .await
                .unwrap(),
            job_id
        );
        let current: u64 =
            sqlx::query_scalar("SELECT epoch FROM tidb_cdc.worker_sessions WHERE feed=?")
                .bind(&gate)
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert!(current > previous);
        parent
            .assign(&slot, b"successor".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(fence_ddl(&mut down, Some(&child), &feed, &[job_id])
            .await
            .is_err());
        assert_eq!(
            sqlx::query_scalar::<_, u64>("SELECT epoch FROM tidb_cdc.worker_sessions WHERE feed=?")
                .bind(&gate)
                .fetch_one(&mut down)
                .await
                .unwrap(),
            current
        );
        assert!(used(&mut down, &name(&job_role)).await.unwrap().is_some());
        job.close().await.unwrap();
        down.close().await.unwrap();
        presence.close().await;
        println!("PASS: current parent reenters shared DDL admission after a newer child; accepted job stays live and stale child is rejected");
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL target and real PD via DDL_GATE_TEST_TARGET/PD"]
    async fn ddl_admission_serializes_live_holders_and_fences_a_lost_lease() {
        let target = std::env::var("DDL_GATE_TEST_TARGET").unwrap();
        let pd = std::env::var("DDL_GATE_TEST_PD").unwrap();
        let id = uuid::Uuid::new_v4().simple().to_string();
        let cluster = format!("ddl-lease-{id}");
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&pd, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let source = crate::source::Pd::connect(&pd).await.unwrap().cluster_id;
        let feed = format!("{source}:managed:{id}:lease");
        let parent = root
            .assign(&feed, b"parent".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let child = parent
            .assign(
                &crate::dispatcher::slot(&feed),
                b"child".to_vec(),
                &root.capture_id,
            )
            .await
            .unwrap();
        let mut first = crate::sql_sink::connect(&target).await.unwrap();
        let mut first_gate = claim_ddl_gate(&mut first, Some(&child), &feed)
            .await
            .unwrap();
        let first_epoch = first_gate.as_ref().unwrap().authority.epoch;
        let waiting = tokio::spawn({
            let target = target.clone();
            let feed = feed.clone();
            let parent = parent.clone();
            async move {
                let mut connection = crate::sql_sink::connect(&target).await.unwrap();
                let gate = claim_ddl_gate(&mut connection, Some(&parent), &feed)
                    .await
                    .unwrap();
                (connection, gate)
            }
        });
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            !waiting.is_finished(),
            "a valid holder must not be preempted"
        );
        assert_eq!(
            sqlx::query_scalar::<_, u64>("SELECT CAST(1 AS UNSIGNED)")
                .fetch_one(&mut first)
                .await
                .unwrap(),
            1
        );
        release_ddl_gate(&mut first, &feed, &mut first_gate)
            .await
            .unwrap();
        let (mut second, mut second_gate) = tokio::time::timeout(Duration::from_secs(20), waiting)
            .await
            .unwrap()
            .unwrap();
        let second_epoch = second_gate.as_ref().unwrap().authority.epoch;
        assert!(second_epoch > first_epoch);
        // Revoke just the admission lease while leaving the old SQL session
        // alive, as with a lost/expired lease before its client can clean up.
        let retired = second_gate.as_ref().unwrap().authority.clone();
        second_gate.as_mut().unwrap().close().await;
        parent.check().await.unwrap();
        child.check().await.unwrap();
        assert!(used(&mut first, &name(&Role::DdlGate.key(&feed)))
            .await
            .unwrap()
            .is_some());
        let mut replacement = crate::sql_sink::connect(&target).await.unwrap();
        let mut replacement_gate = tokio::time::timeout(
            Duration::from_secs(20),
            claim_ddl_gate(&mut replacement, Some(&parent), &feed),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(replacement_gate.as_ref().unwrap().authority.epoch > second_epoch);
        assert!(sqlx::query("SELECT 1").execute(&mut second).await.is_err());
        let mut late = crate::sql_sink::connect(&target).await.unwrap();
        let late_role = format!("{feed}/ddl/2/late");
        assert!(claim(&mut late, Some(&retired), &late_role, None)
            .await
            .is_err());
        assert_eq!(
            sqlx::query_scalar::<_, u64>(
                "SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.worker_connections WHERE feed=?"
            )
            .bind(&late_role)
            .fetch_one(&mut replacement)
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            sqlx::query_scalar::<_, u64>("SELECT CAST(1 AS UNSIGNED)")
                .fetch_one(&mut replacement)
                .await
                .unwrap(),
            1
        );
        release_ddl_gate(&mut replacement, &feed, &mut replacement_gate)
            .await
            .unwrap();
        assert!(used(&mut first, &name(&Role::DdlGate.key(&feed)))
            .await
            .unwrap()
            .is_none());
        first.close().await.unwrap();
        let _ = second.close().await;
        late.close().await.unwrap();
        replacement.close().await.unwrap();
        presence.close().await;
        println!("PASS: live DDL admissions serialize; loss of a lease drains its SQL holder and rejects late job registration without fencing the valid parent");
    }
