        use super::*;

        #[tokio::test]
        async fn inspecting_slow_event_configuration_preserves_counted_actions() {
            let name = format!("slow-configuration-{}", uuid::Uuid::new_v4());
            enable(&name, "2*return(true)").await.unwrap();
            assert_eq!(configured(&name).await, cfg!(feature = "failpoints"));
            assert_eq!(configured(&name).await, cfg!(feature = "failpoints"));
            if cfg!(feature = "failpoints") {
                assert!(active(&name).await);
                assert!(active(&name).await);
            }
            assert!(!active(&name).await);
            disable(&name).await.unwrap();
        }

        #[cfg(feature = "failpoints")]
        #[tokio::test]
        async fn mysql_hang_is_cancellable_and_counted() {
            use super::super::mysql_delay_with;
            use std::time::Duration;
            use tokio::time::timeout;

            let canonical = "ticdc-rs/sql/MySQLSinkHangLongTime";
            let mut registry =
                Registry::parse(&format!("{canonical}=0*return(true)"))
                    .unwrap();
            let (_sender, stop) = watch::channel(false);
            timeout(
                Duration::from_millis(100),
                mysql_delay_with(canonical, &stop, registry.eval(canonical)),
            )
            .await
            .unwrap()
            .unwrap();
            registry.disable(canonical).await.unwrap();
            timeout(
                Duration::from_millis(100),
                mysql_delay_with(canonical, &stop, registry.eval(canonical)),
            )
            .await
            .unwrap()
            .unwrap();
            registry.enable(canonical, "off").await.unwrap();
            assert_eq!(registry.eval(canonical).await, Some(Value::Null));
            // Native off is active/null; the DML callback ignores its value.
            {
                let (sender, stop) = watch::channel(false);
                let pending = mysql_delay_with(canonical, &stop, registry.eval(canonical));
                tokio::pin!(pending);
                assert!(timeout(Duration::from_millis(25), &mut pending)
                    .await
                    .is_err());
                sender.send(true).unwrap();
                assert!(timeout(Duration::from_millis(100), &mut pending)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is::<crate::worker::Stopped>());
            }

            let registry = Registry::parse(&format!("{canonical}=1*return(true)")).unwrap();
            let (_cancelled, stopped) = watch::channel(true);
            assert!(
                mysql_delay_with(canonical, &stopped, registry.eval(canonical))
                    .await
                    .unwrap_err()
                    .is::<crate::worker::Stopped>()
            );
            {
                let (sender, stop) = watch::channel(false);
                let pending = mysql_delay_with(canonical, &stop, registry.eval(canonical));
                tokio::pin!(pending);
                assert!(timeout(Duration::from_millis(25), &mut pending)
                    .await
                    .is_err());
                sender.send(true).unwrap();
                assert!(timeout(Duration::from_millis(100), &mut pending)
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is::<crate::worker::Stopped>());
            }
            timeout(
                Duration::from_millis(100),
                mysql_delay_with(canonical, &stop, registry.eval(canonical)),
            )
            .await
            .unwrap()
            .unwrap();
            let registry = Registry::parse(&format!("{canonical}Unknown=return(true)")).unwrap();
            timeout(
                Duration::from_millis(100),
                mysql_delay_with(canonical, &stop, registry.eval(canonical)),
            )
            .await
            .unwrap()
            .unwrap();
        }

        #[tokio::test]
        async fn sleep_evaluation_matches_the_pinned_native_library() {
            let cases: Vec<Value> = serde_json::from_str(include_str!(
                "../../../../tests/fixtures/failpoint-sleep-native.json"
            ))
            .unwrap();
            assert_eq!(cases.len(), 28);
            for case in cases {
                let term = case["term"].as_str().unwrap();
                let parsed = Registry::parse(&format!("point={term}"));
                assert_eq!(parsed.is_ok(), case["enabled"], "{term}");
                let Ok(registry) = parsed else { continue };
                for expected in case["calls"].as_array().unwrap() {
                    let actual = registry.eval("point").await;
                    assert_eq!(actual.is_some(), expected["active"], "{term}");
                    if let Some(actual) = actual {
                        assert_eq!(actual, expected["value"], "{term}");
                    }
                }
            }
        }

        #[tokio::test]
        async fn sleep_yields_and_cancellation_keeps_the_remaining_count() {
            let mut registry =
                Registry::parse("point=2*sleep(40)->return(9);other=return(7)").unwrap();
            let point = registry.points["point"].clone();
            let first = tokio::spawn(async move { point.eval("point").await });
            tokio::task::yield_now().await;
            assert!(!first.is_finished());
            assert_eq!(registry.eval("other").await, Some(json!(7)));
            first.abort();
            assert!(first.await.unwrap_err().is_cancelled());
            let begin = std::time::Instant::now();
            assert_eq!(registry.eval("point").await, Some(Value::Null));
            assert!(begin.elapsed() >= std::time::Duration::from_millis(40));
            assert_eq!(registry.eval("point").await, Some(json!(9)));
            registry.disable("point").await.unwrap();
            assert_eq!(registry.eval("point").await, None);
        }

        #[tokio::test]
        async fn api_replacement_and_disable_share_runtime_counts_without_listing_environment_points(
        ) {
            let mut registry = Registry::parse("env=2*return(13)").unwrap();
            assert!(registry.list().is_empty());
            assert_eq!(registry.eval("env").await, Some(json!(13)));
            registry.enable("z", "2*return(7)").await.unwrap();
            registry.enable("a", "return(false)").await.unwrap();
            assert_eq!(
                serde_json::to_value(registry.list()).unwrap(),
                json!([
                    {"name":"a","expr":"return(false)"},{"name":"z","expr":"2*return(7)"}
                ])
            );
            assert_eq!(registry.eval("z").await, Some(json!(7)));
            assert!(registry.enable("z", "return(nil)").await.is_err());
            assert_eq!(registry.eval("z").await, Some(json!(7)));
            assert_eq!(registry.eval("z").await, None);
            registry.enable("z", "1*return(9)").await.unwrap();
            assert_eq!(registry.eval("z").await, Some(json!(9)));
            assert_eq!(registry.eval("z").await, None);
            registry.disable("z").await.unwrap();
            registry.disable("z").await.unwrap();
            assert!(registry.disable("missing").await.is_err());
            registry.enable("env", "return(42)").await.unwrap();
            assert_eq!(registry.eval("env").await, Some(json!(42)));
            registry.disable("env").await.unwrap();
            assert_eq!(registry.eval("env").await, None);
            assert_eq!(registry.list().len(), 1);
        }

        #[tokio::test]
        async fn counted_callback_terms_match_pinned_go_evaluations() {
            let cases: Vec<Value> = serde_json::from_str(include_str!(
                "../../../../tests/fixtures/failpoint-terms-native.json"
            ))
            .unwrap();
            assert_eq!(cases.len(), 21);
            for case in cases {
                let term = case["term"].as_str().unwrap();
                let registry = Registry::parse(&format!("point={term}"));
                assert_eq!(
                    registry.is_ok(),
                    case["enabled"].as_bool().unwrap(),
                    "{term}"
                );
                let Ok(registry) = registry else { continue };
                for expected in case["calls"].as_array().unwrap() {
                    let actual = registry.eval("point").await;
                    assert_eq!(
                        actual.is_some(),
                        expected["active"].as_bool().unwrap(),
                        "{term}"
                    );
                    if let Some(value) = actual {
                        assert_eq!(value, expected["value"], "{term}");
                    }
                }
            }
        }

        #[tokio::test]
        async fn names_and_replacements_keep_independent_counts() {
            let registry =
                Registry::parse("a=1*return(true);b=2*return(false);a=3*return(7)").unwrap();
            assert_eq!(registry.eval("missing").await, None);
            for _ in 0..3 {
                assert_eq!(registry.eval("a").await, Some(json!(7)));
            }
            assert_eq!(registry.eval("a").await, None);
            assert_eq!(registry.eval("b").await, Some(json!(false)));
            assert_eq!(registry.eval("b").await, Some(json!(false)));
            assert_eq!(registry.eval("b").await, None);
            assert!(Registry::parse("point=return(nil)").is_err());
            assert!(Registry::parse("point=1πreturn(true)").is_err());
            assert!(Registry::parse("point=panic(1)").is_err());
            assert!(Registry::parse("point=1*return(true);").is_err());
        }

        #[tokio::test]
        async fn concurrent_calls_consume_one_shared_count() {
            let registry = Arc::new(Registry::parse("point=7*return(true)").unwrap());
            let tasks = (0..64)
                .map(|_| {
                    let registry = registry.clone();
                    tokio::spawn(async move { registry.eval("point").await.is_some() })
                })
                .collect::<Vec<_>>();
            let mut active = 0;
            for task in tasks {
                active += usize::from(task.await.unwrap());
            }
            assert_eq!(active, 7);
        }

        #[tokio::test]
        async fn pause_results_match_the_pinned_native_library() {
            let cases: Vec<Value> = serde_json::from_str(include_str!(
                "../../../../tests/fixtures/failpoint-pause-native.json"
            ))
            .unwrap();
            assert_eq!(cases.len(), 16);
            let result =
                |value: Option<Value>| serde_json::json!({"active":value.is_some(),"value":value});
            for case in cases {
                let parsed = Registry::parse(&format!("point={}", case["term"].as_str().unwrap()));
                assert_eq!(parsed.is_ok(), case["enabled"], "{case}");
                let Ok(mut registry) = parsed else { continue };
                if let Some(prefix) = case["prefix"].as_array() {
                    for expected in prefix {
                        assert_eq!(result(registry.eval("point").await), *expected, "{case}");
                    }
                }
                let point = registry.points["point"].clone();
                let task = tokio::spawn(async move { point.eval("point").await });
                // This test uses one runtime thread: an immediate action runs
                // to completion, while pause yields with the point lock held.
                tokio::task::yield_now().await;
                assert_eq!(!task.is_finished(), case["blocked"], "{case}");
                registry.disable("point").await.unwrap();
                assert_eq!(result(task.await.unwrap()), case["released"], "{case}");
                assert_eq!(
                    result(registry.eval("point").await),
                    case["disabled"],
                    "{case}"
                );
            }
        }

        #[tokio::test]
        async fn cancelling_one_pause_preserves_the_point_and_other_waiters() {
            let mut registry = Registry::parse("point=2*pause->return(9);other=return(7)").unwrap();
            let point = registry.points["point"].clone();
            let first = tokio::spawn(async move { point.eval("point").await });
            tokio::task::yield_now().await;
            assert!(!first.is_finished());
            assert_eq!(registry.eval("other").await, Some(json!(7)));
            first.abort();
            assert!(first.await.unwrap_err().is_cancelled());
            let point = registry.points["point"].clone();
            let second = tokio::spawn(async move { point.eval("point").await });
            tokio::task::yield_now().await;
            assert!(!second.is_finished());
            registry.disable("point").await.unwrap();
            assert_eq!(second.await.unwrap(), Some(Value::Null));
            assert_eq!(registry.eval("point").await, None);
        }
    
