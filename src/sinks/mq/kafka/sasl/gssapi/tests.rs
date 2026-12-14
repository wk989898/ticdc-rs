    use super::*;
    #[test]
    fn complete_binary_gssapi_passwords_are_preserved_before_worker_spawn() {
        let options = Gssapi {
            auth_type: 1,
            password: Bytes(b"fixture-password\0wrong-suffix".to_vec()),
            disable_pafxfast: true,
            ..Default::default()
        };
        assert!(validate(&options).is_ok());
        let restored: Gssapi =
            serde_json::from_slice(&serde_json::to_vec(&options).unwrap()).unwrap();
        assert_eq!(restored.password.0, b"fixture-password\0wrong-suffix");
        assert!(restored.disable_pafxfast);
    }
    #[tokio::test]
    async fn worker_entry_refuses_missing_and_non_stream_descriptors() {
        use std::{os::fd::AsRawFd, process::Stdio};
        let file = std::fs::File::open("/dev/null").unwrap();
        let datagram = std::os::unix::net::UnixDatagram::unbound().unwrap();
        for descriptor in [None, Some(file.as_raw_fd()), Some(datagram.as_raw_fd())] {
            let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "kafka::sasl::gssapi::tests::worker_entry_rejects_malformed_requests",
                    "--nocapture",
                ])
                .env("TICDC_GSSAPI_TEST_WORKER", "fd3-v1")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true);
            unsafe {
                command.pre_exec(move || {
                    if let Some(fd) = descriptor {
                        if libc::dup2(fd, 3) < 0 || libc::fcntl(3, libc::F_SETFD, 0) < 0 {
                            return Err(std::io::Error::last_os_error());
                        }
                    } else {
                        libc::close(3);
                    }
                    Ok(())
                });
            }
            let mut child = command.spawn().unwrap();
            let status = tokio::time::timeout(std::time::Duration::from_secs(3), child.wait())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                status.code(),
                Some(1),
                "descriptor {descriptor:?} must cause a clean error"
            );
        }
    }
    #[tokio::test]
    async fn worker_entry_rejects_malformed_requests() {
        if std::env::var("TICDC_GSSAPI_TEST_WORKER").as_deref() == Ok("fd3-v1") {
            std::process::exit(if worker_main().is_ok() { 0 } else { 1 });
        }
        let mut worker = Worker::spawn(None).unwrap();
        worker
            .send(Request::Challenge {
                token: Bytes(vec![]),
            })
            .await
            .unwrap();
        let error = worker.token(false).await.unwrap_err();
        assert!(error.to_string().contains("expected an initial request"));
        let status = worker.child.as_mut().unwrap().wait().await.unwrap();
        assert_eq!(status.code(), Some(1));
        worker.child.take();
    }
    #[tokio::test]
    async fn cancelled_worker_is_killed_and_reaped_without_changing_parent_configuration() {
        let before = std::env::var_os("KRB5_CONFIG");
        let options = Gssapi {
            config: Bytes(b"/unused/private-feed.conf".to_vec()),
            ..Default::default()
        };
        let worker = Worker::spawn(Some(&options)).unwrap();
        let pid = worker.child.as_ref().unwrap().id().unwrap();
        drop(worker);
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while std::path::Path::new(&format!("/proc/{pid}")).exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(std::env::var_os("KRB5_CONFIG"), before);
    }
