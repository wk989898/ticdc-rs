use super::*;
use crate::kernel::Kind;
use crate::source::scoped_gc_test::Fixture;
#[test]
fn kernel_build_name_and_persisted_binding_remain_explicit() {
    assert_eq!(Kind::Classic.name(), "Classic");
    assert_eq!(Kind::Nextgen.name(), "Next Generation");
    assert_eq!(
        Kind::compiled(),
        if cfg!(feature = "nextgen") {
            Kind::Nextgen
        } else {
            Kind::Classic
        }
    );
    let (manager, _) = super::super::tests::manager();
    let classic = serde_json::to_value(&manager.manifest.binding).unwrap();
    assert!(classic.get("kernel").is_none());
    let mut next = manager.manifest.binding.clone();
    next.kernel = Kind::Nextgen;
    assert!(next != manager.manifest.binding);
    assert_eq!(serde_json::to_value(next).unwrap()["kernel"], "nextgen");
    fs::remove_dir_all(&manager.directory).unwrap();
}
async fn echo(Query(query): Query<ApiQuery>) -> Json<Value> {
    Json(match query.selected {
        Some(scope) => {
            json!({"name":scope.name,"id":scope.identity.map(|i|i.id),"pd_bound":scope.pd.is_some()})
        }
        None => json!({"unbound":true}),
    })
}
async fn request(method: &str, path: &str, fixture: &Fixture) -> (u16, Value) {
    use tower::ServiceExt;
    let pd = Pd::connect(&fixture.url()).await.unwrap();
    let app = Router::new()
        .route("/api/v2/changefeeds", get(echo).post(echo))
        .route("/api/v2/changefeeds/same/pause", post(echo))
        .route("/api/v2/verify_table", post(echo))
        .layer(axum::middleware::from_fn_with_state(
            ScopeState {
                kind: Kind::Nextgen,
                pd,
            },
            middleware,
        ));
    let response = app
        .oneshot(
            axum::http::Request::builder()
                .method(method)
                .uri(path)
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}
#[tokio::test]
async fn routed_scope_requires_name_before_handler_and_keeps_metadata_only_names() {
    let fixture = Fixture::new().await;
    for (method, path) in [
        ("GET", "/api/v2/changefeeds"),
        ("POST", "/api/v2/changefeeds"),
        ("POST", "/api/v2/changefeeds/same/pause"),
        ("POST", "/api/v2/verify_table"),
    ] {
        let (status, body) = request(method, path, &fixture).await;
        assert_eq!(status, 400, "{path} {body}");
        assert_eq!(body["error_code"], "CDC:ErrAPIInvalidParam");
        assert!(body["error_msg"]
            .as_str()
            .unwrap()
            .contains("please specify --keyspace or -k"));
    }
    let (status, body) = request(
        "POST",
        "/api/v2/changefeeds/same/pause?keyspace=already-deleted",
        &fixture,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["name"], "already-deleted");
    assert_eq!(body["pd_bound"], false);
}
#[tokio::test]
async fn routed_data_scope_loads_authoritative_pd_and_preserves_error_classes() {
    let fixture = Fixture::new().await;
    for (name, id) in [("keyspace1", 1), ("SYSTEM", 0xfffffe)] {
        let (status, body) = request(
            "POST",
            &format!("/api/v2/verify_table?keyspace={name}"),
            &fixture,
        )
        .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["name"], name);
        assert_eq!(body["id"], id);
        assert_eq!(body["pd_bound"], true);
    }
    let (status, body) = request("POST", "/api/v2/changefeeds?keyspace=missing", &fixture).await;
    assert_eq!(status, 400);
    assert_eq!(body["error_code"], "CDC:ErrAPIInvalidParam");
    assert!(body["error_msg"]
        .as_str()
        .unwrap()
        .contains("does not exist"));
    let (status, body) =
        request("POST", "/api/v2/changefeeds?keyspace=unavailable", &fixture).await;
    assert_eq!(status, 500, "{body}");
    assert_eq!(body["error_code"], "CDC:ErrPDEtcdAPIError");
}
#[test]
fn routed_same_name_lookup_and_lists_use_persisted_name_scope_not_default_or_current_pd() {
    let (mut manager, _) = super::super::tests::manager();
    manager.manifest.binding.kernel = Kind::Nextgen;
    for (name, id) in [("keyspace1", 1), ("SYSTEM", 0xfffffe)] {
        let entry:Entry=serde_json::from_value(json!({"id":"same","keyspace":{"name":name,"id":id},"table":"test.items","snapshot":false,"batch_size":8,"state":"stopped","error":null})).unwrap();
        manager.manifest.feeds.insert(entry.storage_key(), entry);
    }
    let q = ApiQuery {
        selected: Some(Selected::named("SYSTEM")),
        ..Default::default()
    };
    assert_eq!(
        manager.api_id(&q, "same").unwrap(),
        "keyspace:16777214:same"
    );
    assert!(manager
        .api_matches(&q, &manager.manifest.feeds["keyspace:16777214:same"])
        .unwrap());
    assert!(!manager
        .api_matches(&q, &manager.manifest.feeds["keyspace:1:same"])
        .unwrap());
    let absent = ApiQuery {
        selected: Some(Selected::named("deleted")),
        ..Default::default()
    };
    assert_eq!(manager.api_id(&absent, "same").unwrap(), "same");
    fs::remove_dir_all(&manager.directory).unwrap();
}

#[test]
fn managed_ddl_identity_uses_persisted_keyspace_and_rejects_mismatch() {
    for (name, id) in [("keyspace1", 1), ("SYSTEM", 16777214), ("zero", 0)] {
        let scope = crate::source::KeyspaceIdentity {
            name: name.into(),
            id,
        };
        let feed = format!("7:managed:controller:keyspace:{id}:same");
        assert_eq!(
            crate::ddl_ts::managed_changefeed(&feed, Some(&scope)).unwrap(),
            Some(format!("{name}/same"))
        );
        assert!(crate::ddl_ts::managed_changefeed(
            &format!("7:managed:controller:keyspace:{}:same", id + 1),
            Some(&scope)
        )
        .is_err());
        assert!(
            crate::ddl_ts::managed_changefeed("7:managed:controller:same", Some(&scope)).is_err()
        );
        assert!(crate::ddl_ts::managed_changefeed(&feed, None).is_err());
        assert!(
            crate::ddl_ts::managed_changefeed(&format!("{feed}/table/42"), Some(&scope))
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(
        crate::ddl_ts::managed_changefeed("7:managed:controller:same", None).unwrap(),
        Some("default/same".into())
    );
    assert!(crate::ddl_ts::managed_changefeed("standalone", None)
        .unwrap()
        .is_none());
}
#[test]
fn native_duplicate_changefeed_maps_to_upstream_server_error() {
    assert_eq!(
        PreflightError::already_exists("same")
            .into_response()
            .status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
}
