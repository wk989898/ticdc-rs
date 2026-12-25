//! Validate request scope once and preserve it through typed query extraction.
use super::*;
use axum::{
    extract::{FromRequestParts, Request},
    http::{request::Parts, Method, Uri},
    middleware::Next,
};
use serde::de::DeserializeOwned;
#[derive(Clone)]
pub(super) struct Selected {
    pub kind: crate::kernel::Kind,
    pub name: Option<String>,
    pub identity: Option<crate::source::KeyspaceIdentity>,
    pub pd: Option<Pd>,
}
impl Selected {
    pub(super) fn classic() -> Self {
        Self {
            kind: crate::kernel::Kind::Classic,
            name: None,
            identity: None,
            pd: None,
        }
    }
    pub(super) fn bind_observation(&self, mut state: Observation) -> Observation {
        if let Some(pd) = &self.pd {
            state.pd = pd.clone();
        }
        state
    }
}

#[cfg(test)]
impl Selected {
    pub(super) fn named(name: &str) -> Self {
        Self {
            kind: crate::kernel::Kind::Nextgen,
            name: Some(name.into()),
            identity: None,
            pd: None,
        }
    }
}

#[async_trait::async_trait]
impl<S: Send + Sync> FromRequestParts<S> for Selected {
    type Rejection = std::convert::Infallible;
    async fn from_request_parts(
        parts: &mut Parts,
        _state: &S,
    ) -> std::result::Result<Self, Self::Rejection> {
        Ok(parts
            .extensions
            .get::<Self>()
            .cloned()
            .unwrap_or_else(Self::classic))
    }
}
#[derive(Clone)]
pub(super) struct ScopeState {
    pub kind: crate::kernel::Kind,
    pub pd: Pd,
}
// Metadata observers must remain usable after the source keyspace disappears.
fn data_required(method: &Method, path: &str) -> Option<bool> {
    if matches!(path, "/api/v2/get_all_tables" | "/api/v2/verify_table") {
        return (*method == Method::POST).then_some(true);
    }
    if path.starts_with("/api/v2/unsafe/") {
        return matches!(*method, Method::GET | Method::POST | Method::DELETE).then_some(true);
    }
    for root in ["/api/v2/changefeeds", "/api/rust/changefeeds"] {
        let Some(tail) = path.strip_prefix(root) else {
            continue;
        };
        if tail.is_empty() {
            return match *method {
                Method::GET | Method::HEAD => Some(false),
                Method::POST => Some(true),
                _ => None,
            };
        }
        let parts = tail.strip_prefix('/')?.split('/').collect::<Vec<_>>();
        return match parts.as_slice() {
            [_] => match *method {
                Method::GET | Method::HEAD | Method::DELETE => Some(false),
                Method::PUT => Some(true),
                _ => None,
            },
            [_, "pause"] if *method == Method::POST => Some(false),
            [_, "status"] if matches!(*method, Method::GET | Method::HEAD) => Some(false),
            [_, "resume"] if *method == Method::POST => Some(true),
            [_, "tables" | "synced" | "get_dispatcher_count"]
                if matches!(*method, Method::GET | Method::HEAD) =>
            {
                Some(true)
            }
            [_, "move_table" | "move_split_table" | "merge_table" | "split_table_by_region_count"]
                if *method == Method::POST =>
            {
                Some(true)
            }
            [_, "source-spans" | "replay-spans"]
                if matches!(*method, Method::GET | Method::PUT) =>
            {
                Some(true)
            }
            _ => None,
        };
    }
    None
}
fn missing() -> ApiError {
    bad("[CDC:ErrAPIInvalidParam]missing required query parameter keyspace, please specify --keyspace or -k")
}
pub(super) async fn select(
    kind: crate::kernel::Kind,
    pd: &Pd,
    method: &Method,
    uri: &Uri,
) -> std::result::Result<Option<Selected>, ApiError> {
    if kind.classic() {
        return Ok(None);
    }
    let Some(data) = data_required(method, uri.path()) else {
        return Ok(None);
    };
    let parsed = crate::compat::uri::Uri::parse(&format!("/?{}", uri.query().unwrap_or_default()))
        .map_err(|e| bad(format!("[CDC:ErrAPIInvalidParam]{e}")))?;
    let name = std::str::from_utf8(parsed.get("keyspace"))
        .map_err(|_| bad("[CDC:ErrAPIInvalidParam]invalid keyspace encoding"))?;
    if name.is_empty() {
        return Err(missing());
    }
    let mut selected = Selected {
        kind,
        name: Some(name.to_owned()),
        identity: None,
        pd: None,
    };
    if data {
        let bound=pd.named_keyspace(name).await.map_err(|error|{
            if error.downcast_ref::<crate::source::KeyspaceLoadError>().is_some_and(|e|e.code==9) {
                bad(format!("[CDC:ErrAPIInvalidParam]keyspace {name:?} does not exist, please check --keyspace or -k"))
            }else{ApiError(StatusCode::INTERNAL_SERVER_ERROR,format!("[CDC:ErrPDEtcdAPIError]load keyspace: {error}"))}
        })?;
        ensure_enabled(&bound)?;
        if bound.cluster_id != pd.cluster_id {
            return Err(bad(
                "[CDC:ErrAPIInvalidParam]request keyspace belongs to another PD cluster",
            ));
        }
        let meta = bound
            .keyspace_meta()
            .context("missing request keyspace metadata")?;
        selected.identity = Some(crate::source::KeyspaceIdentity {
            name: meta.name.clone(),
            id: meta.id,
        });
        selected.pd = Some(bound);
    }
    Ok(Some(selected))
}
fn ensure_enabled(pd: &Pd) -> std::result::Result<(), ApiError> {
    if pd.keyspace_meta().is_none_or(|meta| meta.state != 0) {
        return Err(bad("[CDC:ErrAPIInvalidParam]keyspace is not enabled"));
    }
    Ok(())
}
pub(super) async fn middleware(
    State(state): State<ScopeState>,
    mut request: Request,
    next: Next,
) -> Response {
    if request.extensions().get::<Selected>().is_none() {
        match select(state.kind, &state.pd, request.method(), request.uri()).await {
            Ok(Some(selected)) => {
                request.extensions_mut().insert(selected);
            }
            Ok(None) => (),
            Err(error) => return error.into_response(),
        }
    }
    next.run(request).await
}

#[derive(Clone)]
pub(super) struct FeedAuth {
    pub(super) manager: Shared,
    pub(super) policy: crate::api_auth::Policy,
    pub(super) scope: ScopeState,
    pub(super) etcd: crate::etcdserverpb::kv_client::KvClient<tonic::transport::Channel>,
}

#[derive(Clone, Copy)]
pub(super) struct ClassicMetadataRead;

impl FeedAuth {
    fn use_metadata_read(&self, request: &mut Request) -> bool {
        if self.policy.permits_metadata_read(
            self.scope.kind,
            request.method(),
            request.uri().path(),
            request.headers(),
        ) {
            request.extensions_mut().insert(ClassicMetadataRead);
            return true;
        }
        false
    }

    pub(super) async fn feed(
        State(mut auth): State<Self>,
        Path(id): Path<String>,
        mut request: Request,
        next: Next,
    ) -> Response {
        if !auth.policy.required
            || (auth.scope.kind.classic()
                && matches!(*request.method(), Method::POST | Method::DELETE))
            || auth.use_metadata_read(&mut request)
        {
            return next.run(request).await;
        }
        match auth.bind_feed(&id, &mut request).await {
            Ok(Some(response)) => response,
            Ok(None) => next.run(request).await,
            Err(error) => error.into_response(),
        }
    }

    pub(super) async fn list(
        State(mut auth): State<Self>,
        mut request: Request,
        next: Next,
    ) -> Response {
        if !auth.policy.required || auth.use_metadata_read(&mut request) {
            return next.run(request).await;
        }
        match auth.bind_list(&mut request).await {
            Ok(true) => next.run(request).await,
            Ok(false) => Json(json!({"total":0,"items":[]})).into_response(),
            Err(error) => error.into_response(),
        }
    }

    fn selection(&self, request: &Request) -> std::result::Result<Selected, ApiError> {
        if self.scope.kind.classic() {
            Ok(Selected::classic())
        } else {
            request
                .extensions()
                .get::<Selected>()
                .cloned()
                .ok_or_else(missing)
        }
    }

    async fn authorize_stored(
        &mut self,
        headers: &axum::http::HeaderMap,
        identity: Option<&crate::source::KeyspaceIdentity>,
    ) -> std::result::Result<(), ApiError> {
        let topology = if self.scope.kind.classic() {
            crate::api_auth::Topology::Classic
        } else {
            let identity =
                identity.context("no persisted keyspace for scoped feed authentication")?;
            crate::api_auth::Topology::Stored(identity.id)
        };
        self.policy
            .authenticate(&mut self.etcd, headers, topology)
            .await
            .map_err(|message| ApiError(StatusCode::UNAUTHORIZED, message))
    }

    async fn bind_list(&mut self, request: &mut Request) -> std::result::Result<bool, ApiError> {
        let mut selected = self.selection(request)?;
        let query = ApiQuery {
            selected: Some(selected.clone()),
            ..Default::default()
        };
        let target = {
            let manager = self.manager.lock().await;
            let namespace = manager.api_namespace(&query)?;
            manager
                .manifest
                .feeds
                .values()
                .find(|entry| entry.keyspace_name() == namespace)
                .map(|entry| entry.keyspace.clone())
        };
        let Some(target) = target else {
            return Ok(false);
        };
        self.authorize_stored(request.headers(), target.as_ref())
            .await?;
        selected.identity = target;
        request.extensions_mut().insert(selected);
        Ok(true)
    }

    async fn bind_feed(
        &mut self,
        id: &str,
        request: &mut Request,
    ) -> std::result::Result<Option<Response>, ApiError> {
        let native = request.uri().path().starts_with("/api/v2/");
        if native && !crate::native_create::valid_id(id) {
            return Err(bad("[CDC:ErrAPIInvalidParam]invalid changefeed_id"));
        }
        let mut selected = self.selection(request)?;
        let query = ApiQuery {
            selected: Some(selected.clone()),
            ..Default::default()
        };
        let target = {
            let manager = self.manager.lock().await;
            let key = manager.api_id(&query, id)?;
            exists(&manager, &key).map(|()| manager.manifest.feeds[&key].keyspace.clone())
        };
        match target {
            Ok(target) => {
                self.authorize_stored(request.headers(), target.as_ref())
                    .await?;
                selected.identity = target;
                request.extensions_mut().insert(selected);
                Ok(None)
            }
            Err(error)
                if error.0 == StatusCode::NOT_FOUND && *request.method() == Method::DELETE =>
            {
                let name = selected.name.as_deref().ok_or_else(missing)?;
                self.policy
                    .authenticate(
                        &mut self.etcd,
                        request.headers(),
                        crate::api_auth::Topology::Absent {
                            pd: &self.scope.pd,
                            name,
                        },
                    )
                    .await
                    .map_err(|message| ApiError(StatusCode::UNAUTHORIZED, message))?;
                // This response cannot mutate a feed created during authentication.
                if native {
                    Ok(Some(Json(json!({})).into_response()))
                } else {
                    Err(error)
                }
            }
            Err(error) if native => Err(native_lifecycle_error(id, error)),
            Err(error) => Err(error),
        }
    }
}

pub(super) trait BoundQuery {
    fn api_mut(&mut self) -> &mut ApiQuery;
}
pub(super) struct Query<T>(pub T);
#[async_trait::async_trait]
impl<S, T> FromRequestParts<S> for Query<T>
where
    S: Send + Sync,
    T: DeserializeOwned + BoundQuery + Send,
{
    type Rejection = axum::extract::rejection::QueryRejection;
    async fn from_request_parts(
        parts: &mut Parts,
        state: &S,
    ) -> std::result::Result<Self, Self::Rejection> {
        let selected = parts.extensions.get::<Selected>().cloned();
        // Scope uses TiCDC's first query value. Do not let a duplicate selector
        // create a second, conflicting serde interpretation in the handler.
        if selected.is_some() {
            if let Some(query) = parts.uri.query() {
                let kept = query
                    .split('&')
                    .filter(|field| {
                        percent_encoding::percent_decode_str(field.split('=').next().unwrap())
                            .collect::<Vec<_>>()
                            != b"keyspace"
                    })
                    .collect::<Vec<_>>()
                    .join("&");
                let path = if kept.is_empty() {
                    parts.uri.path().to_owned()
                } else {
                    format!("{}?{kept}", parts.uri.path())
                };
                parts.uri = path
                    .parse()
                    .expect("a subset of a valid query remains a valid URI");
            }
        }
        let axum::extract::Query(mut query) =
            axum::extract::Query::<T>::from_request_parts(parts, state).await?;
        if let Some(scope) = &selected {
            query.api_mut().keyspace = scope.name.clone();
        }
        query.api_mut().selected = selected;
        Ok(Self(query))
    }
}
impl BoundQuery for ApiQuery {
    fn api_mut(&mut self) -> &mut ApiQuery {
        self
    }
}
impl BoundQuery for MoveTableQuery {
    fn api_mut(&mut self) -> &mut ApiQuery {
        &mut self.api
    }
}
impl BoundQuery for NativeTablesQuery {
    fn api_mut(&mut self) -> &mut ApiQuery {
        &mut self.api
    }
}
impl Manager {
    fn api_selection<'a>(
        &self,
        query: &'a ApiQuery,
    ) -> std::result::Result<Option<&'a Selected>, ApiError> {
        if self.manifest.binding.kernel.classic() {
            return Ok(None);
        }
        let selected = query
            .selected
            .as_ref()
            .filter(|s| {
                s.kind == self.manifest.binding.kernel
                    && s.name.as_ref().is_some_and(|n| !n.is_empty())
            })
            .ok_or_else(missing)?;
        Ok(Some(selected))
    }
    pub(super) fn api_namespace<'a>(
        &self,
        query: &'a ApiQuery,
    ) -> std::result::Result<&'a str, ApiError> {
        Ok(self
            .api_selection(query)?
            .and_then(|s| s.name.as_deref())
            .unwrap_or("default"))
    }
    pub(super) fn api_identity(
        &self,
        query: &ApiQuery,
    ) -> std::result::Result<Option<crate::source::KeyspaceIdentity>, ApiError> {
        let Some(selected) = self.api_selection(query)? else {
            return Ok(None);
        };
        Ok(Some(selected.identity.clone().ok_or_else(|| {
            bad("[CDC:ErrAPIInvalidParam]data operation has no validated keyspace binding")
        })?))
    }
    pub(super) fn api_new_id(
        &self,
        query: &ApiQuery,
        id: &str,
    ) -> std::result::Result<String, ApiError> {
        Ok(super::scoped_identity::storage_key(
            id,
            self.api_identity(query)?.as_ref(),
        ))
    }
    pub(super) fn api_id(
        &self,
        query: &ApiQuery,
        id: &str,
    ) -> std::result::Result<String, ApiError> {
        let Some(selected) = self.api_selection(query)? else {
            return Ok(id.to_owned());
        };
        validate_id(id).map_err(bad)?;
        for (key, entry) in &self.manifest.feeds {
            if entry.id == id
                && entry
                    .keyspace
                    .as_ref()
                    .is_some_and(|s| Some(&s.name) == selected.name.as_ref())
            {
                if selected
                    .identity
                    .as_ref()
                    .is_some_and(|scope| Some(scope) != entry.keyspace.as_ref())
                {
                    return Err(bad(
                        "[CDC:ErrAPIInvalidParam]persisted source keyspace identity changed",
                    ));
                }
                return Ok(key.clone());
            }
        }
        Ok(match &selected.identity {
            Some(scope) => super::scoped_identity::storage_key(id, Some(scope)),
            None => id.to_owned(),
        })
    }
    pub(super) fn api_matches(
        &self,
        query: &ApiQuery,
        entry: &Entry,
    ) -> std::result::Result<bool, ApiError> {
        Ok(match self.api_selection(query)? {
            Some(selected) => entry.keyspace.as_ref().is_some_and(|scope| {
                Some(&scope.name) == selected.name.as_ref()
                    && selected
                        .identity
                        .as_ref()
                        .is_none_or(|identity| scope == identity)
            }),
            None => true,
        })
    }
    pub(super) async fn api_pd(&self, query: &ApiQuery) -> std::result::Result<Pd, ApiError> {
        let Some(selected) = self.api_selection(query)? else {
            return Ok(self.source_pd().await?);
        };
        let pd = selected.pd.as_ref().ok_or_else(|| {
            bad("[CDC:ErrAPIInvalidParam]data operation has no validated PD binding")
        })?;
        if pd.cluster_id != self.manifest.binding.cluster_id {
            return Err(bad("[CDC:ErrAPIInvalidParam]source PD cluster changed"));
        }
        Ok(pd.clone().with_gc_scope(
            self.base.authority.as_ref(),
            self.shared.as_ref().map(|s| s.revision()),
        )?)
    }
}

#[cfg(test)]
mod tests {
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
        let (status, body) =
            request("POST", "/api/v2/changefeeds?keyspace=missing", &fixture).await;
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
                crate::ddl_ts::managed_changefeed("7:managed:controller:same", Some(&scope))
                    .is_err()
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
}
