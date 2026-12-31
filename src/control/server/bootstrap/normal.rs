//! Normal maintainer handoff fences old control requests before data starts.
//! Snapshots are recovery evidence, never acknowledgements of a sink prefix.
use super::*;
use crate::compat::collections::BTreeSet;

pub(super) const PATH: &str = "/api/rust/bootstrap/normal";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    feed: String,
    revision: u64,
    round: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    request: Request,
    source: u64,
    capture: String,
    maintainer: String,
    snapshot: Value,
}

fn validate(
    source: u64,
    request: &Request,
    capture: &str,
    maintainer: &str,
    reply: &Reply,
) -> Result<()> {
    ensure!(
        reply.request == *request
            && reply.source == source
            && reply.capture == capture
            && reply.maintainer == maintainer
            && reply.snapshot["capture_id"] == capture,
        "stale or foreign normal bootstrap response"
    );
    for kind in ["items", "spans"] {
        let items = reply.snapshot[kind]
            .as_array()
            .context("invalid normal bootstrap snapshot")?;
        let mut roles = BTreeSet::new();
        for item in items {
            ensure!(
                item["feed"] == request.feed
                    && item["capture"] == capture
                    && item["revision"]
                        .as_u64()
                        .is_some_and(|revision| revision > 0 && revision <= i64::MAX as u64),
                "foreign dispatcher in normal bootstrap response"
            );
            if kind == "spans" {
                let role = item["role"]
                    .as_str()
                    .context("bootstrap actor has no role")?;
                ensure!(
                    role.starts_with(&format!("{}/dispatcher/", request.feed))
                        && roles.insert(role),
                    "foreign or duplicate bootstrap actor role"
                );
                let span: crate::source::Span = serde_json::from_value(item["span"].clone())?;
                ensure!(
                    span.table_id > 0
                        && span.start < span.end
                        && item["table"].as_i64().is_some_and(|table| table > 0),
                    "invalid bootstrap actor span"
                );
            }
        }
    }
    let mut roles = BTreeSet::new();
    let operators: Vec<crate::dispatcher::operators::Request> =
        serde_json::from_value(reply.snapshot["operators"].clone())?;
    for operator in operators {
        operator.validate(source, &request.feed, capture)?;
        ensure!(
            operator.parent <= request.revision && roles.insert(operator.role),
            "future or duplicate accepted operator in normal bootstrap response"
        );
    }
    Ok(())
}

impl Service {
    async fn normal_reply(&self, request: Request) -> Result<Reply> {
        ensure!(
            request.round > 0 && request.feed.len() <= 400,
            "invalid normal bootstrap request"
        );
        self.registration.check().await?;
        let (bytes, revision) = self
            .registration
            .assignment(&request.feed)
            .await?
            .context("normal maintainer assignment absent")?;
        ensure!(
            revision == request.revision,
            "normal maintainer assignment changed"
        );
        let work: maintainer::Work = serde_json::from_slice(&bytes)?;
        ensure!(
            work.run
                && work.binding == self.binding
                && work.entry.state == "normal"
                && work.feed() == request.feed,
            "invalid normal maintainer assignment"
        );
        let authority = self
            .registration
            .assigned(
                &request.feed,
                revision,
                &work.coordinator,
                work.coordinator_epoch,
            )
            .await?;
        let routing = self
            .registration
            .assignment(&crate::dispatcher::barrier(&request.feed))
            .await?;
        let routing_revision = routing.as_ref().map_or(0, |(_, revision)| *revision);
        let frozen = routing.as_ref().is_some_and(|(value, _)| value == b"true");
        let authority = authority
            .bind_assignment(&crate::dispatcher::barrier(&request.feed), routing_revision)
            .await?;
        self.dispatchers
            .accept_maintainer(&request.feed, revision, routing_revision, frozen)?;
        if frozen {
            authority.check().await?;
            self.dispatchers
                .release_idle_span_roles(&request.feed, revision)
                .await;
        }
        self.dispatchers
            .adopt_removals(&request.feed, &authority)
            .await?;
        self.dispatchers
            .adopt_merges(&request.feed, &authority)
            .await?;
        let snapshot = self.dispatchers.bootstrap_snapshot(&request.feed);
        authority.check().await?;
        Ok(Reply {
            request,
            source: self.binding.cluster_id,
            capture: self.registration.capture_id.clone(),
            maintainer: work.target,
            snapshot,
        })
    }
}

pub(super) async fn serve(
    State(service): State<Service>,
    Json(request): Json<Request>,
) -> Response {
    let mut stopped = service.stopped.clone();
    let mut failed = service.failed.clone();
    let result = tokio::select! { biased;
        _=crate::presence::fenced(&mut stopped)=>Err(anyhow::anyhow!("capture stopping")),
        _=crate::presence::fenced(&mut failed)=>Err(anyhow::anyhow!("capture fenced")),
        result=service.normal_reply(request)=>result,
    };
    match result {
        Ok(reply) => Json(reply).into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":format!("{error:#}")})),
        )
            .into_response(),
    }
}

pub(in crate::server) async fn collect(
    work: &maintainer::Work,
    authority: &crate::presence::Authority,
    round: u64,
) -> Result<Value> {
    authority.check().await?;
    let feed = work.feed();
    // A fresh engine has no dispatcher generation to recover. Existing
    // source, SQL range, or ordered delivery metadata makes handoff mandatory.
    let markers = authority
        .assignments(&[
            crate::span_sink::catalog_key(&feed),
            crate::dispatcher::slot(&feed),
            crate::source::layout::key(&feed),
        ])
        .await?;
    if markers.iter().all(Option::is_none) {
        authority.check().await?;
        return Ok(
            json!({"complete":true,"needed":false,"round":round,"revision":authority.epoch,"responses":{}}),
        );
    }
    let members = authority.captures().await?;
    ensure!(
        !members.is_empty() && members.iter().any(|(capture, _)| capture == &work.target),
        "normal bootstrap maintainer is absent"
    );
    let client = authority
        .tls
        .http()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(4))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let request = Request {
        feed,
        revision: authority.epoch,
        round,
    };
    let mut responses = BTreeMap::new();
    for (capture, address) in &members {
        let response = crate::messaging::command(
            client.post(authority.tls.uri(address, PATH)).json(&request),
            authority,
            capture,
            "bootstrap/normal",
        )
        .await?;
        ensure!(
            response.status().is_success(),
            "normal bootstrap peer returned {}",
            response.status()
        );
        let reply: Reply = response.json()?;
        validate(
            work.binding.cluster_id,
            &request,
            capture,
            &work.target,
            &reply,
        )?;
        authority.check().await?;
        // Keep the validated accepted requests as recovery evidence. They do
        // not acknowledge a source or sink prefix and do not count as actors.
        responses.insert(capture.clone(), json!({"items":reply.snapshot["items"].as_array().unwrap().len(),"spans":reply.snapshot["spans"].as_array().unwrap().len(),"operators":reply.snapshot["operators"]}));
    }
    authority.check().await?;
    if authority.captures().await? != members {
        return Err(crate::source::remote::Reconfigure(
            "maintainer bootstrap membership changed; restart the handoff round",
        )
        .into());
    }
    Ok(
        json!({"complete":true,"needed":true,"round":round,"revision":authority.epoch,"members":members,"responses":responses}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> (Request, Reply) {
        let request = Request {
            feed: "7:managed:controller:feed".into(),
            revision: 50,
            round: 3,
        };
        let reply = Reply {
            request: request.clone(),
            source: 7,
            capture: "capture".into(),
            maintainer: "owner".into(),
            snapshot: json!({"capture_id":"capture","items":[{"feed":request.feed,"capture":"capture","revision":51,"checkpoint":900}],"spans":[{"feed":request.feed,"capture":"capture","revision":51,"role":format!("{}/dispatcher/span/a",request.feed),"table":10,"span":{"table_id":10,"start":[1],"end":[2]},"checkpoint":1000}],"operators":[]}),
        };
        (request, reply)
    }
    #[test]
    fn normal_bootstrap_validates_retained_creation_identity_and_epoch() {
        let (request, mut reply) = fixture();
        let route = crate::span_sink::Route {
            table: 10,
            replica: "pending".into(),
            span: crate::source::Span {
                table_id: 10,
                start: vec![1],
                end: vec![2],
            },
            capture: "capture".into(),
            layout_revision: 5,
            catalog_revision: 6,
            hint_revision: None,
        };
        let operator = crate::dispatcher::operators::Request {
            action: crate::dispatcher::operators::Action::Create,
            feed: request.feed.clone(),
            role: format!(
                "{}/span/{}",
                crate::dispatcher::slot(&request.feed),
                route.id()
            ),
            source: 7,
            capture: "capture".into(),
            parent: 30,
            revision: 40,
            target_revision: None,
            staged: None,
            route,
            checkpoint: 100,
            start: crate::ddl_ts::Start {
                ts: 100,
                skip_dml: true,
                skip_syncpoint: false,
            },
        };
        reply.snapshot["operators"] = json!([operator]);
        validate(7, &request, "capture", "owner", &reply).unwrap();
        for mutation in 0..6 {
            let mut wrong = reply.clone();
            match mutation {
                0 => wrong.snapshot["operators"][0]["source"] = json!(8),
                1 => wrong.snapshot["operators"][0]["parent"] = json!(51),
                2 => wrong.snapshot["operators"][0]["start"]["ts"] = json!(0),
                3 => wrong.snapshot["operators"][0]["route"]["capture"] = json!("other"),
                4 => wrong.snapshot["operators"]
                    .as_array_mut()
                    .unwrap()
                    .push(reply.snapshot["operators"][0].clone()),
                _ => wrong.snapshot["operators"] = Value::Null,
            }
            assert!(
                validate(7, &request, "capture", "owner", &wrong).is_err(),
                "mutation={mutation}"
            );
        }
    }
    #[test]
    fn normal_bootstrap_rejects_replayed_foreign_and_malformed_evidence() {
        let (request, reply) = fixture();
        validate(7, &request, "capture", "owner", &reply).unwrap();
        for mutation in 0..12 {
            let mut wrong = reply.clone();
            match mutation {
                0 => wrong.request.round -= 1,
                1 => wrong.request.revision += 1,
                2 => wrong.source = 8,
                3 => wrong.capture = "other".into(),
                4 => wrong.maintainer = "other".into(),
                5 => wrong.snapshot["capture_id"] = json!("other"),
                6 => wrong.snapshot["items"][0]["feed"] = json!("other"),
                7 => wrong.snapshot["spans"][0]["capture"] = json!("other"),
                8 => wrong.snapshot["spans"][0]["revision"] = json!(0),
                9 => wrong.snapshot["spans"][0]["role"] = json!("other/dispatcher/span/a"),
                10 => wrong.snapshot["spans"][0]["span"]["end"] = json!([0]),
                _ => wrong.snapshot["spans"]
                    .as_array_mut()
                    .unwrap()
                    .push(reply.snapshot["spans"][0].clone()),
            }
            assert!(
                validate(7, &request, "capture", "owner", &wrong).is_err(),
                "mutation={mutation}"
            );
        }
        let mut wire = serde_json::to_value(reply).unwrap();
        wire["acknowledged_checkpoint"] = json!(1000);
        assert!(serde_json::from_value::<Reply>(wire).is_err());
    }
    #[test]
    fn actor_role_revisions_are_independent_of_the_maintainer_parent_epoch() {
        let (request, mut reply) = fixture();
        // A current actor can be admitted after its maintainer was assigned.
        // Its checkpoint is evidence, not permission to advance the root.
        reply.snapshot["spans"][0]["revision"] = json!(100);
        validate(7, &request, "capture", "owner", &reply).unwrap();
        reply.snapshot["spans"][0]["revision"] = json!(u64::MAX);
        assert!(validate(7, &request, "capture", "owner", &reply).is_err());
        let mut wire = serde_json::to_value(request).unwrap();
        wire["schema"] = json!(true);
        assert!(serde_json::from_value::<Request>(wire).is_err());
    }
}
