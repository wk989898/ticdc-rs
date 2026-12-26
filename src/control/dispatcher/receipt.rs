//! A missing response does not tell the maintainer whether DML committed.
//! Ask the same live span for its last success, without resending any rows.
//! Unknown, replaced or fenced receipts fall back to normal durable recovery.
use super::*;
use uuid::Uuid;

pub(super) const PATH: &str = "/api/rust/dispatchers/span-receipt";
pub(super) const HEADER: &str = "x-ticdc-rs-span-delivery";

pub(super) struct Receipt {
    delivery: Uuid,
    reply: Value,
}

impl Receipt {
    pub(super) fn new(delivery: Uuid, reply: &Value) -> Self {
        Self {
            delivery,
            reply: reply.clone(),
        }
    }

    fn matches(&self, request: &Lookup) -> bool {
        self.delivery.as_bytes() == &request.delivery
            && self.reply["revision"] == request.revision
            && self.reply["checkpoint"] == request.checkpoint
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Lookup {
    role: String,
    revision: u64,
    checkpoint: u64,
    delivery: [u8; 16],
}

pub(super) async fn receive(
    State(service): State<Service>,
    Json(request): Json<Lookup>,
) -> Response {
    let registry = service.span_actors.lock().unwrap();
    let reply = registry
        .actors
        .get(&request.role)
        .filter(|a| {
            !*service.stopped.borrow()
                && !*service.failed.borrow()
                && a.revision == request.revision
                && !a.task.is_finished()
                && a.status.lock().unwrap()["state"] == "idle"
        })
        .and_then(|a| a.receipt.as_ref())
        .filter(|receipt| receipt.matches(&request));
    match reply {
        Some(receipt) => {
            Json(json!({"delivery":request.delivery,"reply":receipt.reply})).into_response()
        }
        None => axum::http::StatusCode::NOT_FOUND.into_response(),
    }
}

pub(super) async fn recover(
    client: &reqwest::Client,
    assigned: &Authority,
    target: &Target,
    header: &Header,
    delivery: Uuid,
) -> Result<Value> {
    assigned.check().await?;
    let request = Lookup {
        role: lane_key(&header.feed, &header.operation),
        revision: assigned.epoch,
        checkpoint: header.ts,
        delivery: *delivery.as_bytes(),
    };
    let outgoing = client
        .post(assigned.tls.uri(&target.address, PATH))
        .timeout(Duration::from_secs(3))
        .json(&request);
    let response = crate::messaging::command_small(
        outgoing,
        assigned,
        &target.capture,
        "dispatcher/span-receipt",
    )
    .await?;
    if !response.status().is_success() {
        return Err(crate::messaging::LostReply.into());
    }
    let mut value: Value = response.json()?;
    ensure!(
        value["delivery"] == json!(request.delivery)
            && value["reply"]["revision"] == request.revision
            && value["reply"]["checkpoint"] == request.checkpoint,
        "wrong span delivery receipt"
    );
    assigned.check().await?;
    log::info!(
        "recovered span acknowledgement revision={} checkpoint={}",
        assigned.epoch,
        header.ts
    );
    Ok(value["reply"].take())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_span_receipt_requires_the_exact_delivery_revision_and_checkpoint() {
        let id = Uuid::new_v4();
        let reply = json!({"revision": 12, "checkpoint": 80, "rows": 2, "bytes": 100});
        let receipt = Receipt::new(id, &reply);
        let mut request = Lookup {
            role: "span".into(),
            revision: 12,
            checkpoint: 80,
            delivery: *id.as_bytes(),
        };
        assert!(receipt.matches(&request));
        request.checkpoint -= 1;
        assert!(!receipt.matches(&request));
        request.checkpoint += 1;
        request.revision += 1;
        assert!(!receipt.matches(&request));
        request.revision -= 1;
        request.delivery = *Uuid::new_v4().as_bytes();
        assert!(!receipt.matches(&request));
    }
}
