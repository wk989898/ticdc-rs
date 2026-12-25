//! Capture write permission is bounded by the time the request was sent.
//! Delayed or replayed coordinator replies cannot extend that deadline.
use super::*;
use std::sync::OnceLock;
use tokio::time::Instant;
type Client = crate::etcdserverpb::kv_client::KvClient<tonic::transport::Channel>;

pub(super) const PATH: &str = "/internal/capture/write-lease";
const TTL: Duration = Duration::from_secs(4);

#[derive(Serialize, Deserialize)]
pub(super) struct Request {
    capture: String,
    sequence: u64,
}
#[derive(Serialize, Deserialize)]
pub(super) struct Grant {
    capture: String,
    sequence: u64,
    owner: String,
    epoch: u64,
}

pub(super) async fn grant(
    State(authority): State<Option<crate::presence::Authority>>,
    Json(request): Json<Request>,
) -> Result<Json<Vec<Grant>>, ApiError> {
    // Renewal must not queue behind a slow API request holding the manager lock.
    let authority = authority.context("no elected coordinator")?;
    let capture = authority.bind_capture(&request.capture).await?;
    capture.check().await?;
    if crate::failpoints::active("ticdc-rs/coordinator/DropCaptureWriteLeaseResponse").await {
        return Ok(Json(Vec::new()));
    }
    if let Some(delay) =
        crate::failpoints::value("ticdc-rs/coordinator/DelayCaptureWriteLeaseResponse").await
    {
        tokio::time::sleep(Duration::from_millis(delay.as_u64().unwrap_or(7000))).await;
    }
    let duplicate =
        crate::failpoints::active("ticdc-rs/coordinator/DuplicateCaptureWriteLeaseResponse").await;
    Ok(Json(
        (0..if duplicate { 2 } else { 1 })
            .map(|_| Grant {
                capture: request.capture.clone(),
                sequence: request.sequence,
                owner: authority.local_capture_id.clone(),
                epoch: authority.coordinator_epoch,
            })
            .collect(),
    ))
}

struct Gate {
    stopped: bool,
    accepted: u64,
    expires: Instant,
    replayed: u64,
    unknown: u64,
}
impl Gate {
    fn new() -> Self {
        Self {
            stopped: false,
            accepted: 0,
            expires: Instant::now(),
            replayed: 0,
            unknown: 0,
        }
    }
    fn receive(&mut self, sequence: u64, sent: Instant, grant: u64, now: Instant) {
        if grant != sequence || sent + TTL <= now {
            self.unknown += 1;
        } else if grant <= self.accepted {
            self.replayed += 1;
        } else {
            self.accepted = grant;
            self.expires = sent + TTL;
        }
    }
}

static GATE: OnceLock<watch::Sender<Gate>> = OnceLock::new();
/// Publication during startup or a transient lease gap must wait for a
/// fresh grant. Treating a gap as a storage failure makes redo unrecoverable.
pub(crate) async fn writable() -> Result<()> {
    let Some(tx) = GATE.get() else { return Ok(()) };
    if tx.borrow().expires > Instant::now() {
        return Ok(());
    }
    let mut state = tx.subscribe();
    let stopped = state
        .wait_for(|gate| gate.stopped || gate.expires > Instant::now())
        .await
        .context("write gate closed")?
        .stopped;
    if stopped {
        return Err(crate::worker::Stopped.into());
    }
    Ok(())
}

pub(crate) async fn wait(stop: &mut watch::Receiver<bool>) -> Result<()> {
    tokio::select! {
        biased;
        _ = crate::presence::fenced(stop) => Err(crate::worker::Stopped.into()),
        result = writable() => result,
    }
}

pub(super) fn metrics(body: &mut Vec<u8>) -> Result<()> {
    let Some(tx) = GATE.get() else { return Ok(()) };
    let gate = tx.borrow();
    let remaining = gate
        .expires
        .saturating_duration_since(Instant::now())
        .as_secs_f64();
    writeln!(
        body,
        "ticdc_server_capture_p2p_lease_remaining_seconds {remaining}"
    )?;
    for (state, active) in [
        ("writable", remaining > 0.),
        ("p2p_expired", remaining == 0.),
    ] {
        writeln!(
            body,
            "ticdc_server_capture_write_gate_state{{state=\"{state}\"}} {}",
            u8::from(active)
        )?;
    }
    for (reason, count) in [
        ("replayed_sequence", gate.replayed),
        ("unknown_sequence", gate.unknown),
    ] {
        writeln!(
            body,
            "ticdc_server_capture_lease_response_rejected_total{{reason=\"{reason}\"}} {count}"
        )?;
    }
    Ok(())
}

async fn renew(
    mut etcd: Client,
    authority: &crate::presence::Authority,
    client: &reqwest::Client,
    seq: u64,
) -> Result<()> {
    let (owner, members) = crate::discovery::members(&mut etcd, &authority.cdc_cluster).await?;
    let addr = members
        .iter()
        .find(|m| m["id"].as_str().is_some_and(|id| id.as_bytes() == owner))
        .and_then(|m| m["address"].as_str())
        .context("no coordinator")?;
    let sent = Instant::now();
    let grants: Vec<Grant> = client
        .post(authority.tls.uri(addr, PATH))
        .json(&Request {
            capture: authority.local_capture_id.clone(),
            sequence: seq,
        })
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    for grant in grants {
        ensure!(
            grant.capture == authority.local_capture_id && grant.owner.as_bytes() == owner,
            "mismatched lease identity"
        );
        authority
            .verify_coordinator(&grant.owner, grant.epoch)
            .await?;
        authority.check().await?;
        GATE.get()
            .unwrap()
            .send_modify(|gate| gate.receive(seq, sent, grant.sequence, Instant::now()));
    }
    Ok(())
}

pub(super) fn start(
    etcd: Client,
    authority: crate::presence::Authority,
    client: reqwest::Client,
    stop: watch::Receiver<bool>,
    failed: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let state = GATE.get_or_init(|| watch::channel(Gate::new()).0);
    tokio::spawn(run_renewals(state, stop, failed, move |seq| {
        let (etcd, authority, client) = (etcd.clone(), authority.clone(), client.clone());
        async move { renew(etcd, &authority, &client, seq).await }
    }))
}

async fn run_renewals<F>(
    state: &watch::Sender<Gate>,
    mut stop: watch::Receiver<bool>,
    mut failed: watch::Receiver<bool>,
    request: impl Fn(u64) -> F,
) where
    F: std::future::Future<Output = Result<()>> + Send + 'static,
{
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut requests = tokio::task::JoinSet::new();
    let mut seq = 0;
    loop {
        tokio::select! {
            biased;
            _ = crate::presence::fenced(&mut stop) => break,
            _ = crate::presence::fenced(&mut failed) => break,
            _ = tick.tick() => {
                seq += 1;
                let renewal = request(seq);
                requests.spawn(async move {
                    if let Ok(Err(error)) = tokio::time::timeout(Duration::from_secs(10), renewal).await {
                        log::debug!("capture write lease renewal failed: {error}");
                    }
                });
            }
            _ = requests.join_next(), if !requests.is_empty() => {}
        }
    }
    requests.shutdown().await;
    state.send_modify(|gate| {
        gate.stopped = true;
        gate.expires = Instant::now();
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn stopping_or_fencing_drains_pending_renewals_before_revocation() {
        for fence in [false, true] {
            let (stop, stopping) = watch::channel(false);
            let (fail, failed) = watch::channel(false);
            let mut gate = Gate::new();
            let now = Instant::now();
            gate.receive(1, now, 1, now);
            let (state, _) = watch::channel(gate);
            let (started, mut pending) = tokio::sync::mpsc::unbounded_channel();
            let run = run_renewals(&state, stopping, failed, move |seq| {
                let started = started.clone();
                async move {
                    started.send(seq).unwrap();
                    std::future::pending().await
                }
            });
            let interrupt = async {
                assert_eq!(pending.recv().await, Some(1));
                if fence {
                    fail.send_replace(true);
                } else {
                    stop.send_replace(true);
                }
            };
            tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(run, interrupt);
            })
            .await
            .unwrap();
            // An in-flight registration check must not survive this join.
            assert!(pending.is_closed());
            assert!(state.borrow().stopped);
            assert!(state.borrow().expires <= Instant::now());
            assert_eq!(*fail.borrow(), fence);
        }
    }

    #[test]
    fn expired_and_repeated_grants_do_not_extend_permission() {
        let mut gate = Gate::new();
        let sent = Instant::now();
        gate.receive(1, sent, 1, sent + TTL);
        assert_eq!(gate.unknown, 1);
        gate.receive(2, sent, 2, sent);
        gate.receive(
            2,
            sent + Duration::from_secs(1),
            2,
            sent + Duration::from_secs(1),
        );
        assert_eq!(gate.replayed, 1);
        assert_eq!(gate.expires, sent + TTL);
    }
}
