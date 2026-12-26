//! Capture write permission is bounded by the time the request was sent.
//! Delayed or replayed coordinator replies cannot extend that deadline.
use super::*;
use std::sync::OnceLock;
use tokio::time::Instant;
type Client = crate::etcdserverpb::kv_client::KvClient<tonic::transport::Channel>;

pub(super) const PATH: &str = "/internal/capture/write-lease";
const TTL: Duration = Duration::from_secs(5);
const HEARTBEAT: Duration = Duration::from_millis(500);
const SESSION_CHECK: Duration = Duration::from_secs(1);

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
    etcd_until: Instant,
    replayed: u64,
    unknown: u64,
}
impl Gate {
    fn new() -> Self {
        Self {
            stopped: false,
            accepted: 0,
            expires: Instant::now(),
            etcd_until: Instant::now(),
            replayed: 0,
            unknown: 0,
        }
    }
    fn receive(&mut self, sequence: u64, sent: Instant, grant: u64, now: Instant) {
        if self.stopped || grant != sequence || sent + TTL <= now {
            self.unknown += 1;
        } else if grant <= self.accepted {
            self.replayed += 1;
        } else {
            self.accepted = grant;
            self.expires = sent + TTL;
        }
    }
    fn confirm_session(&mut self, sent: Instant, ttl: i64) {
        if ttl < 0 {
            self.stopped = true;
        } else if !self.stopped && ttl > 1 {
            // Leave a second for etcd TTL rounding. Neither delayed responses
            // nor custom, long session TTLs extend a proof past sent + 5s.
            self.etcd_until = sent + TTL.min(Duration::from_secs((ttl - 1) as u64));
        }
    }

    fn deadline(&self) -> Instant {
        self.expires.min(self.etcd_until)
    }
}

// All writers on this capture load one monotonic deadline. The watch channel
// serializes renewals and wakes blocked writers only on the slow path.
struct WriteGate {
    until: crate::presence::Deadline,
    state: watch::Sender<Gate>,
}
impl WriteGate {
    fn new() -> Self {
        Self {
            until: crate::presence::Deadline::expired(),
            state: watch::channel(Gate::new()).0,
        }
    }
    fn update(&self, f: impl FnOnce(&mut Gate)) {
        self.state.send_modify(|gate| {
            f(gate);
            self.until.publish(if gate.stopped {
                Instant::now()
            } else {
                gate.deadline()
            });
        });
    }
    async fn wait(&self) -> Result<()> {
        if self.until.valid() {
            return Ok(());
        }
        let mut rx = self.state.subscribe();
        loop {
            let stopped = rx
                .wait_for(|gate| gate.stopped || self.until.valid())
                .await
                .context("write gate closed")?
                .stopped;
            if stopped {
                return Err(crate::worker::Stopped.into());
            }
            if self.until.valid() {
                return Ok(());
            }
        }
    }
}
static GATE: OnceLock<WriteGate> = OnceLock::new();
pub(crate) fn is_writable() -> bool {
    GATE.get().is_none_or(|gate| gate.until.valid())
}

pub(crate) async fn writable() -> Result<()> {
    let Some(gate) = GATE.get() else {
        return Ok(());
    };
    gate.wait().await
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
    let gate = tx.state.borrow();
    let now = Instant::now();
    let remaining = gate.expires.saturating_duration_since(now).as_secs_f64();
    writeln!(
        body,
        "ticdc_server_capture_p2p_lease_remaining_seconds {remaining}"
    )?;
    let etcd = gate.etcd_until.saturating_duration_since(now).as_secs_f64();
    writeln!(
        body,
        "ticdc_server_capture_etcd_proof_remaining_seconds {etcd}"
    )?;
    let reason = match (gate.stopped, remaining > 0., etcd > 0.) {
        (true, _, _) => "fenced",
        (_, false, false) => "both_expired",
        (_, false, true) => "p2p_expired",
        (_, true, false) => "etcd_expired",
        _ => "writable",
    };
    for state in [
        "writable",
        "p2p_expired",
        "etcd_expired",
        "both_expired",
        "fenced",
    ] {
        let active = state == reason;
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
            .update(|gate| gate.receive(seq, sent, grant.sequence, Instant::now()));
    }
    Ok(())
}

async fn watch_session(
    gate: &WriteGate,
    mut client: crate::etcdserverpb::lease_client::LeaseClient<tonic::transport::Channel>,
    id: i64,
    authority: &crate::presence::Authority,
) {
    let mut tick = tokio::time::interval(SESSION_CHECK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        let sent = Instant::now();
        let request = crate::etcdserverpb::LeaseTimeToLiveRequest { id };
        let Ok(Ok(reply)) =
            tokio::time::timeout(SESSION_CHECK, client.lease_time_to_live(request)).await
        else {
            // Transport loss cannot renew a proof. Expiry blocks admission
            // while the normal capture keepalive decides session liveness.
            continue;
        };
        let reply = reply.into_inner();
        if reply.id != id
            || !reply
                .header
                .is_some_and(|h| h.cluster_id == authority.etcd_cluster)
        {
            log::error!("capture session TTL response changed lease or cluster");
            authority.fail();
            return;
        }
        gate.update(|gate| gate.confirm_session(sent, reply.ttl));
        if reply.ttl < 0 {
            log::error!("etcd capture lease expired");
            authority.fail();
            return;
        }
    }
}

pub(super) fn start(
    presence: &crate::presence::Presence,
    client: reqwest::Client,
    stop: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let state = GATE.get_or_init(WriteGate::new);
    let etcd = presence.client.clone();
    let authority = presence.registration();
    let (lease_client, lease) = presence.session_lease();
    let failed = authority.subscribe();
    tokio::spawn(async move {
        let session = watch_session(state, lease_client, lease, &authority);
        run_renewals(state, stop, failed, session, |seq| {
            let (etcd, authority, client) = (etcd.clone(), authority.clone(), client.clone());
            async move { renew(etcd, &authority, &client, seq).await }
        })
        .await;
    })
}

async fn run_renewals<F>(
    state: &WriteGate,
    mut stop: watch::Receiver<bool>,
    mut failed: watch::Receiver<bool>,
    session: impl std::future::Future<Output = ()>,
    request: impl Fn(u64) -> F,
) where
    F: std::future::Future<Output = Result<()>> + Send + 'static,
{
    tokio::pin!(session);
    let mut tick = tokio::time::interval(HEARTBEAT);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut requests = tokio::task::JoinSet::new();
    let mut seq = 0;
    loop {
        tokio::select! {
            biased;
            _ = crate::presence::fenced(&mut stop) => break,
            _ = crate::presence::fenced(&mut failed) => break,
            _ = &mut session => break,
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
    state.update(|gate| gate.stopped = true);
    requests.shutdown().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn stopping_or_fencing_drains_pending_renewals_before_revocation() {
        for reason in ["stop", "fence", "session"] {
            let (stop, stopping) = watch::channel(false);
            let (fail, failed) = watch::channel(false);
            let (end, mut session) = watch::channel(false);
            let state = WriteGate::new();
            let now = Instant::now();
            state.update(|gate| {
                gate.receive(1, now, 1, now);
                gate.confirm_session(now, 10);
            });
            assert!(state.until.valid());
            let (started, mut pending) = tokio::sync::mpsc::unbounded_channel();
            let run = run_renewals(
                &state,
                stopping,
                failed,
                crate::presence::fenced(&mut session),
                move |seq| {
                    let started = started.clone();
                    async move {
                        started.send(seq).unwrap();
                        std::future::pending().await
                    }
                },
            );
            let interrupt = async {
                assert_eq!(pending.recv().await, Some(1));
                match reason {
                    "fence" => fail.send_replace(true),
                    "session" => end.send_replace(true),
                    _ => stop.send_replace(true),
                };
            };
            tokio::time::timeout(Duration::from_secs(3), async {
                tokio::join!(run, interrupt);
            })
            .await
            .unwrap();
            // An in-flight registration check must not survive this join.
            assert!(pending.is_closed());
            assert!(state.state.borrow().stopped);
            assert!(!state.until.valid());
            assert_eq!(*fail.borrow(), reason == "fence");
        }
    }

    #[tokio::test]
    async fn admission_requires_both_proofs_and_cannot_revive_a_fenced_session() {
        let gate = WriteGate::new();
        let now = Instant::now();
        gate.update(|g| g.receive(1, now, 1, now));
        assert!(!gate.until.valid());
        let pending = gate.wait();
        tokio::pin!(pending);
        assert!(futures_util::FutureExt::now_or_never(pending.as_mut()).is_none());
        gate.update(|g| g.confirm_session(now, 10));
        pending.await.unwrap();
        assert!(gate.until.valid());
        gate.update(|g| g.expires = now);
        assert!(!gate.until.valid());
        gate.update(|g| g.receive(2, now, 2, now));
        assert!(gate.until.valid());
        gate.update(|g| g.confirm_session(now - TTL, 10));
        assert!(!gate.until.valid());
        gate.update(|g| g.confirm_session(now, 3));
        assert_eq!(gate.state.borrow().deadline(), now + Duration::from_secs(2));
        gate.update(|g| g.confirm_session(now, -1));
        gate.update(|g| g.confirm_session(now, 100));
        gate.update(|g| g.receive(3, now, 3, now));
        assert!(!gate.until.valid());
        assert!(gate.wait().await.is_err());
    }

    #[test]
    fn session_renewal_alone_cannot_extend_a_missing_coordinator_grant() {
        let mut gate = Gate::new();
        let start = Instant::now();
        gate.confirm_session(start, 10);
        gate.receive(1, start, 1, start);
        let isolated = start + TTL;
        gate.confirm_session(isolated, 10);
        assert_eq!(gate.deadline(), isolated);
        gate.receive(2, start, 2, isolated);
        assert_eq!(gate.deadline(), isolated);
        gate.receive(3, isolated, 3, isolated);
        assert_eq!(gate.deadline(), isolated + TTL);
    }

    #[test]
    fn ttl_proof_uses_send_time_margin_and_cap() {
        let sent = Instant::now();
        let mut gate = Gate::new();
        gate.confirm_session(sent, 1);
        assert!(gate.etcd_until <= Instant::now());
        gate.confirm_session(sent, 100);
        assert_eq!(gate.etcd_until, sent + TTL);
        gate.confirm_session(sent, 0);
        assert_eq!(gate.etcd_until, sent + TTL);
        assert!(!gate.stopped);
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
