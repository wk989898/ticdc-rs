use super::security::*;
use anyhow::Result;
use serde_json::Value;
use std::{fs, path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::oneshot,
};
struct Fixture {
    root: PathBuf,
    value: Value,
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("kafka-tls-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let value: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/tls-native.json")).unwrap();
        for (name, id) in value["identities"].as_object().unwrap() {
            fs::write(
                root.join(format!("{name}.pem")),
                id["cert"].as_str().unwrap(),
            )
            .unwrap();
            fs::write(
                root.join(format!("{name}-key.pem")),
                id["key"].as_str().unwrap(),
            )
            .unwrap();
        }
        Self { root, value }
    }
    fn path(&self, name: &str) -> String {
        self.root.join(name).to_string_lossy().into_owned()
    }
    fn spec(&self, ca: &str, identity: &str, insecure: bool) -> Spec {
        Spec {
            enabled: true,
            ca: self.path(&format!("{ca}.pem")),
            cert: self.path(&format!("{identity}.pem")),
            key: self.path(&format!("{identity}-key.pem")),
            insecure,
        }
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}
async fn broker(
    fixture: &Fixture,
    identity: &str,
) -> (
    std::net::SocketAddr,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    broker_stream(fixture, identity, false).await
}
async fn broker_stream(
    fixture: &Fixture,
    identity: &str,
    disconnect: bool,
) -> (
    std::net::SocketAddr,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let server = crate::tls::Transport::new(
        crate::tls::Spec {
            ca: fixture.path("root.pem"),
            cert: fixture.path(&format!("{identity}.pem")),
            key: fixture.path(&format!("{identity}-key.pem")),
            allowed: vec!["client".into()],
            mtls: true,
        },
        false,
    )
    .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(server.server_config().unwrap().unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, mut stopped) = oneshot::channel();
    let task = tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
             _=&mut stopped=>break,
             socket=listener.accept()=>{let(socket,_)=socket.unwrap();let acceptor=acceptor.clone();tasks.spawn(async move {
              let Ok(mut stream)=acceptor.accept(socket).await else{return;};
              while let Ok(length)=stream.read_i32().await {
               if !(8..1<<20).contains(&length){break;}
               let mut request=vec![0;length as usize];if stream.read_exact(&mut request).await.is_err(){break;}
               let api=i16::from_be_bytes([request[0],request[1]]);assert_eq!(i16::from_be_bytes([request[2],request[3]]),0);
               if api==18 {
                let mut response=request[4..8].to_vec();response.extend(0i16.to_be_bytes());response.extend(4i32.to_be_bytes());for key in 0i16..4 {response.extend(key.to_be_bytes());response.extend(0i16.to_be_bytes());response.extend(0i16.to_be_bytes());}
                if stream.write_all(&(response.len()as i32).to_be_bytes()).await.is_err()||stream.write_all(&response).await.is_err(){break;}
                continue;
               }
               assert_eq!(api,3);
               // Native Metadata v0 response: one broker, no topics. Addresses in
               // encrypted metadata must be used by later requests with the same policy.
               let mut response=request[4..8].to_vec();response.extend(1i32.to_be_bytes());response.extend(1i32.to_be_bytes());response.extend(9i16.to_be_bytes());response.extend(b"127.0.0.1");response.extend(i32::from(address.port()).to_be_bytes());response.extend(0i32.to_be_bytes());
               if stream.write_all(&(response.len()as i32).to_be_bytes()).await.is_err()||stream.write_all(&response).await.is_err(){break;}
               if disconnect {break;}
              }
             });}
            }
        }
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    });
    (address, stop, task)
}

#[tokio::test]
async fn automatic_kafka_tls_reloads_identity_on_the_same_client_after_disconnect() -> Result<()> {
    let fixture = Fixture::new();
    let (address, stop, task) = broker_stream(&fixture, "server", true).await;
    let mut spec = super::Spec::parse(&format!("kafka://{address}/events"), vec![])?;
    spec.tls = Some(fixture.spec("root", "client", false));
    let clients = super::Clients::open(&spec)?;
    assert!(matches!(clients.as_ref(), super::Clients::Wire(_)));
    assert!(spec.version.is_none());
    async fn accepted(clients: &super::Clients) -> bool {
        // The broker closes each metadata exchange. A cached socket can report
        // EOF once; the next attempt must perform a fresh authenticated handshake.
        for _ in 0..2 {
            if matches!(
                tokio::time::timeout(Duration::from_secs(2), clients.cluster()).await,
                Ok(Ok(_))
            ) {
                return true;
            }
        }
        false
    }
    assert!(accepted(&clients).await);
    let cert = fs::read(fixture.path("client.pem"))?;
    let key = fs::read(fixture.path("client-key.pem"))?;
    fs::copy(fixture.path("unknown.pem"), fixture.path("client.pem"))?;
    fs::copy(
        fixture.path("unknown-key.pem"),
        fixture.path("client-key.pem"),
    )?;
    assert!(!accepted(&clients).await);
    fs::write(fixture.path("client.pem"), &cert)?;
    fs::write(fixture.path("client-key.pem"), &key)?;
    assert!(accepted(&clients).await);
    fs::write(fixture.path("client.pem"), "invalid PEM")?;
    assert!(!accepted(&clients).await);
    fs::write(fixture.path("client.pem"), cert)?;
    assert!(accepted(&clients).await);
    assert!(spec.version.is_none());
    drop(clients);
    let _ = stop.send(());
    task.await?;
    Ok(())
}
#[tokio::test]
async fn pinned_kafka_tls_verifies_certificates_and_only_bypasses_when_explicit() {
    let fixture = Fixture::new();
    let cases = [
        ("server", "root", "client", false, true),
        ("server", "foreign", "client", false, false),
        ("server", "root", "unknown", false, false),
        ("server", "root", "expired", false, false),
        ("bad-host", "root", "client", false, false),
        ("bad-host", "root", "client", true, true),
        ("expired", "root", "client", false, false),
        ("expired", "root", "client", true, true),
        ("client-only", "root", "client", false, false),
        ("client-only", "root", "client", true, true),
    ];
    for (server_id, ca, client_id, insecure, expected) in cases {
        let (address, stop, task) = broker(&fixture, server_id).await;
        let mut spec = super::Spec::parse(
            &format!("kafka://{address}/events?kafka-version=0.9.0.1"),
            vec![],
        )
        .unwrap();
        spec.tls = Some(fixture.spec(ca, client_id, insecure));
        let client = crate::kafka_wire::Client::new(&spec, "0.9.0.1").unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), client.metadata(None)).await;
        let accepted = matches!(result, Ok(Ok(_)));
        drop(client);
        let _ = stop.send(());
        task.await.unwrap();
        assert_eq!(
            accepted, expected,
            "{server_id}/{ca}/{client_id}/insecure={insecure}"
        );
    }
}
#[tokio::test]
async fn pinned_kafka_tls_reloads_identity_after_a_connection_is_replaced() -> Result<()> {
    let fixture = Fixture::new();
    let mut spec = super::Spec::parse("kafka://127.0.0.1:1/events?kafka-version=0.9.0.1", vec![])?;
    spec.tls = Some(fixture.spec("root", "client", false));
    let transport = Transport::new(spec.tls.as_ref())?;
    async fn request(transport: &Transport, fixture: &Fixture) -> bool {
        let (address, stop, task) = broker(fixture, "server").await;
        let result: Result<bool> = async {
            let mut connection = transport.connect(&address.to_string()).await?;
            let mut frame = vec![];
            frame.extend(3i16.to_be_bytes());
            frame.extend(0i16.to_be_bytes());
            frame.extend(42i32.to_be_bytes());
            frame.extend(0i16.to_be_bytes());
            frame.extend((-1i32).to_be_bytes());
            connection
                .write_all(&(frame.len() as i32).to_be_bytes())
                .await?;
            connection.write_all(&frame).await?;
            let length = connection.read_i32().await?;
            anyhow::ensure!((4..1 << 20).contains(&length));
            let mut response = vec![0; length as usize];
            connection.read_exact(&mut response).await?;
            Ok(response[..4] == 42i32.to_be_bytes())
        }
        .await;
        let _ = stop.send(());
        task.await.unwrap();
        result.unwrap_or(false)
    }
    // A full metadata exchange proves both peers completed certificate auth.
    async fn metadata(spec: &super::Spec, fixture: &Fixture) -> bool {
        let (address, stop, task) = broker(fixture, "server").await;
        let mut spec = spec.clone();
        spec.brokers = address.to_string();
        let client = crate::kafka_wire::Client::new(&spec, "0.9.0.1").unwrap();
        let ok = client.metadata(None).await.is_ok();
        drop(client);
        let _ = stop.send(());
        task.await.unwrap();
        ok
    }
    assert!(metadata(&spec, &fixture).await);
    // Retain the same resolver/config across new handshakes; unlike rebuilding a
    // client, this catches accidental one-time identity loading.
    assert!(request(&transport, &fixture).await);
    fs::copy(fixture.path("unknown.pem"), fixture.path("client.pem"))?;
    fs::copy(
        fixture.path("unknown-key.pem"),
        fixture.path("client-key.pem"),
    )?;
    assert!(!request(&transport, &fixture).await);
    fs::write(
        fixture.path("client.pem"),
        fixture.value["identities"]["client"]["cert"]
            .as_str()
            .unwrap(),
    )?;
    fs::write(
        fixture.path("client-key.pem"),
        fixture.value["identities"]["client"]["key"]
            .as_str()
            .unwrap(),
    )?;
    assert!(request(&transport, &fixture).await);
    assert!(metadata(&spec, &fixture).await);
    Ok(())
}
