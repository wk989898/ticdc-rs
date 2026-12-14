use super::*;
use rustls::{ServerConfig, ServerConnection};
use std::io::Cursor;
use std::sync::atomic::{AtomicUsize, Ordering};

struct SilentPeer {
    reads: Arc<AtomicUsize>,
    written: Vec<u8>,
}
impl Socket for SilentPeer {
    fn try_read(&mut self, _: &mut dyn ReadBuf) -> io::Result<usize> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        Err(io::ErrorKind::WouldBlock.into())
    }
    fn try_write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.written.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn poll_read_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Pending
    }
    fn poll_write_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn established_client() -> ClientConnection {
    let ca = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/integration_tests/_certificates/ca.pem"
    ));
    let cert = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/integration_tests/_certificates/server.pem"
    ));
    let key = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/integration_tests/_certificates/server-key.pem"
    ));
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(ca) {
        roots.add(cert.unwrap()).unwrap();
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let client_config = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let server_config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            CertificateDer::pem_slice_iter(cert)
                .map(Result::unwrap)
                .collect(),
            PrivateKeyDer::from_pem_slice(key).unwrap(),
        )
        .unwrap();
    let mut client = ClientConnection::new(
        Arc::new(client_config),
        ServerName::try_from("127.0.0.1").unwrap(),
    )
    .unwrap();
    let mut server = ServerConnection::new(Arc::new(server_config)).unwrap();
    for _ in 0..32 {
        let mut bytes = Vec::new();
        client.write_tls(&mut bytes).unwrap();
        if !bytes.is_empty() {
            server.read_tls(&mut Cursor::new(bytes)).unwrap();
            server.process_new_packets().unwrap();
        }
        let mut bytes = Vec::new();
        server.write_tls(&mut bytes).unwrap();
        if !bytes.is_empty() {
            client.read_tls(&mut Cursor::new(bytes)).unwrap();
            client.process_new_packets().unwrap();
        }
        if !client.is_handshaking()
            && !server.is_handshaking()
            && !client.wants_write()
            && !server.wants_write()
        {
            return client;
        }
    }
    panic!("in-memory TLS handshake did not finish");
}

#[test]
fn completed_tls_flush_does_not_wait_for_a_peer_reply() {
    let state = established_client();
    let reads = Arc::new(AtomicUsize::new(0));
    let mut socket = RustlsSocket {
        inner: StdSocket::new(SilentPeer {
            reads: reads.clone(),
            written: Vec::new(),
        }),
        state,
        close_notify_sent: false,
    };
    let waker = futures_util::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    socket
        .state
        .writer()
        .write_all(b"command with no application response")
        .unwrap();
    assert!(
        matches!(socket.poll_flush(&mut cx), Poll::Ready(Ok(()))),
        "pending ciphertext did not flush"
    );
    let written = socket.inner.socket.written.len();
    assert!(written > 0);
    assert!(
        matches!(socket.poll_flush(&mut cx), Poll::Ready(Ok(()))),
        "completed flush waited for a silent peer"
    );
    assert_eq!(socket.inner.socket.written.len(), written);
    assert_eq!(
        reads.load(Ordering::Relaxed),
        0,
        "flush unexpectedly tried to read a peer reply"
    );
    assert!(
        matches!(socket.poll_read_ready(&mut cx), Poll::Pending),
        "an actual read stopped waiting for its peer"
    );
    assert!(reads.load(Ordering::Relaxed) > 0);
}
