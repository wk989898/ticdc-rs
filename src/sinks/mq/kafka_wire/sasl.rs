//! Authentication owns the socket until the whole exchange succeeds.
use super::*;
use tokio::time::Instant;

pub(super) struct Connection {
    pub(super) stream: crate::kafka::security::Connection,
    pub(super) auth_version: i16,
    authenticated: bool,
    reauthenticate: Option<Instant>,
}
impl Connection {
    pub(super) fn new(stream: crate::kafka::security::Connection) -> Self {
        Self {
            stream,
            auth_version: 0,
            authenticated: false,
            reauthenticate: None,
        }
    }
    pub(super) fn needs_authentication(&self) -> bool {
        !self.authenticated
            || self
                .reauthenticate
                .is_some_and(|time| Instant::now() >= time)
    }
}
impl Client {
    pub(super) fn authentication_version(&self) -> i16 {
        i16::from(
            self.version
                .or_else(|| self.detected.get().map(|v| v.version))
                .is_some_and(|v| v.at([2, 2, 0, 0])),
        )
    }
    pub(super) async fn authenticate(
        &self,
        connection: &mut Connection,
        address: &str,
        first_write: Option<Instant>,
    ) -> Result<()> {
        let runtime = self.sasl.as_ref().context("missing Kafka SASL config")?;
        if runtime.options.mechanism == "GSSAPI" {
            #[cfg(target_os = "linux")]
            self.authenticate_gssapi(connection, address, &runtime.options.gssapi, first_write)
                .await?;
            #[cfg(not(target_os = "linux"))]
            anyhow::bail!("[CDC:ErrRustUnsupportedFeature]Kafka GSSAPI requires Linux");
            connection.auth_version = self.authentication_version();
            connection.authenticated = true;
            return Ok(());
        }
        let mut body = Encoder::default();
        body.string(&runtime.options.mechanism, false)?;
        let response = self
            .authentication_exchange(connection, 17, 1, body.0, first_write)
            .await?;
        let mut input = Decoder {
            data: &response,
            flexible: false,
        };
        let code = input.i16()?;
        for _ in 0..input.array()? {
            input.string()?;
        }
        input.done()?;
        error(code)?;
        connection.auth_version = self.authentication_version();
        match runtime.options.mechanism.as_str() {
            "PLAIN" => {
                let mut auth = vec![0];
                auth.extend(&runtime.options.user.0);
                auth.push(0);
                auth.extend(&runtime.options.password.0);
                self.authentication_token(connection, &auth).await?;
            }
            "SCRAM-SHA-256" | "SCRAM-SHA-512" => {
                let mut conversation = crate::kafka::sasl::scram::Conversation::new(
                    &runtime.options.user.0,
                    &runtime.options.password.0,
                    runtime.options.mechanism == "SCRAM-SHA-512",
                )
                .context("failed to start SCRAM exchange with the server")?;
                let mut challenge = Vec::new();
                for _ in 0..2 {
                    let response = conversation.step(&challenge)?;
                    challenge = self.authentication_token(connection, &response).await?;
                }
                conversation.step(&challenge)?;
            }
            "OAUTHBEARER" => {
                let token = runtime
                    .oauth
                    .as_ref()
                    .context("missing Kafka OAuth provider")?
                    .token()
                    .await?;
                let response = self
                    .authentication_token(
                        connection,
                        format!("n,,\x01auth=Bearer {token}\x01\x01").as_bytes(),
                    )
                    .await?;
                if !response.is_empty() {
                    // The pinned Sarama implementation sends these four ASCII bytes.
                    self.authentication_token(connection, br"\x01").await?;
                }
            }
            _ => anyhow::bail!("unsupported Kafka SASL mechanism"),
        }
        connection.authenticated = true;
        Ok(())
    }
    #[cfg(target_os = "linux")]
    async fn authenticate_gssapi(
        &self,
        connection: &mut Connection,
        address: &str,
        options: &crate::kafka::sasl::Gssapi,
        first_write: Option<Instant>,
    ) -> Result<()> {
        let (worker, initial) = crate::kafka::sasl::gssapi::Worker::open(options, address).await?;
        self.write_gssapi_token(connection, &initial, first_write)
            .await?;
        let length = Self::socket_deadline(self.socket_timeouts.map(|v| v.read()), async {
            Ok(connection.stream.read_i32().await?)
        })
        .await?;
        ensure!(
            (0..=4_194_304).contains(&length),
            "invalid GSSAPI response frame length {length}"
        );
        let challenge = Self::socket_deadline(self.socket_timeouts.map(|v| v.read()), async {
            let mut bytes = vec![0; length as usize];
            connection.stream.read_exact(&mut bytes).await?;
            Ok(bytes)
        })
        .await?;
        let final_token = worker.finish(challenge).await?;
        // The native GSSAPI transport omits API17/API36 and reads no final reply.
        self.write_gssapi_token(connection, &final_token, None)
            .await
    }
    #[cfg(target_os = "linux")]
    async fn write_gssapi_token(
        &self,
        connection: &mut Connection,
        token: &[u8],
        first_write: Option<Instant>,
    ) -> Result<()> {
        let timeout = match first_write {
            Some(deadline) => Some(
                deadline
                    .checked_duration_since(Instant::now())
                    .filter(|v| !v.is_zero())
                    .ok_or(KafkaError::MetadataFetch(
                        RDKafkaErrorCode::OperationTimedOut,
                    ))?,
            ),
            None => self.socket_timeouts.map(|v| v.write()),
        };
        Self::socket_deadline(timeout, async {
            connection
                .stream
                .write_i32(i32::try_from(token.len())?)
                .await?;
            connection.stream.write_all(token).await?;
            Ok(())
        })
        .await
    }
    async fn authentication_token(
        &self,
        connection: &mut Connection,
        token: &[u8],
    ) -> Result<Vec<u8>> {
        let mut body = Encoder::default();
        body.bytes(token)?;
        let response = self
            .authentication_exchange(connection, 36, connection.auth_version, body.0, None)
            .await?;
        let mut input = Decoder {
            data: &response,
            flexible: false,
        };
        let code = input.i16()?;
        let message = input.nullable()?;
        let length = input.length(false)?.unwrap_or_default();
        let token = input.take(length)?.to_vec();
        let lifetime = if connection.auth_version > 0 {
            input.i64()?
        } else {
            0
        };
        input.done()?;
        if let Err(error) = error(code) {
            return Err(if let Some(message) = message {
                error.context(message)
            } else {
                error
            });
        }
        connection.reauthenticate = if lifetime > 0 {
            let jitter = 0.85 + rand::random::<f64>() * 0.10;
            Instant::now().checked_add(Duration::from_millis((lifetime as f64 * jitter) as u64))
        } else {
            None
        };
        Ok(token)
    }
    async fn authentication_exchange(
        &self,
        connection: &mut Connection,
        api: i16,
        version: i16,
        body: Vec<u8>,
        first_write: Option<Instant>,
    ) -> Result<Vec<u8>> {
        let correlation = self.correlation.fetch_add(1, Ordering::Relaxed);
        let mut packet = Encoder::default();
        packet.i16(api);
        packet.i16(version);
        packet.i32(correlation);
        packet.string(&self.client_id, false)?;
        packet.0.extend(body);
        let write_timeout = match first_write {
            Some(deadline) => Some(
                deadline
                    .checked_duration_since(Instant::now())
                    .filter(|v| !v.is_zero())
                    .ok_or(KafkaError::MetadataFetch(
                        RDKafkaErrorCode::OperationTimedOut,
                    ))?,
            ),
            None => self.socket_timeouts.map(|v| v.write()),
        };
        let stream = &mut connection.stream;
        Self::socket_deadline(write_timeout, async {
            stream
                .write_all(&i32::try_from(packet.0.len())?.to_be_bytes())
                .await?;
            stream.write_all(&packet.0).await?;
            Ok(())
        })
        .await?;
        let header = Self::socket_deadline(self.socket_timeouts.map(|v| v.read()), async {
            let mut header = [0; 8];
            stream.read_exact(&mut header).await?;
            Ok(header)
        })
        .await?;
        let length = i32::from_be_bytes(header[..4].try_into()?);
        ensure!(
            (4..=100_000_000).contains(&length),
            "invalid Kafka response frame length {length}"
        );
        ensure!(
            i32::from_be_bytes(header[4..8].try_into()?) == correlation,
            "Kafka response correlation mismatch"
        );
        Self::socket_deadline(self.socket_timeouts.map(|v| v.read()), async {
            let mut body = vec![0; length as usize - 4];
            stream.read_exact(&mut body).await?;
            Ok(body)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::{TcpListener, TcpStream};

    async fn packet(stream: &mut TcpStream, api: i16, version: i16) -> (i32, Vec<u8>) {
        let length = stream.read_i32().await.unwrap();
        assert!((10..4096).contains(&length));
        let mut packet = vec![0; length as usize];
        stream.read_exact(&mut packet).await.unwrap();
        let mut input = Decoder {
            data: &packet,
            flexible: false,
        };
        assert_eq!((input.i16().unwrap(), input.i16().unwrap()), (api, version));
        let correlation = input.i32().unwrap();
        assert_eq!(input.string().unwrap(), "ticdc-rs");
        (correlation, input.data.to_vec())
    }
    async fn response(stream: &mut TcpStream, correlation: i32, body: &[u8]) {
        stream.write_i32((body.len() + 4) as i32).await.unwrap();
        stream.write_i32(correlation).await.unwrap();
        stream.write_all(body).await.unwrap();
    }
    async fn handshake(stream: &mut TcpStream, mechanism: &str) {
        let (correlation, body) = packet(stream, 17, 1).await;
        let mut input = Decoder {
            data: &body,
            flexible: false,
        };
        assert_eq!(input.string().unwrap(), mechanism);
        input.done().unwrap();
        let mut out = Encoder::default();
        out.i16(0);
        out.i32(1);
        out.string(mechanism, false).unwrap();
        response(stream, correlation, &out.0).await;
    }
    async fn token(
        stream: &mut TcpStream,
        version: i16,
        expected: &[u8],
        code: i16,
        challenge: &[u8],
        lifetime: i64,
    ) {
        let (correlation, body) = packet(stream, 36, version).await;
        let mut input = Decoder {
            data: &body,
            flexible: false,
        };
        let length = input.i32().unwrap() as usize;
        assert_eq!(input.take(length).unwrap(), expected);
        input.done().unwrap();
        let mut out = Encoder::default();
        out.i16(code);
        out.i16(-1);
        out.bytes(challenge).unwrap();
        if version > 0 {
            out.i64(lifetime);
        }
        response(stream, correlation, &out.0).await;
    }
    fn client(address: std::net::SocketAddr, version: &str) -> Client {
        let spec=Spec::parse(&format!("kafka://{address}/events?sasl-mechanism=plain&sasl-user=u%E2%82&sasl-password=p&kafka-version={version}"),vec![]).unwrap();
        Client::new(&spec, version).unwrap()
    }
    #[tokio::test]
    async fn plain_authenticates_before_requests_reuses_sessions_and_reauthenticates_after_lifetime(
    ) {
        for (version, auth_version) in [("2.1.0", 0), ("2.6.0", 1)] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                handshake(&mut stream, "PLAIN").await;
                token(&mut stream, auth_version, b"\0u\xe2\x82\0p", 0, b"", 200).await;
                for _ in 0..2 {
                    let (correlation, body) = packet(&mut stream, 42, 0).await;
                    assert_eq!(body, b"request");
                    response(&mut stream, correlation, b"ok").await;
                }
                if auth_version > 0 {
                    handshake(&mut stream, "PLAIN").await;
                    token(&mut stream, auth_version, b"\0u\xe2\x82\0p", 0, b"", 0).await;
                }
                let (correlation, _) = packet(&mut stream, 42, 0).await;
                response(&mut stream, correlation, b"ok").await;
            });
            let client = client(address, version);
            for _ in 0..2 {
                assert_eq!(
                    client
                        .request(
                            &address.to_string(),
                            42,
                            0,
                            b"request".to_vec(),
                            Duration::from_secs(1)
                        )
                        .await
                        .unwrap(),
                    b"ok"
                );
            }
            tokio::time::sleep(Duration::from_millis(220)).await;
            assert_eq!(
                client
                    .request(
                        &address.to_string(),
                        42,
                        0,
                        b"request".to_vec(),
                        Duration::from_secs(1)
                    )
                    .await
                    .unwrap(),
                b"ok"
            );
            server.await.unwrap();
        }
    }
    #[tokio::test]
    async fn cancelled_and_rejected_authentication_drop_the_connection_before_retry() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (seen, wait) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            packet(&mut stream, 17, 1).await;
            seen.send(()).unwrap();
            assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
            let (mut stream, _) = listener.accept().await.unwrap();
            handshake(&mut stream, "PLAIN").await;
            token(&mut stream, 1, b"\0u\xe2\x82\0p", 58, b"", 0).await;
            assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
            let (mut stream, _) = listener.accept().await.unwrap();
            handshake(&mut stream, "PLAIN").await;
            token(&mut stream, 1, b"\0u\xe2\x82\0p", 0, b"", 0).await;
            let (correlation, _) = packet(&mut stream, 42, 0).await;
            response(&mut stream, correlation, b"ok").await;
        });
        let client = client(address, "2.6.0");
        let address = address.to_string();
        {
            let request = client.request(&address, 42, 0, vec![], Duration::from_secs(1));
            tokio::pin!(request);
            tokio::select! { result=&mut request => panic!("authentication unexpectedly finished: {result:?}"), _=wait=>{} }
        }
        let error = client
            .request(&address, 42, 0, vec![], Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(error
            .downcast_ref::<KafkaError>()
            .is_some_and(|error| error.rdkafka_error_code()
                == Some(RDKafkaErrorCode::SaslAuthenticationFailed)));
        assert_eq!(
            client
                .request(&address, 42, 0, vec![], Duration::from_secs(1))
                .await
                .unwrap(),
            b"ok"
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn oauth_challenge_aborts_with_the_native_bytes_and_reconnect_reuses_the_token() {
        use axum::{routing::post, Router};
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let token_url = format!("http://{}/token", http.local_addr().unwrap());
        let app = Router::new().route(
            "/token",
            post(move || {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, AtomicOrdering::SeqCst);
                    axum::Json(
                        serde_json::json!({"access_token":"fixture-token","expires_in":3600}),
                    )
                }
            }),
        );
        let http_server = tokio::spawn(async move { axum::serve(http, app).await.unwrap() });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            handshake(&mut stream, "OAUTHBEARER").await;
            token(
                &mut stream,
                1,
                b"n,,\x01auth=Bearer fixture-token\x01\x01",
                0,
                b"{}",
                0,
            )
            .await;
            token(&mut stream, 1, br"\x01", 58, b"", 0).await;
            assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
            let (mut stream, _) = listener.accept().await.unwrap();
            handshake(&mut stream, "OAUTHBEARER").await;
            token(
                &mut stream,
                1,
                b"n,,\x01auth=Bearer fixture-token\x01\x01",
                0,
                b"",
                0,
            )
            .await;
            let (correlation, _) = packet(&mut stream, 42, 0).await;
            response(&mut stream, correlation, b"ok").await;
        });
        let mut spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
        spec.sasl = Some(crate::kafka::sasl::Options {
            mechanism: "OAUTHBEARER".into(),
            oauth: crate::kafka::sasl::Oauth {
                client_id: crate::kafka::sasl::Bytes(b"id".to_vec()),
                client_secret: crate::kafka::sasl::Bytes(b"secret".to_vec()),
                token_url,
                ..Default::default()
            },
            ..Default::default()
        });
        let client = Client::new(&spec, "2.6.0").unwrap();
        let address = address.to_string();
        assert!(client
            .request(&address, 42, 0, vec![], Duration::from_secs(2))
            .await
            .is_err());
        assert_eq!(
            client
                .request(&address, 42, 0, vec![], Duration::from_secs(2))
                .await
                .unwrap(),
            b"ok"
        );
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
        server.await.unwrap();
        http_server.abort();
        let _ = http_server.await;
    }

    #[tokio::test]
    async fn scram_both_hashes_verify_the_server_before_releasing_application_requests() {
        use aws_lc_rs::{digest, hmac};
        use base64::{engine::general_purpose::STANDARD, Engine};
        for (mechanism,client_key,server_key,algorithm,digest_algorithm) in [
        ("SCRAM-SHA-256","1jYDfdnO1919qBlADcisMR4mjHekG4V92OMBvAOlgZM=","elQh4wT48epeZpwXBxlihIdim+BEkjp3sUAFd/ICyyI=",hmac::HMAC_SHA256,&digest::SHA256),
        ("SCRAM-SHA-512","wbdp2Buk0RqexYUBvtoc7HvUC8GfCqYeprwuvV5bI2/d2THmGZG/vt+rc9A5cE/FivRGfW5Tkc31z4rJsaV8BQ==","oghwiUlz2cdgskC3qVBg8eY1ErXyG4HxXs/plsFjtkjRr0Ey6qLmOz6JtGuxWSvu5fU2wuEAWVRSHPNyeBmWKQ==",hmac::HMAC_SHA512,&digest::SHA512),
    ] {
        let listener=TcpListener::bind("127.0.0.1:0").await.unwrap();let address=listener.local_addr().unwrap();
        let server=tokio::spawn(async move {
            let (mut stream,_)=listener.accept().await.unwrap();handshake(&mut stream,mechanism).await;
            let (correlation,body)=packet(&mut stream,36,1).await;
            let mut input=Decoder {data:&body,flexible:false};let n=input.i32().unwrap() as usize;
            let first=String::from_utf8(input.take(n).unwrap().to_vec()).unwrap();input.done().unwrap();
            let nonce=first.strip_prefix("n,,n=user,r=").unwrap();assert_eq!(STANDARD.decode(nonce).unwrap().len(),24);
            let server_first=format!("r={nonce}server,s=c2FsdA==,i=4096");
            let mut out=Encoder::default();out.i16(0);out.i16(-1);out.bytes(server_first.as_bytes()).unwrap();out.i64(0);response(&mut stream,correlation,&out.0).await;
            let without_proof=format!("c=biws,r={nonce}server");
            let message=format!("{},{server_first},{without_proof}",first.strip_prefix("n,,").unwrap());
            let client_key=STANDARD.decode(client_key).unwrap();let stored=digest::digest(digest_algorithm,&client_key);
            let signature=hmac::sign(&hmac::Key::new(algorithm,stored.as_ref()),message.as_bytes());
            let proof=client_key.iter().zip(signature.as_ref()).map(|(a,b)|a^b).collect::<Vec<_>>();
            let expected=format!("{without_proof},p={}",STANDARD.encode(proof));
            let signature=hmac::sign(&hmac::Key::new(algorithm,&STANDARD.decode(server_key).unwrap()),message.as_bytes());
            let final_message=format!("v={}",STANDARD.encode(signature));
            token(&mut stream,1,expected.as_bytes(),0,final_message.as_bytes(),0).await;
            let (correlation,_)=packet(&mut stream,42,0).await;response(&mut stream,correlation,b"ok").await;
        });
        let spec=Spec::parse(&format!("kafka://{address}/events?sasl-mechanism={mechanism}&sasl-user=user&sasl-password=pencil"),vec![]).unwrap();
        let client=Client::new(&spec,"2.6.0").unwrap();
        assert_eq!(client.request(&address.to_string(),42,0,vec![],Duration::from_secs(2)).await.unwrap(),b"ok");
        server.await.unwrap();
    }
    }
}
