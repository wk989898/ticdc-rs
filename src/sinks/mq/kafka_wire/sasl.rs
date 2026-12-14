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
#[path = "sasl/tests.rs"]
mod tests;
