//! Kafka wire APIs follow explicit versions or native automatic detection.
//! librdkafka's broker.version.fallback re-enables negotiation for >= 0.10;
//! it cannot implement Sarama's explicit version selection.
use crate::{ddl::Fatal, kafka::Spec, kafka_compression::Compression, message::Message};
mod automatic;
mod sasl;
use crate::compat::collections::{BTreeMap, BTreeSet};
use anyhow::{ensure, Context, Result};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use std::{
    sync::{
        atomic::{AtomicI32, Ordering},
        Arc,
    },
    time::Duration,
};
#[cfg(test)]
use tokio::net::TcpStream;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Mutex,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Version(pub [u64; 4]);
impl Version {
    pub fn parse(raw: &str) -> Result<Self> {
        let parts: Vec<_> = raw.split('.').collect();
        let legacy = raw.starts_with('0');
        ensure!(
            parts.len() == if legacy { 4 } else { 3 },
            "invalid Kafka version {raw}"
        );
        ensure!(!legacy || parts[0] == "0", "invalid Kafka version {raw}");
        let mut version = [0; 4];
        for (i, part) in parts.iter().enumerate() {
            ensure!(
                !part.is_empty() && part.bytes().all(|c| c.is_ascii_digit()),
                "invalid Kafka version {raw}"
            );
            version[i] = part
                .parse()
                .with_context(|| format!("invalid Kafka version {raw}"))?;
        }
        Ok(Self(version))
    }
    fn at(self, version: [u64; 4]) -> bool {
        self.0 >= version
    }
    pub fn metadata(self) -> i16 {
        for (minimum, api) in [
            ([2, 8, 0, 0], 10),
            ([2, 4, 0, 0], 9),
            ([2, 1, 0, 0], 7),
            ([2, 0, 0, 0], 6),
            ([1, 0, 0, 0], 5),
            ([0, 11, 0, 0], 4),
            ([0, 10, 1, 0], 2),
            ([0, 10, 0, 0], 1),
        ] {
            if self.at(minimum) {
                return api;
            }
        }
        0
    }
    pub fn produce(self) -> i16 {
        for (minimum, api) in [
            ([2, 1, 0, 0], 7),
            ([2, 0, 0, 0], 6),
            ([1, 0, 0, 0], 5),
            ([0, 11, 0, 0], 3),
            ([0, 10, 0, 0], 2),
        ] {
            if self.at(minimum) {
                return api;
            }
        }
        0
    }
    pub fn describe_configs(self) -> i16 {
        if self.at([2, 0, 0, 0]) {
            2
        } else if self.at([1, 1, 0, 0]) {
            1
        } else {
            0
        }
    }
    pub fn create(self) -> i16 {
        if self.at([2, 0, 0, 0]) {
            3
        } else if self.at([0, 11, 0, 0]) {
            2
        } else if self.at([0, 10, 2, 0]) {
            1
        } else {
            0
        }
    }
}

#[derive(Default)]
struct Encoder(Vec<u8>);
impl Encoder {
    fn i8(&mut self, n: i8) {
        self.0.push(n as u8);
    }
    fn i16(&mut self, n: i16) {
        self.0.extend(n.to_be_bytes());
    }
    fn i32(&mut self, n: i32) {
        self.0.extend(n.to_be_bytes());
    }
    fn i64(&mut self, n: i64) {
        self.0.extend(n.to_be_bytes());
    }
    fn unsigned(&mut self, mut n: u64) {
        while n >= 128 {
            self.0.push((n as u8) | 128);
            n >>= 7;
        }
        self.0.push(n as u8);
    }
    fn signed(&mut self, n: i64) {
        self.unsigned(((n << 1) ^ (n >> 63)) as u64);
    }
    fn string(&mut self, s: &str, flexible: bool) -> Result<()> {
        if flexible {
            self.unsigned(s.len() as u64 + 1);
        } else {
            self.i16(i16::try_from(s.len()).context("Kafka string too long")?);
        }
        self.0.extend(s.as_bytes());
        Ok(())
    }
    fn array(&mut self, n: usize, flexible: bool) -> Result<()> {
        if flexible {
            self.unsigned(n as u64 + 1);
        } else {
            self.i32(i32::try_from(n)?);
        }
        Ok(())
    }
    fn bytes(&mut self, bytes: &[u8]) -> Result<()> {
        self.i32(i32::try_from(bytes.len())?);
        self.0.extend(bytes);
        Ok(())
    }
}
struct Decoder<'a> {
    data: &'a [u8],
    flexible: bool,
}
impl<'a> Decoder<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        ensure!(n <= self.data.len(), "truncated Kafka response");
        let (head, rest) = self.data.split_at(n);
        self.data = rest;
        Ok(head)
    }
    fn i8(&mut self) -> Result<i8> {
        Ok(self.take(1)?[0] as i8)
    }
    fn i16(&mut self) -> Result<i16> {
        Ok(i16::from_be_bytes(self.take(2)?.try_into()?))
    }
    fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.take(4)?.try_into()?))
    }
    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into()?))
    }
    fn unsigned(&mut self) -> Result<u64> {
        let mut value = 0;
        for shift in (0..70).step_by(7) {
            let b = self.take(1)?[0];
            ensure!(shift != 63 || b <= 1, "Kafka varint overflow");
            value |= ((b & 127) as u64) << shift;
            if b < 128 {
                return Ok(value);
            }
        }
        anyhow::bail!("Kafka varint overflow")
    }
    fn length(&mut self, string: bool) -> Result<Option<usize>> {
        let n = if self.flexible {
            self.unsigned()? as i128 - 1
        } else if string {
            self.i16()? as i128
        } else {
            self.i32()? as i128
        };
        ensure!(
            n >= -1 && n <= self.data.len() as i128,
            "invalid Kafka field length {n}"
        );
        Ok(if n == -1 { None } else { Some(n as usize) })
    }
    fn string(&mut self) -> Result<String> {
        let n = self.length(true)?.context("unexpected null Kafka string")?;
        Ok(std::str::from_utf8(self.take(n)?)?.to_owned())
    }
    fn nullable(&mut self) -> Result<Option<String>> {
        let Some(n) = self.length(true)? else {
            return Ok(None);
        };
        Ok(Some(std::str::from_utf8(self.take(n)?)?.to_owned()))
    }
    fn array(&mut self) -> Result<usize> {
        self.length(false)?.context("unexpected null Kafka array")
    }
    fn tags(&mut self) -> Result<()> {
        if self.flexible {
            let n = self.unsigned()?;
            ensure!(n <= self.data.len() as u64, "invalid Kafka tag count");
            let mut previous = None;
            for _ in 0..n {
                let tag = self.unsigned()?;
                ensure!(previous.is_none_or(|old| tag > old), "unordered Kafka tags");
                previous = Some(tag);
                let length = usize::try_from(self.unsigned()?)?;
                self.take(length)?;
            }
        }
        Ok(())
    }
    fn done(&self) -> Result<()> {
        ensure!(self.data.is_empty(), "trailing Kafka response bytes");
        Ok(())
    }
}

pub(crate) struct Metadata {
    pub cluster: String,
    brokers: BTreeMap<i32, String>,
    controller: i32,
    topics: BTreeMap<String, Topic>,
}
impl Metadata {
    pub(crate) fn has_brokers(&self) -> bool {
        !self.brokers.is_empty()
    }
}

struct Topic {
    error: i16,
    partitions: BTreeMap<i32, (i16, i32)>,
}
fn error(code: i16) -> Result<()> {
    if code == 0 {
        return Ok(());
    }
    let native = rdkafka::types::RDKafkaRespErr::try_from(code as i32)
        .map(RDKafkaErrorCode::from)
        .unwrap_or(RDKafkaErrorCode::Unknown);
    Err(anyhow::Error::new(KafkaError::MetadataFetch(native))
        .context(format!("Kafka protocol error {code}")))
}
fn metadata_request(version: i16, topic: Option<&str>) -> Result<Vec<u8>> {
    let flexible = version >= 9;
    let mut out = Encoder::default();
    if let Some(topic) = topic {
        out.array(1, flexible)?;
        if version >= 10 {
            out.0.extend([0; 16]);
        }
        out.string(topic, flexible)?;
        if flexible {
            out.i8(0);
        }
    } else if flexible {
        out.i8(0);
    } else {
        out.i32(if version == 0 { 0 } else { -1 });
    }
    if version >= 4 {
        out.i8(0);
    }
    if version >= 8 {
        out.i8(0);
        out.i8(0);
    }
    if flexible {
        out.i8(0);
    }
    Ok(out.0)
}
fn metadata_response(data: &[u8], version: i16) -> Result<Metadata> {
    let mut input = Decoder {
        data,
        flexible: version >= 9,
    };
    if version >= 3 {
        input.i32()?;
    }
    let mut brokers = BTreeMap::new();
    for _ in 0..input.array()? {
        let id = input.i32()?;
        let host = input.string()?;
        let port = input.i32()?;
        ensure!(
            !host.is_empty() && (1..=65535).contains(&port),
            "invalid Kafka broker address"
        );
        let address = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        ensure!(
            brokers.insert(id, address).is_none(),
            "duplicate Kafka broker ID"
        );
        if version >= 1 {
            input.nullable()?;
        }
        input.tags()?;
    }
    let cluster = if version >= 2 {
        input.nullable()?
    } else {
        None
    };
    let controller = if version >= 1 { input.i32()? } else { -1 };
    let mut topics = BTreeMap::new();
    for _ in 0..input.array()? {
        let code = input.i16()?;
        let name = input.string()?;
        if version >= 10 {
            input.take(16)?;
        }
        if version >= 1 {
            input.i8()?;
        }
        let mut partitions = BTreeMap::new();
        for _ in 0..input.array()? {
            let code = input.i16()?;
            let id = input.i32()?;
            let leader = input.i32()?;
            if version >= 7 {
                input.i32()?;
            }
            for _ in 0..if version >= 5 { 3 } else { 2 } {
                let count = input.array()?;
                input.take(
                    count
                        .checked_mul(4)
                        .context("Kafka replica length overflow")?,
                )?;
            }
            input.tags()?;
            ensure!(
                partitions.insert(id, (code, leader)).is_none(),
                "duplicate Kafka partition ID"
            );
        }
        if version >= 8 {
            input.i32()?;
        }
        input.tags()?;
        ensure!(
            topics
                .insert(
                    name,
                    Topic {
                        error: code,
                        partitions
                    }
                )
                .is_none(),
            "duplicate Kafka topic"
        );
    }
    if version >= 8 {
        input.i32()?;
    }
    input.tags()?;
    input.done()?;
    // Metadata < v2 has no cluster UUID. Preserve a strict binding to its
    // observed broker IDs and endpoints instead; topology changes need a new feed.
    if brokers.is_empty() {
        return Err(KafkaError::MetadataFetch(RDKafkaErrorCode::BrokerNotAvailable).into());
    }
    let cluster = if version >= 2 {
        cluster
            .filter(|s| !s.is_empty())
            .ok_or(KafkaError::MetadataFetch(
                RDKafkaErrorCode::OperationTimedOut,
            ))?
    } else {
        use sha2::{Digest, Sha256};
        format!("legacy:{:x}", Sha256::digest(serde_json::to_vec(&brokers)?))
    };
    Ok(Metadata {
        cluster,
        brokers,
        controller,
        topics,
    })
}
impl Metadata {
    pub fn count(&self, topic: &str) -> Result<Option<i32>> {
        let Some(topic) = self.topics.get(topic) else {
            return Ok(None);
        };
        if topic.error == 3 {
            return Ok(None);
        }
        error(topic.error)?;
        if topic.partitions.is_empty() {
            return Err(KafkaError::MetadataFetch(RDKafkaErrorCode::LeaderNotAvailable).into());
        }
        for (expected, (id, (code, _))) in topic.partitions.iter().enumerate() {
            ensure!(
                i32::try_from(expected)? == *id,
                "non-contiguous Kafka partition IDs"
            );
            error(*code)?;
        }
        Ok(Some(i32::try_from(topic.partitions.len())?))
    }
}
fn config_request(version: i16, kind: i8, resource: &str, name: &str) -> Result<Vec<u8>> {
    let mut out = Encoder::default();
    out.i32(1);
    out.i8(kind);
    out.string(resource, false)?;
    out.i32(1);
    out.string(name, false)?;
    if version >= 1 {
        out.i8(0);
    }
    Ok(out.0)
}
fn config_response(
    data: &[u8],
    version: i16,
    kind: i8,
    resource: &str,
    name: &str,
) -> Result<Option<String>> {
    let mut input = Decoder {
        data,
        flexible: false,
    };
    input.i32()?;
    ensure!(
        input.array()? == 1,
        "unexpected Kafka DescribeConfigs resource count"
    );
    let code = input.i16()?;
    input.nullable()?;
    error(code)?;
    ensure!(
        input.i8()? == kind && input.string()? == resource,
        "Kafka DescribeConfigs resource mismatch"
    );
    let mut result = None;
    for _ in 0..input.array()? {
        let key = input.string()?;
        let value = input.nullable()?;
        input.i8()?;
        input.i8()?;
        input.i8()?;
        if version >= 1 {
            for _ in 0..input.array()? {
                input.string()?;
                input.nullable()?;
                input.i8()?;
            }
        }
        if key == name {
            ensure!(result.is_none(), "duplicate Kafka configuration entry");
            result = value;
        }
    }
    input.done()?;
    Ok(result)
}
fn create_request(version: i16, topic: &str, spec: &Spec) -> Result<Vec<u8>> {
    let mut out = Encoder::default();
    out.i32(1);
    out.string(topic, false)?;
    out.i32(spec.partitions.unwrap_or(3));
    out.i16(spec.replication_factor.try_into()?);
    out.i32(0);
    out.i32(0);
    out.i32(5000);
    if version >= 1 {
        out.i8(0);
    }
    Ok(out.0)
}
fn create_response(data: &[u8], version: i16, topic: &str) -> Result<()> {
    let mut input = Decoder {
        data,
        flexible: false,
    };
    if version >= 2 {
        input.i32()?;
    }
    ensure!(
        input.array()? == 1,
        "unexpected Kafka CreateTopics response count"
    );
    ensure!(
        input.string()? == topic,
        "Kafka CreateTopics response topic mismatch"
    );
    let code = input.i16()?;
    if version >= 1 {
        input.nullable()?;
    }
    input.done()?;
    if code == 36 {
        Ok(())
    } else {
        error(code)
    }
}
fn record_set(
    version: i16,
    packet: &Message,
    millis: i64,
    compression: Compression,
) -> Result<Vec<u8>> {
    record_batch(version, std::slice::from_ref(packet), millis, compression)
}

fn record_batch(
    version: i16,
    packets: &[Message],
    millis: i64,
    compression: Compression,
) -> Result<Vec<u8>> {
    ensure!(!packets.is_empty(), "empty Kafka record batch");
    let mut out = Encoder::default();
    if version >= 3 {
        out.i64(0);
        let mut records = Encoder::default();
        let mut record = Encoder::default();
        for (offset, packet) in packets.iter().enumerate() {
            record.0.clear();
            record.i8(0);
            record.signed(0);
            record.signed(i64::try_from(offset)?);
            record.signed(if packet.key.is_empty() {
                -1
            } else {
                i64::try_from(packet.key.len())?
            });
            record.0.extend(&packet.key);
            record.signed(if packet.tombstone {
                -1
            } else {
                i64::try_from(packet.value.len())?
            });
            record.0.extend(&packet.value);
            record.signed(0);
            records.signed(i64::try_from(record.0.len())?);
            records.0.extend_from_slice(&record.0);
        }
        let mut payload = Encoder::default();
        payload.i16(compression as i16);
        payload.i32(i32::try_from(packets.len() - 1)?);
        payload.i64(millis);
        payload.i64(millis);
        payload.i64(-1);
        payload.i16(-1);
        payload.i32(0);
        payload.i32(i32::try_from(packets.len())?);
        payload.0.extend(compression.encode(records.0)?);
        out.i32(i32::try_from(payload.0.len() + 9)?);
        out.i32(0);
        out.i8(2);
        out.i32(crc::Crc::<u32>::new(&crc::CRC_32_ISCSI).checksum(&payload.0) as i32);
        out.0.extend(payload.0);
    } else {
        for (offset, packet) in packets.iter().enumerate() {
            out.i64(i64::try_from(offset)?);
            let mut message = Encoder::default();
            message.i8(if version >= 2 { 1 } else { 0 });
            message.i8(compression as i8);
            if version >= 2 {
                message.i64(millis);
            }
            if compression.is_none() {
                if packet.key.is_empty() {
                    message.i32(-1)
                } else {
                    message.bytes(&packet.key)?;
                }
                if packet.tombstone {
                    message.i32(-1)
                } else {
                    message.bytes(&packet.value)?;
                }
            } else {
                message.i32(-1);
                let inner = record_set(version, packet, millis, Compression::None)?;
                message.bytes(&compression.encode(inner)?)?;
            }
            out.i32(i32::try_from(message.0.len() + 4)?);
            out.i32(crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC).checksum(&message.0) as i32);
            out.0.extend(message.0);
        }
    }
    Ok(out.0)
}
struct ProduceOptions {
    timeout: i32,
    required_acks: i16,
    compression: Compression,
}

fn produce_request(
    version: i16,
    topic: &str,
    partition: i32,
    packets: &[Message],
    millis: i64,
    options: ProduceOptions,
) -> Result<Vec<u8>> {
    let ProduceOptions {
        timeout,
        required_acks,
        compression,
    } = options;
    let mut out = Encoder::default();
    if version >= 3 {
        out.i16(-1);
    }
    out.i16(required_acks);
    out.i32(timeout);
    out.i32(1);
    out.string(topic, false)?;
    out.i32(1);
    out.i32(partition);
    out.bytes(&record_batch(version, packets, millis, compression)?)?;
    Ok(out.0)
}
fn produce_response(data: &[u8], version: i16, topic: &str, partition: i32) -> Result<()> {
    let mut input = Decoder {
        data,
        flexible: false,
    };
    ensure!(
        input.array()? == 1
            && input.string()? == topic
            && input.array()? == 1
            && input.i32()? == partition,
        "Kafka Produce response destination mismatch"
    );
    let code = input.i16()?;
    let offset = input.i64()?;
    if version >= 2 {
        input.i64()?;
    }
    if version >= 5 {
        input.i64()?;
    }
    if version >= 1 {
        input.i32()?;
    }
    input.done()?;
    error(code)?;
    ensure!(
        offset >= 0,
        "Kafka Produce acknowledgement has no committed offset"
    );
    Ok(())
}

type PartitionLocks = BTreeMap<(String, i32), Arc<Mutex<()>>>;

struct ApiVersions {
    ranges: BTreeMap<i16, (i16, i16)>,
    native_max: Option<i16>,
}
pub(crate) struct Client {
    version: Option<Version>,
    detected: tokio::sync::OnceCell<automatic::Selection>,
    seeds: Vec<String>,
    brokers: Mutex<BTreeMap<i32, String>>,
    connections: Mutex<BTreeMap<String, sasl::Connection>>,
    connection_slots: Mutex<BTreeMap<String, Arc<Mutex<()>>>>,
    sasl: Option<crate::kafka::sasl::Runtime>,
    transport: crate::kafka::security::Transport,
    versions: Mutex<BTreeMap<String, Arc<ApiVersions>>>,
    correlation: AtomicI32,
    timeout: Duration,
    socket_timeouts: Option<crate::kafka::timeouts::Spec>,
    producer_max_retry: u64,
    required_acks: i16,
    partition_sends: Mutex<PartitionLocks>,
    compression: Compression,
    client_id: String,
}
impl Client {
    pub fn new(spec: &Spec, version: &str) -> Result<Self> {
        let version = crate::kafka::string_options::parse_version(version)?;
        ensure!(
            version.at([0, 8, 2, 0]),
            "Kafka version must be at least 0.8.2.0"
        );
        log::info!(
            "Kafka explicit version {:?}: metadata={} produce={} create-topics={}",
            version.0,
            version.metadata(),
            version.produce(),
            version.create()
        );
        Self::with_version(spec, Some(version))
    }
    pub fn automatic(spec: &Spec) -> Result<Self> {
        Self::with_version(spec, None)
    }
    fn with_version(spec: &Spec, version: Option<Version>) -> Result<Self> {
        let mut client = Self::with_options(
            &spec.brokers,
            crate::kafka::security::Transport::new(spec.tls.as_ref())?,
            version,
            Duration::from_millis(spec.delivery_timeout_ms),
            spec.compression,
            spec.client_id(),
        )?;
        client.socket_timeouts = if spec.native_router.is_some() || spec.timeouts.is_some() {
            Some(spec.timeouts.unwrap_or_default())
        } else {
            None
        };
        if let Some(timeouts) = client.socket_timeouts {
            timeouts.validate()?;
        }
        client.producer_max_retry = spec.max_retry.unwrap_or(crate::kafka::retry::DEFAULT);
        client.required_acks = spec.required_acks.unwrap_or(crate::kafka::acks::ALL);
        client.sasl = spec
            .sasl
            .as_ref()
            .map(|v| v.runtime())
            .transpose()?
            .flatten();
        Ok(client)
    }
    pub(crate) fn probe_authenticated(
        brokers: &str,
        tls: Option<&crate::kafka::security::Spec>,
        version: Option<Version>,
        client_id: &str,
        timeouts: crate::kafka::timeouts::Spec,
        sasl: Option<&crate::kafka::sasl::Options>,
    ) -> Result<Self> {
        timeouts.validate()?;
        let mut client = Self::with_options(
            brokers,
            crate::kafka::security::Transport::new(tls)?,
            version,
            Duration::from_secs(5),
            Compression::None,
            if client_id.is_empty() {
                "ticdc-rs"
            } else {
                client_id
            },
        )?;
        client.socket_timeouts = Some(timeouts);
        client.sasl = sasl.map(|v| v.runtime()).transpose()?.flatten();
        Ok(client)
    }
    fn with_options(
        brokers: &str,
        transport: crate::kafka::security::Transport,
        version: Option<Version>,
        timeout: Duration,
        compression: Compression,
        client_id: &str,
    ) -> Result<Self> {
        Ok(Self {
            version,
            detected: tokio::sync::OnceCell::new(),
            seeds: brokers.split(',').map(str::to_owned).collect(),
            brokers: Mutex::default(),
            connections: Mutex::default(),
            connection_slots: Mutex::default(),
            sasl: None,
            transport,
            versions: Mutex::default(),
            correlation: AtomicI32::new(1),
            timeout,
            socket_timeouts: None,
            producer_max_retry: crate::kafka::retry::DEFAULT,
            required_acks: crate::kafka::acks::ALL,
            partition_sends: Mutex::default(),
            compression,
            client_id: client_id.into(),
        })
    }
    async fn api_version(&self, address: &str, api: i16, selected: i16) -> Result<i16> {
        if !self.selected_version().await.at([0, 10, 0, 0]) {
            return Ok(selected);
        }
        let versions = if self.detected.get().is_some_and(|v| v.fallback) {
            // Native detection failure still permits requests using the 2.0
            // fallback. A known advertisement continues to constrain APIs.
            match self.versions.lock().await.get(address).cloned() {
                Some(versions) => versions,
                None => return Ok(selected),
            }
        } else {
            self.api_versions(address).await?
        };
        let (min, max) = versions.ranges.get(&api).ok_or(KafkaError::MetadataFetch(
            RDKafkaErrorCode::UnsupportedVersion,
        ))?;
        let actual = selected.min(*max);
        if actual < *min {
            return Err(KafkaError::MetadataFetch(RDKafkaErrorCode::UnsupportedVersion).into());
        }
        Ok(actual)
    }
    async fn api_versions(&self, address: &str) -> Result<Arc<ApiVersions>> {
        let cached = self.versions.lock().await.get(address).cloned();
        if let Some(versions) = cached {
            Ok(versions)
        } else {
            let data = self
                .request(address, 18, 0, Vec::new(), Duration::from_secs(5))
                .await?;
            let mut input = Decoder {
                data: &data,
                flexible: false,
            };
            error(input.i16()?)?;
            let mut ranges = BTreeMap::new();
            let mut native_max = None;
            for index in 0..input.array()? {
                let key = input.i16()?;
                let min = input.i16()?;
                let max = input.i16()?;
                ensure!(
                    min >= 0 && min <= max && ranges.insert(key, (min, max)).is_none(),
                    "invalid Kafka API version range"
                );
                if index == 3 {
                    // The pinned native detector selects ApiKeys[3], preserving
                    // response order rather than looking up the metadata key.
                    native_max = Some(max);
                }
            }
            input.done()?;
            let versions = Arc::new(ApiVersions { ranges, native_max });
            self.versions
                .lock()
                .await
                .insert(address.to_owned(), versions.clone());
            Ok(versions)
        }
    }
    async fn socket_deadline<T>(
        timeout: Option<Duration>,
        operation: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        match timeout {
            None => operation.await,
            Some(timeout) => tokio::time::timeout(timeout, operation)
                .await
                .map_err(|_| KafkaError::MetadataFetch(RDKafkaErrorCode::OperationTimedOut))?,
        }
    }
    async fn request(
        &self,
        address: &str,
        api: i16,
        version: i16,
        body: Vec<u8>,
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        let operation = async {
            // Waiting for a connection slot does not consume a socket deadline.
            // Removing the connection first ensures an error or cancellation
            // drops a partially written/read stream instead of reusing it.
            let slot = self
                .connection_slots
                .lock()
                .await
                .entry(address.to_owned())
                .or_default()
                .clone();
            let _slot = slot.lock().await;
            let old = self
                .connections
                .lock()
                .await
                .remove(address)
                .filter(|connection| {
                    self.sasl.is_none() || connection.auth_version == self.authentication_version()
                });
            let (mut connection, mut first_write_deadline) = match old {
                Some(connection) => (connection, None),
                None => {
                    let (stream, deadline) = match self.socket_timeouts {
                        Some(timeouts) => self.transport.connect_native(address, timeouts).await?,
                        None => (self.transport.connect(address).await?, None),
                    };
                    (sasl::Connection::new(stream), deadline)
                }
            };
            if self.sasl.is_some() && connection.needs_authentication() {
                self.authenticate(&mut connection, address, first_write_deadline.take())
                    .await?;
            }
            let stream = &mut connection.stream;
            let correlation = self.correlation.fetch_add(1, Ordering::Relaxed);
            let mut out = Encoder::default();
            out.i16(api);
            out.i16(version);
            out.i32(correlation);
            out.string(&self.client_id, false)?;
            let flexible = api == 3 && version >= 9;
            if flexible {
                out.i8(0);
            }
            out.0.extend(body);
            let write_timeout = if let Some(deadline) = first_write_deadline {
                Some(
                    deadline
                        .checked_duration_since(tokio::time::Instant::now())
                        .filter(|remaining| !remaining.is_zero())
                        .ok_or(KafkaError::MetadataFetch(
                            RDKafkaErrorCode::OperationTimedOut,
                        ))?,
                )
            } else {
                self.socket_timeouts.map(|v| v.write())
            };
            Self::socket_deadline(write_timeout, async {
                stream
                    .write_all(&i32::try_from(out.0.len())?.to_be_bytes())
                    .await?;
                stream.write_all(&out.0).await?;
                if api == 0 && self.required_acks == 0 {
                    stream.flush().await?;
                }
                Ok(())
            })
            .await?;
            // A NoResponse Produce is complete after the socket write. The
            // broker sends no response header; retain the connection for the
            // next metadata or Produce request only after the full write.
            if api == 0 && self.required_acks == 0 {
                self.connections
                    .lock()
                    .await
                    .insert(address.to_owned(), connection);
                return Ok(Vec::new());
            }
            // Sarama reads the complete response header (eight or nine bytes), then
            // starts a fresh read deadline for the response body.
            let header = Self::socket_deadline(self.socket_timeouts.map(|v| v.read()), async {
                let mut header = vec![0; if flexible { 9 } else { 8 }];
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
            if flexible {
                ensure!(
                    length >= 5 && header[8] == 0,
                    "invalid Kafka flexible response header tags"
                );
            }
            let response = Self::socket_deadline(self.socket_timeouts.map(|v| v.read()), async {
                let mut response = vec![0; length as usize + 4 - header.len()];
                stream.read_exact(&mut response).await?;
                Ok(response)
            })
            .await?;
            let result = response;
            self.connections
                .lock()
                .await
                .insert(address.to_owned(), connection);
            Ok::<_, anyhow::Error>(result)
        };
        // The custom Rust delivery deadline remains separate. Native socket
        // limits independently cover TCP dial, first TLS write, and each response read.
        let result =
            Self::socket_deadline(self.socket_timeouts.is_none().then_some(timeout), operation)
                .await;
        match result {
            Err(error) if error.is::<std::io::Error>() => {
                Err(anyhow::Error::new(KafkaError::MetadataFetch(
                    if self.socket_timeouts.is_some()
                        && error
                            .downcast_ref::<std::io::Error>()
                            .is_some_and(|error| error.kind() == std::io::ErrorKind::TimedOut)
                    {
                        RDKafkaErrorCode::OperationTimedOut
                    } else {
                        RDKafkaErrorCode::BrokerTransportFailure
                    },
                ))
                .context(error))
            }
            result => result,
        }
    }
    pub async fn metadata(&self, topic: Option<&str>) -> Result<Metadata> {
        let selected = self.selected_version().await;
        let mut addresses = self.seeds.clone();
        for address in self.brokers.lock().await.values() {
            if !addresses.contains(address) {
                addresses.push(address.clone());
            }
        }
        let mut last = None;
        for address in addresses {
            let version = match self.api_version(&address, 3, selected.metadata()).await {
                Ok(version) => version,
                Err(error) => {
                    last = Some(error);
                    continue;
                }
            };
            match self
                .request(
                    &address,
                    3,
                    version,
                    metadata_request(version, topic)?,
                    Duration::from_secs(5),
                )
                .await
            {
                Ok(data) => {
                    let metadata = match metadata_response(&data, version) {
                        Ok(metadata) => metadata,
                        Err(error) if crate::kafka::unavailable(&error) => {
                            last = Some(error);
                            continue;
                        }
                        Err(error) => {
                            return Err(Fatal(format!("Kafka metadata response: {error:#}")).into())
                        }
                    };
                    *self.brokers.lock().await = metadata.brokers.clone();
                    let addresses = metadata
                        .brokers
                        .values()
                        .chain(self.seeds.iter())
                        .collect::<BTreeSet<_>>();
                    self.connections
                        .lock()
                        .await
                        .retain(|address, _| addresses.contains(address));
                    self.connection_slots.lock().await.retain(|address, slot| {
                        addresses.contains(address) || Arc::strong_count(slot) > 1
                    });
                    self.versions
                        .lock()
                        .await
                        .retain(|address, _| addresses.contains(address));
                    drop(addresses);
                    return Ok(metadata);
                }
                Err(e) => last = Some(e),
            }
        }
        Err(last.context("Kafka has no bootstrap endpoints")?)
    }
    pub async fn configuration(
        &self,
        topic: Option<&str>,
        name: &str,
        cluster: &str,
    ) -> Result<Option<String>> {
        let metadata = self.metadata(topic).await?;
        check_cluster(&metadata, cluster)?;
        let (kind, resource, address) = if let Some(topic) = topic {
            (2, topic.to_owned(), metadata.brokers.values().next())
        } else {
            (
                4,
                metadata.controller.to_string(),
                metadata.brokers.get(&metadata.controller),
            )
        };
        let address = address.ok_or(KafkaError::MetadataFetch(RDKafkaErrorCode::NotController))?;
        let version = self
            .api_version(
                address,
                32,
                self.selected_version().await.describe_configs(),
            )
            .await?;
        let response = self
            .request(
                address,
                32,
                version,
                config_request(version, kind, &resource, name)?,
                Duration::from_secs(5),
            )
            .await?;
        config_response(&response, version, kind, &resource, name)
    }
    pub async fn create(&self, topic: &str, spec: &Spec, cluster: &str) -> Result<()> {
        let metadata = self.metadata(Some(topic)).await?;
        check_cluster(&metadata, cluster)?;
        ensure!(
            self.selected_version().await.at([0, 10, 1, 0]),
            "Kafka CreateTopics requires version >= 0.10.1.0; pre-create legacy topics"
        );
        let address = metadata
            .brokers
            .get(&metadata.controller)
            .ok_or(KafkaError::MetadataFetch(RDKafkaErrorCode::NotController))?;
        let version = self
            .api_version(address, 19, self.selected_version().await.create())
            .await?;
        let data = self
            .request(
                address,
                19,
                version,
                create_request(version, topic, spec)?,
                Duration::from_secs(5),
            )
            .await?;
        create_response(&data, version, topic)
    }
    #[cfg(test)]
    pub async fn send(
        &self,
        topic: &str,
        partition: i32,
        packet: &Message,
        cluster: &str,
    ) -> Result<()> {
        self.send_with_metadata(topic, partition, packet, cluster, None, None)
            .await
    }

    pub(crate) async fn send_with_metadata(
        &self,
        topic: &str,
        partition: i32,
        packet: &Message,
        cluster: &str,
        expected_count: Option<i32>,
        metadata: Option<&Metadata>,
    ) -> Result<()> {
        self.send_batch(
            topic,
            partition,
            std::slice::from_ref(packet),
            cluster,
            expected_count,
            metadata,
        )
        .await
    }

    pub(crate) async fn send_batch(
        &self,
        topic: &str,
        partition: i32,
        packets: &[Message],
        cluster: &str,
        expected_count: Option<i32>,
        mut metadata: Option<&Metadata>,
    ) -> Result<()> {
        // Keep later messages in this partition behind this record's retries.
        // Other partitions can make progress during the retry backoff.
        let partition_send = {
            let mut sends = self.partition_sends.lock().await;
            sends
                .entry((topic.to_owned(), partition))
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };
        let _partition_send = partition_send.lock().await;
        if self.required_acks == 0 {
            // No Produce response is available to trigger a leader refresh.
            metadata = None;
        }
        for attempt in 0..=self.producer_max_retry {
            if attempt > 0 {
                crate::ticdc_metrics::operations::broker_retries("kafka", "wire", 1);
            }
            let result = self
                .send_once(
                    topic,
                    partition,
                    packets,
                    cluster,
                    expected_count,
                    metadata.take(),
                )
                .await;
            let rejected = result.as_ref().err().is_some_and(|error| {
                matches!(
                    error.downcast_ref::<KafkaError>(),
                    Some(KafkaError::MetadataFetch(
                        RDKafkaErrorCode::InvalidMessage
                            | RDKafkaErrorCode::UnknownTopicOrPartition
                            | RDKafkaErrorCode::LeaderNotAvailable
                            | RDKafkaErrorCode::NotLeaderForPartition
                            | RDKafkaErrorCode::RequestTimedOut
                            | RDKafkaErrorCode::NotEnoughReplicas
                            | RDKafkaErrorCode::NotEnoughReplicasAfterAppend
                            | RDKafkaErrorCode::KafkaStorageError
                            | RDKafkaErrorCode::BrokerTransportFailure
                            | RDKafkaErrorCode::OperationTimedOut
                            | RDKafkaErrorCode::AllBrokersDown
                    ))
                ) || error.downcast_ref::<std::io::Error>().is_some()
            });
            if !rejected || attempt == self.producer_max_retry {
                return result;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        unreachable!()
    }

    async fn send_once(
        &self,
        topic: &str,
        partition: i32,
        packets: &[Message],
        cluster: &str,
        expected_count: Option<i32>,
        metadata: Option<&Metadata>,
    ) -> Result<()> {
        let refreshed;
        let metadata = match metadata {
            Some(metadata) => metadata,
            None => {
                refreshed = self.metadata(Some(topic)).await?;
                &refreshed
            }
        };
        check_cluster(metadata, cluster)?;
        let count = metadata
            .count(topic)?
            .context("Kafka Produce topic disappeared")?;
        if let Some(expected) = expected_count.filter(|&expected| expected != count) {
            return Err(Fatal(format!(
                "Kafka topic {topic} changed partition count: {expected}->{count}"
            ))
            .into());
        }
        let (_, leader) = metadata.topics[topic]
            .partitions
            .get(&partition)
            .context("Kafka Produce partition disappeared")?;
        let address = metadata
            .brokers
            .get(leader)
            .context("Kafka partition leader is unavailable")?;
        let version = self
            .api_version(address, 0, self.selected_version().await.produce())
            .await?;
        ensure!(
            self.compression != Compression::Lz4 || version >= 2,
            "Kafka negotiated Produce API cannot carry LZ4 compression"
        );
        ensure!(
            self.compression != Compression::Zstd || version >= 7,
            "Kafka negotiated Produce API cannot carry Zstd compression"
        );
        let millis = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis(),
        )?;
        let request = produce_request(
            version,
            topic,
            partition,
            packets,
            millis,
            ProduceOptions {
                timeout: i32::try_from(self.timeout.as_millis())?,
                required_acks: self.required_acks,
                compression: self.compression,
            },
        )?;
        let data = self
            .request(
                address,
                0,
                version,
                request,
                self.timeout + Duration::from_secs(1),
            )
            .await?;
        if self.required_acks == 0 {
            return Ok(());
        }
        produce_response(&data, version, topic, partition)
    }
}
pub(crate) fn check_cluster(metadata: &Metadata, expected: &str) -> Result<()> {
    if metadata.cluster != expected {
        return Err(
            Fatal("Kafka cluster identity changed; refusing to reuse progress".into()).into(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    fn hex(raw: &str) -> Vec<u8> {
        (0..raw.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&raw[i..i + 2], 16).unwrap())
            .collect()
    }
    fn cases() -> Vec<Value> {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-version-native.json"
        ))
        .unwrap()
    }
    async fn read_request(stream: &mut TcpStream) -> Vec<u8> {
        let length = stream.read_i32().await.unwrap();
        let mut request = vec![0; length as usize];
        stream.read_exact(&mut request).await.unwrap();
        request
    }
    async fn api_reply(stream: &mut TcpStream, min: i16, max: i16) {
        let request = read_request(stream).await;
        assert_eq!(&request[..4], &[0, 18, 0, 0]);
        let mut response = Encoder::default();
        response.0.extend(&request[4..8]);
        response.i16(0);
        response.i32(3);
        for (key, low, high) in [(0, 0, 7), (3, min, max), (19, 0, 3)] {
            response.i16(key);
            response.i16(low);
            response.i16(high);
        }
        stream.write_i32(response.0.len() as i32).await.unwrap();
        stream.write_all(&response.0).await.unwrap();
    }
    fn body(raw: &[u8], flexible: bool, request: bool) -> &[u8] {
        let mut input = Decoder {
            data: raw,
            flexible: false,
        };
        if request {
            input.i16().unwrap();
            input.i16().unwrap();
        }
        input.i32().unwrap();
        if request {
            assert_eq!(input.string().unwrap(), "ticdc-rs");
        }
        input.flexible = flexible;
        input.tags().unwrap();
        input.data
    }
    #[test]
    fn native_version_selection_requests_message_crcs_and_responses_match() {
        let spec = Spec::parse("kafka://localhost/events?partition-num=3", vec![]).unwrap();
        let packet = Message {
            key: vec![0, 1, 255],
            value: vec![0, 4, 1, 7],
            claim: None,
            tombstone: false,
            ..Default::default()
        };
        let samples = cases();
        assert_eq!(samples.len(), 62);
        for sample in samples {
            let raw = sample["raw"].as_str().unwrap();
            let parsed = Version::parse(raw);
            assert_eq!(parsed.is_ok(), sample["valid"] == true, "{raw}");
            let Ok(version) = parsed else { continue };
            assert_eq!(
                version.metadata(),
                sample["metadata"].as_i64().unwrap() as i16,
                "{raw}"
            );
            assert_eq!(
                version.produce(),
                sample["produce"].as_i64().unwrap() as i16,
                "{raw}"
            );
            assert_eq!(
                version.create(),
                sample["create"].as_i64().unwrap() as i16,
                "{raw}"
            );
            let Some(requests) = sample["requests"].as_object() else {
                continue;
            };
            for (name, exchange) in requests {
                let request = hex(exchange["request"].as_str().unwrap());
                let response = hex(exchange["response"].as_str().unwrap());
                let flexible = name.starts_with("metadata") && version.metadata() >= 9;
                let native = body(&request, flexible, true);
                let response = body(&response, flexible, false);
                let ours = match name.as_str() {
                    "produce" => {
                        produce_response(response, version.produce(), "events", 1).unwrap();
                        produce_request(
                            version.produce(),
                            "events",
                            1,
                            std::slice::from_ref(&packet),
                            1767225600000,
                            ProduceOptions {
                                timeout: 10000,
                                required_acks: crate::kafka::acks::ALL,
                                compression: Compression::None,
                            },
                        )
                        .unwrap()
                    }
                    "create" => {
                        create_response(response, version.create(), "events").unwrap();
                        create_request(version.create(), "events", &spec).unwrap()
                    }
                    _ => {
                        let metadata = metadata_response(response, version.metadata()).unwrap();
                        assert_eq!(metadata.count("events").unwrap(), Some(3));
                        assert_eq!(metadata.count("missing").unwrap(), None);
                        if version.metadata() >= 2 {
                            assert_eq!(metadata.cluster, "fixture-cluster");
                        }
                        metadata_request(
                            version.metadata(),
                            if name == "metadata_events" {
                                Some("events")
                            } else {
                                None
                            },
                        )
                        .unwrap()
                    }
                };
                assert_eq!(ours, native, "{raw} {name}");
            }
        }
    }
    #[test]
    fn malformed_and_wrong_destination_responses_cannot_acknowledge_records() {
        let sample = cases().into_iter().find(|s| s["raw"] == "2.4.1").unwrap();
        for name in ["metadata_events", "produce", "create"] {
            let response = hex(sample["requests"][name]["response"].as_str().unwrap());
            let response = body(&response, name.starts_with("metadata"), false);
            let decode = |bytes: &[u8]| match name {
                "produce" => produce_response(bytes, 7, "events", 1),
                "create" => create_response(bytes, 3, "events"),
                _ => metadata_response(bytes, 9).map(|_| ()),
            };
            for end in 0..response.len() {
                assert!(decode(&response[..end]).is_err(), "{name} {end}");
            }
            let mut extra = response.to_vec();
            extra.push(0);
            assert!(decode(&extra).is_err());
        }
        let response = hex(sample["requests"]["produce"]["response"].as_str().unwrap());
        let response = body(&response, false, false);
        assert!(produce_response(response, 7, "other", 1).is_err());
        assert!(produce_response(response, 7, "events", 2).is_err());
        let mut no_offset = response.to_vec();
        no_offset[22..30].copy_from_slice(&(-1i64).to_be_bytes());
        assert!(produce_response(&no_offset, 7, "events", 1).is_err());
        let mut failed = response.to_vec();
        failed[20..22].copy_from_slice(&7i16.to_be_bytes());
        assert!(crate::kafka::unavailable(
            &produce_response(&failed, 7, "events", 1).unwrap_err()
        ));
    }
    #[tokio::test]
    async fn wire_uses_the_pinned_version_reuses_connections_and_fails_over_bootstrap() {
        let sample = cases().into_iter().find(|s| s["raw"] == "2.4.1").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            api_reply(&mut stream, 0, 9).await;
            for name in ["metadata_", "metadata_events"] {
                let length = stream.read_i32().await.unwrap();
                let mut request = vec![0; length as usize];
                stream.read_exact(&mut request).await.unwrap();
                assert_eq!(i16::from_be_bytes(request[0..2].try_into().unwrap()), 3);
                assert_eq!(i16::from_be_bytes(request[2..4].try_into().unwrap()), 9);
                let expected = hex(sample["requests"][name]["request"].as_str().unwrap());
                assert_eq!(body(&request, true, true), body(&expected, true, true));
                let mut response = hex(sample["requests"][name]["response"].as_str().unwrap());
                response[..4].copy_from_slice(&request[4..8]);
                stream.write_i32(response.len() as i32).await.unwrap();
                stream.write_all(&response).await.unwrap();
            }
        });
        let spec = Spec::parse(
            &format!("kafka://127.0.0.1:1,{address}/events?kafka-version=2.4.1"),
            vec![],
        )
        .unwrap();
        let client = Client::new(&spec, "2.4.1").unwrap();
        for topic in [None, Some("events")] {
            let meta = client.metadata(topic).await.unwrap();
            assert_eq!(meta.cluster, "fixture-cluster");
        }
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
    }
    #[tokio::test]
    async fn explicit_produce_rejections_refresh_metadata_without_replaying_other_records() {
        for codes in [vec![6i16, 5, 3, 0], vec![29], vec![7, 0], vec![6; 6]] {
            let sample = cases().into_iter().find(|s| s["raw"] == "2.4.1").unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let expected = codes.clone();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                api_reply(&mut stream, 0, 9).await;
                for code in &codes {
                    let request = read_request(&mut stream).await;
                    assert_eq!(i16::from_be_bytes(request[..2].try_into().unwrap()), 3);
                    let mut metadata = hex(sample["requests"]["metadata_events"]["response"]
                        .as_str()
                        .unwrap());
                    metadata[..4].copy_from_slice(&request[4..8]);
                    let port = 9092i32.to_be_bytes();
                    let offsets = metadata
                        .windows(4)
                        .enumerate()
                        .filter_map(|(i, bytes)| (bytes == port).then_some(i))
                        .collect::<Vec<_>>();
                    assert_eq!(offsets.len(), 1);
                    metadata[offsets[0]..offsets[0] + 4]
                        .copy_from_slice(&i32::from(address.port()).to_be_bytes());
                    stream.write_i32(metadata.len() as i32).await.unwrap();
                    stream.write_all(&metadata).await.unwrap();
                    let request = read_request(&mut stream).await;
                    assert_eq!(i16::from_be_bytes(request[..2].try_into().unwrap()), 0);
                    assert!(request.windows(9).any(|bytes| bytes == b"retry-key"));
                    assert!(request.windows(11).any(|bytes| bytes == b"retry-value"));
                    let mut response =
                        hex(sample["requests"]["produce"]["response"].as_str().unwrap());
                    response[..4].copy_from_slice(&request[4..8]);
                    // The native fixture includes a four-byte correlation header.
                    response[24..26].copy_from_slice(&code.to_be_bytes());
                    stream.write_i32(response.len() as i32).await.unwrap();
                    stream.write_all(&response).await.unwrap();
                }
                codes.len()
            });
            let spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
            let client = Client::new(&spec, "2.4.1").unwrap();
            let packet = Message {
                key: b"retry-key".to_vec(),
                value: b"retry-value".to_vec(),
                claim: None,
                tombstone: false,
                ..Default::default()
            };
            let result = client.send("events", 1, &packet, "fixture-cluster").await;
            assert_eq!(result.is_ok(), expected.last() == Some(&0));
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(3), server)
                    .await
                    .unwrap()
                    .unwrap(),
                expected.len()
            );
        }
    }
    #[tokio::test]
    async fn advertised_api_ranges_are_capped_by_the_pin_and_incompatible_minima_are_refused() {
        for incompatible in [false, true] {
            let sample = cases().into_iter().find(|s| s["raw"] == "2.1.0").unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                api_reply(
                    &mut stream,
                    if incompatible { 10 } else { 0 },
                    if incompatible { 12 } else { 7 },
                )
                .await;
                if !incompatible {
                    let request = read_request(&mut stream).await;
                    assert_eq!(&request[..4], &[0, 3, 0, 7]);
                    let mut response = hex(sample["requests"]["metadata_events"]["response"]
                        .as_str()
                        .unwrap());
                    response[..4].copy_from_slice(&request[4..8]);
                    stream.write_i32(response.len() as i32).await.unwrap();
                    stream.write_all(&response).await.unwrap();
                }
            });
            let spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
            let client = Client::new(&spec, "2.4.1").unwrap();
            let result = client.metadata(Some("events")).await;
            if incompatible {
                assert!(!crate::kafka::unavailable(&result.err().unwrap()));
            } else {
                assert_eq!(result.unwrap().cluster, "fixture-cluster");
            }
            server.await.unwrap();
        }
    }
    #[tokio::test]
    async fn a_well_formed_startup_metadata_response_without_brokers_is_retryable() {
        let sample = cases().into_iter().find(|s| s["raw"] == "2.4.1").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            api_reply(&mut stream, 0, 9).await;
            let first = read_request(&mut stream).await;
            let mut empty = Encoder::default();
            empty.0.extend(&first[4..8]);
            empty.i8(0);
            empty.i32(0);
            empty.array(0, true).unwrap();
            empty.string("fixture-cluster", true).unwrap();
            empty.i32(-1);
            empty.array(0, true).unwrap();
            empty.i32(0);
            empty.i8(0);
            stream.write_i32(empty.0.len() as i32).await.unwrap();
            stream.write_all(&empty.0).await.unwrap();
            let second = read_request(&mut stream).await;
            let mut response = hex(sample["requests"]["metadata_events"]["response"]
                .as_str()
                .unwrap());
            response[..4].copy_from_slice(&second[4..8]);
            stream.write_i32(response.len() as i32).await.unwrap();
            stream.write_all(&response).await.unwrap();
        });
        let spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
        let client = Client::new(&spec, "2.4.1").unwrap();
        let error = client.metadata(Some("events")).await.err().unwrap();
        assert!(crate::kafka::unavailable(&error));
        assert!(!error.is::<Fatal>());
        assert_eq!(
            client.metadata(Some("events")).await.unwrap().cluster,
            "fixture-cluster"
        );
        server.await.unwrap();
    }
    #[tokio::test]
    async fn correlation_failures_and_timeouts_discard_inflight_connections() {
        for wrong_correlation in [true, false] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let length = stream.read_i32().await.unwrap();
                let mut request = vec![0; length as usize];
                stream.read_exact(&mut request).await.unwrap();
                if wrong_correlation {
                    stream.write_i32(4).await.unwrap();
                    stream.write_i32(123456).await.unwrap();
                } else {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            });
            let spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
            let client = Client::new(&spec, "2.0.0").unwrap();
            let result = client
                .request(
                    &address.to_string(),
                    3,
                    6,
                    metadata_request(6, None).unwrap(),
                    Duration::from_millis(50),
                )
                .await;
            assert!(result.is_err());
            assert!(client.connections.lock().await.is_empty());
            if !wrong_correlation {
                assert!(crate::kafka::unavailable(&result.unwrap_err()));
            }
            server.await.unwrap();
        }
    }
    #[test]
    fn native_describe_configs_requests_responses_and_truncation() {
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-config-wire-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 24);
        for case in cases.as_array().unwrap() {
            let version = case["version"].as_i64().unwrap() as i16;
            let kind = case["kind"].as_i64().unwrap() as i8;
            let resource = case["name"].as_str().unwrap();
            let name = case["key"].as_str().unwrap();
            let request = hex(case["request"].as_str().unwrap());
            assert_eq!(
                config_request(version, kind, resource, name).unwrap(),
                body(&request, false, true)
            );
            let response = hex(case["response"].as_str().unwrap());
            let bytes = body(&response, false, false);
            let result = config_response(bytes, version, kind, resource, name);
            if case["code"] != 0 {
                assert!(result.is_err());
                continue;
            }
            assert_eq!(
                result.unwrap(),
                if case["missing"] == true {
                    None
                } else {
                    Some("11534336".into())
                }
            );
            for end in 0..bytes.len() {
                assert!(
                    config_response(&bytes[..end], version, kind, resource, name).is_err(),
                    "v{version} truncation {end}"
                );
            }
            let mut extra = bytes.to_vec();
            extra.push(0);
            assert!(config_response(&extra, version, kind, resource, name).is_err());
            assert!(config_response(bytes, version, kind, "mismatched", name).is_err());
        }
        for (raw, expected) in [
            ("0.8.2.0", 0),
            ("0.11.0.0", 0),
            ("1.0.0", 0),
            ("1.1.0", 1),
            ("2.0.0", 2),
            ("3.4.0", 2),
        ] {
            assert_eq!(Version::parse(raw).unwrap().describe_configs(), expected);
        }
    }
}

#[cfg(test)]
mod compression_tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};
    use std::io::{Read, Write};

    fn cases() -> Vec<Value> {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-compression-native.json"
        ))
        .unwrap();
        fixture["cases"].as_array().unwrap().clone()
    }
    fn decompressed(method: Compression, bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        match method {
            Compression::None => out.extend(bytes),
            Compression::Gzip => {
                flate2::read::GzDecoder::new(bytes)
                    .read_to_end(&mut out)
                    .unwrap();
            }
            Compression::Snappy => {
                if !bytes.starts_with(b"\x82SNAPPY\0") {
                    return snap::raw::Decoder::new().decompress_vec(bytes).unwrap();
                }
                assert_eq!(&bytes[..16], b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01");
                let mut bytes = &bytes[16..];
                while !bytes.is_empty() {
                    let n = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
                    out.extend(
                        snap::raw::Decoder::new()
                            .decompress_vec(&bytes[4..4 + n])
                            .unwrap(),
                    );
                    bytes = &bytes[4 + n..];
                }
            }
            Compression::Lz4 => {
                lz4_flex::frame::FrameDecoder::new(bytes)
                    .read_to_end(&mut out)
                    .unwrap();
            }
            Compression::Zstd => {
                out = zstd::stream::decode_all(bytes).unwrap();
            }
        };
        out
    }
    fn plain_records(bytes: &[u8], method: Compression, modern: bool) -> Vec<u8> {
        assert_eq!(
            i32::from_be_bytes(bytes[8..12].try_into().unwrap()) as usize,
            bytes.len() - 12
        );
        if modern {
            assert_eq!(bytes[16], 2);
            assert_eq!(
                u32::from_be_bytes(bytes[17..21].try_into().unwrap()),
                crc::Crc::<u32>::new(&crc::CRC_32_ISCSI).checksum(&bytes[21..])
            );
            assert_eq!(
                u16::from_be_bytes(bytes[21..23].try_into().unwrap()),
                method as u16
            );
            let mut out = bytes[..61].to_vec();
            out[21..23].copy_from_slice(&0u16.to_be_bytes());
            out.extend(decompressed(method, &bytes[61..]));
            let length = i32::try_from(out.len() - 12).unwrap();
            out[8..12].copy_from_slice(&length.to_be_bytes());
            let crc = crc::Crc::<u32>::new(&crc::CRC_32_ISCSI).checksum(&out[21..]);
            out[17..21].copy_from_slice(&crc.to_be_bytes());
            out
        } else {
            assert_eq!(
                u32::from_be_bytes(bytes[12..16].try_into().unwrap()),
                crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC).checksum(&bytes[16..])
            );
            assert_eq!(bytes[17], method as u8);
            if method.is_none() {
                return bytes.to_vec();
            }
            let offset = if bytes[16] == 1 { 26 } else { 18 };
            assert_eq!(&bytes[offset..offset + 4], &(-1i32).to_be_bytes());
            let n = u32::from_be_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
            assert_eq!(offset + 8 + n, bytes.len());
            let raw = decompressed(method, &bytes[offset + 8..]);
            plain_records(&raw, Compression::None, false)
        }
    }
    fn sample(case: &Value) -> (i16, Compression, Message) {
        (
            case["produce"].as_i64().unwrap() as i16,
            serde_json::from_value(case["codec"].clone()).unwrap(),
            Message {
                key: STANDARD.decode(case["key"].as_str().unwrap()).unwrap(),
                value: STANDARD.decode(case["value"].as_str().unwrap()).unwrap(),
                claim: None,
                tombstone: false,
                ..Default::default()
            },
        )
    }
    #[test]
    fn partition_batch_preserves_offsets_nulls_and_record_count() {
        let packets = [
            Message {
                key: vec![1],
                value: vec![7],
                ..Default::default()
            },
            Message {
                key: vec![2],
                tombstone: true,
                ..Default::default()
            },
            Message::default(),
        ];
        for compression in [Compression::None, Compression::Lz4, Compression::Zstd] {
            let bytes = record_batch(7, &packets, 1, compression).unwrap();
            let plain = plain_records(&bytes, compression, true);
            assert_eq!(&plain[23..27], &2i32.to_be_bytes());
            assert_eq!(&plain[57..61], &3i32.to_be_bytes());
            // Zigzag varints encode offset deltas 0,1,2 and nullable lengths.
            assert_eq!(
                &plain[61..],
                &[16, 0, 0, 0, 2, 1, 2, 7, 0, 14, 0, 0, 2, 2, 2, 1, 0, 12, 0, 0, 4, 1, 0, 0,]
            );
        }
        let legacy = record_batch(2, &packets, 1, Compression::None).unwrap();
        let mut rest = legacy.as_slice();
        for (index, packet) in packets.iter().enumerate() {
            let single = record_set(2, packet, 1, Compression::None).unwrap();
            assert_eq!(&rest[..8], &(index as i64).to_be_bytes());
            assert_eq!(&rest[8..single.len()], &single[8..]);
            rest = &rest[single.len()..];
        }
        assert!(rest.is_empty());
    }

    #[test]
    fn pinned_sarama_compressed_sets_keep_headers_crcs_and_records() {
        let cases = cases();
        assert_eq!(cases.len(), 90);
        for (serial, case) in cases.iter().enumerate() {
            let (version, method, packet) = sample(case);
            assert_eq!(
                method.validate(case["version"].as_str()).is_ok(),
                case["valid"] == true,
                "version {serial}"
            );
            if case["valid"] != true {
                continue;
            }
            let native = STANDARD.decode(case["records"].as_str().unwrap()).unwrap();
            let ours = record_set(version, &packet, 1767225600000, method).unwrap();
            let plain = record_set(version, &packet, 1767225600000, Compression::None).unwrap();
            assert_eq!(
                plain_records(&native, method, version >= 3),
                plain,
                "native {serial}"
            );
            assert_eq!(
                plain_records(&ours, method, version >= 3),
                plain,
                "ours {serial}"
            );
        }
    }
    #[test]
    fn pinned_sarama_null_values_remain_tombstones_for_every_wire_format() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-tombstone-native.json"
        ))
        .unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 60);
        for (serial, case) in cases.iter().enumerate().filter(|(_, c)| c["valid"] == true) {
            let (version, method, mut packet) = sample(case);
            packet.tombstone = true;
            let native = STANDARD.decode(case["records"].as_str().unwrap()).unwrap();
            let ours = record_set(version, &packet, 1767225600000, method).unwrap();
            let plain = record_set(version, &packet, 1767225600000, Compression::None).unwrap();
            assert_eq!(
                plain_records(&native, method, version >= 3),
                plain,
                "native tombstone {serial}"
            );
            assert_eq!(
                plain_records(&ours, method, version >= 3),
                plain,
                "Rust tombstone {serial}"
            );
            packet.tombstone = false;
            assert_ne!(
                record_set(version, &packet, 1767225600000, Compression::None).unwrap(),
                plain,
                "empty bytes are distinct from null {serial}"
            );
        }
    }
    #[test]
    #[ignore = "requires the reference helper via TEST_KAFKA_NATIVE_DECODER"]
    fn pinned_native_fetch_decoder_reads_rust_compressed_bytes_and_rejects_bad_crcs() {
        use std::process::{Command, Stdio};
        let mut input = Vec::new();
        let mut expected = Vec::new();
        for case in cases().iter().filter(|c| c["valid"] == true) {
            let (version, method, packet) = sample(case);
            let records = record_set(version, &packet, 1767225600000, method).unwrap();
            serde_json::to_writer(&mut input, &json!({"records":STANDARD.encode(&records)}))
                .unwrap();
            input.push(b'\n');
            expected.push(json!({"codec":method.name(),"messages":[{"key":STANDARD.encode(&packet.key),"value":STANDARD.encode(&packet.value)}]}));
            if version >= 3 && !method.is_none() {
                let mut corrupt = records;
                let last = corrupt.len() - 1;
                corrupt[last] ^= 1;
                serde_json::to_writer(&mut input, &json!({"records":STANDARD.encode(corrupt)}))
                    .unwrap();
                input.push(b'\n');
                expected.push(Value::Null);
            }
        }
        let mut child = Command::new(std::env::var("TEST_KAFKA_NATIVE_DECODER").unwrap())
            .arg("--decode")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let writing = std::thread::spawn(move || stdin.write_all(&input).unwrap());
        let output = child.wait_with_output().unwrap();
        writing.join().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let rows = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|s| serde_json::from_str::<Value>(s).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), expected.len());
        for (serial, (actual, expected)) in rows.iter().zip(&expected).enumerate() {
            if expected.is_null() {
                assert!(actual["error"].is_string(), "bad CRC {serial}: {actual}")
            } else {
                assert_eq!(actual, expected, "decoded {serial}")
            }
        }
    }
}

#[cfg(test)]
mod client_id_test {
    use super::*;

    #[tokio::test]
    async fn configured_client_id_is_written_on_every_wire_request_and_reconnect() {
        for version in [None, Some("0.9.0.1")] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let peer = tokio::spawn(async move {
                for _ in 0..2 {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    for api in [18, 3, 32, 19, 0] {
                        let length = stream.read_i32().await.unwrap();
                        assert!((10..1024).contains(&length));
                        let mut bytes = vec![0; length as usize];
                        stream.read_exact(&mut bytes).await.unwrap();
                        assert_eq!(i16::from_be_bytes(bytes[..2].try_into().unwrap()), api);
                        let size = i16::from_be_bytes(bytes[8..10].try_into().unwrap()) as usize;
                        assert_eq!(&bytes[10..10 + size], b"wire.Client-ID_1");
                        stream.write_i32(4).await.unwrap();
                        stream.write_all(&bytes[4..8]).await.unwrap();
                    }
                }
            });
            let spec = Spec::parse(
                &format!("kafka://{address}/events?kafka-client-id=wire.Client-ID_1"),
                vec![],
            )
            .unwrap();
            let client = match version {
                Some(version) => Client::new(&spec, version),
                None => Client::automatic(&spec),
            }
            .unwrap();
            for _ in 0..2 {
                for api in [18, 3, 32, 19, 0] {
                    assert!(client
                        .request(&address.to_string(), api, 0, vec![], Duration::from_secs(2))
                        .await
                        .unwrap()
                        .is_empty());
                }
                client.connections.lock().await.clear();
            }
            peer.await.unwrap();
        }
    }
}

#[cfg(test)]
mod default_client_id_test {
    use super::*;

    #[tokio::test]
    async fn default_client_id_wire_headers_follow_reconnect_and_the_current_capture() {
        for version in [None, Some("0.9.0.1")] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let peer = tokio::spawn(async move {
                let mut observed = vec![];
                for _ in 0..3 {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    for api in [18, 3, 32, 19, 0] {
                        let length = stream.read_i32().await.unwrap();
                        assert!((10..1024).contains(&length));
                        let mut bytes = vec![0; length as usize];
                        stream.read_exact(&mut bytes).await.unwrap();
                        assert_eq!(i16::from_be_bytes(bytes[..2].try_into().unwrap()), api);
                        let size = i16::from_be_bytes(bytes[8..10].try_into().unwrap()) as usize;
                        observed.push(String::from_utf8(bytes[10..10 + size].to_vec()).unwrap());
                        stream.write_i32(4).await.unwrap();
                        stream.write_all(&bytes[4..8]).await.unwrap();
                    }
                }
                observed
            });
            let raw = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
            let saved = serde_json::to_value(&raw).unwrap();
            let identity = crate::kafka::client_id::Identity::native("orders-1");
            for (capture, rounds) in [("capture-a:8300", 2), ("capture-b:8301", 1)] {
                let restored: Spec = serde_json::from_value(saved.clone()).unwrap();
                let spec = restored.for_capture(capture, Some(&identity)).unwrap();
                let client = match version {
                    Some(version) => Client::new(&spec, version),
                    None => Client::automatic(&spec),
                }
                .unwrap();
                for _ in 0..rounds {
                    for api in [18, 3, 32, 19, 0] {
                        assert!(client
                            .request(&address.to_string(), api, 0, vec![], Duration::from_secs(2))
                            .await
                            .unwrap()
                            .is_empty());
                    }
                    client.connections.lock().await.clear();
                }
            }
            let expected = [
                "TiCDC_producer_capture-a_8300_default_orders-1",
                "TiCDC_producer_capture-a_8300_default_orders-1",
                "TiCDC_producer_capture-b_8301_default_orders-1",
            ]
            .into_iter()
            .flat_map(|id| std::iter::repeat_n(id.to_owned(), 5))
            .collect::<Vec<_>>();
            assert_eq!(
                peer.await.unwrap(),
                expected,
                "native generated identity on every wire request"
            );
        }
    }
}

#[cfg(test)]
mod socket_timeout_test {
    use super::*;

    fn options(read: i64, write: i64, dial: i64) -> Spec {
        let mut spec = Spec::parse("kafka://127.0.0.1:1/topic", vec![]).unwrap();
        spec.timeouts = Some(crate::kafka::timeouts::Spec {
            dial_timeout: dial,
            read_timeout: read,
            write_timeout: write,
        });
        spec
    }

    fn timed_out(error: &anyhow::Error) {
        assert!(matches!(
            error.downcast_ref::<KafkaError>(),
            Some(KafkaError::MetadataFetch(
                RDKafkaErrorCode::OperationTimedOut
            ))
        ));
    }

    #[tokio::test]
    async fn native_read_deadline_discards_partial_frames_and_connections() {
        for partial_body in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let (release, hold) = tokio::sync::oneshot::channel::<()>();
            let server = tokio::spawn(async move {
                let (mut first, _) = listener.accept().await.unwrap();
                let length = first.read_i32().await.unwrap();
                let mut request = vec![0; length as usize];
                first.read_exact(&mut request).await.unwrap();
                first
                    .write_all(&(if partial_body { 8i32 } else { 4i32 }).to_be_bytes())
                    .await
                    .unwrap();
                if partial_body {
                    first.write_all(&request[4..8]).await.unwrap();
                    first.write_all(&[0, 1]).await.unwrap();
                } else {
                    first.write_all(&request[4..6]).await.unwrap();
                }
                // Keep the first response incomplete until the client has timed out
                // and completed a new request on another connection.
                let first = tokio::spawn(async move {
                    let _ = hold.await;
                    drop(first);
                });
                let (mut second, _) = listener.accept().await.unwrap();
                let length = second.read_i32().await.unwrap();
                let mut request = vec![0; length as usize];
                second.read_exact(&mut request).await.unwrap();
                second.write_all(&4i32.to_be_bytes()).await.unwrap();
                second.write_all(&request[4..8]).await.unwrap();
                first.await.unwrap();
            });
            let mut client =
                Client::new(&options(30_000_000, 1_000_000_000, 1_000_000_000), "2.4.1").unwrap();
            let error = tokio::time::timeout(
                Duration::from_secs(2),
                client.request(&address, 3, 0, vec![], Duration::from_secs(99)),
            )
            .await
            .unwrap()
            .unwrap_err();
            timed_out(&error);
            assert!(client.connections.lock().await.is_empty());
            client.socket_timeouts.as_mut().unwrap().read_timeout = 1_000_000_000;
            let reply = tokio::time::timeout(
                Duration::from_secs(2),
                client.request(&address, 3, 0, vec![], Duration::from_secs(99)),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(reply.is_empty());
            release.send(()).unwrap();
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn native_write_deadline_is_separate_from_the_read_deadline() {
        let client =
            Client::new(&options(10_000_000_000, 30_000_000, 1_000_000_000), "2.4.1").unwrap();
        let (stream, peer) = tokio::io::duplex(32);
        client.connections.lock().await.insert(
            "owned-duplex".into(),
            sasl::Connection::new(Box::new(stream)),
        );
        // Capacity guarantees this actual request write cannot complete while the
        // peer remains unread. No large allocation or OS buffer assumption is used.
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            client.request("owned-duplex", 3, 0, vec![0; 256], Duration::from_secs(99)),
        )
        .await
        .unwrap()
        .unwrap_err();
        timed_out(&error);
        assert!(client.connections.lock().await.is_empty());
        drop(peer);
    }

    #[tokio::test]
    async fn waiting_for_one_broker_response_does_not_block_another_broker() {
        use std::sync::Arc;

        let client = Arc::new(
            Client::new(
                &options(10_000_000_000, 1_000_000_000, 1_000_000_000),
                "2.4.1",
            )
            .unwrap(),
        );
        let (slow, mut slow_peer) = tokio::io::duplex(256);
        let (fast, mut fast_peer) = tokio::io::duplex(256);
        {
            let mut connections = client.connections.lock().await;
            connections.insert("slow".into(), sasl::Connection::new(Box::new(slow)));
            connections.insert("fast".into(), sasl::Connection::new(Box::new(fast)));
        }
        let slow_client = client.clone();
        let slow = tokio::spawn(async move {
            slow_client
                .request("slow", 3, 0, vec![], Duration::from_secs(5))
                .await
        });
        let count = slow_peer.read_i32().await.unwrap();
        let mut request = vec![0; count as usize];
        slow_peer.read_exact(&mut request).await.unwrap();
        let fast_reply = tokio::spawn(async move {
            let count = fast_peer.read_i32().await.unwrap();
            let mut request = vec![0; count as usize];
            fast_peer.read_exact(&mut request).await.unwrap();
            fast_peer.write_i32(4).await.unwrap();
            fast_peer.write_all(&request[4..8]).await.unwrap();
        });
        tokio::time::timeout(
            Duration::from_secs(2),
            client.request("fast", 3, 0, vec![], Duration::from_secs(5)),
        )
        .await
        .expect("the slow broker must not hold the fast broker's connection slot")
        .unwrap();
        assert!(!slow.is_finished());
        slow_peer.write_i32(4).await.unwrap();
        slow_peer.write_all(&request[4..8]).await.unwrap();
        slow.await.unwrap().unwrap();
        fast_reply.await.unwrap();
    }

    #[tokio::test]
    async fn native_tls_handshake_uses_the_read_deadline() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (release, hold) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let _ = hold.await;
            drop(stream);
        });
        let mut spec = Spec::parse(
            &format!("kafka://{address}/topic?enable-tls=true&insecure-skip-verify=true"),
            vec![],
        )
        .unwrap();
        assert!(spec.tls.is_some());
        spec.timeouts = Some(crate::kafka::timeouts::Spec {
            dial_timeout: 10_000_000_000,
            read_timeout: 30_000_000,
            write_timeout: 10_000_000_000,
        });
        let client = Client::new(&spec, "2.4.1").unwrap();
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            client.request(&address, 3, 0, vec![], Duration::from_secs(99)),
        )
        .await
        .unwrap()
        .unwrap_err();
        timed_out(&error);
        assert!(client.connections.lock().await.is_empty());
        release.send(()).unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn native_read_timeout_restarts_between_response_header_and_body() {
        for version in [0, 9] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let size = stream.read_i32().await.unwrap();
                let mut request = vec![0; size as usize];
                stream.read_exact(&mut request).await.unwrap();
                if version == 0 {
                    tokio::time::sleep(Duration::from_millis(90)).await;
                }
                stream
                    .write_all(&(if version == 0 { 5i32 } else { 6i32 }).to_be_bytes())
                    .await
                    .unwrap();
                stream.write_all(&request[4..8]).await.unwrap();
                if version == 9 {
                    // A flexible header is incomplete until its tagged-field count.
                    // Starting the body clock after only eight bytes would time out.
                    tokio::time::sleep(Duration::from_millis(90)).await;
                    stream.write_all(&[0]).await.unwrap();
                }
                tokio::time::sleep(Duration::from_millis(90)).await;
                stream.write_all(&[0x55]).await.unwrap();
            });
            let client =
                Client::new(&options(150_000_000, 1_000_000_000, 1_000_000_000), "2.4.1").unwrap();
            let reply = tokio::time::timeout(
                Duration::from_secs(2),
                client.request(&address, 3, version, vec![], Duration::from_secs(99)),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(reply, [0x55]);
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn native_tls_handshake_may_outlive_the_tcp_dial_timeout() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/tls-native.json"))
                .unwrap();
        let server = &fixture["identities"]["server"];
        let certificates = crate::tls::certificates(server["cert"].as_str().unwrap().as_bytes());
        let key = rustls_pemfile::private_key(&mut std::io::Cursor::new(
            server["key"].as_str().unwrap().as_bytes(),
        ))
        .unwrap()
        .unwrap();
        let config = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certificates, key)
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_millis(120)).await;
            let mut stream = acceptor.accept(stream).await.unwrap();
            let size = stream.read_i32().await.unwrap();
            let mut request = vec![0; size as usize];
            stream.read_exact(&mut request).await.unwrap();
            stream.write_all(&4i32.to_be_bytes()).await.unwrap();
            stream.write_all(&request[4..8]).await.unwrap();
            stream.flush().await.unwrap();
        });
        let mut spec = Spec::parse(
            &format!("kafka://{address}/topic?enable-tls=true&insecure-skip-verify=true"),
            vec![],
        )
        .unwrap();
        assert!(spec.tls.is_some());
        spec.timeouts = Some(crate::kafka::timeouts::Spec {
            dial_timeout: 30_000_000,
            read_timeout: 1_000_000_000,
            write_timeout: 1_000_000_000,
        });
        let client = Client::new(&spec, "2.4.1").unwrap();
        let reply = tokio::time::timeout(
            Duration::from_secs(2),
            client.request(&address, 3, 0, vec![], Duration::from_secs(99)),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(reply.is_empty());
        server.await.unwrap();
    }
}

#[cfg(test)]
mod retry_test {
    use super::*;
    use serde_json::{json, Value};
    use std::sync::{atomic::AtomicUsize, Mutex as StdMutex};
    use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-producer-retry-native.json"
        ))
        .unwrap()
    }

    fn packet(value: &str) -> Message {
        Message {
            key: b"retry-key".to_vec(),
            value: value.as_bytes().to_vec(),
            claim: None,
            tombstone: false,
            ..Default::default()
        }
    }

    #[test]
    fn retry_limits_match_reference_cases() {
        let original: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-kafka-max-retry-table.json"
        ))
        .unwrap();
        let rows = original["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 4);
        for (index, row) in rows.iter().enumerate() {
            let uri = row["sinkURI"].as_str().unwrap();
            let parsed = crate::compat::uri::Uri::parse(uri);
            assert!(parsed.is_ok(), "{row}: {parsed:?}");
            let spec = Spec::parse_native(uri, &json!({"sink": {"protocol":"open-protocol"}}));
            assert!(spec.is_ok(), "{row}: {spec:?}");
            let client = Client::new(&spec.unwrap(), "2.6.0");
            assert!(client.is_ok(), "{row}");
            let budget = client.unwrap().producer_max_retry;
            assert_eq!(budget, row["expected"].as_u64().unwrap(), "{row}");
            println!(
                "ORIGINAL_KAFKA_MAX_RETRY {}",
                json!({"index":index, "input":row, "actual":budget})
            );
        }
    }

    #[test]
    fn producer_uri_boundaries_and_error_order_match_reference() {
        let data = fixture();
        let rows: Vec<_> = data["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "uri")
            .collect();
        assert_eq!(rows.len(), 30);
        for row in rows {
            let uri = format!(
                "kafka://127.0.0.1:9092/events?{}",
                row["query"].as_str().unwrap()
            );
            let result = Spec::parse_native(&uri, &json!({"sink":{"protocol":"open-protocol"}}));
            let error = result
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            let budget = result
                .as_ref()
                .ok()
                .map(|spec| spec.max_retry.unwrap_or(crate::kafka::retry::DEFAULT));
            assert_eq!(
                result.is_ok(),
                row["error_nil"].as_bool().unwrap(),
                "{row}: {error}"
            );
            assert_eq!(error, row["error"].as_str().unwrap(), "{row}");
            assert_eq!(json!(budget), row["producer_retry_max"], "{row}");
            println!(
                "KAFKA_RETRY_URI {}",
                json!({"index":row["index"], "query":row["query"], "error":error, "error_nil":result.is_ok(), "producer_retry_max":budget})
            );
        }
    }

    #[derive(Clone, Debug)]
    struct Produce {
        partition: i32,
        value: String,
    }

    struct Broker {
        address: std::net::SocketAddr,
        observed: Arc<StdMutex<Vec<Produce>>>,
        metadata_requests: Arc<AtomicUsize>,
        first: oneshot::Receiver<()>,
        stop: oneshot::Sender<()>,
        task: JoinHandle<()>,
    }

    impl Broker {
        async fn start(failures: usize, code: i16, disconnect: bool) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let samples: Vec<Value> = serde_json::from_str(include_str!(
                "../../../../tests/fixtures/kafka-version-native.json"
            ))
            .unwrap();
            let sample = samples
                .into_iter()
                .find(|row| row["raw"] == "0.9.0.1")
                .unwrap();
            let hex = |s: &str| -> Vec<u8> {
                (0..s.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                    .collect()
            };
            let mut metadata = hex(sample["requests"]["metadata_events"]["response"]
                .as_str()
                .unwrap());
            let offsets: Vec<_> = metadata
                .windows(4)
                .enumerate()
                .filter_map(|(i, b)| (b == 9092i32.to_be_bytes()).then_some(i))
                .collect();
            assert_eq!(offsets.len(), 1);
            metadata[offsets[0]..offsets[0] + 4]
                .copy_from_slice(&i32::from(address.port()).to_be_bytes());
            let response = hex(sample["requests"]["produce"]["response"].as_str().unwrap());
            let observed = Arc::new(StdMutex::new(Vec::new()));
            let history = observed.clone();
            let metadata_requests = Arc::new(AtomicUsize::new(0));
            let metadata_count = metadata_requests.clone();
            let (stop, mut stopped) = oneshot::channel();
            let (first_tx, first) = oneshot::channel();
            let task = tokio::spawn(async move {
                let mut first_tx = Some(first_tx);
                loop {
                    let mut stream = tokio::select! {
                        _ = &mut stopped => return,
                        socket = listener.accept() => socket.unwrap().0,
                    };
                    loop {
                        let request = tokio::select! {
                            _ = &mut stopped => return,
                            request = async {
                                let length = stream.read_i32().await?;
                                assert!((8..=65536).contains(&length));
                                let mut bytes = vec![0; length as usize];
                                stream.read_exact(&mut bytes).await?;
                                Ok::<_,std::io::Error>(bytes)
                            } => match request { Ok(bytes) => bytes, Err(_) => break },
                        };
                        assert_eq!(i16::from_be_bytes(request[2..4].try_into().unwrap()), 0);
                        let api = i16::from_be_bytes(request[..2].try_into().unwrap());
                        let mut reply = if api == 3 {
                            metadata_count.fetch_add(1, Ordering::Relaxed);
                            metadata.clone()
                        } else {
                            assert_eq!(api, 0);
                            let mut input = Decoder {
                                data: &request[8..],
                                flexible: false,
                            };
                            input.string().unwrap(); // client ID
                            assert_eq!(input.i16().unwrap(), -1);
                            input.i32().unwrap();
                            assert_eq!(input.array().unwrap(), 1);
                            assert_eq!(input.string().unwrap(), "events");
                            assert_eq!(input.array().unwrap(), 1);
                            let partition = input.i32().unwrap();
                            let length = input.i32().unwrap() as usize;
                            let mut record = Decoder {
                                data: input.take(length).unwrap(),
                                flexible: false,
                            };
                            record.i64().unwrap();
                            record.i32().unwrap();
                            record.i32().unwrap(); // CRC
                            assert_eq!(record.i8().unwrap(), 0);
                            assert_eq!(record.i8().unwrap(), 0);
                            let key_size = record.i32().unwrap() as usize;
                            assert_eq!(record.take(key_size).unwrap(), b"retry-key");
                            let value_size = record.i32().unwrap() as usize;
                            let value =
                                String::from_utf8(record.take(value_size).unwrap().to_vec())
                                    .unwrap();
                            record.done().unwrap();
                            input.done().unwrap();
                            let attempt = {
                                let mut rows = history.lock().unwrap();
                                rows.push(Produce {
                                    partition,
                                    value: value.clone(),
                                });
                                rows.iter().filter(|row| row.value == value).count()
                            };
                            let rejected =
                                (value == "retry-value" || value == "first") && attempt <= failures;
                            if rejected && disconnect {
                                if let Some(sender) = first_tx.take() {
                                    let _ = sender.send(());
                                }
                                break;
                            }
                            let mut reply = response.clone();
                            reply[20..24].copy_from_slice(&partition.to_be_bytes());
                            reply[24..26]
                                .copy_from_slice(&(if rejected { code } else { 0 }).to_be_bytes());
                            reply
                        };
                        reply[..4].copy_from_slice(&request[4..8]);
                        stream.write_i32(reply.len() as i32).await.unwrap();
                        stream.write_all(&reply).await.unwrap();
                        if api == 0 {
                            if let Some(sender) = first_tx.take() {
                                let _ = sender.send(());
                            }
                        }
                    }
                }
            });
            Self {
                address,
                observed,
                metadata_requests,
                first,
                stop,
                task,
            }
        }

        async fn finish(self) -> Vec<Produce> {
            let _ = self.stop.send(());
            tokio::time::timeout(Duration::from_secs(2), self.task)
                .await
                .unwrap()
                .unwrap();
            Arc::try_unwrap(self.observed)
                .unwrap()
                .into_inner()
                .unwrap()
        }

        fn client(&self, query: &str) -> Client {
            let spec = Spec::parse(
                &format!(
                    "kafka://{}/events?kafka-version=0.9.0.1{query}",
                    self.address
                ),
                vec![],
            )
            .unwrap();
            Client::new(&spec, "0.9.0.1").unwrap()
        }
    }

    #[tokio::test]
    async fn checked_topic_metadata_is_reused_until_produce_requires_a_retry() {
        let broker = Broker::start(1, 6, false).await;
        let client = broker.client("&max-retry=1");
        let metadata = client.metadata(Some("events")).await.unwrap();
        for value in ["first-ok", "second-ok", "retry-value"] {
            client
                .send_with_metadata(
                    "events",
                    1,
                    &packet(value),
                    &metadata.cluster,
                    metadata.count("events").unwrap(),
                    Some(&metadata),
                )
                .await
                .unwrap();
            let count = if value == "retry-value" { 2 } else { 1 };
            assert_eq!(broker.metadata_requests.load(Ordering::Relaxed), count);
        }
        assert_eq!(broker.finish().await.len(), 4);
    }

    #[tokio::test]
    async fn no_ack_refresh_rejects_expanded_topic_before_produce() {
        let broker = Broker::start(0, 0, false).await;
        let client = broker.client("&required-acks=0");
        let metadata = client.metadata(Some("events")).await.unwrap();
        let actual = metadata.count("events").unwrap().unwrap();
        assert!(actual > 1);
        let error = client
            .send_with_metadata(
                "events",
                0,
                &packet("routed-before-expansion"),
                &metadata.cluster,
                Some(actual - 1),
                Some(&metadata),
            )
            .await
            .unwrap_err();
        assert!(error.is::<Fatal>(), "{error:#}");
        assert!(error.to_string().contains("changed partition count"));
        assert_eq!(broker.metadata_requests.load(Ordering::Relaxed), 2);
        assert!(broker.finish().await.is_empty());
    }

    #[tokio::test]
    async fn producer_broker_errors_and_retry_budgets_match_actual_sarama_requests() {
        let data = fixture();
        let rows: Vec<_> = data["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "network")
            .collect();
        assert_eq!(rows.len(), 16);
        let mut total = 0;
        for row in rows {
            let broker = Broker::start(
                row["injected_failures"].as_u64().unwrap() as usize,
                row["injected_code"].as_i64().unwrap() as i16,
                false,
            )
            .await;
            let client = broker.client(row["query"].as_str().unwrap());
            assert_eq!(client.producer_max_retry, row["budget"].as_u64().unwrap());
            // Kafka 0.9 has no broker-provided cluster ID; this is its stable fallback.
            let cluster = client.metadata(Some("events")).await.unwrap().cluster;
            let result = tokio::time::timeout(
                Duration::from_secs(4),
                client.send("events", 1, &packet("retry-value"), &cluster),
            )
            .await
            .unwrap();
            let code = result
                .as_ref()
                .err()
                .map(|e| match e.downcast_ref::<KafkaError>() {
                    Some(KafkaError::MetadataFetch(code)) => *code as i32,
                    _ => panic!("unexpected error: {e:#}"),
                })
                .unwrap_or(0);
            let history = broker.finish().await;
            assert_eq!(
                result.is_ok(),
                row["success"].as_bool().unwrap(),
                "{row}: {result:?}"
            );
            assert_eq!(code, row["error_code"].as_i64().unwrap() as i32, "{row}");
            assert_eq!(
                history.len(),
                row["attempts"].as_u64().unwrap() as usize,
                "{row}"
            );
            assert!(history
                .iter()
                .all(|p| p.partition == 1 && p.value == "retry-value"));
            total += history.len();
            println!(
                "KAFKA_RETRY_NETWORK {}",
                json!({"index":row["index"],"input":row,"attempts":history.len(),"success":result.is_ok(),"error_code":code})
            );
        }
        assert_eq!(total, 50);
    }

    #[tokio::test]
    async fn producer_lost_ack_retries_match_actual_sarama_disconnects() {
        let data = fixture();
        let rows: Vec<_> = data["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "disconnect")
            .collect();
        assert_eq!(rows.len(), 4);
        let mut total = 0;
        for row in rows {
            let broker = Broker::start(
                row["lost_successful_responses"].as_u64().unwrap() as usize,
                0,
                true,
            )
            .await;
            let client = broker.client(row["query"].as_str().unwrap());
            assert_eq!(client.producer_max_retry, row["budget"].as_u64().unwrap());
            let cluster = client.metadata(Some("events")).await.unwrap().cluster;
            let result = tokio::time::timeout(
                Duration::from_secs(4),
                client.send("events", 1, &packet("retry-value"), &cluster),
            )
            .await
            .unwrap();
            let history = broker.finish().await;
            assert_eq!(
                result.is_ok(),
                row["success"].as_bool().unwrap(),
                "{row}: {result:?}"
            );
            assert_eq!(
                history.len(),
                row["attempts"].as_u64().unwrap() as usize,
                "{row}"
            );
            assert!(history
                .iter()
                .all(|p| p.partition == 1 && p.value == "retry-value"));
            total += history.len();
            println!(
                "KAFKA_RETRY_DISCONNECT {}",
                json!({"index":row["index"],"input":row,"attempts":history.len(),"success":result.is_ok()})
            );
        }
        assert_eq!(total, 13);
    }

    #[tokio::test]
    async fn same_partition_waits_for_retries_while_other_partition_progresses() {
        let mut broker = Broker::start(2, 6, false).await;
        let client = Arc::new(broker.client("&max-retry=2"));
        let cluster = client.metadata(Some("events")).await.unwrap().cluster;
        let send = |partition, value| {
            let client = client.clone();
            let cluster = cluster.clone();
            tokio::spawn(async move {
                client
                    .send("events", partition, &packet(value), &cluster)
                    .await
            })
        };
        let first = send(1, "first");
        tokio::time::timeout(Duration::from_secs(2), &mut broker.first)
            .await
            .unwrap()
            .unwrap();
        let second = send(1, "second");
        let other = send(2, "other");
        tokio::time::timeout(Duration::from_secs(2), async {
            first.await.unwrap().unwrap();
            second.await.unwrap().unwrap();
            other.await.unwrap().unwrap();
        })
        .await
        .unwrap();
        let history = broker.finish().await;
        let same: Vec<_> = history
            .iter()
            .filter(|p| p.partition == 1)
            .map(|p| p.value.as_str())
            .collect();
        assert_eq!(same, ["first", "first", "first", "second"]);
        assert_eq!(history.iter().filter(|p| p.partition == 2).count(), 1);
        assert!(
            history.iter().position(|p| p.value == "other").unwrap()
                < history.iter().rposition(|p| p.value == "first").unwrap(),
            "{history:?}"
        );
    }

    #[tokio::test]
    async fn cancelling_a_retry_releases_partition_without_replaying_cancelled_record() {
        let mut broker = Broker::start(8, 6, false).await;
        let client = Arc::new(broker.client("&max-retry=7"));
        let cluster = client.metadata(Some("events")).await.unwrap().cluster;
        let writer = client.clone();
        let expected = cluster.clone();
        let first =
            tokio::spawn(
                async move { writer.send("events", 1, &packet("first"), &expected).await },
            );
        tokio::time::timeout(Duration::from_secs(2), &mut broker.first)
            .await
            .unwrap()
            .unwrap();
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        tokio::time::timeout(
            Duration::from_secs(2),
            client.send("events", 1, &packet("second"), &cluster),
        )
        .await
        .unwrap()
        .unwrap();
        let history = broker.finish().await;
        assert_eq!(
            history.iter().map(|p| p.value.as_str()).collect::<Vec<_>>(),
            ["first", "second"]
        );
    }
}

#[cfg(test)]
mod acks_test {
    use super::*;
    use serde_json::{json, Value};
    use std::sync::Mutex as StdMutex;
    use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};

    fn packet() -> Message {
        Message {
            key: vec![],
            value: b"acks-witness".to_vec(),
            claim: None,
            tombstone: false,
            ..Default::default()
        }
    }

    #[derive(Clone, Debug)]
    struct Produce {
        partition: i32,
        acks: i16,
        value: String,
    }

    struct Broker {
        address: std::net::SocketAddr,
        connections: Arc<AtomicI32>,
        observed: Arc<StdMutex<Vec<Produce>>>,
        stop: oneshot::Sender<()>,
        task: JoinHandle<()>,
    }

    impl Broker {
        async fn start(failures: usize, code: i16, required_acks: i16) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let samples: Vec<Value> = serde_json::from_str(include_str!(
                "../../../../tests/fixtures/kafka-version-native.json"
            ))
            .unwrap();
            let sample = samples
                .into_iter()
                .find(|row| row["raw"] == "0.9.0.1")
                .unwrap();
            let hex = |s: &str| -> Vec<u8> {
                (0..s.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                    .collect()
            };
            let mut metadata = hex(sample["requests"]["metadata_events"]["response"]
                .as_str()
                .unwrap());
            let offsets: Vec<_> = metadata
                .windows(4)
                .enumerate()
                .filter_map(|(i, b)| (b == 9092i32.to_be_bytes()).then_some(i))
                .collect();
            assert_eq!(offsets.len(), 1);
            metadata[offsets[0]..offsets[0] + 4]
                .copy_from_slice(&i32::from(address.port()).to_be_bytes());
            let response = hex(sample["requests"]["produce"]["response"].as_str().unwrap());
            let observed = Arc::new(StdMutex::new(Vec::new()));
            let history = observed.clone();
            let connections = Arc::new(AtomicI32::new(0));
            let connected = connections.clone();
            let (stop, mut stopped) = oneshot::channel();
            let task = tokio::spawn(async move {
                loop {
                    let mut stream = tokio::select! {
                        _ = &mut stopped => return,
                        socket = listener.accept() => socket.unwrap().0,
                    };
                    connected.fetch_add(1, Ordering::SeqCst);
                    loop {
                        let request = tokio::select! {
                            _ = &mut stopped => return,
                            request = async {
                                let length = stream.read_i32().await?;
                                assert!((8..=65536).contains(&length));
                                let mut bytes = vec![0; length as usize];
                                stream.read_exact(&mut bytes).await?;
                                Ok::<_,std::io::Error>(bytes)
                            } => match request { Ok(bytes) => bytes, Err(_) => break },
                        };
                        assert_eq!(i16::from_be_bytes(request[2..4].try_into().unwrap()), 0);
                        let api = i16::from_be_bytes(request[..2].try_into().unwrap());
                        let mut reply = if api == 3 {
                            metadata.clone()
                        } else {
                            assert_eq!(api, 0);
                            let mut input = Decoder {
                                data: &request[8..],
                                flexible: false,
                            };
                            input.string().unwrap(); // client ID
                            let acks = input.i16().unwrap();
                            assert_eq!(acks, required_acks);
                            input.i32().unwrap();
                            assert_eq!(input.array().unwrap(), 1);
                            assert_eq!(input.string().unwrap(), "events");
                            assert_eq!(input.array().unwrap(), 1);
                            let partition = input.i32().unwrap();
                            let length = input.i32().unwrap() as usize;
                            let mut record = Decoder {
                                data: input.take(length).unwrap(),
                                flexible: false,
                            };
                            record.i64().unwrap();
                            record.i32().unwrap();
                            record.i32().unwrap(); // CRC
                            assert_eq!(record.i8().unwrap(), 0);
                            assert_eq!(record.i8().unwrap(), 0);
                            // The reference producer leaves Key nil. Kafka encodes
                            // a null key as -1, rather than an empty byte string.
                            assert_eq!(record.i32().unwrap(), -1);
                            let value_size = record.i32().unwrap() as usize;
                            let value =
                                String::from_utf8(record.take(value_size).unwrap().to_vec())
                                    .unwrap();
                            record.done().unwrap();
                            input.done().unwrap();
                            let attempt = {
                                let mut rows = history.lock().unwrap();
                                rows.push(Produce {
                                    partition,
                                    acks,
                                    value: value.clone(),
                                });
                                rows.iter().filter(|row| row.value == value).count()
                            };
                            if acks == 0 {
                                continue;
                            }
                            let rejected = attempt <= failures;
                            let mut reply = response.clone();
                            reply[20..24].copy_from_slice(&partition.to_be_bytes());
                            reply[24..26]
                                .copy_from_slice(&(if rejected { code } else { 0 }).to_be_bytes());
                            reply
                        };
                        reply[..4].copy_from_slice(&request[4..8]);
                        stream.write_i32(reply.len() as i32).await.unwrap();
                        stream.write_all(&reply).await.unwrap();
                    }
                }
            });
            Self {
                address,
                connections,
                observed,
                stop,
                task,
            }
        }

        async fn finish(self) -> Vec<Produce> {
            let _ = self.stop.send(());
            tokio::time::timeout(Duration::from_secs(2), self.task)
                .await
                .unwrap()
                .unwrap();
            Arc::try_unwrap(self.observed)
                .unwrap()
                .into_inner()
                .unwrap()
        }

        fn client(&self, query: &str) -> Client {
            let spec = Spec::parse(
                &format!(
                    "kafka://{}/events?kafka-version=0.9.0.1{query}",
                    self.address
                ),
                vec![],
            )
            .unwrap();
            Client::new(&spec, "0.9.0.1").unwrap()
        }
    }

    #[tokio::test]
    async fn acknowledged_and_no_response_produce_match_actual_sarama() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-required-acks-native.json"
        ))
        .unwrap();
        let rows: Vec<_> = fixture["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "network")
            .collect();
        assert_eq!(rows.len(), 8);
        let mut total = 0;
        let mut no_response = 0;
        for row in rows {
            let acks = row["acks"].as_i64().unwrap() as i16;
            let broker = Broker::start(
                row["failures"].as_u64().unwrap() as usize,
                row["injected_code"].as_i64().unwrap() as i16,
                acks,
            )
            .await;
            let client = broker.client(row["query"].as_str().unwrap());
            assert_eq!(client.required_acks, acks);
            assert_eq!(client.producer_max_retry, row["budget"].as_u64().unwrap());
            let cluster = client.metadata(Some("events")).await.unwrap().cluster;
            let mut successes = 0;
            for _ in 0..row["messages"].as_u64().unwrap() {
                let result = tokio::time::timeout(
                    Duration::from_secs(2),
                    client.send("events", 0, &packet(), &cluster),
                )
                .await
                .unwrap();
                assert_eq!(
                    result.is_ok(),
                    row["success"].as_bool().unwrap(),
                    "{row}: {result:?}"
                );
                if let Err(error) = result {
                    let Some(KafkaError::MetadataFetch(code)) = error.downcast_ref::<KafkaError>()
                    else {
                        panic!("unexpected producer error: {error:#}")
                    };
                    assert_eq!(*code as i32, row["injected_code"].as_i64().unwrap() as i32);
                } else {
                    successes += 1;
                }
            }
            // This reply also fences the no-response writes, and detects a stale
            // response or lost socket after two consecutive zero-ack records.
            let after =
                tokio::time::timeout(Duration::from_secs(2), client.metadata(Some("events")))
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(after.cluster, cluster);
            assert_eq!(broker.connections.load(Ordering::SeqCst), 1);
            let history = broker.finish().await;
            assert_eq!(history.len(), row["attempts"].as_u64().unwrap() as usize);
            assert_eq!(successes, row["successes"].as_u64().unwrap());
            assert!(history
                .iter()
                .all(|p| p.partition == 0 && p.acks == acks && p.value == "acks-witness"));
            let nil_responses = if acks == 0 { history.len() } else { 0 };
            assert_eq!(
                nil_responses,
                row["nil_responses"].as_u64().unwrap() as usize
            );
            total += history.len();
            no_response += nil_responses;
            println!(
                "KAFKA_REQUIRED_ACKS_NETWORK {}",
                json!({"index":row["index"],"input":row,"attempts":history.len(),"successes":successes,"success":successes==row["messages"].as_u64().unwrap(),"nil_responses":nil_responses,"connections":1})
            );
        }
        assert_eq!(total, 12);
        assert_eq!(no_response, 4);
    }

    #[tokio::test]
    async fn new_topic_replication_guard_obeys_acks_and_creation_boundaries() {
        // Existing topics, disabled auto-create, and local/no-response producers do
        // not query min ISR. Query failure/missing values preserve TiCDC's fallback.
        for (
            index,
            (
                exists,
                auto,
                acks,
                raw,
                query_error,
                expected_error,
                expected_lookups,
                expected_creates,
            ),
        ) in [
            (
                false,
                true,
                -1,
                Some("2"),
                false,
                Some("CDC:ErrKafkaInvalidConfig"),
                1,
                0,
            ),
            (true, true, -1, Some("2"), false, None, 0, 0),
            (
                false,
                false,
                -1,
                Some("2"),
                false,
                Some("auto-create-topic=false"),
                0,
                0,
            ),
            (false, true, 0, Some("2"), false, None, 0, 1),
            (false, true, 1, Some("2"), false, None, 0, 1),
            (false, true, -1, None, false, None, 1, 1),
            (false, true, -1, Some("2"), true, None, 1, 1),
            (
                false,
                true,
                -1,
                Some("bad"),
                false,
                Some("CDC:ErrKafkaAdminAPI"),
                1,
                0,
            ),
            (false, true, -1, Some("1"), false, None, 1, 1),
        ]
        .into_iter()
        .enumerate()
        {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let requests = Arc::new(StdMutex::new(Vec::new()));
            let history = requests.clone();
            let (stop, mut stopped) = oneshot::channel();
            let task = tokio::spawn(async move {
                let mut present = exists;
                loop {
                    let mut stream = tokio::select! {_=&mut stopped=>return, socket=listener.accept()=>socket.unwrap().0};
                    loop {
                        let request = tokio::select! {
                            _=&mut stopped=>return,
                            request=async {
                                let length=stream.read_i32().await?;
                                assert!((8..=65536).contains(&length));
                                let mut request=vec![0;length as usize];stream.read_exact(&mut request).await?;
                                Ok::<_,std::io::Error>(request)
                            }=>match request {Ok(request)=>request,Err(_)=>break}
                        };
                        let mut input = Decoder {
                            data: &request,
                            flexible: false,
                        };
                        let api = input.i16().unwrap();
                        let version = input.i16().unwrap();
                        let correlation = input.i32().unwrap();
                        input.string().unwrap();
                        let mut reply = Encoder::default();
                        reply.i32(correlation);
                        match api {
                            18 => {
                                assert_eq!(version, 0);
                                reply.i16(0);
                                reply.i32(7);
                                for (key, max) in
                                    [(0, 0), (1, 0), (2, 0), (3, 1), (18, 0), (19, 1), (32, 0)]
                                {
                                    reply.i16(key);
                                    reply.i16(0);
                                    reply.i16(max);
                                }
                            }
                            3 => {
                                assert_eq!(version, 1);
                                reply.i32(1);
                                reply.i32(1);
                                reply.string("127.0.0.1", false).unwrap();
                                reply.i32(i32::from(address.port()));
                                reply.i16(-1);
                                reply.i32(1);
                                reply.i32(1);
                                reply.i16(if present { 0 } else { 3 });
                                reply.string("events", false).unwrap();
                                reply.i8(0);
                                reply.i32(if present { 1 } else { 0 });
                                if present {
                                    reply.i16(0);
                                    reply.i32(0);
                                    reply.i32(1);
                                    reply.i32(1);
                                    reply.i32(1);
                                    reply.i32(1);
                                    reply.i32(1);
                                }
                            }
                            32 => {
                                assert_eq!(version, 0);
                                assert_eq!(input.array().unwrap(), 1);
                                let kind = input.i8().unwrap();
                                let resource = input.string().unwrap();
                                assert_eq!(input.array().unwrap(), 1);
                                let name = input.string().unwrap();
                                input.done().unwrap();
                                history.lock().unwrap().push(name.clone());
                                let minimum = name == "min.insync.replicas";
                                if minimum {
                                    assert_eq!(kind, 4);
                                    assert_eq!(resource, "1");
                                }
                                reply.i32(0);
                                reply.i32(1);
                                reply.i16(if minimum && query_error { 31 } else { 0 });
                                reply.i16(-1);
                                reply.i8(kind);
                                reply.string(&resource, false).unwrap();
                                let value = if minimum { raw } else { Some("1048588") };
                                reply.i32(if value.is_some() { 1 } else { 0 });
                                if let Some(value) = value {
                                    reply.string(&name, false).unwrap();
                                    reply.string(value, false).unwrap();
                                    reply.i8(0);
                                    reply.i8(0);
                                    reply.i8(0);
                                }
                            }
                            19 => {
                                assert_eq!(version, 1);
                                assert_eq!(input.array().unwrap(), 1);
                                assert_eq!(input.string().unwrap(), "events");
                                assert_eq!(input.i32().unwrap(), 1);
                                assert_eq!(input.i16().unwrap(), 1);
                                assert_eq!(input.array().unwrap(), 0);
                                assert_eq!(input.array().unwrap(), 0);
                                assert_eq!(input.i32().unwrap(), 5000);
                                assert_eq!(input.i8().unwrap(), 0);
                                input.done().unwrap();
                                history.lock().unwrap().push("create".into());
                                present = true;
                                reply.i32(1);
                                reply.string("events", false).unwrap();
                                reply.i16(0);
                                reply.i16(-1);
                            }
                            _ => panic!("unexpected API {api}"),
                        }
                        stream.write_i32(reply.0.len() as i32).await.unwrap();
                        stream.write_all(&reply.0).await.unwrap();
                    }
                }
            });
            let spec=Spec::parse(&format!("kafka://{address}/events?kafka-version=0.10.2.1&partition-num=1&auto-create-topic={auto}&required-acks={acks}"),vec![]).unwrap();
            let result = tokio::time::timeout(
                Duration::from_secs(3),
                crate::kafka::probe_native_options(&spec),
            )
            .await
            .unwrap();
            match expected_error {
                Some(message) => assert!(format!("{:#}", result.unwrap_err()).contains(message)),
                None => result.unwrap(),
            }
            let _ = stop.send(());
            task.await.unwrap();
            let history = requests.lock().unwrap();
            assert_eq!(
                history
                    .iter()
                    .filter(|key| key.as_str() == "min.insync.replicas")
                    .count(),
                expected_lookups
            );
            assert_eq!(
                history
                    .iter()
                    .filter(|key| key.as_str() == "create")
                    .count(),
                expected_creates
            );
            if expected_lookups == 1 && expected_creates == 1 {
                assert!(
                    history
                        .iter()
                        .position(|key| key == "min.insync.replicas")
                        .unwrap()
                        < history.iter().position(|key| key == "create").unwrap()
                );
            }
            println!(
                "KAFKA_REPLICATION_ADMISSION {}",
                json!({"index":index,"exists":exists,"auto_create":auto,"acks":acks,"lookup_count":expected_lookups,"create_count":expected_creates,"requests":*history})
            );
        }
    }
}

#[cfg(test)]
mod version_selection_test {
    use super::*;
    use serde_json::{json, Value};

    #[tokio::test]
    async fn kafka_version_selection_matches_reference_cases() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-string-options-native.json"
        ))
        .unwrap();
        let rows: Vec<_> = fixture["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "selection")
            .collect();
        assert_eq!(rows.len(), 5);
        let automatic: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-auto-native.json"
        ))
        .unwrap();
        for row in rows {
            let assigned = row["assigned"].as_str().unwrap();
            let server = if assigned.is_empty() && row["detected"] == "2.4.0" {
                let frame = automatic["cases"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|case| {
                        case["detected"] == "2.4.0"
                            && case["assigned"] == ""
                            && case["fallback"] != true
                    })
                    .unwrap();
                let bytes = |raw: &str| {
                    raw.as_bytes()
                        .chunks_exact(2)
                        .map(|pair| {
                            u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap()
                        })
                        .collect::<Vec<_>>()
                };
                let mut response = bytes(frame["response"].as_str().unwrap());
                let expected = bytes(frame["request"].as_str().unwrap());
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                let task = tokio::spawn(async move {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let length = socket.read_i32().await.unwrap();
                    let mut request = vec![0; length as usize];
                    socket.read_exact(&mut request).await.unwrap();
                    assert_eq!(&request[..4], &expected[..4]);
                    assert_eq!(&request[8..], &expected[8..]);
                    response[..4].copy_from_slice(&request[4..8]);
                    socket.write_i32(response.len() as i32).await.unwrap();
                    socket.write_all(&response).await.unwrap();
                });
                Some((address, task))
            } else {
                None
            };
            let address = server
                .as_ref()
                .map_or("127.0.0.1:1".into(), |(address, _)| address.to_string());
            let spec = Spec::parse(&format!("kafka://{address}/events"), vec![]).unwrap();
            let client = if assigned.is_empty() {
                Client::automatic(&spec)
            } else {
                Client::new(&spec, assigned)
            };
            let error = client
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            assert_eq!(
                client.is_ok(),
                row["error_nil"].as_bool().unwrap(),
                "{row}: {error}"
            );
            assert_eq!(error, row["error"], "{row}");
            let selected = if let Ok(client) = client {
                let selected = client.selected_version().await;
                assert_eq!(
                    selected,
                    Version::parse(row["selected"].as_str().unwrap()).unwrap(),
                    "{row}"
                );
                Some(selected.0)
            } else {
                assert!(client.err().unwrap().is::<crate::kafka::retry::Error>());
                None
            };
            if let Some((_, task)) = server {
                task.await.unwrap();
            }
            println!(
                "KAFKA_VERSION_SELECTION {}",
                json!({"index":row["index"],"error":error,"selected":selected})
            );
        }
    }
}
