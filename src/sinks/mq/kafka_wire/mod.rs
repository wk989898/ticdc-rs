//! Kafka wire APIs follow explicit versions or native automatic detection.
//! librdkafka's broker.version.fallback re-enables negotiation for >= 0.10;
//! it cannot implement Sarama's explicit version selection.
use crate::{ddl::Fatal, kafka::Spec, kafka_compression::Compression, message::Message};
mod automatic;
mod sasl;
use anyhow::{ensure, Context, Result};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicI32, Ordering},
        Arc,
    },
    time::Duration,
};
#[cfg(test)]
include!("inline_tests.rs");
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
    let mut out = Encoder::default();
    out.i64(0);
    if version >= 3 {
        let mut record = Encoder::default();
        record.i8(0);
        record.signed(0);
        record.signed(0);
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
        let mut payload = Encoder::default();
        payload.i16(compression as i16);
        payload.i32(0);
        payload.i64(millis);
        payload.i64(millis);
        payload.i64(-1);
        payload.i16(-1);
        payload.i32(0);
        payload.i32(1);
        let mut records = Encoder::default();
        records.signed(i64::try_from(record.0.len())?);
        records.0.extend(record.0);
        payload.0.extend(compression.encode(records.0)?);
        out.i32(i32::try_from(payload.0.len() + 9)?);
        out.i32(0);
        out.i8(2);
        out.i32(crc::Crc::<u32>::new(&crc::CRC_32_ISCSI).checksum(&payload.0) as i32);
        out.0.extend(payload.0);
    } else {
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
    Ok(out.0)
}
fn produce_request(
    version: i16,
    topic: &str,
    partition: i32,
    packet: &Message,
    millis: i64,
    timeout: i32,
    required_acks: i16,
    compression: Compression,
) -> Result<Vec<u8>> {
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
    out.bytes(&record_set(version, packet, millis, compression)?)?;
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
    partition_sends: Mutex<BTreeMap<(String, i32), Arc<Mutex<()>>>>,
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
                self.connections.lock().await.insert(address.to_owned(), connection);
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
            self.connections.lock().await.insert(address.to_owned(), connection);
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
                        .collect::<std::collections::BTreeSet<_>>();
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
                    packet,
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
        packet: &Message,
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
            packet,
            millis,
            i32::try_from(self.timeout.as_millis())?,
            self.required_acks,
            self.compression,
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
mod tests;

#[cfg(test)]
mod compression_tests;

#[cfg(test)]
mod client_id_test;
#[cfg(test)]
mod default_client_id_test;

#[cfg(test)]
mod socket_timeout_test;

#[cfg(test)]
mod retry_test;

#[cfg(test)]
mod acks_test;

#[cfg(test)]
mod version_selection_test;
