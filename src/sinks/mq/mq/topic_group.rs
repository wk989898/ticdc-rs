//! Shared topic frontiers are committed before any resolved marker is sent.
use crate::compat::collections::BTreeMap;
use crate::ddl::Fatal;
use crate::storage::group::{Owner, Scope, State};
use anyhow::{ensure, Context, Result};
use sha2::{Digest, Sha256};
use sqlx::{MySqlConnection, MySqlPool};
use std::sync::Arc;
mod scope_update;
pub(crate) use scope_update::{apply_scope_update, plan_scope_update, ScopeUpdate};

pub(crate) const TABLE: &str = "mq_topic_groups";
pub(crate) const DDL: &str = "CREATE TABLE IF NOT EXISTS tidb_cdc.mq_topic_groups (
    id VARCHAR(64) CHARACTER SET ascii PRIMARY KEY,
    owner VARBINARY(512) NOT NULL,
    codec VARCHAR(64) CHARACTER SET ascii NOT NULL,
    state LONGTEXT NOT NULL
) ENGINE=InnoDB";

#[derive(Clone, Copy)]
pub(crate) enum Broker {
    Kafka,
    Pulsar,
}

impl Broker {
    fn table(self) -> &'static str {
        match self {
            Self::Kafka => "kafka_topics",
            Self::Pulsar => "pulsar_topics",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Kafka => "Kafka",
            Self::Pulsar => "Pulsar",
        }
    }

    fn namespace(self) -> &'static str {
        match self {
            Self::Kafka => "cluster_id",
            Self::Pulsar => "broker",
        }
    }
}

pub(crate) struct Topic<'a> {
    pub(crate) kind: Broker,
    pub(crate) namespace: &'a str,
    pub(crate) name: &'a str,
}

pub(crate) struct Member {
    id: String,
    feed: String,
    token: String,
}

struct Record {
    owner: Owner,
    format: String,
    state: State,
}

pub(crate) type CommittedAdmissions = BTreeMap<String, (String, Scope)>;

pub(crate) struct Admission {
    id: String,
    format: String,
    registry: MySqlPool,
}

pub(crate) struct Reservation {
    id: String,
    feed: String,
    nonce: String,
    epoch: u64,
    registry: MySqlPool,
    retain: bool,
}

impl Reservation {
    pub(crate) fn retain_on_recovery(&mut self) {
        self.retain = true;
    }

    pub(crate) fn cancel_on_drop(&mut self) {
        self.retain = false;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.retain {
            return;
        }
        let id = std::mem::take(&mut self.id);
        let feed = std::mem::take(&mut self.feed);
        let nonce = std::mem::take(&mut self.nonce);
        let registry = self.registry.clone();
        let epoch = self.epoch;
        tokio::spawn(async move {
            let result = async {
                let mut down = registry.acquire().await?;
                let mut tx = crate::sql_sink::begin_metadata(&mut down).await?;
                if let Some(mut record) = Record::locked(&mut tx, &id).await? {
                    let prior = record.state.clone();
                    record.state.cancel(&feed, &nonce, epoch);
                    if prior != record.state {
                        record.save(&mut tx).await?;
                    }
                }
                tx.commit().await?;
                Ok::<_, anyhow::Error>(())
            }
            .await;
            if let Err(error) = result {
                log::warn!("broker topic admission cleanup for {feed}: {error:#}");
            }
        });
    }
}

impl Record {
    async fn locked(down: &mut MySqlConnection, id: &str) -> Result<Option<Self>> {
        let wire: Option<(String, String, String)> = sqlx::query_as(
            "SELECT CAST(owner AS CHAR),codec,state FROM tidb_cdc.mq_topic_groups WHERE id=? FOR UPDATE",
        )
        .bind(id)
        .fetch_optional(down)
        .await?;
        wire.map(|(feed, format, state)| {
            let owner = Owner {
                version: 1,
                feed,
                dataset: id.into(),
            };
            let state: State = serde_json::from_str(&state)?;
            state.validate(&owner, &format)?;
            Ok(Self {
                owner,
                format,
                state,
            })
        })
        .transpose()
    }

    async fn save(&self, down: &mut MySqlConnection) -> Result<()> {
        sqlx::query("UPDATE tidb_cdc.mq_topic_groups SET state=? WHERE id=?")
            .bind(serde_json::to_string(&self.state)?)
            .bind(&self.owner.dataset)
            .execute(down)
            .await?;
        Ok(())
    }

    fn reconcile(&mut self, feed: &str, epoch: u64, committed: &CommittedAdmissions) -> Result<()> {
        self.state
            .reconcile(&self.owner, feed, epoch, |feed, nonce, scope| {
                committed
                    .get(feed)
                    .is_some_and(|(id, recorded)| id == nonce && recorded == scope)
            })
    }

    fn reserve(
        &mut self,
        feed: &str,
        scope: &Scope,
        nonce: &str,
        epoch: u64,
        committed: &CommittedAdmissions,
    ) -> Result<()> {
        self.reconcile(feed, epoch, committed)?;
        self.state.reserve(&self.owner, feed, scope, epoch, nonce)
    }
}

impl Admission {
    pub(crate) async fn open(
        spec: &super::Spec,
        downstream: &str,
        feed: &str,
        authority: &crate::presence::Authority,
    ) -> Result<Option<Self>> {
        let Some(format) = shared_topic_format(spec)? else {
            return Ok(None);
        };
        let Some((kind, namespace, name)) = configured_topic(spec).await? else {
            return Ok(None);
        };
        let id = Topic {
            kind,
            namespace: &namespace,
            name,
        }
        .id();
        let registry = crate::sql_session::registry_pool(
            downstream,
            &format!("{feed}/topic-admission"),
            Some(authority),
        )
        .await?;
        let mut down = registry.acquire().await?;
        crate::sql_metadata::ensure(&mut down, &[(TABLE, DDL)]).await?;
        drop(down);
        Ok(Some(Self {
            id,
            format,
            registry,
        }))
    }

    pub(crate) async fn reserve(
        &self,
        feed: &str,
        scope: &Scope,
        nonce: &str,
        authority: &crate::presence::Authority,
        committed: &Arc<CommittedAdmissions>,
    ) -> Result<Option<Reservation>> {
        authority.check().await?;
        let (registry, id, format) = (self.registry.clone(), self.id.clone(), self.format.clone());
        let scope = scope.clone();
        let feed = feed.to_owned();
        let nonce = nonce.to_owned();
        let authority = authority.clone();
        let committed = committed.clone();
        // The transaction owns its cleanup ticket before COMMIT. Disconnecting
        // the HTTP request cannot strand a successful SQL write.
        tokio::spawn(async move {
            let mut down = registry.acquire().await?;
            let mut tx = crate::sql_sink::begin_metadata(&mut down).await?;
            let Some(mut record) = Record::locked(&mut tx, &id).await? else {
                tx.rollback().await?;
                return Ok(None);
            };
            record.state.validate(&record.owner, &format)?;
            record.reserve(
                &feed,
                &scope,
                &nonce,
                authority.coordinator_epoch,
                &committed,
            )?;
            let held = Reservation {
                id,
                feed,
                nonce,
                epoch: authority.coordinator_epoch,
                registry: registry.clone(),
                retain: false,
            };
            record.save(&mut tx).await?;
            tx.commit().await?;
            authority.check().await?;
            Ok(Some(held))
        })
        .await?
    }
}

pub(crate) fn shared_topic_format(spec: &super::Spec) -> Result<Option<String>> {
    match spec {
        super::Spec::Kafka(spec) => crate::kafka::Kafka::shared_topic_format(spec),
        super::Spec::Pulsar(spec) => crate::pulsar::Pulsar::shared_topic_format(spec),
        _ => Ok(None),
    }
}

pub(crate) fn same_topic(first: &super::Spec, second: &super::Spec, match_endpoint: bool) -> bool {
    match (first, second) {
        (super::Spec::Kafka(a), super::Spec::Kafka(b)) => {
            a.topic == b.topic && (!match_endpoint || a.brokers == b.brokers)
        }
        (super::Spec::Pulsar(a), super::Spec::Pulsar(b)) => {
            a.broker == b.broker && a.topic == b.topic
        }
        _ => false,
    }
}

// Reservation is needed only for a matching existing feed. Inspect the native
// topic before constructing its encoder; the normal create path still probes
// Kafka and then validates the complete codec before persisting a new feed.
pub(crate) fn native_kafka_topic_peer(
    uri: &str,
    replica: &serde_json::Value,
    peers: impl IntoIterator<Item = super::Spec>,
) -> Result<bool> {
    let candidate = super::Spec::Kafka(Box::new(crate::kafka::Spec::parse_native(uri, replica)?));
    Ok(peers
        .into_iter()
        .any(|peer| same_topic(&candidate, &peer, false)))
}

pub(crate) fn preserves_shared_kafka_binding(
    before: &super::Spec,
    after: &super::Spec,
) -> Result<bool> {
    if !matches!(
        (before, after),
        (super::Spec::Kafka(_), super::Spec::Kafka(_))
    ) || !same_topic(before, after, true)
    {
        return Ok(false);
    }
    // Client identity and socket deadlines do not change publication bytes.
    // Other serialized delivery options must describe the same publication.
    let format = shared_topic_format(before)?;
    Ok(format.is_some() && format == shared_topic_format(after)?)
}

async fn configured_topic(spec: &super::Spec) -> Result<Option<(Broker, String, &str)>> {
    Ok(match spec {
        super::Spec::Kafka(spec) => Some((
            Broker::Kafka,
            crate::kafka::Kafka::cluster_for_admission(spec).await?,
            spec.topic.as_str(),
        )),
        super::Spec::Pulsar(spec) => Some((
            Broker::Pulsar,
            crate::pulsar::Pulsar::broker_key(spec),
            spec.topic.as_str(),
        )),
        _ => None,
    })
}

impl Topic<'_> {
    fn id(&self) -> String {
        let mut hash = Sha256::new();
        for part in [self.kind.table(), self.namespace, self.name] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part.as_bytes());
        }
        format!("{:x}", hash.finalize())
    }

    pub(crate) async fn owns_exclusively(
        &self,
        down: &mut MySqlConnection,
        feed: &str,
        partitions: i32,
    ) -> Result<bool> {
        let table = self.kind.table();
        let field = self.kind.namespace();
        let owner: Option<(String, i32)> = sqlx::query_as(&format!(
            "SELECT CAST(feed AS CHAR),partitions FROM tidb_cdc.{table} WHERE {field}=? AND topic=?",
        ))
        .bind(self.namespace)
        .bind(self.name)
        .fetch_optional(down)
        .await?;
        Ok(owner.is_some_and(|(owner, count)| owner == feed && count == partitions))
    }

    pub(crate) async fn claim(
        &self,
        down: &mut MySqlConnection,
        feed: &str,
        partitions: i32,
        scope: Option<&Scope>,
        format: Option<&str>,
    ) -> Result<Option<Member>> {
        let table = self.kind.table();
        let field = self.kind.namespace();
        let inserted = sqlx::query(&format!(
            "INSERT IGNORE INTO tidb_cdc.{table} VALUES (?,?,?,?)"
        ))
        .bind(self.namespace)
        .bind(self.name)
        .bind(feed)
        .bind(partitions)
        .execute(&mut *down)
        .await?
        .rows_affected()
            == 1;
        let (owner, count): (String, i32) = sqlx::query_as(&format!(
            "SELECT CAST(feed AS CHAR),partitions FROM tidb_cdc.{table} WHERE {field}=? AND topic=? FOR UPDATE",
        ))
        .bind(self.namespace)
        .bind(self.name)
        .fetch_one(&mut *down)
        .await?;
        let id = self.id();
        let marker = format!("@ticdc-rs-topic-{id}");
        if owner != feed && owner != marker {
            return Err(Fatal(format!(
                "{} topic {} already belongs to another feed",
                self.kind.label(),
                self.name
            ))
            .into());
        }
        if count != partitions {
            return Err(Fatal(format!(
                "{} topic {} changed partition count: {count}->{partitions}",
                self.kind.label(),
                self.name
            ))
            .into());
        }
        let token = if owner == marker {
            let format =
                format.context("this sink configuration cannot join a shared broker topic")?;
            let mut record = Record::locked(down, &id)
                .await?
                .context("shared broker topic record disappeared")?;
            let current = record.state.member_token(feed);
            let token = current
                .map(str::to_owned)
                .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
            let joined = current.is_none();
            record
                .state
                .admit(&record.owner, format, feed, &token, scope)?;
            if joined {
                record.save(down).await?;
            }
            Some(token)
        } else if let Some((scope, format)) = scope.zip(format).filter(|_| inserted) {
            let owner = Owner {
                version: 1,
                feed: feed.into(),
                dataset: id.clone(),
            };
            let state = State::new(&owner, format, scope, None);
            sqlx::query("INSERT INTO tidb_cdc.mq_topic_groups VALUES (?,?,?,?)")
                .bind(&id)
                .bind(feed)
                .bind(format)
                .bind(serde_json::to_string(&state)?)
                .execute(&mut *down)
                .await?;
            sqlx::query(&format!(
                "UPDATE tidb_cdc.{table} SET feed=? WHERE {field}=? AND topic=?"
            ))
            .bind(&marker)
            .bind(self.namespace)
            .bind(self.name)
            .execute(&mut *down)
            .await?;
            Some(id.clone())
        } else {
            None
        };
        Ok(token.map(|token| Member {
            id,
            feed: feed.into(),
            token,
        }))
    }

    async fn retire(&self, down: &mut MySqlConnection, feed: &str) -> Result<()> {
        let Some(mut record) = Record::locked(down, &self.id()).await? else {
            return Ok(());
        };
        if let Some(token) = record.state.member_token(feed).map(str::to_owned) {
            record.state.leave(feed, &token)?;
            record.save(down).await?;
        }
        Ok(())
    }
}

impl Member {
    pub(crate) async fn offer(&self, registry: &MySqlPool, delivered: u64) -> Result<u64> {
        let mut down = registry.acquire().await?;
        let mut tx = crate::sql_sink::begin_metadata(&mut down).await?;
        let mut record = Record::locked(&mut tx, &self.id)
            .await?
            .context("shared broker topic record disappeared")?;
        let prior = record.state.clone();
        let (watermark, reset) = record.state.offer(&self.feed, &self.token, delivered)?;
        ensure!(
            reset.is_none(),
            "shared broker topic contains a checkpoint reset"
        );
        if prior != record.state {
            record.save(&mut tx).await?;
        }
        tx.commit().await?;
        Ok(watermark)
    }
}

async fn bound_topic<'a>(
    down: &mut MySqlConnection,
    spec: &'a super::Spec,
    feed: &str,
) -> Result<Option<(Broker, String, &'a str)>> {
    Ok(match spec {
        super::Spec::Kafka(spec) => {
            let cluster: Option<String> =
                sqlx::query_scalar("SELECT cluster_id FROM tidb_cdc.kafka_feeds WHERE feed=?")
                    .bind(feed)
                    .fetch_optional(down)
                    .await?;
            cluster.map(|cluster| (Broker::Kafka, cluster, spec.topic.as_str()))
        }
        super::Spec::Pulsar(spec) => Some((
            Broker::Pulsar,
            crate::pulsar::Pulsar::broker_key(spec),
            spec.topic.as_str(),
        )),
        _ => None,
    })
}

pub(crate) async fn retire_feed(
    down: &mut MySqlConnection,
    spec: &super::Spec,
    feed: &str,
) -> Result<()> {
    // A surviving member can advance the same topic while a paused feed is
    // removed. Take a current, locking read just as Member::offer does.
    let mut tx = crate::sql_sink::begin_metadata(down).await?;
    if let Some((kind, namespace, name)) = bound_topic(&mut tx, spec, feed).await? {
        Topic {
            kind,
            namespace: &namespace,
            name,
        }
        .retire(&mut tx, feed)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub(crate) async fn reconcile_feed(
    down: &mut MySqlConnection,
    spec: &super::Spec,
    feed: &str,
    authority: &crate::presence::Authority,
    preserve_current_peers: bool,
    keep: impl Fn(&str, &str, &Scope) -> bool,
) -> Result<()> {
    authority.check().await?;
    let topic = match bound_topic(down, spec, feed).await? {
        Some(topic) => Some(topic),
        None => configured_topic(spec).await?,
    };
    let Some((kind, namespace, name)) = topic else {
        return Ok(());
    };
    let topic = Topic {
        kind,
        namespace: &namespace,
        name,
    };
    let mut tx = crate::sql_sink::begin_metadata(down).await?;
    if let Some(mut record) = Record::locked(&mut tx, &topic.id()).await? {
        let prior = record.state.clone();
        record.state.reconcile_reservations(
            &record.owner,
            feed,
            authority.coordinator_epoch,
            preserve_current_peers,
            keep,
        )?;
        if prior != record.state {
            record.save(&mut tx).await?;
        }
    }
    tx.commit().await?;
    authority.check().await
}

pub(crate) async fn has_member(
    down: &mut MySqlConnection,
    spec: &super::Spec,
    feed: &str,
) -> Result<bool> {
    let Some((kind, namespace, name)) = bound_topic(down, spec, feed).await? else {
        return Ok(false);
    };
    let topic = Topic {
        kind,
        namespace: &namespace,
        name,
    };
    Ok(Record::locked(down, &topic.id())
        .await?
        .is_some_and(|record| record.state.member_token(feed).is_some()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn native_kafka_reservation_finds_real_topic_peers_before_codec_registry_checks() {
        let uri = "kafka://127.0.0.1:9092/http_api?protocol=avro";
        let prepared = crate::replica_validation::prepare(
            &serde_json::json!({"sink_uri":uri,"replica_config":{"sink":{"kafka_config":{
                "glue_schema_registry_config":{"region":"us-west-1","registry_name":"ticdc-test"}
            }}}}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        // Glue is a supported writer backend; the reservation still identifies
        // topic peers before opening either schema registry or broker clients.
        assert!(super::super::Spec::native(uri, &prepared.replica).is_ok());
        assert!(!native_kafka_topic_peer(uri, &prepared.replica, []).unwrap());
        let kafka = |uri| super::super::Spec::parse(uri, vec![]).unwrap();
        let other_topic = kafka("kafka://127.0.0.1:9092/other");
        let other_broker = kafka("kafka://other:9092/http_api");
        let pulsar = super::super::Spec::parse("pulsar://127.0.0.1:6650/http_api", vec![]).unwrap();
        assert!(!native_kafka_topic_peer(uri, &prepared.replica, [other_topic, pulsar]).unwrap());
        // Kafka aliases still require the existing admission to compare real
        // broker cluster IDs; a raw endpoint difference must not bypass it.
        assert!(native_kafka_topic_peer(uri, &prepared.replica, [other_broker]).unwrap());
    }

    #[test]
    fn shared_kafka_client_identity_update_preserves_only_the_same_topic_format() {
        let before = super::super::Spec::native(
            "kafka://localhost/events?protocol=canal-json&enable-tidb-extension=true",
            &serde_json::json!({"sink":{}}),
        )
        .unwrap();
        let super::super::Spec::Kafka(mut after) = before.clone() else {
            panic!("wrong broker")
        };
        after.client_id = "updated-client".into();
        assert!(
            preserves_shared_kafka_binding(&before, &super::super::Spec::Kafka(after.clone()))
                .unwrap()
        );
        for change in 0..5 {
            let mut different = after.clone();
            match change {
                0 => different.brokers = "other:9092".into(),
                1 => different.topic = "other".into(),
                2 => different.partitions = Some(2),
                3 => different.canal.as_mut().unwrap().enable_tidb_extension = false,
                _ => {
                    different.column_selectors = Some(crate::column_selector::Spec {
                        case_sensitive: false,
                        rules: vec![crate::column_selector::Rule {
                            matcher: vec!["*.*".into()],
                            columns: vec!["id".into()],
                        }],
                    })
                }
            }
            assert!(
                !preserves_shared_kafka_binding(&before, &super::super::Spec::Kafka(different))
                    .unwrap(),
                "change {change}"
            );
        }
        let pulsar = super::super::Spec::parse("pulsar://localhost/events", vec![]).unwrap();
        assert!(!preserves_shared_kafka_binding(&pulsar, &pulsar).unwrap());
    }

    #[test]
    fn shared_debezium_requires_a_compatible_watermark_format() {
        let uri = "kafka://localhost/events?protocol=debezium";
        let config = serde_json::json!({"sink": {}});
        let spec = |options: &str| {
            super::super::Spec::native(&format!("{uri}{options}"), &config).unwrap()
        };
        assert!(shared_topic_format(&spec("&enable-tidb-extension=false"))
            .unwrap()
            .is_none());
        let a = spec("&enable-tidb-extension=true");
        assert!(shared_topic_format(&a).unwrap().is_some());
        assert!(preserves_shared_kafka_binding(
            &a,
            &spec("&enable-tidb-extension=true&read-timeout=5s")
        )
        .unwrap());
        let b = super::super::Spec::native(
            &format!("{uri}&enable-tidb-extension=true"),
            &serde_json::json!({"sink":{"debezium":{"include_start_ts":true}}}),
        )
        .unwrap();
        assert!(!preserves_shared_kafka_binding(&a, &b).unwrap());
    }

    #[test]
    fn shared_kafka_socket_timeouts_preserve_publication_and_persist_independently() {
        let uri = "kafka://localhost/events?protocol=open-protocol";
        let config = serde_json::json!({"sink": {}});
        let before = super::super::Spec::native(uri, &config).unwrap();
        let original = serde_json::to_value(&before).unwrap();
        let format = shared_topic_format(&before).unwrap();
        assert!(format.is_some());
        for parameter in ["dial-timeout", "read-timeout", "write-timeout"] {
            let after =
                super::super::Spec::native(&format!("{uri}&{parameter}=5s"), &config).unwrap();
            assert_eq!(shared_topic_format(&after).unwrap(), format, "{parameter}");
            assert!(preserves_shared_kafka_binding(&before, &after).unwrap());
            let persisted = serde_json::to_value(&after).unwrap();
            assert_ne!(
                persisted, original,
                "transport settings must remain persisted"
            );
            let restored: super::super::Spec = serde_json::from_value(persisted.clone()).unwrap();
            restored.validate().unwrap();
            assert_eq!(serde_json::to_value(&restored).unwrap(), persisted);
            let super::super::Spec::Kafka(mut different) = restored else {
                panic!("wrong sink kind");
            };
            let timeouts = different.timeouts.unwrap();
            assert_eq!(
                match parameter {
                    "dial-timeout" => timeouts.dial_timeout,
                    "read-timeout" => timeouts.read_timeout,
                    _ => timeouts.write_timeout,
                },
                5_000_000_000
            );
            different.max_batch_size += 1;
            assert!(
                !preserves_shared_kafka_binding(&before, &super::super::Spec::Kafka(different),)
                    .unwrap(),
                "encoder changes still require a publication transition"
            );
        }
    }

    #[test]
    fn shared_kafka_retry_budget_preserves_publication_and_survives_persistence() {
        let uri = "kafka://localhost/events?protocol=open-protocol";
        let config = serde_json::json!({"sink": {}});
        let before = super::super::Spec::native(uri, &config).unwrap();
        let original = serde_json::to_value(&before).unwrap();
        let format = shared_topic_format(&before).unwrap();
        assert!(format.is_some());
        for (raw, expected) in [("0", 0), ("1", 1), ("7", 7), ("-1", 5), ("", 0)] {
            let after =
                super::super::Spec::native(&format!("{uri}&max-retry={raw}"), &config).unwrap();
            assert!(preserves_shared_kafka_binding(&before, &after).unwrap());
            assert_eq!(shared_topic_format(&after).unwrap(), format);
            let persisted = serde_json::to_value(&after).unwrap();
            assert_ne!(persisted, original);
            let restored: super::super::Spec = serde_json::from_value(persisted.clone()).unwrap();
            restored.validate().unwrap();
            assert_eq!(serde_json::to_value(&restored).unwrap(), persisted);
            let super::super::Spec::Kafka(mut kafka) = restored else {
                panic!("wrong sink kind")
            };
            assert_eq!(kafka.max_retry, Some(expected));
            kafka.max_batch_size += 1;
            assert!(
                !preserves_shared_kafka_binding(&before, &super::super::Spec::Kafka(kafka))
                    .unwrap()
            );
        }
        let restored: super::super::Spec = serde_json::from_value(original).unwrap();
        let super::super::Spec::Kafka(mut kafka) = restored else {
            panic!("wrong sink kind")
        };
        assert_eq!(
            kafka.max_retry, None,
            "older persisted records keep their default budget"
        );
        kafka.max_retry = Some(i64::MAX as u64 + 1);
        assert!(
            kafka.validate().is_err(),
            "persisted budgets must fit the native signed integer"
        );
    }

    #[test]
    fn shared_kafka_required_acks_preserves_publication_and_survives_persistence() {
        let uri = "kafka://localhost/events?protocol=open-protocol";
        let config = serde_json::json!({"sink":{}});
        let before = super::super::Spec::native(uri, &config).unwrap();
        let format = shared_topic_format(&before).unwrap();
        assert!(format.is_some());
        for ack in [-1, 0, 1] {
            let after =
                super::super::Spec::native(&format!("{uri}&required-acks={ack}"), &config).unwrap();
            assert!(preserves_shared_kafka_binding(&before, &after).unwrap());
            assert_eq!(shared_topic_format(&after).unwrap(), format);
            let saved = serde_json::to_value(&after).unwrap();
            let restored: super::super::Spec = serde_json::from_value(saved.clone()).unwrap();
            restored.validate().unwrap();
            assert_eq!(serde_json::to_value(&restored).unwrap(), saved);
            let super::super::Spec::Kafka(mut kafka) = restored else {
                panic!("wrong sink kind")
            };
            assert_eq!(kafka.required_acks, Some(ack));
            kafka.max_batch_size += 1;
            assert!(
                !preserves_shared_kafka_binding(&before, &super::super::Spec::Kafka(kafka))
                    .unwrap()
            );
        }
    }

    const FAST: &str = "1:managed:controller:fast";
    const SLOW: &str = "1:managed:controller:slow";

    fn scope(schema: &str, start: u64) -> Scope {
        Scope::new(
            &crate::filter::Spec {
                rules: vec![format!("{schema}.*")],
                case_sensitive: false,
            },
            start,
        )
        .unwrap()
    }

    async fn member(
        topic: &Topic<'_>,
        registry: &MySqlPool,
        feed: &str,
        scope: Option<&Scope>,
    ) -> Result<Member> {
        let mut tx = registry.begin().await?;
        let member = topic
            .claim(&mut tx, feed, 3, scope, Some("wire"))
            .await?
            .context("topic did not record shared membership")?;
        tx.commit().await?;
        Ok(member)
    }

    async fn wait_for_topic_lock<T>(
        registry: &MySqlPool,
        connection: u64,
        pending: &tokio::task::JoinHandle<T>,
    ) -> Result<()> {
        use std::time::Duration;
        // Observe the actual owned SQL session waiting on the group row. A
        // plain optimistic transaction would read the old state and race at COMMIT.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            assert!(
                !pending.is_finished(),
                "topic update bypassed the locked row"
            );
            let sql: Option<Option<String>> =
                sqlx::query_scalar("SELECT INFO FROM INFORMATION_SCHEMA.PROCESSLIST WHERE ID=?")
                    .bind(connection)
                    .fetch_optional(registry)
                    .await?;
            if sql
                .flatten()
                .is_some_and(|sql| sql.contains("mq_topic_groups") && sql.contains("FOR UPDATE"))
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "topic update did not wait on its owned SELECT FOR UPDATE"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }

    async fn retire_during_offer(
        topic: &Topic<'_>,
        registry: &MySqlPool,
        url: &str,
        spec: super::super::Spec,
        fast: &Member,
    ) -> Result<()> {
        let mut retiring = crate::sql_sink::connect(url).await?;
        let (connection, mode): (u64, String) =
            sqlx::query_as("SELECT CONNECTION_ID(),@@SESSION.tidb_txn_mode")
                .fetch_one(&mut retiring)
                .await?;
        assert_eq!(mode, "optimistic");
        let mut down = registry.acquire().await?;
        let mut tx = crate::sql_sink::begin_metadata(&mut down).await?;
        let mut record = Record::locked(&mut tx, &topic.id()).await?.unwrap();
        record.state.offer(FAST, &fast.token, 100)?;
        record.save(&mut tx).await?;

        let pending = tokio::spawn(async move {
            retire_feed(&mut retiring, &spec, SLOW).await?;
            let mode: String = sqlx::query_scalar("SELECT @@SESSION.tidb_txn_mode")
                .fetch_one(&mut retiring)
                .await?;
            Ok::<_, anyhow::Error>(mode)
        });
        wait_for_topic_lock(registry, connection, &pending).await?;
        tx.commit().await?;
        let after = tokio::time::timeout(std::time::Duration::from_secs(5), pending).await???;
        assert_eq!(after, mode);
        let record = Record::locked(&mut down, &topic.id()).await?.unwrap();
        assert!(record.state.member_token(SLOW).is_none());
        let state = serde_json::to_value(record.state)?;
        assert_eq!(state["members"][FAST]["delivered"], 100);
        println!(
            "BROKER_CONCURRENT_RETIRE {} delivered=100 mode={mode}",
            topic.kind.label()
        );
        Ok(())
    }

    async fn concurrent_offer_observes_committed_admission(
        topic: &Topic<'_>,
        registry: &MySqlPool,
        url: &str,
    ) -> Result<()> {
        use std::time::Duration;
        let fast = member(topic, registry, FAST, Some(&scope("alpha", 10))).await?;
        let offers = crate::sql_session::registry_pool(url, "topic-concurrency", None).await?;
        let connection: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&offers)
            .await?;
        let mode: String = sqlx::query_scalar("SELECT @@SESSION.tidb_txn_mode")
            .fetch_one(&offers)
            .await?;
        assert_eq!(mode, "optimistic");
        assert_eq!(fast.offer(&offers, 40).await?, 40);

        let mut down = registry.acquire().await?;
        let mut tx = crate::sql_sink::begin_metadata(&mut down).await?;
        let mut record = Record::locked(&mut tx, &topic.id()).await?.unwrap();
        record.reserve(
            SLOW,
            &scope("beta", 41),
            "pending-slow",
            3,
            &BTreeMap::new(),
        )?;
        record.save(&mut tx).await?;
        let pending = tokio::spawn(async move {
            let result = fast.offer(&offers, 100).await;
            (offers, result)
        });
        wait_for_topic_lock(registry, connection, &pending).await?;
        tx.commit().await?;
        let (offers, offered) = tokio::time::timeout(Duration::from_secs(5), pending).await??;
        assert_eq!(
            offered?, 41,
            "pending admission must pin the shared watermark"
        );
        let mode: String = sqlx::query_scalar("SELECT @@SESSION.tidb_txn_mode")
            .fetch_one(&offers)
            .await?;
        assert_eq!(mode, "optimistic");
        let mut down = registry.acquire().await?;
        let record = Record::locked(&mut down, &topic.id()).await?.unwrap();
        let state = serde_json::to_value(record.state)?;
        assert_eq!(state["pending"][SLOW]["nonce"], "pending-slow");
        assert_eq!(state["members"][FAST]["delivered"], 100);
        assert_eq!(state["offered"], 41);
        println!(
            "BROKER_METADATA_CONCURRENCY {}",
            serde_json::json!({
                "broker":topic.kind.label(), "connection_id":connection,
                "session_mode_before":mode, "session_mode_after":mode,
                "offered":41, "pending_admission_preserved":true,
                "owned_select_for_update_observed":true
            })
        );
        offers.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a private TiDB endpoint in MQ_TOPIC_TEST_SQL"]
    async fn durable_topic_frontier_survives_reconnection_and_removal() -> Result<()> {
        let url = std::env::var("MQ_TOPIC_TEST_SQL")?;
        let options = sqlx::mysql::MySqlPoolOptions::new().max_connections(2);
        let registry = options.clone().connect(&url).await?;
        crate::worker::metadata(&mut *registry.acquire().await?).await?;
        let namespace = uuid::Uuid::new_v4().simple().to_string();
        let next_connection = options.connect(&url).await?;
        for kind in [Broker::Kafka, Broker::Pulsar] {
            concurrent_offer_observes_committed_admission(
                &Topic {
                    kind,
                    namespace: &namespace,
                    name: "concurrent",
                },
                &registry,
                &url,
            )
            .await?;
            let scheme = match kind {
                Broker::Kafka => {
                    sqlx::query("INSERT INTO tidb_cdc.kafka_feeds VALUES (?,?)")
                        .bind(SLOW)
                        .bind(&namespace)
                        .execute(&registry)
                        .await?;
                    "kafka"
                }
                Broker::Pulsar => "pulsar",
            };
            let spec = super::super::Spec::parse(
                &format!("{scheme}://localhost/shared-{namespace}"),
                vec![],
            )?;
            let (_, cluster, name) = bound_topic(&mut *registry.acquire().await?, &spec, SLOW)
                .await?
                .unwrap();
            let topic = Topic {
                kind,
                namespace: &cluster,
                name,
            };
            let fast = member(&topic, &registry, FAST, Some(&scope("alpha", 10))).await?;
            let beta = scope(
                match kind {
                    Broker::Kafka => "*",
                    Broker::Pulsar => "alpha",
                },
                12,
            );
            let mut tx = registry.begin().await?;
            let mut record = Record::locked(&mut tx, &topic.id()).await?.unwrap();
            record.reserve(SLOW, &beta, "create-slow", 3, &BTreeMap::new())?;
            record.save(&mut tx).await?;
            tx.commit().await?;
            assert_eq!(fast.offer(&registry, 40).await?, 12);
            let mut tx = next_connection.begin().await?;
            let mut record = Record::locked(&mut tx, &topic.id()).await?.unwrap();
            record.reconcile(
                FAST,
                4,
                &BTreeMap::from([(SLOW.into(), ("create-slow".into(), beta.clone()))]),
            )?;
            record.save(&mut tx).await?;
            tx.commit().await?;
            assert_eq!(fast.offer(&registry, 42).await?, 12);
            let slow = member(&topic, &registry, SLOW, Some(&beta)).await?;
            assert!(member(
                &topic,
                &registry,
                "1:managed:controller:late",
                Some(&scope("gamma", 11))
            )
            .await
            .err()
            .unwrap()
            .is::<crate::storage::StartBeforeWatermark>());

            let reopened = member(&topic, &next_connection, SLOW, None).await?;
            assert_eq!(reopened.token, slow.token);
            assert_eq!(reopened.offer(&next_connection, 25).await?, 25);
            assert_eq!(fast.offer(&registry, 42).await?, 25);

            retire_during_offer(&topic, &registry, &url, spec.clone(), &fast).await?;
            assert!(slow.offer(&registry, 70).await.is_err());
            assert_eq!(fast.offer(&registry, 100).await?, 100);
            if matches!(kind, Broker::Kafka) {
                sqlx::query("DELETE FROM tidb_cdc.kafka_feeds WHERE feed=? AND cluster_id=?")
                    .bind(SLOW)
                    .bind(&namespace)
                    .execute(&registry)
                    .await?;
            }
        }
        registry.close().await;
        next_connection.close().await;
        Ok(())
    }
}
