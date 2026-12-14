//! Shared topic frontiers are committed before any resolved marker is sent.
use crate::ddl::Fatal;
use crate::storage::group::{Owner, Scope, State};
use anyhow::{ensure, Context, Result};
use sha2::{Digest, Sha256};
use sqlx::{MySqlConnection, MySqlPool};
use std::{collections::BTreeMap, sync::Arc};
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
    let candidate = super::Spec::Kafka(crate::kafka::Spec::parse_native(uri, replica)?);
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

    pub(crate) async fn retire(&self, down: &mut MySqlConnection, feed: &str) -> Result<()> {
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
    if let Some((kind, namespace, name)) = bound_topic(down, spec, feed).await? {
        Topic {
            kind,
            namespace: &namespace,
            name,
        }
        .retire(down, feed)
        .await?;
    }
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
            &record.owner, feed, authority.coordinator_epoch, preserve_current_peers, keep,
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
#[path = "topic_group/tests.rs"]
mod tests;
