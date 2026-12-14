//! Read TiDB's transactional metadata at one TSO, independently of SQL schema
//! caches. Key layout: TiDB 8b857efa, pkg/meta and pkg/structure (Apache-2.0).
use crate::{codec, kvrpcpb, source::Pd, tikvpb::tikv_client::TikvClient};
use anyhow::{bail, ensure, Context, Result};
use std::{collections::BTreeMap, time::Duration};
use tonic::transport::Channel;

pub(crate) struct Snapshot {
    pd: Pd,
    pub ts: u64,
    codec: crate::keyspace::Codec,
    clients: BTreeMap<String, TikvClient<Channel>>,
    visibility: std::sync::Arc<crate::metadata_visibility::Cache>,
    record_client: Option<tikv_client::TransactionClient>,
}

pub(crate) fn hash_prefix(key: &[u8]) -> Vec<u8> {
    let mut prefix = vec![b'm'];
    prefix.extend(codec::comparable(key));
    prefix.extend(u64::from(b'h').to_be_bytes());
    prefix
}

fn prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut result = prefix.to_vec();
    while result.last() == Some(&255) {
        result.pop();
    }
    *result
        .last_mut()
        .expect("metadata prefixes have a finite end") += 1;
    result
}

impl Snapshot {
    pub async fn open(pd: Pd, requested: u64) -> Result<Self> {
        let codec = pd.codec();
        Self::with_codec(pd, requested, codec).await
    }

    pub(crate) async fn with_codec(
        pd: Pd,
        requested: u64,
        codec: crate::keyspace::Codec,
    ) -> Result<Self> {
        // A zero TSO is the empty pre-bootstrap snapshot, not "now". The v2
        // table API passes start_ts through, including future / MaxUint64
        // snapshots, which TiKV can read without a PD oracle upper-bound check.
        let ts = requested;
        let visibility = pd.open_metadata_visibility().await?;
        Ok(Self {
            pd,
            ts,
            codec,
            clients: BTreeMap::new(),
            visibility,
            record_client: None,
        })
    }

    /// The caller bounds the entire operation with a deadline. A Region change
    /// or a live transactional lock restarts this page without publishing rows.
    async fn page(&mut self, start: &[u8], end: &[u8]) -> Result<(Vec<kvrpcpb::KvPair>, Vec<u8>)> {
        self.page_inner(start, end, false).await
    }

    pub(crate) async fn record_page(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> Result<(Vec<kvrpcpb::KvPair>, Vec<u8>)> {
        ensure!(
            self.pd.codec() == self.codec,
            "snapshot record keyspace differs from source PD"
        );
        if self.codec.id().is_none() && !self.pd.tls.active() {
            return self.sdk_record_page(start, end).await;
        }
        self.page_inner(start, end, true).await
    }

    async fn sdk_record_page(
        &mut self,
        start: &[u8],
        end: &[u8],
    ) -> Result<(Vec<kvrpcpb::KvPair>, Vec<u8>)> {
        use tikv_client::TimestampExt;

        // Restrict each scan to one Region so a large table does not make the
        // SDK collect a page from every Region concurrently. Start from the
        // PD endpoint whose cluster identity has already been checked.
        let (region, _, _) = self.locate_page(start).await;
        let mut region_end = region.end_key.as_slice();
        let limit = if region_end.is_empty() {
            end.to_vec()
        } else {
            let key = codec::uncomparable(&mut region_end)?;
            ensure!(
                region_end.is_empty(),
                "trailing bytes in PD Region boundary"
            );
            key.min(end.to_vec())
        };
        ensure!(
            start < limit.as_slice(),
            "record snapshot Region did not advance"
        );
        if self.record_client.is_none() {
            let endpoint = self.pd.connections.verified_url().await?;
            let config = tikv_client::Config::default()
                .with_timeout(Duration::from_secs(5))
                .with_grpc_max_decoding_message_size(64 << 20);
            let client = tikv_client::TransactionClient::new_with_config(vec![endpoint], config)
                .await
                .context("connect TiKV snapshot client")?;
            self.record_client = Some(client);
        }
        let mut client = self.record_client.as_ref().unwrap().snapshot(
            tikv_client::Timestamp::from_version(self.ts),
            tikv_client::TransactionOptions::new_optimistic(),
        );
        let mut page_size = 128;
        loop {
            match client.scan(start.to_vec()..limit.clone(), page_size).await {
                Ok(rows) => {
                    self.visibility.check(self.ts)?;
                    let pairs = rows
                        .map(|tikv_client::KvPair(key, value)| kvrpcpb::KvPair {
                            key: key.into(),
                            value,
                            ..Default::default()
                        })
                        .collect::<Vec<_>>();
                    ensure!(
                        pairs
                            .iter()
                            .all(|pair| (start..limit.as_slice()).contains(&pair.key.as_slice()))
                            && pairs.windows(2).all(|window| window[0].key < window[1].key),
                        "TiKV snapshot returned out-of-range or unordered records"
                    );
                    return Ok((pairs, limit));
                }
                Err(error) if sdk_scan_too_large(&error) && page_size > 1 => {
                    page_size /= 2;
                }
                Err(error) => return Err(error).context("read TiKV record snapshot"),
            }
        }
    }

    async fn locate_page(
        &mut self,
        start: &[u8],
    ) -> (crate::metapb::Region, crate::metapb::Peer, String) {
        let encoded = codec::comparable(start);
        loop {
            match self.pd.locate(encoded.clone()).await {
                Ok(located) => return located,
                Err(error) => {
                    log::debug!("metadata region lookup retry: {error:#}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    async fn page_inner(
        &mut self,
        start: &[u8],
        end: &[u8],
        resolve_locks: bool,
    ) -> Result<(Vec<kvrpcpb::KvPair>, Vec<u8>)> {
        let (wire_start, wire_end) = self.codec.encode_range(start, end);
        let mut page_limit = 128;
        loop {
            let (region, peer, address) = self.locate_page(&wire_start).await;
            let mut region_end = region.end_key.as_slice();
            let wire_limit = if region_end.is_empty() {
                wire_end.to_vec()
            } else {
                let decoded = codec::uncomparable(&mut region_end)?;
                ensure!(
                    region_end.is_empty(),
                    "trailing bytes in PD Region boundary"
                );
                decoded.min(wire_end.to_vec())
            };
            ensure!(
                wire_start.as_ref() < wire_limit.as_slice(),
                "metadata Region did not advance"
            );
            if !self.clients.contains_key(&address) {
                let channel = self.pd.tls.channel(&self.pd.tls.uri(&address, "")).await;
                match channel {
                    Ok(channel) => {
                        self.clients.insert(
                            address.clone(),
                            TikvClient::new(channel).max_decoding_message_size(64 << 20),
                        );
                    }
                    Err(error) => {
                        log::debug!("metadata TiKV connection retry: {error}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                }
            }
            let request = kvrpcpb::ScanRequest {
                context: Some(kvrpcpb::Context {
                    region_id: region.id,
                    region_epoch: region.region_epoch,
                    peer: Some(peer),
                    not_fill_cache: true,
                    max_execution_duration_ms: 5000,
                    api_version: self.codec.api_version(),
                    keyspace_id: self.codec.id().unwrap_or(0),
                }),
                start_key: wire_start.to_vec(),
                end_key: wire_limit.clone(),
                limit: page_limit,
                version: self.ts,
            };
            let response = self
                .clients
                .get_mut(&address)
                .unwrap()
                .kv_scan(request)
                .await;
            let mut response = match response {
                Ok(response) => response.into_inner(),
                Err(error) => {
                    if resolve_locks && error.code() == tonic::Code::ResourceExhausted {
                        if page_limit > 1 {
                            page_limit /= 2;
                            continue;
                        }
                        return Err(error).context("snapshot record exceeds TiKV response limit");
                    }
                    self.clients.remove(&address);
                    log::debug!("metadata scan transport retry: {error}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            if let Some(error) = response.region_error {
                log::debug!("metadata scan Region retry: {error:?}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            // Native scanner checks cached visibility after a successful
            // Region response, before examining locks or publishing rows.
            self.visibility.check(self.ts)?;
            let errors = response
                .error
                .iter()
                .chain(response.pairs.iter().filter_map(|p| p.error.as_ref()));
            let mut locked = false;
            for error in errors {
                if error.locked.is_some() {
                    locked = true;
                } else {
                    bail!("metadata scan key error: {error:?}");
                }
            }
            if locked {
                if resolve_locks {
                    crate::source::locks::resolve(self.pd.clone(), region.id, self.ts).await?;
                    continue;
                }
                // Never bypass a lock or attempt an unqualified rollback. A
                // stalled transaction fails at the request deadline.
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            let mut previous: Option<&[u8]> = None;
            for pair in &response.pairs {
                ensure!(
                    pair.key.as_slice() >= wire_start.as_ref() && pair.key < wire_limit,
                    "TiKV returned metadata outside the requested range"
                );
                ensure!(
                    previous.is_none_or(|p| p < pair.key.as_slice()),
                    "TiKV returned unordered metadata"
                );
                previous = Some(&pair.key);
            }
            let limit = if self.codec.id().is_some() {
                for pair in &mut response.pairs {
                    pair.key = self.codec.decode_key(&pair.key)?.to_vec();
                }
                self.codec.decode_key(&wire_limit)?.to_vec()
            } else {
                wire_limit
            };
            return Ok((response.pairs, limit));
        }
    }

    pub async fn hash(&mut self, key: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let prefix = hash_prefix(key);
        let end = prefix_end(&prefix);
        let mut cursor = prefix.clone();
        let mut result = Vec::new();
        while cursor < end {
            let (pairs, limit) = self.page(&cursor, &end).await?;
            if let Some(last) = pairs.last() {
                cursor = last.key.clone();
                cursor.push(0); // TiKV's lexicographic Key::Next.
            } else {
                cursor = limit;
            }
            for pair in pairs {
                let mut suffix = pair
                    .key
                    .strip_prefix(prefix.as_slice())
                    .context("wrong metadata hash prefix")?;
                let field = codec::uncomparable(&mut suffix)?;
                ensure!(suffix.is_empty(), "trailing bytes in metadata hash field");
                result.push((field, pair.value));
            }
        }
        Ok(result)
    }
}

fn sdk_scan_too_large(error: &tikv_client::Error) -> bool {
    match error {
        tikv_client::Error::GrpcAPI(status) => {
            status.code() as i32 == tonic::Code::ResourceExhausted as i32
        }
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => errors.iter().any(sdk_scan_too_large),
        _ => false,
    }
}

#[cfg(test)]
#[path = "metadata/tests.rs"]
mod tests;
