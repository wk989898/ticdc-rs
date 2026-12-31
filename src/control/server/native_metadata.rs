//! Native configuration records and the Rust execution manifest share an etcd CAS.
use super::*;
use crate::presence::Record;
use std::sync::OnceLock;

pub(super) mod legacy;

#[derive(Deserialize)]
struct Node {
    #[serde(default)]
    json: String,
    kind: String,
    #[serde(default)]
    native_omit: bool,
    #[serde(default)]
    native_pointer: bool,
    native_zero: Option<Value>,
    zero: Option<Value>,
    #[serde(default)]
    pointer: bool,
    #[serde(default)]
    omit_empty: bool,
    #[serde(default)]
    empty_as_null: bool,
    #[serde(default)]
    fields: BTreeMap<String, Node>,
    element: Option<Box<Node>>,
}
#[derive(Deserialize)]
struct Contract {
    schema: Node,
    native_defaults: Value,
}
fn contract() -> &'static Contract {
    static CONTRACT: OnceLock<Contract> = OnceLock::new();
    CONTRACT.get_or_init(|| {
        serde_json::from_str(include_str!("native_metadata_schema.json"))
            .expect("embedded native ChangeFeedInfo configuration contract")
    })
}

impl Node {
    /// Read the native JSON tags into API tags. The final native round trip
    /// rejects fields that the API converter cannot preserve.
    fn read(&self, native: &Value) -> Result<Value> {
        if native.is_null() {
            return Ok(if self.native_pointer && self.pointer {
                Value::Null
            } else {
                self.zero
                    .clone()
                    .unwrap_or_else(|| match self.kind.as_str() {
                        "bool" => json!(false),
                        "string" => json!(""),
                        "slice" | "map" => Value::Null,
                        _ => json!(0),
                    })
            });
        }
        Ok(match self.kind.as_str() {
            "struct" => {
                ensure!(native.is_object(), "native configuration object is invalid");
                let mut result = self.zero.clone().unwrap_or_else(|| json!({}));
                for (name, field) in &self.fields {
                    // ToInternalReplicaConfig deliberately ignores SQLMode.
                    if field.json.is_empty() || name == "sql-mode" {
                        continue;
                    }
                    let value = field.read(&native[name])?;
                    let empty = value.is_null()
                        || !field.pointer
                            && (value == false
                                || value == 0
                                || value == ""
                                || value.as_array().is_some_and(Vec::is_empty));
                    if field.omit_empty && empty {
                        result.as_object_mut().unwrap().remove(&field.json);
                    } else {
                        result[&field.json] = value;
                    }
                }
                result
            }
            "slice" | "array" => {
                let values = native
                    .as_array()
                    .context("native configuration array is invalid")?;
                // ToAPIEventFilterRule allocates its three slices only when
                // nonempty. Other native slices retain their empty-array form.
                if self.empty_as_null && values.is_empty() {
                    Value::Null
                } else {
                    Value::Array(
                        values
                            .iter()
                            .map(|value| {
                                self.element
                                    .as_ref()
                                    .context("missing native array contract")?
                                    .read(value)
                            })
                            .collect::<Result<_>>()?,
                    )
                }
            }
            "map" => Value::Object(
                native
                    .as_object()
                    .context("native configuration map is invalid")?
                    .iter()
                    .map(|(key, value)| {
                        Ok((
                            key.clone(),
                            self.element
                                .as_ref()
                                .context("missing native map contract")?
                                .read(value)?,
                        ))
                    })
                    .collect::<Result<_>>()?,
            ),
            _ => native.clone(),
        })
    }

    fn project(&self, api: &Value, baseline: &Value) -> Result<Value> {
        if api.is_null() {
            return Ok(Value::Null);
        }
        Ok(match self.kind.as_str() {
            "struct" => {
                let mut result = if baseline.is_object() {
                    baseline.clone()
                } else {
                    self.native_zero.clone().unwrap_or_else(|| json!({}))
                };
                for (name, field) in &self.fields {
                    if field.json.is_empty() {
                        continue;
                    }
                    if let Some(value) = api.get(&field.json) {
                        let projected = field.project(value, &result[name])?;
                        let empty = projected.is_null()
                            || !field.native_pointer
                                && (projected == false
                                    || projected == 0
                                    || projected == ""
                                    || projected.as_array().is_some_and(Vec::is_empty)
                                    || projected
                                        .as_object()
                                        .is_some_and(serde_json::Map::is_empty));
                        if field.native_omit && empty {
                            result.as_object_mut().unwrap().remove(name);
                        } else {
                            result[name] = projected;
                        }
                    }
                }
                result
            }
            "slice" | "array" => Value::Array(
                api.as_array()
                    .context("native configuration array is invalid")?
                    .iter()
                    .map(|value| {
                        self.element
                            .as_ref()
                            .context("missing native array contract")?
                            .project(value, &Value::Null)
                    })
                    .collect::<Result<_>>()?,
            ),
            "map" => {
                let node = self
                    .element
                    .as_ref()
                    .context("missing native map contract")?;
                Value::Object(
                    api.as_object()
                        .context("native configuration map is invalid")?
                        .iter()
                        .map(|(key, value)| Ok((key.clone(), node.project(value, &Value::Null)?)))
                        .collect::<Result<_>>()?,
                )
            }
            _ => api.clone(),
        })
    }
}

pub(super) fn entry_key(cluster: &str, entry: &Entry) -> Vec<u8> {
    keyspace_key(cluster, entry.keyspace_name(), &entry.id)
}

pub(super) fn keyspace_key(cluster: &str, keyspace: &str, id: &str) -> Vec<u8> {
    format!("/tidb/cdc/{cluster}/{keyspace}/changefeed/info/{id}").into_bytes()
}
#[cfg(test)]
pub(super) fn key(cluster: &str, id: &str) -> Vec<u8> {
    keyspace_key(cluster, "default", id)
}

pub(super) fn info(entry: &Entry, upstream: u64) -> Result<Option<Value>> {
    let Some(feed) = &entry.native else {
        return Ok(None);
    };
    let contract = contract();
    Ok(Some(json!({
        "id":{"id":feed.gid,"display":{"name":entry.id,"keyspace":entry.keyspace_name(),"namespace":entry.keyspace_name()}},
        "upstream-id":upstream,"sink-uri":feed.sink_uri,"create-time":feed.created_at,
        "start-ts":entry.start_ts.unwrap_or(0),"target-ts":entry.target_ts,
        "admin-job-type":0,"sort-engine":"","sort-dir":"","upstream-info":null,
        "config":contract.schema.project(&feed.replica,&contract.native_defaults)?,
        "state":if entry.state=="removing" {"removed"} else {&entry.state},
        "error":entry.last_error,"warning":null,"creator-version":feed.creator_version.as_deref().unwrap_or(crate::native_create::VERSION),
        "epoch":feed.epoch.unwrap_or(0),"keyspace-id":entry.keyspace_id()
    })))
}

/// The record's operational state can lag an in-progress drain. Configuration
/// edits must be consumed explicitly before changing execution or publishing a
/// new native record; they must never disappear in an unrelated state update.
fn configuration(mut value: Value) -> Value {
    if let Some(object) = value.as_object_mut() {
        for field in ["state", "error", "warning", "admin-job-type"] {
            object.remove(field);
        }
    }
    value
}

fn decode(record: &Record, expected: &Value) -> Result<Value> {
    let raw = record
        .value
        .as_ref()
        .context("native changefeed configuration is missing")?;
    let mut persisted: Value =
        serde_json::from_slice(raw).context("invalid native ChangeFeedInfo JSON")?;
    ensure!(
        persisted.is_object(),
        "native ChangeFeedInfo must be a JSON object"
    );
    // Historical metadata may omit the embedded ID. As in the upstream backend,
    // the lookup key supplies it; an explicitly different ID is rejected.
    if persisted.get("id").is_none() {
        persisted["id"] = expected["id"].clone();
    } else if persisted["id"]["display"]["namespace"] == "default"
        && persisted["id"]["display"]["keyspace"] == expected["id"]["display"]["keyspace"]
        && expected["id"]["display"]["keyspace"].is_string()
    {
        // Older Rust writers emitted the Classic alias in a scoped record.
        // Like Go's ChangeFeedDisplayName, prefer the explicit keyspace.
        persisted["id"]["display"]["namespace"] = expected["id"]["display"]["keyspace"].clone();
    }
    Ok(persisted)
}

pub(super) fn sink(record: &Record, expected: &Value) -> Result<String> {
    let mut persisted = decode(record, expected)?;
    let uri = persisted["sink-uri"]
        .as_str()
        .context("native sink-uri must be a string")?
        .to_owned();
    persisted["sink-uri"] = expected["sink-uri"].clone();
    ensure!(configuration(persisted)==configuration(expected.clone()), "[CDC:ErrRustUnsupportedFeature]external native metadata changes beyond sink-uri are not implemented");
    Ok(uri)
}

/// A persisted edit is a complete native configuration, not an API merge patch.
/// Refuse any edit that would lose native-only fields or change feed identity.
pub(super) fn edits(record: &Record, expected: &Value) -> Result<Option<Value>> {
    let mut persisted = decode(record, expected)?;
    let uri = persisted["sink-uri"]
        .as_str()
        .context("native sink-uri must be a string")?
        .to_owned();
    let config_changed = persisted["config"] != expected["config"];
    let mut request = json!({"sink_uri":uri});
    if config_changed {
        ensure!(
            persisted["config"].is_object(),
            "native config must be a JSON object"
        );
        request["replica_config"] = contract().schema.read(&persisted["config"])?;
    }
    let bound = crate::config_binding::bind_update(&serde_json::to_vec(&request)?)?;
    if config_changed {
        let normalized = crate::replica_validation::normalize(&bound)?;
        ensure!(
            contract().schema.project(&normalized, &contract().native_defaults)? == persisted["config"],
            "[CDC:ErrRustUnsupportedFeature]native configuration cannot be represented without losing fields or defaults"
        );
    }
    let changed = config_changed || persisted["sink-uri"] != expected["sink-uri"];
    persisted["sink-uri"] = expected["sink-uri"].clone();
    persisted["config"] = expected["config"].clone();
    ensure!(
        configuration(persisted) == configuration(expected.clone()),
        "[CDC:ErrRustUnsupportedFeature]external native metadata changes beyond sink-uri and config are not implemented"
    );
    Ok(changed.then_some(bound))
}

impl Manager {
    pub(super) async fn native_record(&mut self, id: &str) -> Result<Option<Record>> {
        if self
            .manifest
            .feeds
            .get(id)
            .is_none_or(|entry| entry.native.is_none())
        {
            return Ok(None);
        }
        let Some(shared) = &self.shared else {
            return Ok(None);
        };
        let record = shared
            .read_record(entry_key(
                &self.manifest.binding.cdc_cluster_id,
                &self.manifest.feeds[id],
            ))
            .await?;
        self.native_records.insert(id.to_owned(), record.clone());
        Ok(Some(record))
    }

    pub(super) async fn native_changes(
        &mut self,
        next: &Manifest,
    ) -> Result<Vec<(String, Record, Option<Vec<u8>>)>> {
        if self.shared.is_none() {
            return Ok(vec![]);
        }
        let ids = self
            .manifest
            .feeds
            .keys()
            .chain(next.feeds.keys())
            .cloned()
            .collect::<BTreeSet<_>>();
        let mut changes = Vec::new();
        for id in ids {
            let before = self
                .manifest
                .feeds
                .get(&id)
                .map(|entry| info(entry, self.manifest.binding.cluster_id))
                .transpose()?
                .flatten();
            let after = next
                .feeds
                .get(&id)
                .map(|entry| info(entry, next.binding.cluster_id))
                .transpose()?
                .flatten();
            if before.is_none() && after.is_none() {
                continue;
            }
            let record = if let Some(record) = self.native_records.get(&id) {
                record.clone()
            } else {
                let Some(shared) = &self.shared else {
                    continue;
                };
                let record = shared
                    .read_record(entry_key(
                        &next.binding.cdc_cluster_id,
                        next.feeds
                            .get(&id)
                            .or_else(|| self.manifest.feeds.get(&id))
                            .context("missing native feed identity")?,
                    ))
                    .await?;
                ensure!(
                    before.is_some() || record.value.is_none(),
                    "native changefeed ID already exists in etcd"
                );
                if before.is_some() {
                    self.native_records.insert(id.clone(), record.clone());
                }
                record
            };
            if before == after && record.value.is_some() {
                continue;
            }
            if let (Some(_), Some(before), Some(after)) = (&record.value, &before, &after) {
                let persisted = decode(&record, before)?;
                ensure!(
                    configuration(persisted.clone()) == configuration(before.clone())
                        || configuration(persisted) == configuration(after.clone()),
                    "external native configuration changed before manifest commit"
                );
            }
            changes.push((
                id,
                record,
                after.map(|value| serde_json::to_vec(&value)).transpose()?,
            ));
        }
        Ok(changes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persisted_native_info_matches_reference_config_and_project_version() {
        let samples: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/native-metadata.json"))
                .unwrap();
        for sample in samples.as_array().unwrap() {
            let entry:Entry=serde_json::from_value(json!({
                "id":"contract","native":{"sink_uri":"mysql://root@127.0.0.1:3306/","downstream":null,"replica":sample["api"],"created_at":"2026-11-03T00:00:00Z","gid":{"low":9,"high":10}},
                "table":"","snapshot":false,"start_ts":1234,"target_ts":5678,"batch_size":256,"state":"stopped","error":null
            })).unwrap();
            let mut expected = sample["info"].clone();
            expected["creator-version"] = json!(crate::native_create::VERSION);
            assert_eq!(info(&entry, 42).unwrap().unwrap(), expected);
        }
    }

    fn record(value: &Value) -> Record {
        Record {
            key: key("cluster", "contract"),
            revision: 7,
            value: Some(serde_json::to_vec(value).unwrap()),
        }
    }

    #[test]
    fn scoped_metadata_accepts_only_the_legacy_default_alias() {
        let expected = json!({"id":{"display":{"name":"job","keyspace":"app","namespace":"app"},
            "id":{"high":3,"low":4}},"sink-uri":"mysql://target","keyspace-id":9});
        let mut old = expected.clone();
        old["id"]["display"]["namespace"] = json!("default");
        assert_eq!(sink(&record(&old), &expected).unwrap(), "mysql://target");
        for (path, value) in [
            ("/id/display/namespace", json!("other")),
            ("/id/display/keyspace", json!("other")),
            ("/id/id/low", json!(5)),
            ("/keyspace-id", json!(10)),
        ] {
            let mut changed = old.clone();
            *changed.pointer_mut(path).unwrap() = value;
            assert!(sink(&record(&changed), &expected).is_err());
        }
    }

    #[test]
    fn imported_config_matches_api_representation() {
        let samples: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/native-config-import.json"
        ))
        .unwrap();
        for sample in samples.as_array().unwrap() {
            assert_eq!(
                contract().schema.read(&sample["native"]).unwrap(),
                sample["api"],
                "{}",
                sample["name"]
            );
        }
    }

    #[test]
    fn native_config_import_preserves_zero_values_and_accepts_nested_edits() {
        let samples: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/native-metadata.json"))
                .unwrap();
        let expected = &samples[0]["info"];
        assert!(edits(&record(expected), expected).unwrap().is_none());
        let mut value = expected.clone();
        value["config"]["memory-quota"] = json!(2147483648u64);
        value["config"]["case-sensitive"] = json!(true);
        value["config"]["sink"]["mysql-config"] = json!({
            "worker-count": 0, "enable-batch-dml": false
        });
        let bound = edits(&record(&value), expected).unwrap().unwrap();
        assert_eq!(bound["replica_config"]["memory_quota"], 2147483648u64);
        assert_eq!(bound["replica_config"]["case_sensitive"], true);
        assert_eq!(
            bound["replica_config"]["sink"]["mysql_config"]["worker_count"],
            0
        );
        assert_eq!(
            bound["replica_config"]["sink"]["mysql_config"]["enable_batch_dml"],
            false
        );
        let normalized = crate::replica_validation::normalize(&bound).unwrap();
        assert_eq!(
            contract()
                .schema
                .project(&normalized, &contract().native_defaults)
                .unwrap(),
            value["config"]
        );
        value["sink-uri"] = json!("mysql://other/");
        value.as_object_mut().unwrap().remove("id");
        value["state"] = json!("normal");
        assert_eq!(
            edits(&record(&value), expected).unwrap().unwrap()["sink_uri"],
            "mysql://other/"
        );
    }

    #[test]
    fn native_config_import_rejects_lossy_fields_types_and_identity_edits() {
        let samples: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/native-metadata.json"))
                .unwrap();
        let expected = &samples[0]["info"];
        for (path, replacement) in [
            ("/config/unknown-field", json!(1)),
            ("/config/sql-mode", json!("STRICT_ALL_TABLES")),
            (
                "/config/sink/integrity",
                json!({"integrity-check-level":"correctness"}),
            ),
            ("/config/memory-quota", json!(-1)),
            ("/config/case-sensitive", json!("true")),
            ("/config/filter", json!([])),
            ("/config", Value::Null),
            ("/upstream-id", json!(99)),
            ("/target-ts", json!(99)),
            ("/id", json!("wrong")),
        ] {
            let mut value = expected.clone();
            if path == "/config/unknown-field" {
                value["config"]["unknown-field"] = replacement;
            } else {
                *value.pointer_mut(path).unwrap() = replacement;
            }
            assert!(edits(&record(&value), expected).is_err(), "{path}");
        }
        // Removing a default cannot silently reintroduce it through API defaults.
        let mut value = expected.clone();
        value["config"]
            .as_object_mut()
            .unwrap()
            .remove("memory-quota");
        assert!(edits(&record(&value), expected).is_err());
        value = expected.clone();
        value["config"]["sink"]["csv"] = Value::Null;
        assert!(edits(&record(&value), expected).is_err());
    }

    #[test]
    fn external_sink_edits_preserve_identity_and_do_not_discard_other_changes() {
        let expected = json!({"id":{"display":{"name":"feed"}},"upstream-id":42,"sink-uri":"mysql://target/","config":{"memory-quota":8},"state":"stopped"});
        let mut value = expected.clone();
        value["sink-uri"] = json!("mysql://source/");
        let record = |value: &Value| Record {
            key: key("cluster", "feed"),
            revision: 7,
            value: Some(serde_json::to_vec(value).unwrap()),
        };
        assert_eq!(sink(&record(&value), &expected).unwrap(), "mysql://source/");
        value.as_object_mut().unwrap().remove("id");
        assert_eq!(sink(&record(&value), &expected).unwrap(), "mysql://source/");
        value["upstream-id"] = json!(99);
        assert!(sink(&record(&value), &expected).is_err());
        value = expected.clone();
        value["config"]["memory-quota"] = json!(16);
        assert!(sink(&record(&value), &expected).is_err());
        value = expected.clone();
        value["id"] = json!("wrong");
        assert!(sink(&record(&value), &expected).is_err());
        for malformed in [
            Value::Null,
            json!([]),
            json!(["unexpected"]),
            json!(true),
            json!(42),
            json!("invalid"),
        ] {
            assert!(sink(&record(&malformed), &expected).is_err(), "{malformed}");
        }
    }
}
