use super::*;
use crate::worker::Config;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

pub(in crate::redo) async fn inventory(authority: &Authority) -> Result<BTreeMap<String, Value>> {
    let client = actors::client(&authority.tls)?;
    let mut result = BTreeMap::new();
    for (capture, address) in authority.captures().await? {
        let reply = crate::messaging::command_small(
            client
                .get(authority.tls.uri(&address, "/api/rust/redo/dispatchers"))
                .timeout(Duration::from_secs(4)),
            authority,
            &capture,
            "redo/topology/list",
        )
        .await?;
        ensure!(
            reply.status().is_success(),
            "redo topology inventory unavailable"
        );
        let value: Value = reply.json()?;
        ensure!(
            value["capture_id"] == capture,
            "foreign redo topology inventory"
        );
        result.insert(capture, value);
    }
    Ok(result)
}
fn parents(
    namespace: &str,
    operation: &Operation,
    replicas: &[Replica],
    inventory: &BTreeMap<String, Value>,
) -> Result<Vec<Parent>> {
    replicas
        .iter()
        .map(|replica| {
            let actor = inventory
                .get(&replica.capture)
                .and_then(|v| v["items"].as_array())
                .into_iter()
                .flatten()
                .find(|actor| {
                    actor["kind"] == "writer"
                        && actor["namespace"] == namespace
                        && actor["shape"]["table"] == operation.table
                        && actor["shape"]["replica"] == replica.id
                        && actor["shape"]["span"] == json!(replica.span)
                        && actor["state"] == "ready"
                })
                .ok_or(MergeParentsInitializing)?;
            Ok(Parent {
                replica: replica.clone(),
                instance: actor["instance"]
                    .as_u64()
                    .filter(|n| *n > 0)
                    .context("redo parent instance absent")?,
            })
        })
        .collect()
}
pub(super) async fn merge_ready(
    authority: &Authority,
    namespace: &str,
    operation: &Operation,
) -> Result<BTreeMap<String, Vec<Parent>>> {
    if operation.kind != "merge" {
        return Ok(BTreeMap::new());
    }
    let observed = inventory(authority).await?;
    let mut admitted = BTreeMap::new();
    for (child, selected) in operation.children()? {
        admitted.insert(
            child.id,
            parents(namespace, operation, &selected, &observed)?,
        );
    }
    authority.check().await?;
    Ok(admitted)
}

async fn bind_writers(
    authority: &Authority,
    meta: &Meta,
    plan: &Plan,
    revision: u64,
) -> Result<BTreeMap<String, u64>> {
    let client = actors::client(&authority.tls)?;
    let mut result = BTreeMap::new();
    for (work, assigned) in
        actors::bind_writer_layout(authority, meta, plan, revision, &client, true).await?
    {
        result.insert(work.role()?, assigned);
    }
    let capture = actors::maintainer(authority, meta, authority.epoch).await?;
    let trigger = actors::Work::new(
        authority,
        meta,
        &capture,
        Shape {
            table: 0,
            replica: "trigger".into(),
            span: None,
        },
        revision,
        "",
        actors::Kind::Writer,
    )
    .await?;
    result.insert(
        trigger.role()?,
        actors::assign_with_client(authority, &trigger, &client).await?,
    );
    Ok(result)
}
async fn send(authority: &Authority, mut command: Command) -> Result<Value> {
    let key = command.key()?;
    let saved = authority.assignment(&key).await?;
    if let Some((bytes, _)) = &saved {
        let previous: Command = serde_json::from_slice(bytes)?;
        command.origin_parent = previous.origin_parent;
        // A completed queue has no current item. A pause may instead have
        // destroyed it and created a fresh incarnation of the same range.
        if command.instance == 0 {
            command.instance = previous.instance;
        }
        if command.action == Action::Merge {
            command.parents = previous.parents;
        }
    }
    let proof = command.proof(authority).await?;
    let bytes = serde_json::to_vec(&command)?;
    let revision = match saved {
        Some((previous, revision)) if previous == bytes => revision,
        _ => {
            proof
                .assign(&key, bytes, &command.work.capture)
                .await?
                .epoch
        }
    };
    let envelope = Envelope { key, revision };
    let reply = crate::messaging::command_small(
        actors::client(&authority.tls)?
            .post(authority.tls.uri(&command.work.address, PATH))
            .timeout(Duration::from_secs(4))
            .json(&envelope),
        &proof,
        &command.work.capture,
        "redo/topology",
    )
    .await?;
    ensure!(
        reply.status().is_success(),
        "redo topology admission rejected: {}",
        reply.text()
    );
    let value: Value = reply.json()?;
    ensure!(
        value["role"] == command.work.role()?
            && value["revision"] == revision
            && value["operation"] == command.operation,
        "foreign redo topology acknowledgement"
    );
    Ok(value)
}

pub(crate) async fn advance(
    config: &Config,
    location: &super::super::Location,
    owner: &str,
    report: &Arc<Mutex<Value>>,
) -> Result<()> {
    let Some(authority) = &config.authority else {
        return Ok(());
    };
    let Some(meta) = super::super::managed::meta(location, owner).await? else {
        return Ok(());
    };
    let namespace = feed(&meta)?;
    let (pending, pending_revision) = load(authority, &namespace).await?;
    if pending.operations.is_empty() {
        return Ok(());
    }
    ensure!(pending.owner == owner, "foreign pending redo owner");
    let (plan, revision) = Plan::load(authority, &namespace).await?;
    let captures = authority.captures().await?;
    let mut repaired = pending.clone();
    for operation in repaired.operations.values_mut() {
        if let Some(layout) = &mut operation.after {
            for replica in &mut layout.spans {
                if !captures
                    .iter()
                    .any(|(capture, _)| capture == &replica.capture)
                {
                    replica.capture = captures
                        .first()
                        .context("redo topology has no live capture")?
                        .0
                        .clone();
                }
            }
        }
    }
    if serde_json::to_vec(&repaired)? != serde_json::to_vec(&pending)? {
        let Some(admission) = authority.try_admit(&layout::key(&namespace)).await? else {
            return Ok(());
        };
        admission
            .authority
            .bind_assignments(&[
                (key(&namespace), pending_revision),
                (layout::key(&namespace), revision),
            ])
            .await?
            .assign(
                &key(&namespace),
                serde_json::to_vec(&repaired)?,
                &authority.capture_id,
            )
            .await?;
        return Ok(());
    }
    let assigned = bind_writers(authority, &meta, &plan, revision).await?;
    let observed = inventory(authority).await?;
    let captures = authority.captures().await?;
    let mut closed = true;
    let mut controls = Vec::new();
    for operation in pending.operations.values() {
        ensure!(
            plan.tables.get(&operation.table) == operation.before.as_ref(),
            "active redo topology changed while pending"
        );
        for (child, replicas) in operation.children()? {
            let capture = if captures
                .iter()
                .any(|(capture, _)| capture == &child.capture)
            {
                child.capture.as_str()
            } else {
                captures
                    .first()
                    .context("redo topology has no live capture")?
                    .0
                    .as_str()
            };
            let work = actors::Work::new(
                authority,
                &meta,
                capture,
                Shape {
                    table: operation.table,
                    replica: child.id,
                    span: Some(child.span),
                },
                revision,
                "",
                actors::Kind::Writer,
            )
            .await?;
            // The accepted intent already owns the actual parent witnesses.
            // Losing an origin before this first command must not require a
            // second inventory of physical queues that no longer exist.
            let mut command = Command {
                work,
                action: Action::Merge,
                operation: operation.id.clone(),
                origin_parent: authority.epoch,
                pending_revision,
                actor_revision: 0,
                instance: 0,
                retirement: None,
                parents: Vec::new(),
            };
            if let Some((bytes, _)) = authority.assignment(&command.key()?).await? {
                command.parents = serde_json::from_slice::<Command>(&bytes)?.parents;
            } else if let Some(admitted) =
                operation.admitted_parents(&command.work.shape.replica)?
            {
                command.parents = admitted.to_vec();
            } else {
                command.parents = parents(&namespace, operation, &replicas, &observed)?;
            }
            let reply = send(authority, command).await?;
            ensure!(
                reply["state"] == "preparing" && reply["instance"].as_u64().is_some_and(|v| v > 0),
                "redo merge replacement is not prepared"
            );
            controls.push(reply);
        }
        for replica in operation.retiring() {
            if !captures
                .iter()
                .any(|(capture, _)| capture == &replica.capture)
            {
                continue;
            }
            let work = actors::Work::new(
                authority,
                &meta,
                &replica.capture,
                Shape {
                    table: operation.table,
                    replica: replica.id,
                    span: Some(replica.span),
                },
                revision,
                "",
                actors::Kind::Writer,
            )
            .await?;
            let role = work.role()?;
            let instance = observed
                .get(&work.capture)
                .and_then(|v| v["items"].as_array())
                .into_iter()
                .flatten()
                .find(|a| a["role"] == role)
                .and_then(|a| a["instance"].as_u64())
                .unwrap_or(0);
            let command = Command {
                work,
                action: Action::Close,
                operation: operation.id.clone(),
                origin_parent: authority.epoch,
                pending_revision,
                actor_revision: *assigned
                    .get(&role)
                    .context("redo close assignment missing")?,
                instance,
                retirement: None,
                parents: Vec::new(),
            };
            let reply = send(authority, command).await?;
            closed &= reply["state"] == "closed";
            controls.push(reply);
        }
    }
    report.lock().unwrap()["redo_topology"] = json!({"parent":authority.epoch,"pending_revision":pending_revision,"operations":pending.operations.len(),"controls":controls,"drained":closed});
    if !closed {
        return Ok(());
    }
    let Some(admission) = authority.try_admit(&layout::key(&namespace)).await? else {
        return Ok(());
    };
    let (mut next, actual) = Plan::load(&admission.authority, &namespace).await?;
    ensure!(
        actual == revision,
        "redo topology active layout changed before commit"
    );
    for operation in pending.operations.values() {
        if let Some(layout) = &operation.after {
            let mut layout = layout.clone();
            for replica in &mut layout.spans {
                if !captures
                    .iter()
                    .any(|(capture, _)| capture == &replica.capture)
                {
                    replica.capture = captures
                        .first()
                        .context("redo topology has no live capture")?
                        .0
                        .clone();
                }
            }
            next.tables.insert(operation.table, layout);
        } else {
            next.tables.remove(&operation.table);
        }
    }
    let saved = authority.assignment(&results_key(&namespace)).await?;
    let mut results: BTreeMap<i64, String> = saved
        .as_ref()
        .map(|(bytes, _)| serde_json::from_slice(bytes))
        .transpose()?
        .unwrap_or_default();
    results.extend(
        pending
            .operations
            .values()
            .map(|op| (op.table, op.id.clone())),
    );
    let bound = admission
        .authority
        .bind_assignments(&[
            (parent(&meta)?.into(), authority.epoch),
            (layout::key(&namespace), revision),
            (key(&namespace), pending_revision),
            (results_key(&namespace), saved.map_or(0, |(_, r)| r)),
        ])
        .await?;
    Authority::assign_many(
        &[
            (bound.clone(), layout::key(&namespace), next.encoded()?),
            (
                bound.clone(),
                key(&namespace),
                serde_json::to_vec(&Pending::default())?,
            ),
            (
                bound,
                results_key(&namespace),
                serde_json::to_vec(&results)?,
            ),
        ],
        &authority.capture_id,
    )
    .await?;
    log::info!(
        "redo topology queues drained feed={namespace} parent={} operations={}",
        authority.epoch,
        pending.operations.len()
    );
    Ok(())
}

pub(crate) async fn bootstrap(
    config: &Config,
    location: &super::super::Location,
    owner: &str,
    report: &Arc<Mutex<Value>>,
) -> Result<()> {
    let Some(authority) = &config.authority else {
        return Ok(());
    };
    let Some(meta) = super::super::managed::meta(location, owner).await? else {
        return Ok(());
    };
    let namespace = feed(&meta)?;
    let (plan, revision) = Plan::load(authority, &namespace).await?;
    bind_writers(authority, &meta, &plan, revision).await?;
    advance(config, location, owner, report).await?;
    let responses = inventory(authority).await?;
    authority.check().await?;
    report.lock().unwrap()["redo_bootstrap"] = json!({"complete":true,"parent":authority.epoch,"layout_revision":revision,"responses":responses});
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redo_merge_admission_waits_for_both_real_parent_instances() {
        let replicas = [0_u8, 10].map(|start| Replica {
            id: format!("parent-{start}"),
            capture: "capture".into(),
            span: crate::source::Span {
                table_id: 42,
                start: vec![start],
                end: vec![start + 10],
            },
        });
        let operation = Operation {
            id: "merge".into(),
            table: 42,
            kind: "merge".into(),
            before: Some(Layout {
                physical: vec![42],
                spans: replicas.to_vec(),
            }),
            after: Some(Layout {
                physical: vec![42],
                spans: vec![Replica {
                    id: "child".into(),
                    capture: "capture".into(),
                    span: crate::source::Span {
                        table_id: 42,
                        start: vec![0],
                        end: vec![20],
                    },
                }],
            }),
            parents: BTreeMap::new(),
        };
        operation.children().unwrap();
        let items = replicas
            .iter()
            .enumerate()
            .map(|(index, replica)| {
                json!({
                    "kind":"writer", "namespace":"feed", "state":"ready",
                    "shape":{"table":42,"replica":replica.id,"span":replica.span},
                    "instance":index + 11
                })
            })
            .collect::<Vec<_>>();
        let mut observed = BTreeMap::from([("capture".into(), json!({"items":items}))]);
        observed.get_mut("capture").unwrap()["items"][1]["state"] = json!("creating");
        let error = parents("feed", &operation, &replicas, &observed).unwrap_err();
        assert!(error.is::<MergeParentsInitializing>());
        observed.get_mut("capture").unwrap()["items"][1]["state"] = json!("ready");
        let admitted = parents("feed", &operation, &replicas, &observed).unwrap();
        assert_eq!(
            admitted.iter().map(|p| p.instance).collect::<Vec<_>>(),
            vec![11, 12]
        );
        assert_eq!(
            admitted.iter().map(|p| &p.replica).collect::<Vec<_>>(),
            replicas.iter().collect::<Vec<_>>()
        );
        observed.get_mut("capture").unwrap()["items"][1]["instance"] = json!(0);
        let error = parents("feed", &operation, &replicas, &observed).unwrap_err();
        assert!(!error.is::<MergeParentsInitializing>());
        assert_eq!(error.to_string(), "redo parent instance absent");
    }
}
