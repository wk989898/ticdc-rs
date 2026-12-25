//! Native changefeed CLI JSON projections after decoding the API's source types.
use anyhow::{Context, Result};
use serde_json::{json, Value};

fn check_error(value: &Value) -> Result<()> {
    if let Some(time) = value["error"]["time"].as_str() {
        crate::compat::time::check_marshal(time).map_err(anyhow::Error::msg)?;
    }
    Ok(())
}

pub(crate) fn render(action: &str, raw: &[u8], id: &str, all: bool) -> Result<Value> {
    let value = crate::config_binding::bind_cli(raw, action == "query")?;
    if action == "query" {
        check_error(&value)?;
        let mut result = json!({
            "upstream_id":value.get("upstream_id").unwrap_or(&json!(0)),
            "id":value["id"],"keyspace":value["keyspace"],
            "sink_uri":value.get("sink_uri").unwrap_or(&json!("")),
            "config":value.get("config").unwrap_or(&Value::Null),
            "create_time":value["create_time"],
            "start_ts":value.get("start_ts").unwrap_or(&json!(0)),
            "resolved_ts":value["resolved_ts"],
            "target_ts":value.get("target_ts").unwrap_or(&json!(0)),
            "checkpoint_tso":value["checkpoint_ts"],
            "checkpoint_time":value["checkpoint_time"],
            "state":value.get("state").unwrap_or(&json!("")),
            "creator_version":value.get("creator_version").unwrap_or(&json!(""))
        });
        for name in ["error", "task_status"] {
            if let Some(field) = value.get(name) {
                result[name] = field.clone();
            }
        }
        return Ok(result);
    }
    let items = value["items"].as_array().map(Vec::as_slice).unwrap_or(&[]);
    if action == "simple" {
        let value = items
            .iter()
            .find(|item| item["id"] == id)
            .with_context(|| format!("[CDC:ErrChangeFeedNotExists]changefeed not exists, {id}"))?;
        check_error(value)?;
        let mut value = value.clone();
        value["state"] = match value["state"].as_str().unwrap() {
            "" => json!("normal"),
            "pending" => json!("warning"),
            _ => value["state"].clone(),
        };
        return Ok(value);
    }
    let mut result = Vec::new();
    for item in items {
        let state = item["state"].as_str().unwrap();
        if !all && matches!(state, "finished" | "removed") {
            continue;
        }
        let error = if state == "normal" {
            Value::Null
        } else {
            check_error(item)?;
            item["error"].clone()
        };
        result.push(json!({"id":item["id"],"keyspace":item["keyspace"],
            "summary":{"state":state,"tso":item["checkpoint_tso"],
                "checkpoint":item["checkpoint_time"],"error":error}}));
    }
    Ok(json!(result))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_native_cli_binding_and_projection_samples_match() {
        let cases: Vec<Value> =
            serde_json::from_str(include_str!("../../tests/fixtures/cli-output-native.json"))
                .unwrap();
        assert_eq!(cases.len(), 2988);
        let mut failed = Vec::new();
        let mut count = 0;
        for (index, case) in cases.iter().enumerate() {
            let raw = case["raw"].as_str().unwrap();
            let bytes = if let Some(hex) = case["raw_hex"].as_str() {
                (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect::<Vec<_>>()
            } else {
                raw.as_bytes().to_vec()
            };
            let actual = render(
                case["action"].as_str().unwrap(),
                &bytes,
                case["id"].as_str().unwrap_or(""),
                case["all"] == true,
            );
            let matches = if case["error"].is_string() {
                actual.is_err()
            } else {
                actual.as_ref().is_ok_and(|value| value == &case["bound"])
            };
            if !matches {
                count += 1;
                if failed.len() < 5 {
                    failed.push(format!(
                        "case {index}: {}: actual {} expected {}",
                        raw.chars().take(180).collect::<String>(),
                        format!("{actual:?}").chars().take(350).collect::<String>(),
                        case.get("bound")
                            .unwrap_or(&case["error"])
                            .to_string()
                            .chars()
                            .take(350)
                            .collect::<String>()
                    ));
                }
            }
        }
        assert_eq!(count, 0, "{}", failed.join("\n"));
    }
}
