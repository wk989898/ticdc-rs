//! Native URI parameter mutation reports conflicts after applying URI values.
use super::*;

pub(super) fn apply(value: &mut Value, uri: Option<&Uri>) -> Result<()> {
    let Some(uri) = uri else {
        return Ok(());
    };
    let mut from_uri = Vec::new();
    let mut from_file = Vec::new();
    for (parameter, key) in [
        ("transaction-atomicity", "transaction_atomicity"),
        ("protocol", "protocol"),
        ("ddl-dispatch-rule", "ddl_dispatch_rule"),
    ] {
        let bytes = uri.get(parameter);
        if bytes.is_empty()
            && !(key == "ddl_dispatch_rule" && uri.query.contains_key(parameter.as_bytes()))
        {
            continue;
        }
        let replacement = String::from_utf8_lossy(bytes).into_owned();
        let previous = text(&value[key]);
        let configured = if key == "transaction_atomicity" {
            !previous.is_empty()
        } else {
            !value[key].is_null()
        };
        if configured && previous != replacement {
            from_uri.push(format!("{parameter}={replacement}"));
            from_file.push(format!("{parameter}={previous}"));
        }
        set(value, key, replacement);
    }
    if from_uri.is_empty() {
        return Ok(());
    }
    Err(Error::rule(
        "CDC:ErrIncompatibleSinkConfig",
        format!(
            "incompatible configuration in sink uri({}) and config file({}), please try to update the configuration only through sink uri",
            from_uri.join(", "), from_file.join(", ")
        ),
    ))
}

/// Compatibility for separately owned old and new configs, as decoded from TiCDC
/// pointer fields. The reference helper has no production callers.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn check_compatibility(
    value: &mut Value,
    previous: &Value,
    sink_uri: &str,
) -> Result<()> {
    let uri = Uri::parse(sink_uri).map_err(|error| {
        let cause = match &error {
            crate::compat::uri::Error::InvalidEscape(bytes) => {
                format!("invalid URL escape {}", escape::quote_bytes(bytes))
            }
            _ => error.to_string(),
        };
        Error::rule(
            "CDC:ErrSinkURIInvalid",
            format!(
                "sink uri invalid '%s': parse {}: {cause}",
                escape::quote(sink_uri)
            ),
        )
    })?;
    let use_table_id =
        |config: &Value| config["cloud_storage_config"]["use_table_id_as_path"].as_bool();
    let requested_path = if storage(&uri.scheme) {
        match uri.get("use-table-id-as-path") {
            b"" => None,
            bytes => Some(parse_bool(bytes).map_err(|_| {
                Error::rule(
                    "CDC:ErrSinkURIInvalid",
                    format!(
                        "sink uri invalid '%s': strconv.ParseBool: parsing {}: invalid syntax",
                        escape::quote(&String::from_utf8_lossy(bytes))
                    ),
                )
            })?),
        }
    } else {
        None
    };
    let path_compatible = |config: &Value| -> Result<()> {
        if let (Some(configured), Some(requested)) = (use_table_id(config), requested_path) {
            if configured != requested {
                return Err(Error::rule(
                    "CDC:ErrIncompatibleSinkConfig",
                    format!(
                        "incompatible configuration in sink uri(use-table-id-as-path={requested}) and config file(use-table-id-as-path={configured}), please try to update the configuration only through sink uri"
                    ),
                ));
            }
        }
        Ok(())
    };
    // Non-nil string pointers in separately owned configs are distinct even
    // when their contents are equal. The upstream path flag compares pointed values.
    let config_changed = ["protocol", "transaction_atomicity", "ddl_dispatch_rule"]
        .iter()
        .any(|key| !value[*key].is_null() || !previous[*key].is_null())
        || use_table_id(value) != use_table_id(previous);
    let mut old = previous.clone();
    let uri_changed = apply(&mut old, Some(&uri)).is_err() || path_compatible(&old).is_err();
    if !uri_changed {
        path_compatible(value)?;
        if !config_changed {
            return Ok(());
        }
    }
    match apply(value, Some(&uri)) {
        Err(error) if uri_changed && error.code == Some("CDC:ErrIncompatibleSinkConfig") => Ok(()),
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_sink_parameter_mutation_preserves_all_four_config_uri_conflicts() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-sink-update-bootstrap-cases.json"
        ))
        .unwrap();
        assert_eq!(
            fixture["commit"],
            "07713a9579ca948514e5e208cb8aa81a2afc6790"
        );
        let mut checked = 0;
        for row in fixture["observations"].as_array().unwrap() {
            if row["root"] != "TestApplyParameterBySinkURI" {
                continue;
            }
            assert_eq!(row["kind"], "apply");
            let uri = Uri::parse(row["sink_uri"].as_str().unwrap()).unwrap();
            let mut value = row["input"].clone();
            let result = apply(&mut value, Some(&uri));
            assert_eq!(value, row["output"], "case {}", row["sequence"]);
            if row["error"] == "" {
                assert!(result.is_ok(), "{row}: {result:?}");
            } else {
                let error = result.unwrap_err();
                assert_eq!(error.code, row["code"].as_str());
                assert!(error
                    .to_string()
                    .contains("incompatible configuration in sink uri"));
            }
            checked += 1;
        }
        assert_eq!(checked, 4);
    }
}
