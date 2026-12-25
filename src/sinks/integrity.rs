//! TiDB rowcodec checksum versions 0/1/2, checked before acknowledging CDC.
use crate::{cdcpb::event::Row, codec::Table, ddl::Fatal};
use anyhow::{ensure, Context, Result};
use crc::{Crc, CRC_32_ISO_HDLC};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

const CRC: Crc<u32> = Crc::<u32>::new(&CRC_32_ISO_HDLC);
static LAST_LEGACY_WARNING: AtomicU64 = AtomicU64::new(0);
fn none() -> String {
    "none".into()
}
fn warn() -> String {
    "warn".into()
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    #[serde(default = "none", alias = "integrity-check-level")]
    pub integrity_check_level: String,
    #[serde(default = "warn", alias = "corruption-handle-level")]
    pub corruption_handle_level: String,
}
impl Default for Spec {
    fn default() -> Self {
        Self {
            integrity_check_level: none(),
            corruption_handle_level: warn(),
        }
    }
}
impl Spec {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
    pub fn enabled(&self) -> bool {
        self.integrity_check_level == "correctness"
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            matches!(self.integrity_check_level.as_str(), "none" | "correctness"),
            "integrity_check_level must be none or correctness"
        );
        ensure!(
            matches!(self.corruption_handle_level.as_str(), "warn" | "error"),
            "corruption_handle_level must be warn or error"
        );
        Ok(())
    }
    pub fn check(&self, table: &Table, row: &Row) -> Result<()> {
        if !self.enabled() {
            return Ok(());
        }
        for (old, raw) in [
            (true, row.old_value.as_slice()),
            (false, row.value.as_slice()),
        ] {
            if raw.is_empty() || (!old && row.op_type == 2) {
                continue;
            }
            let mismatch = verify(table, &row.key, raw, old).map_err(|e| {
                Fatal(format!(
                    "row checksum verification failed for {} at TSO {}: {e:#}",
                    table.qualified, row.commit_ts
                ))
            })?;
            let Some(mismatch) = mismatch else {
                continue;
            };
            let message = format!(
                "row checksum mismatch for {} at commit TSO {} ({} value): {mismatch}",
                table.qualified,
                row.commit_ts,
                if old { "old" } else { "current" }
            );
            if self.corruption_handle_level == "error" {
                return Err(Fatal(message).into());
            }
            log::warn!("integrity warning: {message}");
        }
        Ok(())
    }
}
pub fn verify(table: &Table, key: &[u8], raw: &[u8], old: bool) -> Result<Option<String>> {
    if raw.first() != Some(&128) {
        return Ok(None);
    }
    let decoded = crate::codec::decode_row_parts(raw)?;
    let Some(checksum) = decoded.checksum else {
        return Ok(None);
    };
    let actual = match checksum.version {
        0 => column_checksum(table, key, raw)?,
        1 | 2 => {
            ensure!(table.matches_key(key), "invalid checksum record key");
            let values = table.checksum_values(key, raw)?;
            let mut reconstructed = checksum.prefix.to_vec();
            for (col, value) in table.columns.iter().zip(values) {
                if col.virtual_generated() {
                    continue;
                }
                if let Some(Some(bytes)) = decoded.values.get(&col.id) {
                    let datum = col.checksum_value(&value, bytes)?;
                    let start = bytes.as_ptr() as usize - raw.as_ptr() as usize;
                    let count = bytes.len().min(datum.len());
                    reconstructed[start..start + count].copy_from_slice(&datum[..count]);
                }
            }
            let mut crc = CRC.digest();
            crc.update(&reconstructed);
            if checksum.version == 1 {
                crc.update(key);
            } else {
                crc.update(&key[11..]);
            }
            crc.finalize()
        }
        _ => anyhow::bail!("unsupported row checksum version"),
    };
    if actual == checksum.current || checksum.version == 0 && checksum.extra == Some(actual) {
        return Ok(None);
    }
    if checksum.version == 0 && old {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs();
        let last = LAST_LEGACY_WARNING.load(Ordering::Relaxed);
        if now.saturating_sub(last) >= 60
            && LAST_LEGACY_WARNING
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            log::warn!("integrity warning: legacy version-zero old checksum mismatch for {}; ADD/DROP column history may differ, skipping as upstream",table.qualified);
        }
        return Ok(None);
    }
    Ok(Some(format!(
        "version {}, expected {}, obtained {actual}",
        checksum.version, checksum.current
    )))
}
pub fn column_checksum(table: &Table, key: &[u8], raw: &[u8]) -> Result<u32> {
    let values = table.checksum_values(key, raw)?;
    let decoded = crate::codec::decode_row(raw)?;
    let mut order = table.columns.iter().enumerate().collect::<Vec<_>>();
    order.sort_by_key(|(_, c)| c.id);
    let mut crc = CRC.digest();
    for (i, col) in order {
        let text = &values[i];
        if text == "NULL" {
            continue;
        }
        let data = match col.tp {
            1 | 2 | 3 | 8 | 9 | 13 | 16 | 247 | 248 => {
                (text.parse::<i128>()? as u64).to_le_bytes().to_vec()
            }
            4 | 5 => {
                let number = if col.tp == 4 {
                    f64::from(text.parse::<f32>()?)
                } else {
                    text.parse::<f64>()?
                };
                ensure!(number.is_finite(), "non-finite checksum number");
                number.to_bits().to_le_bytes().to_vec()
            }
            7 | 10 | 11 | 12 => length_value(text.trim_matches('\'').as_bytes())?,
            246 => length_value(text.as_bytes())?,
            225 => crate::vector::encode(
                col.wire_literal(text)?
                    .as_str()
                    .context("invalid VECTOR checksum")?,
            )?,
            245 => {
                let json = if let Some(Some(bytes)) = decoded.get(&col.id) {
                    crate::json::checksum_text(bytes)?
                } else {
                    let value = &col.metadata()["origin_default"];
                    crate::json::checksum_from_text(
                        &value
                            .as_str()
                            .map(str::to_string)
                            .unwrap_or_else(|| value.to_string()),
                    )?
                };
                length_value(json.as_bytes())?
            }
            _ => {
                let hex = text
                    .strip_prefix("X'")
                    .and_then(|s| s.strip_suffix('\''))
                    .context("invalid checksum byte literal")?;
                ensure!(hex.len() % 2 == 0, "invalid checksum HEX length");
                let bytes = hex::decode(hex)?;
                length_value(&bytes)?
            }
        };
        crc.update(&data);
    }
    Ok(crc.finalize())
}
fn length_value(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut out = u32::try_from(bytes.len())?.to_le_bytes().to_vec();
    out.extend_from_slice(bytes);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::Value;
    #[test]
    fn integrity_config_defaults_aliases_and_validation_match_upstream_modes() {
        assert_eq!(serde_json::from_str::<Spec>("{}").unwrap(), Spec::default());
        let spec: Spec = serde_json::from_str(
            r#"{"integrity-check-level":"correctness","corruption-handle-level":"error"}"#,
        )
        .unwrap();
        spec.validate().unwrap();
        assert!(spec.enabled());
        for (level, handle) in [("crc32", "error"), ("correctness", "ignore")] {
            assert!(Spec {
                integrity_check_level: level.into(),
                corruption_handle_level: handle.into()
            }
            .validate()
            .is_err());
        }
        assert!(serde_json::from_str::<Spec>(r#"{"unknown":true}"#).is_err());
    }
    fn fixture() -> (Table, Vec<u8>, Vec<u8>) {
        let value: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/checksum-rows.json")).unwrap();
        let table = Table::from_value(&value["table_info"], "checksum_probe", "t").unwrap();
        let row = value["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["has_checksum"] == true)
            .unwrap();
        let text = row["key"].as_str().unwrap();
        let key = (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect();
        (
            table,
            key,
            STANDARD.decode(row["row"].as_str().unwrap()).unwrap(),
        )
    }
    #[test]
    fn column_checksums_match_native_rowcodec_and_raw_mounter_on_real_v858_rows() {
        let value: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/checksum-rows.json")).unwrap();
        for case in std::iter::once(&value).chain(value["cases"].as_array().into_iter().flatten()) {
            let name = case["name"].as_str().unwrap_or("t");
            let table = Table::from_value(&case["table_info"], "checksum_probe", name).unwrap();
            for row in case["rows"].as_array().unwrap() {
                let text = row["key"].as_str().unwrap();
                let key = (0..text.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                    .collect::<Vec<_>>();
                let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
                assert_eq!(
                    u64::from(column_checksum(&table, &key, &raw).unwrap()),
                    row["native_column_checksum"].as_u64().unwrap()
                );
                assert!(
                    verify(&table, &key, &raw, false).unwrap().is_none(),
                    "{name}"
                );
                for version in [0, 1] {
                    let raw = STANDARD
                        .decode(row[format!("v{version}_row")].as_str().unwrap())
                        .unwrap();
                    assert!(
                        verify(&table, &key, &raw, false).unwrap().is_none(),
                        "{name} v{version}"
                    );
                }
            }
        }
    }
    #[test]
    fn actual_v858_crc_detects_payload_and_handle_corruption_and_checks_old_values() {
        let (table, key, mut raw) = fixture();
        assert!(verify(&table, &key, &raw, false).unwrap().is_none());
        assert!(verify(&table, &key, &raw, true).unwrap().is_none());
        let mut wrong_key = key.clone();
        wrong_key[18] ^= 1;
        assert!(verify(&table, &wrong_key, &raw, false).unwrap().is_some());
        raw[30] ^= 1;
        assert!(verify(&table, &key, &raw, false).unwrap().is_some());
        assert!(verify(&table, &key, &raw, true).unwrap().is_some());
        let event = Row {
            key,
            value: raw,
            op_type: 1,
            commit_ts: 42,
            ..Default::default()
        };
        assert!(Spec::default().check(&table, &event).is_ok());
        let mut spec = Spec {
            integrity_check_level: "correctness".into(),
            corruption_handle_level: "error".into(),
        };
        assert!(spec.check(&table, &event).unwrap_err().is::<Fatal>());
        spec.corruption_handle_level = "warn".into();
        assert!(spec.check(&table, &event).is_ok());
    }
    #[test]
    fn legacy_column_checksum_accepts_extra_and_skips_only_old_value_mismatches() {
        let (table, key, raw) = fixture();
        let decoded = crate::codec::decode_row_parts(&raw).unwrap();
        let end = decoded.checksum.unwrap().prefix.len() - 1;
        let crc = column_checksum(&table, &key, &raw).unwrap();
        let mut legacy = raw[..end].to_vec();
        legacy.push(0);
        legacy.extend_from_slice(&crc.to_le_bytes());
        assert!(verify(&table, &key, &legacy, false).unwrap().is_none());
        legacy[end + 1] ^= 1;
        assert!(verify(&table, &key, &legacy, false).unwrap().is_some());
        assert!(verify(&table, &key, &legacy, true).unwrap().is_none());
        legacy[end] = 8;
        legacy.extend_from_slice(&crc.to_le_bytes());
        assert!(verify(&table, &key, &legacy, false).unwrap().is_none());
        for size in 0..5 {
            assert!(crate::codec::decode_row_parts(&legacy[..end + size]).is_err());
        }
    }
    #[test]
    fn version_one_binds_physical_key_while_version_two_binds_only_handle() {
        let (table, key, raw) = fixture();
        let mut schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        schema["id"] = Value::from(table.id + 1);
        let moved = Table::from_value(&schema, "", "").unwrap();
        let mut new_key = key.clone();
        new_key[1..9].copy_from_slice(&((moved.id as u64) ^ (1 << 63)).to_be_bytes());
        assert!(verify(&moved, &new_key, &raw, false).unwrap().is_none());
        let end = raw.len() - 4;
        let mut v1 = raw[..end].to_vec();
        *v1.last_mut().unwrap() = 1;
        let mut crc = CRC.digest();
        crc.update(&v1);
        crc.update(&key);
        v1.extend_from_slice(&crc.finalize().to_le_bytes());
        assert!(verify(&table, &key, &v1, false).unwrap().is_none());
        assert!(verify(&moved, &new_key, &v1, false).unwrap().is_some());
    }
}
