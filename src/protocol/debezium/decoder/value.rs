use super::{schema::Field, wire, Column, DateTime, Scalar};
use crate::compat::json::tape::{Node, Tape};
use crate::storage::csv::decoder::value as native;
use anyhow::{bail, ensure, Context, Result};
use chrono::{Datelike, TimeZone, Timelike};

fn time(value: chrono::DateTime<impl TimeZone>) -> DateTime {
    DateTime {
        year: value.year() as u16,
        month: value.month() as u8,
        day: value.day() as u8,
        hour: value.hour() as u8,
        minute: value.minute() as u8,
        second: value.second() as u8,
        micro: value.nanosecond() / 1000,
    }
}
fn temporal(tape: &Tape, index: usize, field: &Field, zone: chrono_tz::Tz) -> Result<Scalar> {
    if field.tp == 7 {
        let text = wire::string(tape, index)?;
        let [year, month, day, hour, minute, second, micro] = native::parse_datetime(text, 7, 6)?;
        if [year, month, day, hour, minute, second, micro] == [0; 7] {
            return Ok(Scalar::DateTime(DateTime {
                year: 0,
                month: 0,
                day: 0,
                hour: 0,
                minute: 0,
                second: 0,
                micro: 0,
            }));
        }
        let value = chrono::NaiveDate::from_ymd_opt(year as i32, month, day)
            .and_then(|d| d.and_hms_micro_opt(hour, minute, second, micro))
            .context("invalid Debezium timestamp")?;
        return Ok(Scalar::DateTime(time(value.and_utc().with_timezone(&zone))));
    }
    let number = wire::signed(tape, index)?;
    let value = if field.tp == 10 {
        chrono::DateTime::from_timestamp(number.wrapping_mul(86400), 0)
    } else if field.fraction <= 3 {
        chrono::DateTime::from_timestamp_millis(number)
    } else {
        Some(
            chrono::DateTime::from_timestamp_micros(number)
                .context("Debezium datetime out of range")?,
        )
    }
    .context("Debezium temporal value out of range")?;
    // types.NewTime keeps the core microseconds even when its Fsp is zero.
    Ok(Scalar::DateTime(time(value)))
}

pub(super) fn column(
    field: &Field,
    tape: &Tape,
    index: Option<usize>,
    zone: chrono_tz::Tz,
) -> Result<Column> {
    let mut literal = None;
    let mut time_fsp = None;
    let mut duration_nanos = None;
    let value = match index {
        None => Scalar::Null,
        Some(index) if matches!(tape.nodes[index], Node::Null) => Scalar::Null,
        Some(index) => match field.tp {
            15 | 253 | 254 | 249..=252 => {
                let text = wire::string(tape, index)?;
                Scalar::Bytes(if field.flags & 128 != 0 {
                    native::parse_base64(text.as_bytes())?
                } else {
                    text.as_bytes().to_vec()
                })
            }
            10 | 7 | 12 => {
                time_fsp = Some(if field.tp == 7 {
                    native::timestamp_fsp(wire::string(tape, index)?)
                } else {
                    field.fraction as u8
                });
                temporal(tape, index, field, zone)?
            }
            11 => {
                let nanos = wire::signed(tape, index)?.wrapping_mul(1000);
                time_fsp = Some(field.fraction as u8);
                duration_nanos = Some(nanos);
                Scalar::DurationMicros(nanos / 1000)
            }
            1 | 2 | 3 | 8 | 9 | 13 => {
                let value = wire::signed(tape, index)?;
                if field.tp != 13 && field.flags & 32 != 0 {
                    Scalar::Unsigned(value as u64)
                } else {
                    Scalar::Signed(value)
                }
            }
            16 => {
                let (number, width) = match &tape.nodes[index] {
                    Node::String(text) => {
                        let bytes = native::parse_base64(text.as_bytes())?;
                        ensure!(bytes.len() == 8, "invalid Debezium BIT byte width");
                        (u64::from_le_bytes(bytes[..8].try_into()?), bytes.len())
                    }
                    Node::Bool(value) => (u64::from(*value), 1),
                    _ => bail!("invalid Debezium BIT value"),
                };
                let bytes = number.to_be_bytes()[8 - width..].to_vec();
                literal = Some(bytes);
                Scalar::Bit(number)
            }
            246 => {
                wire::number(tape, index)?;
                Scalar::Decimal(native::parse_decimal(&tape.float(index)?.to_string())?)
            }
            5 => {
                wire::number(tape, index)?;
                Scalar::Float64(tape.float(index)?)
            }
            4 => {
                wire::number(tape, index)?;
                Scalar::Float32(tape.float(index)? as f32)
            }
            247 | 248 | 245 | 225 => native::scalar(
                &field.native,
                Some(wire::string(tape, index)?.as_bytes()),
                "base64",
            )?,
            other => bail!("unsupported Debezium MySQL type {other}"),
        },
    };
    Ok(Column {
        name: field.name.clone(),
        mysql_type: u64::from(field.tp),
        flags: field.flags,
        handle_key: field.flags & 2 != 0,
        value,
        bit_literal: literal,
        time_fsp,
        duration_nanos,
    })
}
