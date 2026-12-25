//! robfig/cron v1.2.0's seconds-first parser and local-calendar schedule.
use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Datelike, Duration, NaiveDate, Offset, TimeZone, Timelike, Utc};
use chrono_tz::Tz;

const STAR: u64 = 1 << 63;
#[derive(Clone, Debug)]
pub(super) enum Schedule {
    Fields([u64; 6]),
    Every(i64),
}
fn integer(text: &str, names: &[&str], first: u32) -> Result<u32> {
    if let Some(i) = names.iter().position(|s| s.eq_ignore_ascii_case(text)) {
        return Ok(i as u32 + first);
    }
    Ok(text.parse()?)
}
fn field(text: &str, min: u32, max: u32, names: &[&str]) -> Result<u64> {
    let mut mask = 0;
    for part in text.split(',').filter(|s| !s.is_empty()) {
        let range = part.split('/').collect::<Vec<_>>();
        ensure!(range.len() <= 2, "too many cron steps");
        let ends = range[0].split('-').collect::<Vec<_>>();
        let wildcard = matches!(ends[0], "*" | "?");
        let (start, mut end) = if wildcard {
            mask |= STAR;
            (min, max)
        } else {
            ensure!(ends.len() <= 2, "too many cron bounds");
            let start = integer(ends[0], names, min)?;
            (
                start,
                if ends.len() == 2 {
                    integer(ends[1], names, min)?
                } else {
                    start
                },
            )
        };
        let step = if range.len() == 2 {
            if ends.len() == 1 {
                end = max;
            }
            range[1].parse::<i64>()?
        } else {
            1
        };
        ensure!(
            start >= min && end <= max && start <= end && step > 0,
            "invalid cron range"
        );
        let mut value = u64::from(start);
        while value <= u64::from(end) {
            mask |= 1 << value;
            let Some(next) = value.checked_add(step as u64) else {
                break;
            };
            value = next;
        }
    }
    Ok(mask)
}
// The timestamp parser resolves gaps/folds from the offset at the nominal UTC date,
// then corrects that offset at the candidate instant.
fn date(zone: Tz, y: i32, month: u32, day: u32, h: u32, m: u32, s: u32) -> Option<DateTime<Tz>> {
    let naive = NaiveDate::from_ymd_opt(y, month, day)?.and_hms_opt(h, m, s)?;
    let offset = zone
        .offset_from_utc_datetime(&naive)
        .fix()
        .local_minus_utc();
    let candidate = naive.checked_sub_signed(Duration::seconds(offset.into()))?;
    let actual = zone
        .offset_from_utc_datetime(&candidate)
        .fix()
        .local_minus_utc();
    Some(
        Utc.from_utc_datetime(&naive.checked_sub_signed(Duration::seconds(actual.into()))?)
            .with_timezone(&zone),
    )
}
impl Schedule {
    pub(super) fn parse(raw: &str) -> Result<Self> {
        let expanded = match raw {
            "@yearly" | "@annually" => "0 0 0 1 1 *",
            "@monthly" => "0 0 0 1 * *",
            "@weekly" => "0 0 0 * * 0",
            "@daily" | "@midnight" => "0 0 0 * * *",
            "@hourly" => "0 0 * * * *",
            _ => raw,
        };
        if let Some(delay) = raw.strip_prefix("@every ") {
            let ns = crate::config_binding::parse_duration(delay).map_err(anyhow::Error::msg)?;
            return Ok(Self::Every((ns / 1_000_000_000).max(1)));
        }
        let mut fields = expanded.split_whitespace().collect::<Vec<_>>();
        ensure!(
            (5..=6).contains(&fields.len()),
            "cleanup cron requires five or six fields"
        );
        if fields.len() == 5 {
            fields.push("*");
        }
        Ok(Self::Fields([
            field(fields[0], 0, 59, &[])?,
            field(fields[1], 0, 59, &[])?,
            field(fields[2], 0, 23, &[])?,
            field(fields[3], 1, 31, &[])?,
            field(
                fields[4],
                1,
                12,
                &[
                    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov",
                    "dec",
                ],
            )?,
            field(
                fields[5],
                0,
                6,
                &["sun", "mon", "tue", "wed", "thu", "fri", "sat"],
            )?,
        ]))
    }
    fn day(mask: &[u64; 6], time: DateTime<Tz>) -> bool {
        let dom = mask[3] & (1 << time.day()) != 0;
        let dow = mask[5] & (1 << time.weekday().num_days_from_sunday()) != 0;
        if (mask[3] | mask[5]) & STAR != 0 {
            dom && dow
        } else {
            dom || dow
        }
    }
    pub(super) fn next(&self, after: DateTime<Tz>) -> Option<DateTime<Tz>> {
        if let Self::Every(seconds) = self {
            return after
                .checked_sub_signed(Duration::nanoseconds(after.nanosecond().into()))?
                .checked_add_signed(Duration::seconds(*seconds));
        }
        let Self::Fields(mask) = self else {
            unreachable!()
        };
        let mut t = after
            .checked_sub_signed(Duration::nanoseconds(after.nanosecond().into()))?
            .checked_add_signed(Duration::seconds(1))?;
        let limit = t.year().checked_add(5)?;
        let zone = t.timezone();
        let mut added = false;
        'wrap: loop {
            if t.year() > limit {
                return None;
            }
            while mask[4] & (1 << t.month()) == 0 {
                if !added {
                    added = true;
                    t = date(zone, t.year(), t.month(), 1, 0, 0, 0)?;
                }
                let (year, month) = if t.month() == 12 {
                    (t.year() + 1, 1)
                } else {
                    (t.year(), t.month() + 1)
                };
                t = date(zone, year, month, 1, t.hour(), t.minute(), t.second())?;
                if t.month() == 1 {
                    continue 'wrap;
                }
            }
            while !Self::day(mask, t) {
                if !added {
                    added = true;
                    t = date(zone, t.year(), t.month(), t.day(), 0, 0, 0)?;
                }
                let next = t.date_naive().succ_opt()?;
                t = date(
                    zone,
                    next.year(),
                    next.month(),
                    next.day(),
                    t.hour(),
                    t.minute(),
                    t.second(),
                )?;
                if t.day() == 1 {
                    continue 'wrap;
                }
            }
            while mask[2] & (1 << t.hour()) == 0 {
                if !added {
                    added = true;
                    t = date(zone, t.year(), t.month(), t.day(), t.hour(), 0, 0)?;
                }
                t = t.checked_add_signed(Duration::hours(1))?;
                if t.hour() == 0 {
                    continue 'wrap;
                }
            }
            while mask[1] & (1 << t.minute()) == 0 {
                if !added {
                    added = true;
                    t = t.checked_sub_signed(Duration::seconds(t.second().into()))?;
                }
                t = t.checked_add_signed(Duration::minutes(1))?;
                if t.minute() == 0 {
                    continue 'wrap;
                }
            }
            while mask[0] & (1 << t.second()) == 0 {
                if !added {
                    added = true;
                }
                t = t.checked_add_signed(Duration::seconds(1))?;
                if t.second() == 0 {
                    continue 'wrap;
                }
            }
            return Some(t);
        }
    }
    pub(super) fn deadline(&self, after_ms: i64, zone: Tz) -> Result<Option<i64>> {
        let after = DateTime::from_timestamp_millis(after_ms)
            .context("cleanup clock outside date range")?
            .with_timezone(&zone);
        Ok(self.next(after).map(|t| t.timestamp_millis()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_cron_masks_delays_and_calendar_transitions() {
        let mut samples: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/storage-cleanup-native.json"
        ))
        .unwrap();
        samples.extend(
            serde_json::from_str::<Vec<serde_json::Value>>(include_str!(
                "../../../../tests/fixtures/storage-cron-wide-step-native.json"
            ))
            .unwrap(),
        );
        let mut count = 0;
        for v in samples.iter().filter(|v| v["kind"] == "cron") {
            count += 1;
            let result = Schedule::parse(v["spec"].as_str().unwrap());
            assert_eq!(result.is_ok(), v["valid"].as_bool().unwrap(), "{v}");
            let Ok(schedule) = result else { continue };
            match &schedule {
                Schedule::Fields(mask) => assert_eq!(serde_json::json!(mask), v["masks"], "{v}"),
                Schedule::Every(seconds) => assert_eq!(
                    *seconds * 1_000_000_000,
                    v["delay_ns"].as_i64().unwrap(),
                    "{v}"
                ),
            }
            let zone: Tz = v["zone"].as_str().unwrap().parse().unwrap();
            let mut after = DateTime::parse_from_rfc3339(v["after"].as_str().unwrap())
                .unwrap()
                .with_timezone(&zone);
            for expected in v["next_ms"].as_array().unwrap() {
                let next = schedule.next(after);
                assert_eq!(next.map(|t| t.timestamp_millis()), expected.as_i64(), "{v}");
                if let Some(next) = next {
                    after = next
                } else {
                    break;
                }
            }
        }
        assert_eq!(count, 166);
    }
}
