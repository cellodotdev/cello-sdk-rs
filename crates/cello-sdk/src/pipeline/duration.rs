//! Durations in the Go `time.Duration` string format, which the Pipeline CRD uses.

use std::time::Duration;

use serde::Serializer;

/// Formats `d` as Go's `time.Duration.String()` does: `1h2m3s`, `2m3s`, `1.5s`. The CRD needs at
/// least one second, so the sub-second formats are only for completeness.
pub(crate) fn go_duration(d: Duration) -> String {
    let secs = d.as_secs();
    let nanos = d.subsec_nanos();
    if secs == 0 {
        return match nanos {
            0 => "0s".to_owned(),
            n if n < 1_000 => format!("{n}ns"),
            n if n < 1_000_000 => format!("{}µs", trim_fraction(n, 1_000)),
            n => format!("{}ms", trim_fraction(n, 1_000_000)),
        };
    }
    let (hours, minutes, seconds) = (secs / 3600, secs % 3600 / 60, secs % 60);
    let seconds = if nanos == 0 {
        seconds.to_string()
    } else {
        format!("{seconds}.{}", trim_zeros(&format!("{nanos:09}")))
    };
    match (hours, minutes) {
        (0, 0) => format!("{seconds}s"),
        (0, m) => format!("{m}m{seconds}s"),
        (h, m) => format!("{h}h{m}m{seconds}s"),
    }
}

/// `value / unit` with its fraction, trailing zeros trimmed: 1500 µs is `1.5`.
fn trim_fraction(value: u32, unit: u32) -> String {
    let (whole, rest) = (value / unit, value % unit);
    if rest == 0 {
        return whole.to_string();
    }
    let width = unit.ilog10() as usize;
    format!("{whole}.{}", trim_zeros(&format!("{rest:0width$}")))
}

fn trim_zeros(s: &str) -> &str {
    s.trim_end_matches('0')
}

/// `serialize_with` for `Option<Duration>` fields; pair it with `skip_serializing_if`.
pub(crate) fn serialize_option<S: Serializer>(
    d: &Option<Duration>,
    s: S,
) -> Result<S::Ok, S::Error> {
    match d {
        Some(d) => s.serialize_str(&go_duration(*d)),
        None => s.serialize_none(),
    }
}

/// `serialize_with` for `Duration` fields.
pub(crate) fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&go_duration(*d))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::go_duration;

    #[test]
    fn matches_go_time_duration_string() {
        for (d, want) in [
            (Duration::from_secs(1), "1s"),
            (Duration::from_secs(30), "30s"),
            (Duration::from_secs(60), "1m0s"),
            (Duration::from_secs(90), "1m30s"),
            (Duration::from_secs(600), "10m0s"),
            (Duration::from_secs(3600), "1h0m0s"),
            (Duration::from_secs(3661), "1h1m1s"),
            (Duration::from_millis(1500), "1.5s"),
            (Duration::from_millis(61_500), "1m1.5s"),
            (Duration::from_nanos(1_000_000_001), "1.000000001s"),
            (Duration::from_secs(30 * 24 * 3600), "720h0m0s"),
            (Duration::from_millis(500), "500ms"),
            (Duration::from_micros(1500), "1.5ms"),
            (Duration::from_nanos(7), "7ns"),
            (Duration::ZERO, "0s"),
        ] {
            assert_eq!(go_duration(d), want, "{d:?}");
        }
    }
}
