//! Five-field UTC cron schedules, ported from cello-sdk-go's `pipeline/cron.go`.

/// One of the five fields of a standard cron expression. Its bounds and names match
/// robfig/cron's standard parser, which cello uses.
struct Field {
    name: &'static str,
    min: u32,
    max: u32,
    /// Names in value order; empty when the field takes numbers only.
    names: &'static [&'static str],
    /// The value of the first name.
    first: u32,
}

const FIELDS: [Field; 5] = [
    Field {
        name: "minute",
        min: 0,
        max: 59,
        names: &[],
        first: 0,
    },
    Field {
        name: "hour",
        min: 0,
        max: 23,
        names: &[],
        first: 0,
    },
    Field {
        name: "day of month",
        min: 1,
        max: 31,
        names: &[],
        first: 0,
    },
    Field {
        name: "month",
        min: 1,
        max: 12,
        names: &[
            "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
        ],
        first: 1,
    },
    Field {
        name: "day of week",
        min: 0,
        max: 6,
        names: &["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"],
        first: 0,
    },
];

/// Checks a schedule: five space-separated fields (minute, hour, day of month, month, day of
/// week), each a comma list of `*`, `?`, `n`, `a-b`, optionally with `/step` after `*`, `n` or
/// `a-b`. Names (`JAN`, `MON`, ...) are case insensitive. Descriptors such as `@hourly` and
/// time zone prefixes are rejected: the schedule must mean the same thing wherever the manifest
/// is applied, and it is always UTC.
pub fn validate_schedule(expr: &str) -> Result<(), String> {
    if expr.starts_with('@') {
        return Err(format!(
            "cron: descriptor \"{expr}\" is not allowed; write the five fields"
        ));
    }
    if expr.starts_with("TZ=") || expr.starts_with("CRON_TZ=") {
        return Err("cron: time zone prefixes are not allowed; schedules are UTC".to_owned());
    }
    let fields: Vec<&str> = expr.split(' ').collect();
    if fields.len() != FIELDS.len() {
        return Err(format!(
            "cron: want {} space-separated fields, got {}",
            FIELDS.len(),
            fields.len()
        ));
    }
    for (field, text) in FIELDS.iter().zip(fields) {
        field.check(text)?;
    }
    Ok(())
}

impl Field {
    /// Validates one field; the error names the field and the offending item.
    fn check(&self, field: &str) -> Result<(), String> {
        for item in field.split(',') {
            if let Some(problem) = self.item(item) {
                return Err(format!("cron: {} field: \"{item}\" {problem}", self.name));
            }
        }
        Ok(())
    }

    /// Validates one comma-separated item and returns the problem, if any.
    fn item(&self, item: &str) -> Option<String> {
        let (range, step) = match item.split_once('/') {
            Some((range, step)) => (range, Some(step)),
            None => (item, None),
        };
        if step.is_some_and(|s| !is_positive_number(s)) {
            return Some("has an invalid step".to_owned());
        }
        if range == "*" || range == "?" {
            return None;
        }
        let (lo, hi) = match range.split_once('-') {
            Some((lo, hi)) => (lo, Some(hi)),
            None => (range, None),
        };
        let start = match self.value(lo) {
            Ok(v) => v,
            Err(problem) => return Some(problem),
        };
        let end = match (hi, step) {
            (Some(hi), _) => match self.value(hi) {
                Ok(v) => v,
                Err(problem) => return Some(problem),
            },
            // "n/step" means "n-max/step", as in robfig/cron.
            (None, Some(_)) => self.max,
            (None, None) => start,
        };
        (start > end).then(|| "runs backwards".to_owned())
    }

    /// Parses a number or name within the field's bounds.
    fn value(&self, s: &str) -> Result<u32, String> {
        let n = self
            .number(s)
            .ok_or_else(|| "is neither a number nor a name".to_owned())?;
        if n < self.min || n > self.max {
            return Err(format!("is outside {} to {}", self.min, self.max));
        }
        Ok(n)
    }

    fn number(&self, s: &str) -> Option<u32> {
        if is_digits(s) {
            return s.parse().ok();
        }
        self.names
            .iter()
            .position(|name| name.eq_ignore_ascii_case(s))
            .and_then(|i| u32::try_from(i).ok())
            .map(|i| self.first + i)
    }
}

fn is_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn is_positive_number(s: &str) -> bool {
    is_digits(s) && s.parse::<u64>().is_ok_and(|n| n >= 1)
}

#[cfg(test)]
mod tests {
    use super::validate_schedule;

    #[test]
    fn accepts_standard_expressions() {
        for ok in [
            "0 3 * * *",
            "*/15 * * * *",
            "0 0 1 JAN *",
            "0 9-17 * * mon-fri",
            "5,10,15 * * * ?",
            "0 0 1/2 * *",
            "10-30/5 * * * *",
            "0 0 * * SUN",
        ] {
            assert_eq!(validate_schedule(ok), Ok(()), "{ok}");
        }
    }

    #[test]
    fn rejects_the_rest_naming_the_field_and_the_item() {
        for (bad, text) in [
            ("@hourly", "descriptor"),
            ("TZ=UTC 0 3 * * *", "time zone"),
            ("CRON_TZ=UTC 0 3 * * *", "time zone"),
            ("0 3 * *", "want 5 space-separated fields, got 4"),
            ("0 3 * * * *", "want 5 space-separated fields, got 6"),
            ("0  3 * * *", "want 5 space-separated fields, got 6"),
            (
                "60 * * * *",
                "cron: minute field: \"60\" is outside 0 to 59",
            ),
            ("* 24 * * *", "cron: hour field: \"24\" is outside 0 to 23"),
            (
                "* * 0 * *",
                "cron: day of month field: \"0\" is outside 1 to 31",
            ),
            ("* * * 13 *", "cron: month field: \"13\" is outside 1 to 12"),
            (
                "* * * * 7",
                "cron: day of week field: \"7\" is outside 0 to 6",
            ),
            (
                "* * * FOO *",
                "cron: month field: \"FOO\" is neither a number nor a name",
            ),
            (
                "*/0 * * * *",
                "cron: minute field: \"*/0\" has an invalid step",
            ),
            ("*/x * * * *", "has an invalid step"),
            ("30-10 * * * *", "runs backwards"),
            ("a * * * *", "is neither a number nor a name"),
        ] {
            let err = validate_schedule(bad).unwrap_err();
            assert!(err.contains(text), "{bad}: {err}");
        }
    }
}
