#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) struct Cron {
    pub(super) minutes: u64,
    pub(super) hours: u32,
    pub(super) days: u32,
    pub(super) months: u16,
    pub(super) weekdays: u8,
    require_both_days: bool,
}

const MONTHS: [&str; 12] = [
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
const WEEKDAYS: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

impl Cron {
    pub(super) fn parse(text: &str) -> Result<Self, String> {
        if text.len() > 256 {
            return Err("expression exceeds 256 bytes".into());
        }
        let mut parts = text.split([' ', '\t']).filter(|part| !part.is_empty());
        let [
            Some(minutes),
            Some(hours),
            Some(days),
            Some(months),
            Some(weekdays),
            None,
        ] = std::array::from_fn(|_| parts.next())
        else {
            return Err("expected five fields: minute hour day month weekday".into());
        };
        // Cron distinguishes */n from an explicit range with identical bits.
        let require_both_days = days.starts_with('*') || weekdays.starts_with('*');
        let minutes = field(minutes, "minute", 0, 59, &[])?;
        let hours = field(hours, "hour", 0, 23, &[])? as u32;
        let days = field(days, "day of month", 1, 31, &[])? as u32;
        let months = field(months, "month", 1, 12, &MONTHS)? as u16;
        let weekdays = field(weekdays, "weekday", 0, 7, &WEEKDAYS)? as u8;
        Ok(Self {
            minutes,
            hours,
            days,
            months,
            // Normalize Sunday only after expanding ranges such as 1-7/2.
            weekdays: (weekdays & 0x7f) | (weekdays >> 7),
            require_both_days,
        })
    }

    pub(super) fn matches_date(&self, month: u8, day: u8, weekday: u8) -> bool {
        if !(1..=12).contains(&month) || !(1..=31).contains(&day) || weekday > 7 {
            return false;
        }
        if self.months & (1 << month) == 0 {
            return false;
        }
        let in_month = self.days & (1 << day) != 0;
        let in_week = self.weekdays & (1 << (weekday % 7)) != 0;
        if self.require_both_days {
            in_month && in_week
        } else {
            in_month || in_week
        }
    }
}

fn number(text: &str) -> Option<u8> {
    if text.bytes().all(|byte| byte.is_ascii_digit()) {
        text.parse().ok()
    } else {
        None
    }
}

fn field(text: &str, name: &str, min: u8, max: u8, names: &[&str]) -> Result<u64, String> {
    let endpoint = |token: &str| {
        number(token)
            .or_else(|| {
                names
                    .iter()
                    .position(|n| n.eq_ignore_ascii_case(token))
                    .map(|i| min + i as u8)
            })
            .filter(|n| (min..=max).contains(n))
            .ok_or_else(|| format!("invalid {name} value {token:?}, expected {min}..={max}"))
    };
    let mut bits = 0;
    for item in text.split(',') {
        let (base, step) = match item.split_once('/') {
            None => (item, 1),
            Some((base, step)) => {
                if base != "*" && !base.contains('-') {
                    return Err(format!("{name} step requires * or a range in {item:?}"));
                }
                let step = number(step)
                    .filter(|n| (1..=max).contains(n))
                    .ok_or_else(|| format!("invalid {name} step {step:?}, expected 1..={max}"))?;
                (base, step)
            }
        };
        let (start, end) = if base == "*" {
            (min, max)
        } else if let Some((from, to)) = base.split_once('-') {
            let start = endpoint(from)?;
            let mut end = endpoint(to)?;
            // MON-SUN runs through day 7. SUN-SUN stays a single day,
            // and numeric 0 never makes a descending range valid.
            if start > end && to.eq_ignore_ascii_case("sun") {
                end = 7;
            }
            (start, end)
        } else {
            let n = endpoint(base)?;
            (n, n)
        };
        if start > end {
            return Err(format!("descending {name} range {base:?}"));
        }
        for n in (start..=end).step_by(usize::from(step)) {
            bits |= 1 << n;
        }
    }
    Ok(bits)
}

#[cfg(test)]
mod tests {
    use super::Cron;

    #[test]
    fn wildcards_cover_each_valid_bit_once() {
        let cron = Cron::parse("* * * * *").unwrap();
        assert_eq!(cron.minutes, (1 << 60) - 1);
        assert_eq!(cron.hours, (1 << 24) - 1);
        assert_eq!(cron.days, u32::MAX - 1);
        assert_eq!(cron.months, (1 << 13) - 2);
        assert_eq!(cron.weekdays, 0b111_1111);
    }

    #[test]
    fn lists_ranges_names_and_steps_use_their_first_value_as_origin() {
        let cron = Cron::parse(" 2,10-20/5,59  0,12,23\t1,15,31 jan,Mar-jUL/2,12 SUN,tUe-Thu,6-7 ")
            .unwrap();
        assert_eq!(
            cron.minutes,
            (1 << 2) | (1 << 10) | (1 << 15) | (1 << 20) | (1 << 59)
        );
        assert_eq!(cron.hours, 1 | (1 << 12) | (1 << 23));
        assert_eq!(cron.days, (1 << 1) | (1 << 15) | (1 << 31));
        assert_eq!(
            cron.months,
            (1 << 1) | (1 << 3) | (1 << 5) | (1 << 7) | (1 << 12)
        );
        assert_eq!(cron.weekdays, 0b101_1101);

        let cron = Cron::parse("*/15 */6 */2 */3 1-7/2").unwrap();
        assert_eq!(cron.minutes, 1 | (1 << 15) | (1 << 30) | (1 << 45));
        assert_eq!(cron.hours, 1 | (1 << 6) | (1 << 12) | (1 << 18));
        assert_eq!(cron.days, 0xaaaa_aaaa);
        assert_eq!(cron.months, (1 << 1) | (1 << 4) | (1 << 7) | (1 << 10));
        assert_eq!(cron.weekdays, 0b010_1011);
    }

    #[test]
    fn sunday_has_one_bit_and_does_not_match_other_weekdays() {
        let cron = Cron::parse("0 0 * * SUN").unwrap();
        assert_eq!(cron, Cron::parse("0 0 * * 0").unwrap());
        assert_eq!(cron, Cron::parse("0 0 * * 7").unwrap());
        assert_eq!(cron.weekdays, 1);
        assert!(cron.matches_date(12, 31, 0));
        assert!(cron.matches_date(12, 31, 7));
        assert!(!cron.matches_date(12, 31, 1));
    }

    #[test]
    fn named_sunday_can_end_a_range_without_permitting_descending_numbers() {
        for (range, equivalent) in [
            ("MON-sUn", "1-7"),
            ("Fri-Sun/2", "5,7"),
            ("SUN-TUE", "0-2"),
            ("SUN-SUN", "0"),
        ] {
            let parse = |week| Cron::parse(&format!("0 0 * * {week}")).unwrap();
            assert_eq!(parse(range), parse(equivalent));
        }
        assert!(Cron::parse("0 0 * * 1-0").is_err());
        assert!(Cron::parse("0 0 * * MON-0").is_err());
    }

    #[test]
    fn month_is_required_and_day_fields_use_their_leading_star() {
        let either = Cron::parse("0 9 13 OCT FRI").unwrap();
        assert!(either.matches_date(10, 13, 4));
        assert!(either.matches_date(10, 12, 5));
        assert!(!either.matches_date(10, 12, 4));
        assert!(!either.matches_date(9, 13, 5));
        let both = Cron::parse("0 9 */2 * MON").unwrap();
        assert!(both.matches_date(1, 3, 1));
        assert!(!both.matches_date(1, 2, 1));
        assert!(!both.matches_date(1, 3, 2));
        let both = Cron::parse("0 9 13 * */2").unwrap();
        assert!(both.matches_date(1, 13, 2));
        assert!(!both.matches_date(1, 13, 1));
        assert!(!both.matches_date(1, 12, 2));
        // An explicitly listed full range has the same bits as '*', but
        // is still restricted for the purpose of the day-field rule.
        let either = Cron::parse("0 9 1-31 * FRI").unwrap();
        assert!(either.matches_date(1, 10, 2));
    }

    #[test]
    fn rejects_malformed_fields_out_of_range_values_and_oversized_expressions() {
        for value in [
            "",
            "* * * *",
            "* * * * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * 32 * *",
            "* * * 0 *",
            "* * * 13 *",
            "* * * * 8",
            "1, * * * *",
            ",1 * * * *",
            "1,,2 * * * *",
            "1- * * * *",
            "-1 * * * *",
            "+1 * * * *",
            "1-2-3 * * * *",
            "9-2 * * * *",
            "* * * DEC-JAN *",
            "* * * * FRI-MON",
            "*/0 * * * *",
            "*/ * * * *",
            "*/+2 * * * *",
            "1/2 * * * *",
            "1-2/0 * * * *",
            "1-2/1/2 * * * *",
            "*/999999 * * * *",
            "JAN * * * *",
            "* * * SEPT *",
            "* * * MON *",
            "* * * * Friday",
            "* * * * SUN/2",
            "* * * * */MON",
            "* * L * *",
            "* * ? * *",
            "@daily",
        ] {
            assert!(Cron::parse(value).is_err(), "accepted {value:?}");
        }
        assert!(Cron::parse(&format!("{:256}", "* * * * *")).is_ok());
        assert!(Cron::parse(&format!("{:257}", "* * * * *")).is_err());
    }
}
