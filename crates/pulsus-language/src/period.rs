//! Whether a month, whose figures are only known whole, counts in a range of
//! time.

/// From `from_ms` on and before `until_ms`, in Unix milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Range {
    pub from_ms: i64,
    pub until_ms: i64,
}

/// Whether `range` holds more than half of `period`, or exactly its first
/// half. So of two ranges that meet within a period, one counts it.
pub fn mostly_held(period: Range, range: &Range) -> bool {
    let whole = period.until_ms - period.from_ms;
    let from = range.from_ms.max(period.from_ms);
    let held = range.until_ms.min(period.until_ms).saturating_sub(from);
    let other = whole.saturating_sub(held);
    held > other || (held == other && range.from_ms <= period.from_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = 86_400_000;
    /// 1 November 2026.
    const NOVEMBER: i64 = 1_793_491_200_000;

    /// A-T3.
    #[test]
    fn a_month_counts_once() {
        let range = |from_ms, until_ms| Range { from_ms, until_ms };
        let november = range(NOVEMBER, NOVEMBER + 30 * DAY);
        let counts = |from, until| mostly_held(november, &range(NOVEMBER + from, NOVEMBER + until));
        let second = 1000;
        for (from, until, expected) in [
            (0, 30 * DAY, true),
            (-40 * DAY, 40 * DAY, true),
            // Its first half, and a second less.
            (0, 15 * DAY, true),
            (-DAY, 15 * DAY, true),
            (0, 15 * DAY - second, false),
            (second, 15 * DAY, false),
            // Its second half, and a second more.
            (15 * DAY, 30 * DAY, false),
            (15 * DAY - second, 30 * DAY, true),
            // Half of it, and neither the first nor the second.
            (5 * DAY, 20 * DAY, false),
            (5 * DAY, 20 * DAY + second, true),
            (9 * DAY, 19 * DAY, false),
            // None of it.
            (30 * DAY, 90 * DAY, false),
            (-90 * DAY, 0, false),
        ] {
            assert_eq!(counts(from, until), expected, "{from} to {until}");
        }

        // Every month of 2024 to 2027, cut at every day.
        let mut start = 1_704_067_200_000;
        for year in 2024..2028 {
            let february = if year == 2024 { 29 } else { 28 };
            for days in [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31] {
                let month = range(start, start + days * DAY);
                for day in 0..=days {
                    let cut = start + day * DAY;
                    let sides = [range(start - DAY, cut), range(cut, month.until_ms + DAY)];
                    let counted = sides.iter().filter(|side| mostly_held(month, side)).count();
                    assert_eq!(counted, 1, "{year}, {days} days, cut at {day}");
                }
                start = month.until_ms;
            }
        }
    }
}
