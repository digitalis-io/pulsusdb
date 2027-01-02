//! The only place that turns a request's times into windows.

use pulsus_promql::SelectorSpec;
use pulsus_promql::plan::PlanParams;
use serde::Serialize;

use crate::coverage::Limits;

/// The windows that a statement works out, in Unix milliseconds. Window `k`
/// ends at `first_end + k × step`, which is not in it, and is `range` long.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grid {
    /// The end of the first window: `@` or `start`, less `offset`.
    pub first_end: i64,
    /// 1 for an instant query.
    pub step: i64,
    /// The number of the last window: 0 with `@`.
    pub last: i64,
    pub range: i64,
    /// A chart whose windows overlap, each at its own time: one that is not
    /// whole would look like a fall in costs.
    pub rolling: bool,
    pub stamps: Stamps,
}

/// What becomes of a window at the limits of a series.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Window {
    Whole,
    /// Its costs are those of a part of it, in Unix seconds.
    Shortened(u32, u32),
    Unreported(Reason),
}

/// Why a series has no point.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    NotYetReported,
    IncompleteSource,
    /// A line lacks the amount that is asked for.
    BasisUnavailable,
}

/// The times of an answer's points: `first + k × step`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stamps {
    pub first: i64,
    pub step: i64,
    pub last: i64,
    /// All of them show window 0, as with `@`.
    pub of_one_window: bool,
}

impl Grid {
    pub fn new(selector: &SelectorSpec, params: &PlanParams) -> Grid {
        let step = params.step_ms.max(1);
        let stamps = Stamps {
            first: params.start_ms,
            step,
            last: (params.end_ms.saturating_sub(params.start_ms) / step).max(0),
            of_one_window: selector.at_ms.is_some(),
        };
        let first = selector.at_ms.unwrap_or(stamps.first);
        let range = selector.range_ms.unwrap_or(0);
        Grid {
            first_end: first.saturating_sub(selector.offset_ms),
            step,
            last: if stamps.of_one_window { 0 } else { stamps.last },
            range,
            rolling: params.step_ms > 0 && range > step && !stamps.of_one_window,
            stamps,
        }
    }

    /// Between which Unix seconds, the second one not in it, a charge starts
    /// that is in a window.
    pub fn span(&self) -> (u32, u32) {
        (self.seconds(0).0, self.seconds(self.last).1)
    }

    /// The same of one window.
    fn seconds(&self, number: i64) -> (u32, u32) {
        let end = self
            .first_end
            .saturating_add(number.saturating_mul(self.step));
        (
            first_second(end.saturating_sub(self.range)),
            first_second(end),
        )
    }

    /// Whether a charge within the limits can be in a window.
    pub fn reaches(&self, limits: Limits) -> bool {
        (0..=self.last).any(|number| {
            let (from, until) = self.seconds(number);
            from.max(limits.from) < until.min(limits.until)
        })
    }

    /// The numbers of the windows that are shown where they have charges,
    /// the second one not among them.
    pub fn reported(&self, limits: Limits) -> (u32, u32) {
        let windows = 0..u32::try_from(self.last + 1).unwrap_or(u32::MAX);
        if !self.rolling {
            return (windows.start, windows.end);
        }
        let first = |is_it: &dyn Fn((u32, u32)) -> bool| {
            let (mut low, mut high) = (windows.start, windows.end);
            while low < high {
                let middle = low + (high - low) / 2;
                if is_it(self.seconds(i64::from(middle))) {
                    high = middle;
                } else {
                    low = middle + 1;
                }
            }
            low
        };
        (
            first(&|(from, _)| begins_complete(from, limits)),
            first(&|(_, until)| !ends_complete(until, limits)),
        )
    }

    pub fn window(&self, number: i64, limits: Limits) -> Window {
        let (from, until) = self.seconds(number);
        if begins_complete(from, limits) && ends_complete(until, limits) {
            return Window::Whole;
        }
        let (kept_from, kept_until) = (from.max(limits.from), until.min(limits.until));
        if kept_from < kept_until && !self.rolling {
            return Window::Shortened(kept_from, kept_until);
        }
        Window::Unreported(if ends_complete(until, limits) {
            Reason::IncompleteSource
        } else {
            Reason::NotYetReported
        })
    }
}

/// Whether costs are complete from a window's beginning on.
fn begins_complete(from: u32, limits: Limits) -> bool {
    from >= limits.from
}

/// Whether costs are complete up to a window's end.
fn ends_complete(until: u32, limits: Limits) -> bool {
    until <= limits.until
}

/// The first whole second at `time` or after it, as far as a column can hold
/// it: charges start at whole seconds.
fn first_second(time: i64) -> u32 {
    let second = time.div_euclid(1_000) + i64::from(time.rem_euclid(1_000) > 0);
    second.clamp(0, i64::from(u32::MAX)) as u32
}

impl Stamps {
    /// How many points show one window.
    pub fn of_each_window(&self) -> u64 {
        if self.of_one_window {
            self.last.unsigned_abs().saturating_add(1)
        } else {
            1
        }
    }

    /// The times of the points that show window `number`.
    pub fn of_window(&self, number: u64) -> impl Iterator<Item = i64> + '_ {
        let number = i64::try_from(number).unwrap_or(i64::MAX);
        let numbers = if self.of_one_window {
            0..=self.last
        } else {
            number..=number
        };
        numbers.map(|number| self.first.saturating_add(number.saturating_mul(self.step)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::testing::{DAY, DECEMBER, Times, planned};

    const SECOND: i64 = 1_000;
    const MOST_SECONDS: u32 = u32::MAX;

    /// A query's range, its request, the first end, the step, the last number
    /// and the range of its windows, their seconds, and the points' times.
    type Case<'a> = (&'a str, Times, [i64; 4], [u32; 2], &'a [i64]);

    /// T4.
    #[test]
    fn times_into_windows() {
        let chart = Times::chart(DECEMBER - 29 * DAY, DECEMBER, DAY);
        let three_points = Times::chart(DECEMBER, DECEMBER + 2 * DAY, DAY);
        let cases: Vec<Case<'_>> = vec![
            (
                "[30d]",
                Times::instant(DECEMBER),
                [1_796_083_200_000, 1, 0, 2_592_000_000],
                [1_793_491_200, 1_796_083_200],
                &[1_796_083_200_000],
            ),
            (
                "[1d]",
                chart,
                [1_793_577_600_000, DAY, 29, DAY],
                [1_793_491_200, 1_796_083_200],
                &[],
            ),
            (
                "[31d] offset 30d",
                Times::instant(DECEMBER),
                [1_793_491_200_000, 1, 0, 31 * DAY],
                [1_790_812_800, 1_793_491_200],
                &[1_796_083_200_000],
            ),
            (
                "[1d] offset -1d",
                Times::instant(DECEMBER),
                [1_796_169_600_000, 1, 0, DAY],
                [1_796_083_200, 1_796_169_600],
                &[1_796_083_200_000],
            ),
            (
                "[30d] @ 1796083200",
                three_points,
                [1_796_083_200_000, DAY, 0, 30 * DAY],
                [1_793_491_200, 1_796_083_200],
                &[1_796_083_200_000, 1_796_169_600_000, 1_796_256_000_000],
            ),
            (
                "[1d] @ 1796083200 offset 1d",
                three_points,
                [1_795_996_800_000, DAY, 0, DAY],
                [1_795_910_400, 1_795_996_800],
                &[1_796_083_200_000, 1_796_169_600_000, 1_796_256_000_000],
            ),
            // The end is off the grid.
            (
                "[1d]",
                Times::chart(DECEMBER, DECEMBER + 2 * DAY - 1, DAY),
                [1_796_083_200_000, DAY, 1, DAY],
                [1_795_996_800, 1_796_169_600],
                &[1_796_083_200_000],
            ),
            // Charges start at whole seconds: the next ones are the first in.
            (
                "[2s]",
                Times::instant(DECEMBER + 500),
                [1_796_083_200_500, 1, 0, 2 * SECOND],
                [1_796_083_199, 1_796_083_201],
                &[1_796_083_200_500],
            ),
            (
                "[1d]",
                Times::instant(-365 * DAY),
                [-31_536_000_000, 1, 0, DAY],
                [0, 0],
                &[-31_536_000_000],
            ),
            // The year 2200.
            (
                "[1d]",
                Times::instant(7_258_118_400_000),
                [7_258_118_400_000, 1, 0, DAY],
                [MOST_SECONDS, MOST_SECONDS],
                &[7_258_118_400_000],
            ),
        ];
        for (range, times, [first_end, step, last, length], [from, until], stamps) in cases {
            let (_, plan) = planned(&format!("sum_over_time(costql:effective{range})"), times);
            let grid = Grid::new(&plan.selectors[0], &plan.params);
            assert_eq!(
                (grid.first_end, grid.step, grid.last, grid.range),
                (first_end, step, last, length),
                "{range}"
            );
            assert_eq!(grid.span(), (from, until), "{range}");
            if !stamps.is_empty() {
                let of_first: Vec<i64> = grid.stamps.of_window(0).collect();
                assert_eq!(of_first, stamps, "{range}");
                assert_eq!(grid.stamps.of_each_window(), stamps.len() as u64, "{range}");
            }
        }
        let (_, plan) = planned("sum_over_time(costql:effective[1d])", chart);
        let grid = Grid::new(&plan.selectors[0], &plan.params);
        assert_eq!(
            grid.stamps.of_window(9).collect::<Vec<_>>(),
            [1_794_355_200_000]
        );

        // The largest times do not panic.
        for (at, moved) in [
            (i64::MAX, i64::MIN),
            (i64::MIN, i64::MAX),
            (i64::MAX, i64::MAX),
        ] {
            let mut spec = plan.selectors[0].clone();
            (spec.offset_ms, spec.range_ms) = (moved, Some(i64::MAX));
            let params = PlanParams {
                start_ms: at,
                end_ms: i64::MAX,
                step_ms: 1,
                ..plan.params
            };
            for fixed in [None, Some(at)] {
                spec.at_ms = fixed;
                let grid = Grid::new(&spec, &params);
                let (from, until) = grid.span();
                assert!(from <= until);
                assert!(grid.stamps.of_each_window() > 0);
                let _ = grid.stamps.of_window(u64::MAX).next();
            }
        }
    }

    /// T7: a source that is complete from 2 November, 00:00, to 2 December,
    /// 08:00.
    #[test]
    fn windows_at_the_limits() {
        const HOUR: i64 = 3_600_000;
        const FROM: u32 = 1_793_577_600;
        const UNTIL: u32 = 1_796_198_400;
        const LIMITS: Limits = Limits {
            from: FROM,
            until: UNTIL,
        };
        const LATE: Window = Window::Unreported(Reason::NotYetReported);
        const EARLY: Window = Window::Unreported(Reason::IncompleteSource);
        let (start, cutoff) = (i64::from(FROM) * SECOND, i64::from(UNTIL) * SECOND);
        let grid_of = |range: &str, times: Times| {
            let (_, plan) = planned(&format!("sum_over_time(costql:effective{range})"), times);
            Grid::new(&plan.selectors[0], &plan.params)
        };
        let windows = |grid: &Grid, limits: Limits| -> Vec<Window> {
            (0..=grid.last)
                .map(|number| grid.window(number, limits))
                .collect()
        };
        let of_last = |from: i64| Window::Shortened((from / SECOND) as u32, UNTIL);
        let of_first = |until: i64| Window::Shortened(FROM, (until / SECOND) as u32);
        let whole = Window::Whole;
        let next_day = cutoff - 8 * HOUR + DAY;
        let cases: [(&str, Times, &[Window]); 15] = [
            // Windows that overlap.
            (
                "[1d]",
                Times::chart(cutoff - HOUR, cutoff + 2 * HOUR, HOUR),
                &[whole, whole, LATE, LATE],
            ),
            (
                "[1d]",
                Times::chart(start + DAY - HOUR, start + DAY + HOUR, HOUR),
                &[EARLY, whole, whole],
            ),
            // Windows as long as the step.
            (
                "[1h]",
                Times::chart(cutoff - HOUR, cutoff + 2 * HOUR, HOUR),
                &[whole, whole, LATE, LATE],
            ),
            (
                "[1h]",
                Times::chart(start, start + HOUR, HOUR),
                &[EARLY, whole],
            ),
            (
                "[1d]",
                Times::chart(next_day, next_day + DAY, DAY),
                &[of_last(next_day - DAY), LATE],
            ),
            // With gaps between them.
            (
                "[1h]",
                Times::chart(cutoff, cutoff + DAY, DAY),
                &[whole, LATE],
            ),
            // One second about each limit, at one time.
            ("[1h]", Times::instant(cutoff - SECOND), &[whole]),
            ("[1h]", Times::instant(cutoff), &[whole]),
            (
                "[1h]",
                Times::instant(cutoff + SECOND),
                &[of_last(cutoff + SECOND - HOUR)],
            ),
            ("[1h]", Times::instant(start + HOUR + SECOND), &[whole]),
            ("[1h]", Times::instant(start + HOUR), &[whole]),
            (
                "[1h]",
                Times::instant(start + HOUR - SECOND),
                &[of_first(start + HOUR - SECOND)],
            ),
            (
                "[2d]",
                Times::instant(start + DAY),
                &[of_first(start + DAY)],
            ),
            // One that holds both.
            (
                "[60d]",
                Times::instant(cutoff + DAY),
                &[Window::Shortened(FROM, UNTIL)],
            ),
            // One window for a chart's every time.
            (
                "[30d] @ 1796299200",
                Times::chart(cutoff, cutoff + DAY, DAY),
                &[of_last(1_796_299_200_000 - 30 * DAY)],
            ),
        ];
        for (range, times, expected) in cases {
            let grid = grid_of(range, times);
            // Of windows that overlap the statement gives the whole ones,
            // and of all others every one.
            let (first, until) = grid.reported(LIMITS);
            let given: Vec<bool> = (0..expected.len() as u32)
                .map(|number| (first..until).contains(&number))
                .collect();
            let is_given = |window: &Window| !grid.rolling || *window == whole;
            let expected_given = expected.iter().map(is_given).collect();
            assert_eq!(
                (windows(&grid, LIMITS), given),
                (expected.to_vec(), expected_given),
                "{range} {}",
                times.start
            );
        }
        // Where nothing is complete before the limits' end, and none are set.
        let none = Limits { from: 0, until: 0 };
        assert_eq!(
            windows(&grid_of("[1h]", Times::instant(cutoff)), none),
            [LATE]
        );
        let later = Times::instant(cutoff + DAY);
        assert_eq!(windows(&grid_of("[1h]", later), Limits::NONE), [whole]);
    }
}
