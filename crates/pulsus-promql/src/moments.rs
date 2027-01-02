//! When an expression inside a window is worked out (issue #1171): which
//! multiples of a window's step the query needs, and whether those are all
//! there are between the first and the last.

use crate::plan::{WindowMoments, window_moments};

/// A window `[range:step] (offset o)? (@ t)?`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WindowShape {
    pub(crate) range_ms: i64,
    pub(crate) step_ms: i64,
    pub(crate) offset_ms: i64,
    pub(crate) at_ms: Option<i64>,
}

/// The moments at which an expression is worked out: the query's steps, or
/// those that the windows around it need.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Moments {
    pub(crate) first_ms: i64,
    pub(crate) last_ms: i64,
    /// The most that one is after the one before; 0 of a single one.
    widest_ms: i64,
    /// Whether each is that much after the one before.
    are_even: bool,
}

/// What a window needs of the expression inside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Inside {
    pub(crate) moments: Moments,
    /// Whether the windows leave no time between them, so that it is every
    /// multiple of the step from the first moment to the last.
    pub(crate) is_whole: bool,
}

/// The most windows with time between them that are looked at one by one.
const MOST_WINDOWS: i64 = 11_000;

impl Moments {
    /// Each `step_ms` from `first_ms` to `last_ms`, which is one of them.
    pub(crate) fn every(step_ms: i64, first_ms: i64, last_ms: i64) -> Moments {
        Moments {
            first_ms,
            last_ms,
            widest_ms: if first_ms == last_ms { 0 } else { step_ms },
            are_even: true,
        }
    }

    /// The moments of what stands inside `window`, which is itself worked out
    /// at these. `None`: there is none, or it is not known, as the windows
    /// leave time between them and are unevenly apart or too many.
    #[inline(never)]
    pub(crate) fn inside(self, window: &WindowShape) -> Option<Inside> {
        let around = window
            .at_ms
            .map_or(self, |at_ms| Moments::every(0, at_ms, at_ms));
        let is_whole = around.widest_ms <= window.range_ms;
        let moments = match is_whole {
            true => window.needs(around.first_ms, around.last_ms),
            false => around.inside_each(window),
        };
        moments.map(|moments| Inside { moments, is_whole })
    }

    /// The moments inside `window` where it leaves time between two of these.
    fn inside_each(self, window: &WindowShape) -> Option<Moments> {
        let windows = (self.last_ms - self.first_ms) / self.widest_ms;
        if !self.are_even || windows >= MOST_WINDOWS {
            return None;
        }
        let seen_from = (0..=windows).map(|number| self.first_ms + number * self.widest_ms);
        let each = seen_from.filter_map(|moment| window.needs(moment, moment));
        each.reduce(Moments::then)
    }

    /// These, and then `later`.
    fn then(self, later: Moments) -> Moments {
        let between_ms = later.first_ms - self.last_ms;
        let widest_ms = self.widest_ms.max(between_ms).max(later.widest_ms);
        let is_as_wide = |apart_ms: i64| apart_ms == 0 || apart_ms == widest_ms;
        Moments {
            first_ms: self.first_ms,
            last_ms: later.last_ms,
            widest_ms,
            are_even: self.are_even
                && later.are_even
                && [self.widest_ms, between_ms, later.widest_ms]
                    .into_iter()
                    .all(is_as_wide),
        }
    }
}

impl WindowShape {
    /// The multiples of its step that it needs, seen from every time between
    /// `from_ms` and `to_ms`, if there is one.
    fn needs(&self, from_ms: i64, to_ms: i64) -> Option<Moments> {
        let WindowMoments {
            first_ms, last_ms, ..
        } = window_moments(from_ms, to_ms, self.range_ms, self.offset_ms, self.step_ms);
        (first_ms <= last_ms).then(|| Moments::every(self.step_ms, first_ms, last_ms))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The multiples of its step that `window` needs, seen from `around`, one
    /// by one.
    fn listed(around: &[i64], window: &WindowShape) -> Vec<i64> {
        let &WindowShape {
            range_ms,
            step_ms,
            offset_ms,
            ..
        } = window;
        let (first, last) = (around[0], around[around.len() - 1]);
        let from = (first - offset_ms - range_ms) / step_ms - 1;
        let to = (last - offset_ms) / step_ms + 1;
        let is_needed = |moment: &i64| {
            let ends = around.iter().map(|seen_from| seen_from - offset_ms);
            ends.into_iter()
                .any(|end| end - range_ms < *moment && *moment <= end)
        };
        let multiples = (from..=to).map(|number| number * step_ms);
        multiples.filter(is_needed).collect()
    }

    fn widest(moments: &[i64]) -> i64 {
        let apart = moments.windows(2).map(|pair| pair[1] - pair[0]);
        apart.max().unwrap_or(0)
    }

    fn are_even(moments: &[i64]) -> bool {
        let widest = widest(moments);
        moments.windows(2).all(|pair| pair[1] - pair[0] == widest)
    }

    /// What is said of a window, and of one inside it, is what the moments
    /// listed one by one are: for ranges, steps and offsets that divide each
    /// other and that do not. Nothing is said only where there is no moment,
    /// or where the window leaves gaps in moments that are unevenly apart.
    #[test]
    fn the_moments_are_those_listed_one_by_one() {
        let windows = |offsets: &'static [i64]| {
            let ranges = [1, 2, 3, 4, 5, 7, 10, 13].into_iter();
            let shapes = ranges.flat_map(move |range_ms| {
                let steps = [1, 2, 3, 4, 6, 10].into_iter();
                steps.flat_map(move |step_ms| {
                    offsets.iter().map(move |offset_ms| WindowShape {
                        range_ms,
                        step_ms,
                        offset_ms: *offset_ms,
                        at_ms: None,
                    })
                })
            });
            shapes.collect::<Vec<_>>()
        };
        let (outer, inner) = (windows(&[-5, 0, 3]), windows(&[0, 1]));
        let (mut wrong, mut compared, mut whole, mut unsaid) = (Vec::new(), 0, 0, 0);
        for step in [1, 2, 3, 5, 6, 7, 12, 15] {
            for (start, count) in [(0, 1), (0, 9), (-4, 9), (7, 2), (11, 31)] {
                let steps: Vec<i64> = (0..count).map(|number| start + number * step).collect();
                let query = Moments::every(step, start, start + (count - 1) * step);
                let mut check = |ctx: &str, around: &[i64], said: Option<Inside>, window| {
                    let needed = listed(around, window);
                    compared += 1;
                    let Some(Inside { moments, is_whole }) = said else {
                        unsaid += 1;
                        let has_gaps = widest(around) > window.range_ms;
                        if !(needed.is_empty() || has_gaps && !are_even(around)) {
                            wrong.push(format!("{ctx}: nothing is said"));
                        }
                        return needed;
                    };
                    whole += usize::from(is_whole);
                    let is_right = !needed.is_empty()
                        && moments.first_ms == needed[0]
                        && moments.last_ms == needed[needed.len() - 1]
                        && moments.widest_ms == widest(&needed)
                        && moments.are_even == are_even(&needed)
                        && is_whole == (widest(around) <= window.range_ms)
                        // Then a chart has the moments needed, and no other.
                        && (!is_whole || needed.len() < 2
                            || are_even(&needed) && widest(&needed) == window.step_ms);
                    if !is_right {
                        wrong.push(format!("{ctx}: {said:?}, needed {needed:?}"));
                    }
                    needed
                };
                for around in &outer {
                    let ctx = format!("{count} from {start} by {step}, {around:?}");
                    let said = query.inside(around);
                    let needed = check(&ctx, &steps, said, around);
                    let Some(said) = said.filter(|_| !needed.is_empty()) else {
                        continue;
                    };
                    for window in &inner {
                        let ctx = format!("{ctx}, inside it {window:?}");
                        check(&ctx, &needed, said.moments.inside(window), window);
                    }
                }
            }
        }
        let count = wrong.len();
        wrong.truncate(5);
        assert!(wrong.is_empty(), "{count} of {compared}: {wrong:#?}");
        // Each kind is among them, and nothing is said of few.
        assert!(whole > compared / 4 && unsaid > 0 && unsaid < compared / 4);
    }

    /// With an `@` a window is seen from that time alone.
    #[test]
    fn a_window_with_a_time_of_its_own() {
        let window = WindowShape {
            range_ms: 10,
            step_ms: 3,
            offset_ms: 1,
            at_ms: Some(20),
        };
        let inside = Moments::every(50, 0, 1000).inside(&window);
        let moments = Moments::every(3, 12, 18);
        let is_whole = true;
        assert_eq!(inside, Some(Inside { moments, is_whole }));
    }

    /// However long the request is, its cost has a bound: beyond it nothing
    /// is said of windows with gaps.
    #[test]
    fn a_long_request_is_not_listed() {
        let window = |range_ms| WindowShape {
            range_ms,
            step_ms: 2,
            offset_ms: 0,
            at_ms: None,
        };
        let year = Moments::every(7, 0, 7 * 1_000_000_000);
        assert_eq!(year.inside(&window(5)), None);
        assert!(
            year.inside(&window(7))
                .is_some_and(|inside| inside.is_whole)
        );
    }
}
