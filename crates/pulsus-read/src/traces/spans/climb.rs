//! The walk of a spanset holding `>>` or `<<` (issue #1094), evaluated in one
//! pass per trace, without recursion.
//!
//! A trace's spans are one array sorted by span id. Each filter is one
//! array of flags beside it, written once, and each operator reads its
//! operands' arrays and adds one, so the statement grows by a step for each
//! operator, whatever its operands are.
//!
//! A flag is not 0 when the span is in the operand, and its bits say through
//! which filters: a span id stored more than once keeps the copies those
//! filters match, and no other.
//!
//! A climb's element holds the span its chain has reached, the links to it
//! and what the chain met; every round reads that of the span reached, so
//! the reach doubles, and `ceil(log2(spans + 1))` rounds walk every chain to
//! its end. A round is a sort of the array, never a lookup through a
//! captured array, as [`super::numbering`]'s is: memory grows with the
//! trace's spans, not their square.
//!
//! `>` and `<` are a climb of one link, so one round.
//!
//! After the last round an element still pointing at a span is in, or
//! under, a loop; any other has walked its whole chain.

use pulsus_traceql::{StructuralModifier, StructuralOp};

use super::structural::mirror;
use crate::traces::sql_text::names_a_parent;

/// Per trace that `{need}` keeps: `nodes`, `(span_id, parent, …)`
/// per span; `ids`, its span ids sorted; `hops`, one
/// `(parent's index or 0, links)` per span; and each filter's flags. A
/// parent that is empty or the span itself is no link; one not stored in the
/// window is a link the chain ends at.
const TRACES: &str = r"SELECT trace_id, nodes, arrayMap(x -> x.1, nodes) AS ids, {flags},
       arrayMap((x, y) -> (y.2, toUInt32({has_parent})), nodes,
                arraySort(y -> y.1, arrayFilter(y -> y.1 > 0,
                  arrayMap((k, f) -> if(k.2 = 1 AND f.2 = 0 AND f.1 = k.1 AND k.1 != toFixedString('', 8), (k.3, f.3), (if(k.2 = 1, k.3, 0), 0)),
                           linked, arrayFill(z -> z.2 = 0, linked))))) AS hops
FROM (SELECT trace_id, nodes,
             arraySort(arrayConcat(arrayMap((x, j) -> (x.1, 0, j), nodes, arrayEnumerate(nodes)),
                                   arrayMap((x, j) -> (if(x.2 = x.1, toFixedString('', 8), x.2), 1, j), nodes, arrayEnumerate(nodes)))) AS linked
      FROM (SELECT trace_id, arraySort(groupArray((span_id, parent, {names}))) AS nodes
            FROM (SELECT trace_id, span_id,
                         max(parent_span_id) AS parent,
                         {columns}
                  FROM {spans} WHERE {read}
                    AND trace_id IN (SELECT trace_id FROM {spans} WHERE {read} GROUP BY trace_id
                                     HAVING {need})
                  GROUP BY trace_id, span_id)
            GROUP BY trace_id
            SETTINGS max_block_size = 256))";

/// The climb up from every span. `acc` is `(reached, links to it, links to
/// the nearest seed above or 0, 1 when the span is a seed)`; the sorted
/// array holds each span before the spans asking for it.
const ABOVE: &str = r"arrayFold((acc, r) -> arrayMap(c -> arrayMap((t, y) -> (y.2, toUInt32(t.2 + y.3), if(t.3 > 0, t.3, if(y.4 > 0, toUInt32(t.2 + y.4 - 1), toUInt32(0))), t.4),
                                              acc,
                                              arraySort(y -> y.1, arrayFilter(y -> y.1 > 0,
                                                arrayMap((k, f) -> (k.1, f.2, f.3, f.4), c, arrayFill(z -> z.1 = 0, c))))),
                                            [arraySort((v, k) -> k,
                                               arrayConcat(arrayMap(t -> (toUInt32(0), t.1, t.2, if(t.4 = 1, toUInt32(1), if(t.3 > 0, toUInt32(t.3 + 1), toUInt32(0)))), acc),
                                                           arrayMap((t, j) -> (j, toUInt32(0), toUInt32(0), toUInt32(0)), acc, arrayEnumerate(acc))),
                                               arrayConcat(arrayMap(j -> toUInt64(j) * 2, arrayEnumerate(acc)),
                                                           arrayMap(t -> toUInt64(t.1) * 2 + 1, acc)))])[1],
                 {rounds}, arrayMap((t, s) -> (t.1, t.2, toUInt32(0), toUInt32(s != 0)), hops, {seed}))";

/// The climb up from every span, marking what it passes. `acc` is
/// `(reached, links to it, 1 when a seed is below the span, 1 when the span
/// is a seed)`; the sorted array holds the seeds and marked spans pointing
/// at a span, the span, and the spans asking for it.
const BELOW: &str = r"arrayFold((acc, r) -> arrayMap(c -> arrayMap((t, y, m) -> (y.2, toUInt32(t.2 + y.3), m, t.4),
                                              acc,
                                              arraySort(y -> y.1, arrayFilter(y -> y.1 > 0,
                                                arrayMap((k, f) -> if(k.2 = 2 AND f.2 = 1, (k.3, f.4, f.5), (k.3, toUInt32(0), toUInt32(0))),
                                                         c, arrayFill(z -> z.2 = 1, c)))),
                                              arrayMap(y -> y.2, arrayFilter(y -> y.1 = 1,
                                                arrayMap((k, f) -> (k.2, toUInt32(k.6 = 1 OR (f.2 = 0 AND f.1 = k.1))),
                                                         c, arrayFill(z -> z.2 != 1, c))))),
                                            [arraySort((v, k) -> k,
                                               arrayConcat(arrayMap(t -> (t.1, 0, toUInt32(0), toUInt32(0), toUInt32(0), toUInt32(0)), arrayFilter(t -> t.3 = 1 OR t.4 = 1, acc)),
                                                           arrayMap((t, j) -> (j, 1, toUInt32(0), t.1, t.2, t.3), acc, arrayEnumerate(acc)),
                                                           arrayMap((t, j) -> (t.1, 2, j, toUInt32(0), toUInt32(0), toUInt32(0)), acc, arrayEnumerate(acc))),
                                               arrayConcat(arrayMap(t -> toUInt64(t.1) * 3, arrayFilter(t -> t.3 = 1 OR t.4 = 1, acc)),
                                                           arrayMap(j -> toUInt64(j) * 3 + 1, arrayEnumerate(acc)),
                                                           arrayMap(t -> toUInt64(t.1) * 3 + 2, acc)))])[1],
                 {rounds}, arrayMap((t, s) -> (t.1, t.2, toUInt32(0), toUInt32(s != 0)), hops, {seed}))";

/// The rounds that walk every chain of a trace to its end; none when the
/// trace has no seed or no candidate.
const ROUNDS: &str = "range(if(arrayMax({seed}) > 0 AND arrayMax({cand}) > 0, toUInt32(ceil(log2(length(ids) + 1))), 0))";

/// 1 for each span with a seed above it. A candidate whose chain is longer
/// than the depth and met no seed within it is refused.
const FOUND_ABOVE: &str = "arrayMap((c, t) -> throwIf(c != 0 AND t.1 = 0 AND t.2 > {depth} AND (t.3 = 0 OR t.3 > {depth}), '{overflow}') + (t.3 > 0), {cand}, {climb})";

/// 1 for each span with a seed below it. A seed whose chain is longer than
/// the depth is refused.
const FOUND_BELOW: &str = "arrayMap(t -> throwIf(t.4 = 1 AND t.1 = 0 AND t.2 > {depth}, '{overflow}') + (t.3 = 1), {climb})";

/// 1 for each span with a seed one link above, or below, it.
const FOUND_ONE_LINK: &str = "arrayMap(t -> toUInt8(t.3 > 0), {climb})";

/// 1 for each span with a seed, other than itself, under its parent. The
/// spans are sorted by parent, seeds first: such a seed is the last one
/// before the span or, for a parent's first seed, the next span.
const FOUND_BESIDE: &str = r"arrayMap(c -> arrayMap(y -> y.2, arraySort(y -> y.1,
                   arrayMap((k, p, n) -> (k.3, toUInt8(k.1 != toFixedString('', 8) AND ((p.2 = 0 AND p.1 = k.1) OR (n.2 = 0 AND n.1 = k.1)))),
                            c, arrayPushFront(arrayPopBack(arrayFill(z -> z.2 = 0, c)), (toFixedString('', 8), 1, 0)),
                            arrayPushBack(arrayPopFront(c), (toFixedString('', 8), 1, 0))))),
                 [arraySort(arrayMap((x, s, j) -> (x.2, toUInt8(s = 0), j), nodes, {seed}, arrayEnumerate(nodes)))])[1]";

/// One spanset's walk: its filters' flags, then a relation per operator.
#[derive(Default)]
pub(super) struct Walk {
    filters: Vec<String>,
    /// The operators in the order they run, each the expression of the flags
    /// it adds, `r1`, `r2`, ….
    steps: Vec<String>,
}

/// A spanset of the walk.
pub(super) struct Operand {
    /// The name of its array of flags.
    flags: String,
    /// The condition a trace meets when it can hold a span of it.
    need: String,
    /// The filters its spans are in it through, by index.
    sources: Vec<usize>,
}

impl Walk {
    /// The spans `condition` keeps.
    pub(super) fn filter(&mut self, condition: String) -> Operand {
        let index = match self.filters.iter().position(|held| *held == condition) {
            Some(index) => index,
            None => {
                self.filters.push(condition);
                self.filters.len() - 1
            }
        };
        Operand {
            flags: format!("f{}", index + 1),
            need: format!("countIf({}) > 0", self.filters[index]),
            sources: vec![index],
        }
    }

    fn step(&mut self, expression: String, need: String, sources: Vec<usize>) -> Operand {
        self.steps.push(expression);
        Operand {
            flags: format!("r{}", self.steps.len()),
            need,
            sources,
        }
    }

    /// `left && right`: both sides' spans in a trace holding both.
    pub(super) fn both(&mut self, left: &Operand, right: &Operand) -> Operand {
        let (left_flags, right_flags) = (&left.flags, &right.flags);
        self.step(
            format!(
                "arrayMap((a, b) -> if(arrayMax({left_flags}) > 0 AND arrayMax({right_flags}) > 0, bitOr(a, b), 0), {left_flags}, {right_flags})"
            ),
            format!("({} AND {})", left.need, right.need),
            joined(left, right),
        )
    }

    /// `left || right`.
    pub(super) fn either(&mut self, left: &Operand, right: &Operand) -> Operand {
        self.step(
            format!(
                "arrayMap((a, b) -> bitOr(a, b), {}, {})",
                left.flags, right.flags
            ),
            format!("({} OR {})", left.need, right.need),
            joined(left, right),
        )
    }

    /// `left <op> right`; `>>` and `<<` refuse a chain deeper than
    /// `max_depth` links.
    pub(super) fn relate(
        &mut self,
        op: StructuralOp,
        modifier: StructuralModifier,
        left: &Operand,
        right: &Operand,
        max_depth: u32,
    ) -> Operand {
        let (left_flags, right_flags) = (&left.flags, &right.flags);
        let of_right = found(op, left_flags, right_flags, max_depth);
        let both = format!("({} AND {})", left.need, right.need);
        match modifier {
            StructuralModifier::Plain => self.step(
                format!("arrayMap((c, w) -> if(w = 1, c, 0), {right_flags}, {of_right})"),
                both,
                right.sources.clone(),
            ),
            StructuralModifier::Negated => self.step(
                format!("arrayMap((c, w) -> if(w = 0, c, 0), {right_flags}, {of_right})"),
                // The left side is not needed, and still evaluated: its
                // filters can refuse a span.
                format!("({} AND NOT ignore({}))", right.need, left.need),
                right.sources.clone(),
            ),
            StructuralModifier::Union => {
                let of_left = found(mirror(op), right_flags, left_flags, max_depth);
                self.step(
                    format!(
                        "arrayMap((c, w, a, v) -> bitOr(if(w = 1, c, 0), if(v = 1, a, 0)), \
                         {right_flags}, {of_right}, {left_flags}, {of_left})"
                    ),
                    both,
                    joined(left, right),
                )
            }
        }
    }

    /// Whether a span row is in `result`: a predicate over the rows of
    /// `spans` that `read` keeps.
    pub(super) fn predicate(&self, result: &Operand, spans: &str, read: &str) -> String {
        let each = |render: &dyn Fn(usize, &String) -> String| {
            let parts: Vec<String> = self
                .filters
                .iter()
                .enumerate()
                .map(|(index, condition)| render(index, condition))
                .collect();
            parts.join(", ")
        };
        let mut from = super::search::fill(
            TRACES,
            &[
                (
                    "flags",
                    &each(&|index, _| {
                        format!("arrayMap(x -> x.{}, nodes) AS f{}", index + 3, index + 1)
                    }),
                ),
                ("names", &each(&|index, _| format!("f{}", index + 1))),
                (
                    "columns",
                    &each(&|index, condition| {
                        format!(
                            "if(countIf({condition}) > 0, {}, 0) AS f{}",
                            bit(index),
                            index + 1
                        )
                    }),
                ),
                ("has_parent", &names_a_parent("x.2", "x.1")),
                ("spans", spans),
                ("read", read),
                ("need", &result.need),
            ],
        );
        for (index, step) in self.steps.iter().enumerate() {
            from = format!("SELECT *, {step} AS r{}\nFROM ({from})", index + 1);
        }
        let flags = &result.flags;
        match result.sources[..] {
            // One filter: the id says it all. A plain set test, which the
            // database answers without a read when the set is empty.
            [only] => format!(
                "({} AND (trace_id, span_id) IN (SELECT trace_id, \
                 arrayJoin(arrayFilter((id, m) -> m != 0, ids, {flags}))\nFROM ({from})))",
                self.filters[only]
            ),
            _ => {
                let through: Vec<String> = result
                    .sources
                    .iter()
                    .map(|index| format!("if({}, {}, 0)", self.filters[*index], bit(*index)))
                    .collect();
                format!(
                    "arrayExists(b -> (trace_id, span_id, b) IN (SELECT trace_id, kept.1, kept.2\n\
                     FROM (SELECT trace_id, arrayJoin(arrayFlatten(arrayMap(\
                     (id, m) -> arrayMap(b -> (id, b), bitmaskToArray(m)), ids, {flags}))) AS kept\n\
                     FROM ({from}))), [{}])",
                    through.join(", ")
                )
            }
        }
    }
}

/// The flag of the filter at `index`. A walk holds at most 17 filters:
/// [`super::structural::MAX_OPERATORS`].
fn bit(index: usize) -> u64 {
    1 << index
}

/// The filters of either side.
fn joined(left: &Operand, right: &Operand) -> Vec<usize> {
    let mut sources = left.sources.clone();
    for index in &right.sources {
        if !sources.contains(index) {
            sources.push(*index);
        }
    }
    sources
}

/// 1 for each span with a span of `seed` where `seed <op> span` puts it.
fn found(op: StructuralOp, seed: &str, cand: &str, max_depth: u32) -> String {
    let every_link = super::search::fill(ROUNDS, &[("seed", seed), ("cand", cand)]);
    let (found, climb, rounds) = match op {
        StructuralOp::Descendant => (FOUND_ABOVE, ABOVE, every_link.as_str()),
        StructuralOp::Ancestor => (FOUND_BELOW, BELOW, every_link.as_str()),
        StructuralOp::Child => (FOUND_ONE_LINK, ABOVE, "range(1)"),
        StructuralOp::Parent => (FOUND_ONE_LINK, BELOW, "range(1)"),
        StructuralOp::Sibling => (FOUND_BESIDE, "", ""),
    };
    let climb = super::search::fill(climb, &[("rounds", rounds), ("seed", seed)]);
    super::search::fill(
        found,
        &[
            ("seed", seed),
            ("cand", cand),
            ("climb", &climb),
            ("depth", &max_depth.to_string()),
            ("overflow", super::structural::CLIMB_OVERFLOW),
        ],
    )
}
