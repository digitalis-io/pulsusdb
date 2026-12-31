//! The structural operators on the search statement (issue #593): `>`,
//! `<`, `~` (part 1) and `>>`, `<<` (part 2), each plain, `!` and `&`, over
//! any spanset operands, as one per-span membership predicate.
//!
//! A spanset holding a structural operator compiles to `M(s)`: whether a
//! span `s` of the window is in the spanset's result, as the previous
//! search engine's `eval_spanset` decided it per trace. A spanset holding
//! `>>` or `<<`, or many operators, is a [`Walk`]; in any other, each
//! relation reads the other side through a `(trace_id, …) IN (…)` subquery
//! over the same window. Either way the result is a predicate on one span
//! row, and every search template serves it as its selector.
//!
//! Every relation, every `&&` and each climb reads only the rows `scope`
//! keeps: a slice's candidates' keys (issue #602 part 2b), and the returned
//! traces in the detail read (issue #1094). A relation holds within one
//! trace, so a trace's membership over all its rows in the window is its
//! membership over the window. The leaves, `MembershipSql::
//! leaves`, are the OR of the filters: every member span matches one.

use pulsus_traceql::{BoolOp, FieldExpr, SpansetExpr, StructuralModifier, StructuralOp, Value};

use super::climb::{Operand, Walk};
use super::predicate::{PredicateCtx, SpanPredicate, compile_span_predicate_in};
use super::tracelevel::{CHILDREN, TraceLeaf};
use crate::traces::PlanError;
use crate::traces::sql_text::names_a_parent;

/// The all-zero parent: a root.
const ZERO: &str = "toFixedString('', 8)";

/// Whether `spanset` holds a structural operator anywhere.
pub fn holds_structural(spanset: &SpansetExpr) -> bool {
    match spanset {
        SpansetExpr::Filter(_) => false,
        SpansetExpr::Binary { lhs, rhs, .. } => holds_structural(lhs) || holds_structural(rhs),
        SpansetExpr::Structural { .. } => true,
    }
}

/// Whether `spanset` holds a structural operator and every one climbs
/// (`>>`, `<<`): no child, parent or sibling relation.
pub fn only_climbing_relations(spanset: &SpansetExpr) -> bool {
    fn direct(spanset: &SpansetExpr) -> bool {
        match spanset {
            SpansetExpr::Filter(_) => false,
            SpansetExpr::Binary { lhs, rhs, .. } => direct(lhs) || direct(rhs),
            SpansetExpr::Structural { op, lhs, rhs, .. } => {
                matches!(
                    op,
                    StructuralOp::Child | StructuralOp::Parent | StructuralOp::Sibling
                ) || direct(lhs)
                    || direct(rhs)
            }
        }
    }
    holds_structural(spanset) && !direct(spanset)
}

/// The default of `PULSUS_TRACEQL_MAX_DEPTH`: the parent links past which
/// a `>>` or `<<` refuses a chain.
pub const DEFAULT_MAX_DEPTH: u32 = 64;

/// The message a climb ([`super::climb`]) raises on a chain deeper than
/// `max_depth` parent links. A cycle, of any length, is answered instead.
/// The reader answers the message `422 query_too_broad`.
pub const CLIMB_OVERFLOW: &str =
    "a structural climb has more parent links than PULSUS_TRACEQL_MAX_DEPTH (issue #593)";

/// A spanset's membership, and its leaves: the OR of its filters, which
/// every member span matches.
pub struct MembershipSql {
    pub predicate: SpanPredicate,
    pub leaves: String,
}

/// `M(spanset)` for a spanset holding a structural operator, over
/// `spans_table` in `ctx`'s window, every subquery reading only the rows
/// the condition `scope` keeps when one is given; a climb refuses a chain
/// deeper than `max_depth` parent links. More than [`MAX_OPERATORS`] are
/// refused.
pub fn compile_membership_in(
    spanset: &SpansetExpr,
    ctx: &PredicateCtx<'_>,
    spans_table: &str,
    max_depth: u32,
    scope: Option<&str>,
) -> Result<MembershipSql, PlanError> {
    let count = operators(spanset);
    if count > MAX_OPERATORS {
        return Err(PlanError::TooManyOperators {
            count,
            cap: MAX_OPERATORS,
        });
    }
    let window = ctx.window;
    let mut membership = Membership {
        ctx,
        spans_table,
        max_depth,
        read: format!(
            "{} AND {}{} AND {} AND {}",
            ctx.tenant,
            scope.map(|cond| format!("{cond} AND ")).unwrap_or_default(),
            window.span_time_clause(),
            window.span_bucket_clause(),
            window.span_day_clause()
        ),
        leaves: Vec::new(),
        demands: Vec::new(),
        trace_leaves: Vec::new(),
        child_counts: false,
        numbered: 0,
        trace_values: Vec::new(),
    };
    let sql = membership.member(spanset)?;
    // Every relation and every `&&` reads a window-bounded subquery.
    Ok(MembershipSql {
        predicate: SpanPredicate::composed(
            sql,
            Some(ctx.window),
            membership.demands,
            membership.trace_leaves,
            membership.child_counts,
            membership.numbered,
            membership.trace_values,
        ),
        leaves: membership.leaves.join(" OR "),
    })
}

/// The most filters that set tests may write for a spanset without a climb;
/// with more it is walked. A set test holds the set tests of its sides, and
/// ClickHouse reads a nesting of them in a time that doubles with each level,
/// whatever the time limit or a kill says (issue #1094). A `>` or `<` writes
/// each side once, so eleven of them still are set tests.
const MAX_SET_FILTERS: usize = 12;

/// What stands for a side of an operator where [`Membership::set_test`] is
/// asked how often it writes that side: no condition holds these characters.
const LEFT: &str = "\u{1}";
const RIGHT: &str = "\u{2}";

/// The most operators a search may join its spansets with: more reach
/// ClickHouse's limits on a statement (issue #1094).
pub const MAX_OPERATORS: usize = 16;

/// The operators of `spanset`, the steps a walk of it takes; a `||` of
/// filters is one filter.
fn operators(spanset: &SpansetExpr) -> usize {
    match spanset {
        spanset if is_one_filter(spanset) => 0,
        SpansetExpr::Filter(_) => 0,
        SpansetExpr::Binary { lhs, rhs, .. } | SpansetExpr::Structural { lhs, rhs, .. } => {
            1 + operators(lhs) + operators(rhs)
        }
    }
}

/// Whether `spanset` holds a climb (`>>`, `<<`) anywhere. As a predicate, a
/// relation writes its operands more than once, and a climb is too long for
/// that.
fn holds_climb(spanset: &SpansetExpr) -> bool {
    match spanset {
        SpansetExpr::Filter(_) => false,
        SpansetExpr::Binary { lhs, rhs, .. } => holds_climb(lhs) || holds_climb(rhs),
        SpansetExpr::Structural { op, lhs, rhs, .. } => {
            matches!(op, StructuralOp::Descendant | StructuralOp::Ancestor)
                || holds_climb(lhs)
                || holds_climb(rhs)
        }
    }
}

/// Whether `spanset` is decided on a span alone: filters under `||`.
fn is_one_filter(spanset: &SpansetExpr) -> bool {
    match spanset {
        SpansetExpr::Filter(_) => true,
        SpansetExpr::Binary {
            op: BoolOp::Or,
            lhs,
            rhs,
        } => is_one_filter(lhs) && is_one_filter(rhs),
        SpansetExpr::Binary { .. } | SpansetExpr::Structural { .. } => false,
    }
}

struct Membership<'a, 'b> {
    ctx: &'a PredicateCtx<'b>,
    spans_table: &'a str,
    max_depth: u32,
    /// What every subquery reads: the tenant, the scope when given, and
    /// the window.
    read: String,
    leaves: Vec<String>,
    demands: Vec<String>,
    /// The filters' trace leaves, each once, and whether any reads child
    /// counts (issue #594 part 1): the statement's scalar defines them.
    trace_leaves: Vec<TraceLeaf>,
    child_counts: bool,
    /// The filters' numbered nested-set leaves (issue #594 part 2).
    numbered: usize,
    /// The filters' per-trace operand values, each once (issue #594 part 3).
    trace_values: Vec<super::tracelevel::TraceValue>,
}

impl Membership<'_, '_> {
    /// `SELECT <cols> FROM spans WHERE <read> AND (<m>)`.
    fn over(&self, cols: &str, condition: &str, extra: &str) -> String {
        format!(
            "SELECT {cols} FROM {} WHERE {} AND ({condition}){extra}",
            self.spans_table, self.read
        )
    }

    fn member(&mut self, spanset: &SpansetExpr) -> Result<String, PlanError> {
        match spanset {
            SpansetExpr::Structural {
                op,
                modifier: StructuralModifier::Negated,
                lhs,
                rhs,
            } if self.is_walked(spanset) && is_one_filter(rhs) => {
                // The candidates less the related ones, so a trace without a
                // span of `lhs` is not walked.
                let mut walk = Walk::default();
                let left = self.walked(lhs, &mut walk)?;
                let candidates = self.member(rhs)?;
                let right = walk.filter(candidates.clone());
                let related = walk.relate(
                    *op,
                    StructuralModifier::Plain,
                    &left,
                    &right,
                    self.max_depth,
                );
                Ok(format!(
                    "({candidates} AND NOT {})",
                    walk.predicate(&related, self.spans_table, &self.read)
                ))
            }
            spanset if self.is_walked(spanset) => {
                let mut walk = Walk::default();
                let result = self.walked(spanset, &mut walk)?;
                Ok(walk.predicate(&result, self.spans_table, &self.read))
            }
            SpansetExpr::Filter(filter) => {
                let body = filter
                    .body
                    .clone()
                    .unwrap_or(FieldExpr::Literal(Value::Bool(true)));
                let predicate = compile_span_predicate_in(&body, self.ctx)?;
                for message in predicate.demand_messages() {
                    if !self.demands.contains(message) {
                        self.demands.push(message.clone());
                    }
                }
                for leaf in predicate.trace_leaves() {
                    if !self.trace_leaves.contains(leaf) {
                        self.trace_leaves.push(leaf.clone());
                    }
                }
                self.child_counts |= predicate.reads_child_counts();
                self.numbered += predicate.numbered_leaves();
                for value in predicate.trace_values() {
                    if !self.trace_values.contains(value) {
                        self.trace_values.push(*value);
                    }
                }
                let leaf = format!("({})", predicate.sql());
                self.leaves.push(leaf.clone());
                Ok(leaf)
            }
            SpansetExpr::Binary { lhs, rhs, .. } | SpansetExpr::Structural { lhs, rhs, .. } => {
                let left = self.member(lhs)?;
                let right = self.member(rhs)?;
                Ok(self.set_test(spanset, &left, &right))
            }
        }
    }

    /// Whether `spanset` is evaluated by a [`Walk`], every operator of it a
    /// step, and not by set tests. Either side of a `||` alone is a predicate
    /// already, and a trace holding only the other's spans needs no walk.
    fn is_walked(&self, spanset: &SpansetExpr) -> bool {
        let split = matches!(spanset, SpansetExpr::Binary { op: BoolOp::Or, .. });
        !split && (holds_climb(spanset) || self.set_filters(spanset) > MAX_SET_FILTERS)
    }

    /// The filters that set tests for `spanset` write, each as often as it
    /// stands there; filters under `||` are one.
    fn set_filters(&self, spanset: &SpansetExpr) -> usize {
        match spanset {
            spanset if is_one_filter(spanset) => 1,
            SpansetExpr::Filter(_) => 1,
            SpansetExpr::Binary { lhs, rhs, .. } | SpansetExpr::Structural { lhs, rhs, .. } => {
                let written = self.set_test(spanset, LEFT, RIGHT);
                let of = |mark: &str, side: &SpansetExpr| {
                    let times = written.matches(mark).count();
                    times.saturating_mul(self.set_filters(side))
                };
                of(LEFT, lhs).saturating_add(of(RIGHT, rhs))
            }
        }
    }

    /// The set test of the operator at the top of `spanset`, over the tests
    /// of its sides.
    fn set_test(&self, spanset: &SpansetExpr, left: &str, right: &str) -> String {
        match spanset {
            SpansetExpr::Filter(_) => unreachable!("a filter has no sides"),
            SpansetExpr::Binary { op: BoolOp::Or, .. } => format!("({left} OR {right})"),
            SpansetExpr::Binary {
                op: BoolOp::And, ..
            } => format!(
                "(({left} OR {right}) AND trace_id IN ({}) AND trace_id IN ({}))",
                self.over("trace_id", left, ""),
                self.over("trace_id", right, "")
            ),
            SpansetExpr::Structural { op, modifier, .. } => {
                let rhs_part = self.relation(*op, left);
                match modifier {
                    StructuralModifier::Plain => format!("({right} AND {rhs_part})"),
                    StructuralModifier::Negated => format!("({right} AND NOT {rhs_part})"),
                    StructuralModifier::Union => {
                        let lhs_part = self.relation(mirror(*op), right);
                        format!("(({right} AND {rhs_part}) OR ({left} AND {lhs_part}))")
                    }
                }
            }
        }
    }

    /// Adds `spanset` to `walk`: its filters, and a step for each operator.
    fn walked(&mut self, spanset: &SpansetExpr, walk: &mut Walk) -> Result<Operand, PlanError> {
        match spanset {
            spanset if is_one_filter(spanset) => Ok(walk.filter(self.member(spanset)?)),
            SpansetExpr::Binary { op, lhs, rhs } => {
                let left = self.walked(lhs, walk)?;
                let right = self.walked(rhs, walk)?;
                Ok(match op {
                    BoolOp::And => walk.both(&left, &right),
                    BoolOp::Or => walk.either(&left, &right),
                })
            }
            SpansetExpr::Structural {
                op,
                modifier,
                lhs,
                rhs,
            } => {
                let left = self.walked(lhs, walk)?;
                let right = self.walked(rhs, walk)?;
                Ok(walk.relate(*op, *modifier, &left, &right, self.max_depth))
            }
            SpansetExpr::Filter(_) => unreachable!("a filter is one filter"),
        }
    }

    /// Whether the span holds `op` with some span of `seed`, as the previous
    /// search engine's `rel_children` / `rel_parents` / `rel_siblings`
    /// decided it with `seed` as the seed set — the candidate's own
    /// membership is the caller's.
    fn relation(&self, op: StructuralOp, seed: &str) -> String {
        match op {
            // The candidate's parent is a seed span: not a root, not itself.
            StructuralOp::Child => format!(
                "({} AND (trace_id, parent_span_id) IN ({}))",
                names_a_parent("parent_span_id", "span_id"),
                self.over("trace_id, span_id", seed, "")
            ),
            // The candidate is the parent of a seed span that is not a root
            // and not its own parent.
            StructuralOp::Parent => format!(
                "((trace_id, span_id) IN ({}))",
                self.over(
                    "trace_id, parent_span_id",
                    seed,
                    &format!(" AND {}", names_a_parent("parent_span_id", "span_id"))
                )
            ),
            // A seed span other than the candidate shares its non-root
            // parent: two seed spans under it, or one and the candidate
            // not a seed span.
            StructuralOp::Sibling => {
                let under = format!(" AND parent_span_id != {ZERO}");
                format!(
                    "(parent_span_id != {ZERO} AND ((trace_id, parent_span_id) IN ({}) \
                     OR (NOT {seed} AND (trace_id, parent_span_id) IN ({}))))",
                    self.over(
                        "trace_id, parent_span_id",
                        seed,
                        &format!(
                            "{under} GROUP BY trace_id, parent_span_id HAVING {CHILDREN} >= 2"
                        )
                    ),
                    self.over("trace_id, parent_span_id", seed, &under)
                )
            }
            StructuralOp::Descendant | StructuralOp::Ancestor => {
                unreachable!("a climb is walked")
            }
        }
    }
}

/// The relation whose seed is the other side: the union's left-hand
/// participants (`lhs_participants`).
pub(super) fn mirror(op: StructuralOp) -> StructuralOp {
    match op {
        StructuralOp::Child => StructuralOp::Parent,
        StructuralOp::Parent => StructuralOp::Child,
        StructuralOp::Sibling => StructuralOp::Sibling,
        StructuralOp::Descendant => StructuralOp::Ancestor,
        StructuralOp::Ancestor => StructuralOp::Descendant,
    }
}

#[cfg(test)]
mod tests {
    /// Test 2d: the sibling statement carries the `!span.x` demand inline,
    /// in full, in every read of the rows it checks. The settings that keep
    /// demand order rely on this rendering.
    #[test]
    fn the_sibling_statement_carries_the_inline_demand() {
        let query = "{ !span.x } ~ { span.b = true }";
        let request = crate::traces::spans::search::SearchRequest {
            start_ns: 1_700_000_000_000_000_000,
            end_ns: 1_700_003_600_000_000_000,
            limit: 20,
            spss: 3,
            query: pulsus_traceql::parse(query).expect("parses"),
        };
        let stmt = crate::traces::spans::search::plan_statement_sliced(
            crate::traces::tenant_scope::empty_term(),
            &request,
            "spans",
            "traces",
            "resources",
            64,
            &[],
            None,
        )
        .unwrap_or_else(|e| panic!("{query}: {e}"));
        let demand = "(throwIf(dynamicType(attrs.`x`) IN ('String', 'Int64', 'Float64', 'Bool', \
             'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', \
             'Array(Nullable(Bool))') AND dynamicType(attrs.`x`) != 'Bool', \
             'expression (!span.x) expected a boolean') + \
             toUInt8(coalesce(attrs.`x`.:Bool = false, false))) = 1";
        assert_eq!(
            stmt.sql().matches(demand).count(),
            6,
            "the demand, six times:\n{}",
            stmt.sql()
        );
    }
}
