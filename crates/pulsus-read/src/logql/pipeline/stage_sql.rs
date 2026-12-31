//! The compiled label stages as SQL (issue #873): what
//! [`CompiledPipeline`] does to one line's labels, written over rows that
//! carry them. A row has the column `labels`, an array of (name, value)
//! pairs, and the column `err`, the line's `__error__`.

use super::super::error::ReadError;
use super::super::escape::ch_string;
use super::super::predicate::{address_test, comparison_sql, label_test};
use super::super::sql::{UnwrapConversion, reduced_conversion_columns};
use super::{
    CompiledDropKeep, CompiledLabelFilter, CompiledPipeline, CompiledStage, ERROR_LABEL,
    LABEL_FILTER_ERROR, LfOp, PipelineError, UnitKind,
};
use crate::querytext::ensure_len_fits;

/// One `SELECT` around the rows before it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::logql) enum RowStep {
    /// Keeps the rows where the condition holds.
    Keep(String),
    /// Gives a column another value.
    Set(&'static str, String),
    /// Adds a column.
    Add(String, String),
}

impl RowStep {
    pub(in crate::logql) fn text_bytes(&self) -> usize {
        match self {
            RowStep::Keep(condition) => condition.len(),
            RowStep::Set(column, value) => column.len() + value.len(),
            RowStep::Add(name, value) => name.len() + value.len(),
        }
    }
}

/// The steps of an input's stages, in their order. Its line filters are not
/// among them: they stand in the read of the lines.
pub(in crate::logql) fn steps_of(compiled: &CompiledPipeline) -> Result<Vec<RowStep>, ReadError> {
    let mut steps = Vec::new();
    for stage in &compiled.stages {
        match stage {
            CompiledStage::LineFilter { .. } => {}
            CompiledStage::LabelFilter(filter) => {
                let condition = condition_of(filter, TextInANumberTest::PassesMarked, &mut steps)?;
                steps.push(RowStep::Keep(condition.holds));
                if let Some(failed) = condition.failed {
                    steps.push(RowStep::Set("err", error_after(&failed)));
                }
            }
            CompiledStage::Drop(elements) => {
                for element in elements
                    .iter()
                    .filter(|element| element.label == ERROR_LABEL)
                {
                    steps.push(RowStep::Set("err", error_dropped(element)?));
                }
                let dropped = elements
                    .iter()
                    .filter(|element| !element.label.starts_with(ERROR_LABEL_PREFIX));
                if let Some(names) = pairs_named(dropped)? {
                    steps.push(labels_where(&format!("NOT ({names})")));
                }
            }
            CompiledStage::Keep(elements) => {
                let names = pairs_named(elements.iter())?.unwrap_or_else(|| "0".to_string());
                steps.push(labels_where(&format!("({names})")));
            }
            CompiledStage::Json { .. }
            | CompiledStage::Logfmt { .. }
            | CompiledStage::Regexp { .. }
            | CompiledStage::Pattern { .. }
            | CompiledStage::LineFormat { .. }
            | CompiledStage::LabelFormat { .. }
            | CompiledStage::Unwrap { .. }
            | CompiledStage::Unpack
            | CompiledStage::Decolorize(_) => {
                unreachable!("`compare` refuses the stage before it compiles the pipeline")
            }
        }
    }
    Ok(steps)
}

/// Whether a line is chosen by a selection, compiled as a pipeline of that
/// one label filter, over the rows that `steps` give. The columns the
/// condition needs are added to `steps`.
pub(in crate::logql) fn chosen_by(
    selection: &CompiledPipeline,
    steps: &mut Vec<RowStep>,
) -> Result<String, ReadError> {
    match selection.stages.as_slice() {
        [CompiledStage::LabelFilter(filter)] => {
            Ok(condition_of(filter, TextInANumberTest::Fails, steps)?.holds)
        }
        _ => unreachable!("a selection is compiled from one label filter"),
    }
}

/// The names that stand for a line's error, which is not among its labels.
const ERROR_LABEL_PREFIX: &str = "__error";

/// What a comparison with a number makes of a label whose text is none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TextInANumberTest {
    /// In the input, as in every query: the line passes and gets an error.
    PassesMarked,
    /// In a selection: the line is not chosen, and gets none.
    Fails,
}

/// A label filter, or the part of one that ends at some operator.
struct Condition {
    holds: String,
    /// When the filter has met a text that is no number, by the end of this
    /// part. `None` when it cannot.
    failed: Option<String>,
}

/// Works through the filter's program, which has the operands before their
/// operator and the left one first: so what stands before an operand here
/// is what runs before it in [`super::eval_label_filter`].
fn condition_of(
    filter: &CompiledLabelFilter,
    text: TextInANumberTest,
    steps: &mut Vec<RowStep>,
) -> Result<Condition, ReadError> {
    let mut operands: Vec<Condition> = Vec::new();
    let mut failed: Option<String> = None;
    for op in &filter.ops {
        let holds = match op {
            LfOp::Match {
                name, op, value, ..
            } => {
                let stored = if name == ERROR_LABEL {
                    error_so_far(failed.as_deref())
                } else {
                    value_of(name)
                };
                format!("({})", label_test(&stored, *op, value)?.as_sql())
            }
            LfOp::Compare {
                name,
                op,
                kind,
                threshold,
            } => {
                let number = next_number(steps);
                steps.push(RowStep::Add(number.clone(), number_of(name, *kind)));
                let there = format!("has(labels.1, {})", ch_string(name));
                let holds = format!("{number}.3 {} {threshold:?}", comparison_sql(*op));
                match text {
                    TextInANumberTest::PassesMarked => {
                        let none = format!("({there} AND {number}.2 != 0)");
                        failed = Some(match failed {
                            Some(before) => format!("({before} OR {none})"),
                            None => none,
                        });
                        format!("({there} AND ({number}.2 != 0 OR {holds}))")
                    }
                    TextInANumberTest::Fails => {
                        format!("({there} AND {number}.2 = 0 AND {holds})")
                    }
                }
            }
            LfOp::Ip {
                name,
                matcher,
                negated,
            } => {
                let not = if *negated { "NOT " } else { "" };
                let inside = address_test(&value_of(name), matcher);
                format!(
                    "({} != '' OR {not}{})",
                    error_so_far(failed.as_deref()),
                    inside.as_sql()
                )
            }
            LfOp::IpMalformed => format!("({} != '')", error_so_far(failed.as_deref())),
            LfOp::And => {
                let (left, right) = both(&mut operands);
                format!("({} AND {})", left.holds, right.holds)
            }
            LfOp::Or => {
                let (left, right) = both(&mut operands);
                // The right side does not run where the left one holds.
                failed = match (left.failed, right.failed) {
                    (before, after) if before == after => after,
                    (None, Some(after)) => Some(format!("(NOT {} AND {after})", left.holds)),
                    (Some(before), Some(after)) => {
                        Some(format!("({before} OR (NOT {} AND {after}))", left.holds))
                    }
                    (_, None) => unreachable!("what has failed stays failed"),
                };
                format!("({} OR {})", left.holds, right.holds)
            }
        };
        let bytes = holds.len() + failed.as_ref().map_or(0, String::len);
        ensure_len_fits(bytes as u64).map_err(ReadError::QueryTooBroad)?;
        operands.push(Condition {
            holds,
            failed: failed.clone(),
        });
    }
    Ok(last(&mut operands))
}

fn both(operands: &mut Vec<Condition>) -> (Condition, Condition) {
    let right = last(operands);
    (last(operands), right)
}

fn last(operands: &mut Vec<Condition>) -> Condition {
    operands
        .pop()
        .unwrap_or_else(|| unreachable!("a label filter's program has an operand for each use"))
}

/// A label's value, empty where the line has no such label.
fn value_of(name: &str) -> String {
    format!("labels.2[indexOf(labels.1, {})]", ch_string(name))
}

/// The line's error once a filter has failed where `failed` holds: the
/// first error stays.
fn error_after(failed: &str) -> String {
    format!(
        "if(err = '' AND {failed}, {}, err)",
        ch_string(LABEL_FILTER_ERROR)
    )
}

fn error_so_far(failed: Option<&str>) -> String {
    failed.map_or_else(|| "err".to_string(), error_after)
}

fn next_number(steps: &[RowStep]) -> String {
    let before = steps
        .iter()
        .filter(|step| matches!(step, RowStep::Add(..)))
        .count();
    format!("number_{}", before + 1)
}

/// A label's text read as a number: `.2` is 0 where it is one, and `.3` is
/// that number.
fn number_of(name: &str, kind: UnitKind) -> String {
    let conversion = match kind {
        UnitKind::Number => UnwrapConversion::Number,
        UnitKind::Duration => UnwrapConversion::Duration,
        UnitKind::Bytes => UnwrapConversion::Bytes,
    };
    format!(
        "arrayMap(ut -> tuple(tuple({}), us, uv), [{}])[1]",
        reduced_conversion_columns(conversion),
        value_of(name)
    )
}

fn labels_where(condition: &str) -> RowStep {
    RowStep::Set(
        "labels",
        format!("arrayFilter(pair -> {condition}, labels)"),
    )
}

/// Whether `pair` is one of the elements of a `drop` or a `keep`; `None`
/// without elements.
fn pairs_named<'a>(
    elements: impl Iterator<Item = &'a CompiledDropKeep>,
) -> Result<Option<String>, PipelineError> {
    let tests = elements
        .map(|element| {
            let named = format!("pair.1 = {}", ch_string(&element.label));
            Ok(match value_test(element, "pair.2")? {
                Some(test) => format!("({named} AND {test})"),
                None => named,
            })
        })
        .collect::<Result<Vec<String>, PipelineError>>()?;
    Ok((!tests.is_empty()).then(|| tests.join(" OR ")))
}

fn error_dropped(element: &CompiledDropKeep) -> Result<String, PipelineError> {
    Ok(match value_test(element, "err")? {
        Some(test) => format!("if({test}, '', err)"),
        None => "''".to_string(),
    })
}

fn value_test(element: &CompiledDropKeep, text: &str) -> Result<Option<String>, PipelineError> {
    element
        .matcher
        .as_ref()
        .map(|matcher| {
            let test = label_test(text, matcher.op, &matcher.value)?;
            Ok(test.as_sql().to_string())
        })
        .transpose()
}
