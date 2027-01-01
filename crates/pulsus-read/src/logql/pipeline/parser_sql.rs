//! The fields of a stored line as SQL (issue #873): which names and values
//! each parser takes out of `body`, and when it marks the line. What becomes
//! of them, how they are named beside the other labels and which of two with
//! one name stays, is one text for all forms, in [`super::stage_sql`].

use super::super::error::ReadError;
use super::super::escape::ch_string;
use super::super::predicate::{LOGFMT_PAIRS, regexp_captures_column};
use super::{CompiledStage, JsonPathSeg, PatternTok, RxSource, sanitize_label_key};

/// What one parser makes of a line, over rows that have `body`, `stream`,
/// `meta` and `labels`.
pub(super) struct LineFields {
    /// The (name, value) pairs, in the order of the line.
    pub(super) pairs: String,
    /// Which of the pairs with one name stays.
    pub(super) stays: Stays,
    /// The error the parser marks a line with, and when.
    pub(super) unreadable: Option<(&'static str, String)>,
    /// The labels, empty ones, of the names asked for that the line does not
    /// have. They read `parsed`, the pairs under their final names.
    pub(super) fill: Option<String>,
}

/// Which of the pairs of a line with one name stays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Stays {
    /// The first. A field that took the name of a stream label does not
    /// count as one of them.
    First,
    /// The last, but the first of those that were renamed.
    LastUnlessRenamed,
    /// Each name comes once.
    Each,
}

/// What `throwIf` says in the database's own log; a user reads
/// [`super::super::compare::not_a_single_value`].
const MORE_THAN_A_VALUE: &str = "a list or an object";

/// A JSON number with nothing but zeros after its point, before the next
/// comma or bracket. In a text it may also match, and then nothing changes.
const WHOLE_NUMBER: &str = r"\.0+\s*[,}\]]";

/// The text up to such a number, whole strings at a time, then the number to
/// its first zero, its other zeros, and what follows it.
const UP_TO_A_WHOLE_NUMBER: &str =
    r#"((?:"(?:[^"\\]|\\.)*"|[^"])*?)(?:(-?(?:0|[1-9][0-9]*)\.0)0*(\s*[,}\]])|$)"#;

/// A `logfmt` line in which every field has a `=`, nothing is escaped and
/// nothing malformed.
const REGULAR_LOGFMT: &str =
    r#"^[ \t\r\n]*(?:[^\x00-\x20="\x{FFFD}]+=(?:[^\x00-\x20="]+|"[^"\\]*")?(?:[ \t\r\n]+|$))*$"#;

/// One token of a `logfmt` line: a key and its value, plain or quoted, or in
/// the fourth group a malformed piece up to the next blank outside quotes.
const LOGFMT_TOKEN: &str = concat!(
    r#"[\x00-\x20]*(?:([^\x00-\x20="\x{FFFD}]+)"#,
    r#"(?:=(?:([^\x00-\x20="]+)|"((?:[^"\\]|\\["\\/'bfnrt]|\\u[0-9a-fA-F]{4})*)")?)?"#,
    r#"(?:[\x00-\x20]|$)"#,
    r#"|((?:="(?:[^"\\]|\\(?s:.))*(?:\\?$|")(?:[^\x00-\x20"]|"(?:[^"\\]|\\(?s:.))*(?:\\?$|"))*"#,
    r#"|[^\x00-\x20])+))"#,
);

/// The fields a parser takes out of a line. `captures` are the patterns of
/// the pipeline, [`super::CompiledPipeline::rx_patterns`].
pub(super) fn fields_of(
    stage: &CompiledStage,
    captures: &[RxSource],
) -> Result<LineFields, ReadError> {
    Ok(match stage {
        CompiledStage::Json { extractions } if extractions.is_empty() => json(),
        CompiledStage::Json { extractions } => json_by_name(extractions),
        CompiledStage::Logfmt {
            strict,
            keep_empty,
            extractions,
            destinations,
        } => logfmt(*strict, *keep_empty, extractions, destinations),
        CompiledStage::Regexp { re, rx } => {
            let names = re.capture_names().skip(1);
            captured(
                names.map(Option::unwrap_or_default).collect(),
                *rx,
                captures,
            )?
        }
        CompiledStage::Pattern { tokens, rx } => {
            let names = tokens.iter().filter_map(|token| match token {
                PatternTok::Capture(name) => Some(name.as_str()),
                PatternTok::Literal(_) | PatternTok::Discard => None,
            });
            captured(names.collect(), *rx, captures)?
        }
        _ => unreachable!("only a parser takes fields out of a line"),
    })
}

/// Every field of a JSON line. Each round opens every object by one level, in
/// place, so the order of the line is kept.
fn json() -> LineFields {
    let name = label_name("trimBoth(pair.1)");
    let inside = "if(startsWith(pair.2, '{'), arrayMap(inner -> \
                  (arrayStringConcat(arrayFilter(part -> part != '', \
                  [trimBoth(pair.1), trimBoth(inner.1)]), '_'), inner.2), \
                  JSONExtractKeysAndValuesRaw(pair.2)), [pair])";
    let objects = ch_string(r":\s*[{]");
    let doc = document();
    LineFields {
        pairs: format!(
            "\
arrayMap(pair -> ({name}, if(startsWith(pair.2, '\"'), JSONExtractString(pair.2), pair.2)),
  arrayFilter(pair -> pair.2 != 'null' AND NOT startsWith(pair.2, '[') AND trimBoth(pair.1) != '',
    arrayFold((opened, level) -> arrayFlatten(arrayMap(pair -> {inside}, opened)),
      range(countMatches(body, {objects})),
      JSONExtractKeysAndValuesRaw({doc}))))"
        ),
        stays: Stays::First,
        unreadable: Some((
            JSON_ERROR,
            "NOT (isValidJSON(body) AND JSONType(body) = 'Object')".to_string(),
        )),
        fill: None,
    }
}

/// The fields of a JSON line that are asked for. A name the line does not
/// have becomes an empty label once the others are written, unless there is
/// a label of that name by then.
fn json_by_name(asked: &[(String, Vec<JsonPathSeg>)]) -> LineFields {
    let found: Vec<String> = asked
        .iter()
        .map(|(name, path)| format!("({}, {})", ch_string(name), json_at(path)))
        .collect();
    let found = found.join(", ");
    let doc = document();
    let empty = empty_labels(asked.iter().map(|(name, _)| name));
    LineFields {
        pairs: format!(
            "\
if(isValidJSON(body),
  arrayMap(pair -> (pair.1, multiIf(throwIf(startsWith(pair.2, '[') OR startsWith(pair.2, '{{'), '{MORE_THAN_A_VALUE}'), '', startsWith(pair.2, '\"'), JSONExtractString(pair.2), pair.2 = 'null', '', pair.2)),
    arrayFilter(pair -> pair.2 != '', arrayMap(doc -> [{found}], [{doc}])[1])), [])"
        ),
        stays: Stays::Each,
        unreadable: Some((JSON_ERROR, "NOT isValidJSON(body)".to_string())),
        fill: Some(format!(
            "if(length(parsed) < {} AND isValidJSON(body), \
             arrayFilter(asked -> NOT (has(labels.1, asked.1) OR has(parsed.1, asked.1)), {empty}), [])",
            asked.len()
        )),
    }
}

/// The text of the value at `path` in `doc`, empty where there is none. The
/// database counts through the fields of an object as through a list, so a
/// number asks for a list first.
fn json_at(path: &[JsonPathSeg]) -> String {
    let mut at = String::from("doc");
    let mut lists = Vec::new();
    for step in path {
        match step {
            JsonPathSeg::Field(name) => at.push_str(&format!(", {}", ch_string(name))),
            JsonPathSeg::Index(index) => {
                lists.push(format!("JSONType({at}) = 'Array'"));
                at.push_str(&format!(", {}", index + 1));
            }
        }
    }
    let value = format!("JSONExtractRaw({at})");
    if lists.is_empty() {
        value
    } else {
        format!("if({}, {value}, '')", lists.join(" AND "))
    }
}

/// The line with a number such as 12.0 in quotes, for the database gives
/// that one back as 12.
fn document() -> String {
    format!(
        "if(match(body, {}), replaceRegexpOne(replaceRegexpAll(body, {}, {}), {}, ''), body)",
        ch_string(WHOLE_NUMBER),
        ch_string(UP_TO_A_WHOLE_NUMBER),
        ch_string(r#"\1"\2"\3"#),
        ch_string(r#"(?:"")+$"#),
    )
}

/// The fields of a `logfmt` line: all of them, or those asked for.
fn logfmt(
    strict: bool,
    keep_empty: bool,
    asked: &[(String, String)],
    destinations: &[(String, String)],
) -> LineFields {
    let regular = format!("match(body, {})", ch_string(REGULAR_LOGFMT));
    let tokens = format!(
        "extractAllGroupsVertical(body, {})",
        ch_string(LOGFMT_TOKEN)
    );
    let malformed = "token -> token[4] != ''";
    let read = if strict {
        format!(
            "arraySlice({tokens} AS tokens, 1, if(arrayExists({malformed}, tokens), \
             arrayFirstIndex({malformed}, tokens) - 1, toInt64(length(tokens))))"
        )
    } else {
        tokens.clone()
    };
    let value = quoted_value("token[3]");
    let fields = format!(
        "\
if({regular},
  CAST({LOGFMT_PAIRS}, 'Array(Tuple(String, String))'),
  arrayMap(token -> (token[1], token[2] || {value}),
    arrayFilter(token -> token[1] != '', {read})))"
    );
    let named = |fields: &str| {
        format!(
            "arrayMap(pair -> ({}, pair.2), {fields})",
            label_name("pair.1")
        )
    };
    let (pairs, stays) = if !asked.is_empty() {
        let (keys, names): (Vec<String>, Vec<String>) = destinations
            .iter()
            .map(|(key, name)| (ch_string(key), ch_string(name)))
            .unzip();
        let (keys, names) = (keys.join(", "), names.join(", "));
        let empty = empty_labels(asked.iter().map(|(name, _)| name));
        let taken = name_is_taken("seed.1");
        let all = named(&fields);
        (
            format!(
                "\
arrayConcat(arrayFilter(seed -> NOT ({taken}), {empty}),
  arrayMap(pair -> (transform(pair.1, [{keys}], [{names}], ''), pair.2), arrayFilter(pair -> pair.1 IN ({keys}), {all})))"
            ),
            Stays::LastUnlessRenamed,
        )
    } else if keep_empty {
        (named(&fields), Stays::First)
    } else {
        let filled = format!("arrayFilter(pair -> pair.2 != '', {fields})");
        (named(&filled), Stays::First)
    };
    LineFields {
        pairs,
        stays,
        unreadable: strict.then(|| {
            (
                LOGFMT_ERROR,
                format!("NOT {regular} AND arrayExists({malformed}, {tokens})"),
            )
        }),
        fill: None,
    }
}

/// The text between the quotes of a `logfmt` value, its escapes read.
fn quoted_value(text: &str) -> String {
    let mut inner = format!(
        "replaceRegexpAll({text}, {}, {})",
        ch_string(r"(\\[^'])|\\(')"),
        ch_string(r"\1\2")
    );
    // JSON has no line break and no tab as such inside a string.
    for (plain, escaped) in [("\n", r"\n"), ("\t", r"\t"), ("\r", r"\r")] {
        inner = format!(
            "replaceAll({inner}, {}, {})",
            ch_string(plain),
            ch_string(escaped)
        );
    }
    format!(
        "if(position({text}, {}) = 0, {text}, JSONExtractString('\"' || {inner} || '\"'))",
        ch_string(r"\")
    )
}

/// The parts of a line a `regexp` or a `pattern` captures: the element `rx`
/// of the column the log reads send. It has fewer values than there are
/// names where the line ends before the pattern does.
fn captured(
    names: Vec<&str>,
    rx: Option<usize>,
    captures: &[RxSource],
) -> Result<LineFields, ReadError> {
    let source = rx
        .and_then(|at| captures.get(at..=at))
        .unwrap_or_else(|| unreachable!("`compare` reads the line as it is stored"));
    let parts = format!("{}[1]", regexp_captures_column(source)?.as_sql());
    let names: Vec<String> = names
        .into_iter()
        .map(|name| match name {
            "" => "''".to_string(),
            _ => ch_string(&sanitize_label_key(name)),
        })
        .collect();
    Ok(LineFields {
        pairs: format!(
            "\
arrayFilter(pair -> pair.1 != '',
  arrayZip(arraySlice([{}], 1, length({parts})), {parts}))",
            names.join(", ")
        ),
        stays: Stays::First,
        unreadable: None,
        fill: None,
    })
}

const JSON_ERROR: &str = "JSONParserErr";
const LOGFMT_ERROR: &str = "LogfmtParserErr";

/// Whether a field of this name would hide a label of the stream, or one of
/// the line's metadata that is still there.
pub(super) fn name_is_taken(name: &str) -> String {
    format!("has(stream.1, {name}) OR (has(meta.1, {name}) AND has(labels.1, {name}))")
}

/// [`sanitize_label_key`] of a name that is in the line.
fn label_name(name: &str) -> String {
    format!(
        "replaceRegexpAll(replaceRegexpAll({name}, '[^a-zA-Z0-9_]', '_'), '^([0-9])', {})",
        ch_string(r"_\1")
    )
}

fn empty_labels<'a>(names: impl Iterator<Item = &'a String>) -> String {
    let pairs: Vec<String> = names
        .map(|name| format!("({}, '')", ch_string(name)))
        .collect();
    format!("[{}]", pairs.join(", "))
}
