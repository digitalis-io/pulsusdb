//! `xtask focus-catalogue` (issue #1043): the columns of every dataset of
//! every FOCUS version PulsusDB reads, as one generated file.
//!
//! The specification keeps one Markdown file a column, whose "Content
//! Constraints" table states its type, its level and whether it allows
//! nulls. Version 1.5 also names there the operating model conditions under
//! which a provider supplies the column, and keeps one file a condition. Each
//! version is read at a fixed commit, never at a tag, because a tag can move.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, bail};

/// Each version and the commit it is read at.
const VERSIONS: [(&str, &str); 6] = [
    ("1.0", "f7f58a0a7e545258779839d4f2114819f278c6f3"),
    ("1.1", "6108d409686bfbfd74c118b2ab50f9fa1891b3ca"),
    ("1.2", "7296e3146fb931ee32b6496fa6e4200e7f4384f7"),
    ("1.3", "c67b95bd40e6fb43a57f74a53a615c4d6d3c118f"),
    ("1.4", "f1eeb30a78f7c141ef1237d589355296a2761c1c"),
    ("1.5", "381876ab3ede90dcf23b74ea92af70c9c044a189"),
];

/// The folders column files stand in, and the dataset of each. Versions 1.0
/// to 1.2 have one dataset and name no folder for it.
const FOLDERS: [(&str, &str); 6] = [
    ("specification/columns/", "CostAndUsage"),
    (
        "specification/datasets/cost_and_usage/columns/",
        "CostAndUsage",
    ),
    (
        "specification/datasets/billing_period/columns/",
        "BillingPeriod",
    ),
    (
        "specification/datasets/invoice_detail/columns/",
        "InvoiceDetail",
    ),
    (
        "specification/datasets/contract_commitment/columns/",
        "ContractCommitment",
    ),
    ("specification/datasets/sku_price/columns/", "SkuPrice"),
];

/// The folder the condition files stand in.
const CONDITIONS: &str = "specification/operating_model_conditions/";

/// Where the tables are written, from the repository's root.
const OUTPUT: &str = "crates/pulsus-costql/src/focus/";

/// The command line.
#[derive(clap::Parser)]
pub struct Args {
    /// A checkout of the FOCUS specification's repository.
    checkout: PathBuf,
}

pub fn run(args: Args) -> anyhow::Result<()> {
    let (mut columns, mut conditions, mut values) = (Vec::new(), Vec::new(), Vec::new());
    for (version, commit) in VERSIONS {
        let listing = git(
            &args.checkout,
            &["ls-tree", "-r", "--name-only", commit, "specification"],
        )?;
        let read = |path: &str| git(&args.checkout, &["show", &format!("{commit}:{path}")]);
        let mut ids = BTreeMap::new();
        for path in listing.lines().filter(|path| is_condition(path)) {
            let (name, id) = condition(path, &read(path)?)?;
            conditions.push(format!("{version}\t{id}\n"));
            ids.insert(name, id);
        }
        for path in listing.lines() {
            let Some(dataset) = dataset_of(path) else {
                continue;
            };
            let text = read(path)?;
            columns.push(column_line(version, dataset, path, &text, &ids)?);
            values.extend(value_lines(version, &text));
        }
    }
    write("catalogue.tsv", columns)?;
    write("conditions.tsv", conditions)?;
    write("allowed_values.tsv", values)
}

fn write(name: &str, mut lines: Vec<String>) -> anyhow::Result<()> {
    lines.sort();
    let path = format!("{OUTPUT}{name}");
    std::fs::write(&path, lines.concat()).with_context(|| format!("write {path}"))?;
    eprintln!("wrote {} lines to {path}", lines.len());
    Ok(())
}

/// Whether the file states a condition; the folder's overview does not.
fn is_condition(path: &str) -> bool {
    path.strip_prefix(CONDITIONS)
        .is_some_and(|name| name.starts_with("includes") && name.ends_with(".md"))
}

/// A condition file's display name, by which a column names the condition,
/// and its ID.
fn condition(path: &str, text: &str) -> anyhow::Result<(String, String)> {
    let name = under(path, text, "Display Name")?;
    let id = under(path, text, "Operating Model Condition ID")?;
    Ok((name.to_owned(), id.to_owned()))
}

/// The dataset a column file belongs to; `None` for any other file, a
/// folder's own list of its columns (`*.mdpp`) among them.
fn dataset_of(path: &str) -> Option<&'static str> {
    if !path.ends_with(".md") {
        return None;
    }
    FOLDERS
        .iter()
        .find(|(folder, _)| path.starts_with(folder))
        .map(|(_, dataset)| *dataset)
}

fn git(checkout: &Path, arguments: &[&str]) -> anyhow::Result<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(checkout)
        .args(arguments)
        .output()
        .context("run git")?;
    if !output.status.success() {
        bail!(
            "git {}: {}",
            arguments.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    String::from_utf8(output.stdout).context("git answered with other than UTF-8")
}

/// One column file as one line: version, dataset, column, type, level,
/// whether it allows nulls, and the IDs of its conditions with a comma
/// between them. `ids` has the ID of each condition by its display name.
fn column_line(
    version: &str,
    dataset: &str,
    path: &str,
    text: &str,
    ids: &BTreeMap<String, String>,
) -> anyhow::Result<String> {
    let name = under(path, text, "Column ID")?;
    let kind = constraint(path, text, "Data type")?;
    let level = constraint(path, text, "Feature level")?;
    let nullable = constraint(path, text, "Allows nulls")?;
    // Versions before 1.5 have no such row. Where it is empty, the rows
    // below it say when the column is there, and no declaration asks for it.
    let conditions = cell(text, "Operating model conditions").unwrap_or_default();
    let conditions = linked(conditions)
        .map(|name| {
            let id = ids.get(name).map(String::as_str);
            id.with_context(|| format!("{path}: no condition is named {name}"))
        })
        .collect::<anyhow::Result<Vec<&str>>>()?;
    Ok(format!(
        "{version}\t{dataset}\t{name}\t{kind}\t{level}\t{nullable}\t{}\n",
        conditions.join(",")
    ))
}

/// The allowed values of a JSON column's properties, one a line: version,
/// property, value. They stand in quotes in the last cell of a property's row.
fn value_lines(version: &str, text: &str) -> Vec<String> {
    let of_property = |line: &str| {
        let (property, rest) = line.trim().strip_prefix('|')?.split_once('|')?;
        let (_, values) = rest.split_once("Allowed values:")?;
        let values = values.split('"').skip(1).step_by(2);
        let line = |value| format!("{version}\t{}\t{value}\n", property.trim());
        Some(values.map(line).collect::<Vec<_>>())
    };
    text.lines().filter_map(of_property).flatten().collect()
}

/// The texts of the links `[text](target)` in `cell`.
fn linked(cell: &str) -> impl Iterator<Item = &str> {
    cell.split('[')
        .skip(1)
        .filter_map(|link| link.split_once("](").map(|(text, _)| text))
}

/// The first line of text under the heading `name`.
fn under<'t>(path: &str, text: &'t str, name: &str) -> anyhow::Result<&'t str> {
    text.lines()
        .skip_while(|line| line.trim().strip_prefix("## ") != Some(name))
        .skip(1)
        .map(str::trim)
        .find(|line| !line.is_empty())
        .with_context(|| format!("{path}: no {name}"))
}

/// The value beside `name` in the file's table of constraints.
fn constraint<'t>(path: &str, text: &'t str, name: &str) -> anyhow::Result<&'t str> {
    cell(text, name)
        .filter(|value| !value.is_empty())
        .with_context(|| format!("{path}: no {}", name.to_lowercase()))
}

/// The same, empty where the cell is; `None` without such a row.
fn cell<'t>(text: &'t str, name: &str) -> Option<&'t str> {
    text.lines()
        .filter_map(|line| line.trim().strip_prefix('|'))
        .filter_map(|line| line.split_once('|'))
        .find(|(cell, _)| cell.trim().eq_ignore_ascii_case(name))
        .and_then(|(_, rest)| rest.split('|').next())
        .map(str::trim)
}

#[cfg(test)]
mod tests {
    use super::*;

    const BILLED_COST: &str = "# Billed Cost\n\n## Column ID\n\nBilledCost\n\n\
        ## Content Constraints\n\n\
        | Constraint      | Value          |\n\
        | :-------------- | :------------- |\n\
        | Column type     | Metric         |\n\
        | Feature level   | Mandatory      |\n\
        | Allows nulls    | False          |\n\
        | Data type       | Decimal        |\n";

    const TAGS: &str = "# Tags\n\n## Column ID\n\nTags\n\n## Content Constraints\n\n\
        |    Constraint   |      Value       |\n\
        |:----------------|:-----------------|\n\
        | Feature level   | Conditional      |\n\
        | Data type       | JSON             |\n\
        | Allows nulls    | True             |\n";

    /// Issue #1043, T2, and T7 of its third part.
    #[test]
    fn reads_a_column_file() {
        let condition_file = "# Includes Tags\n\n## Operating Model Condition ID\n\n\
            IncludesTags\n\n## Display Name\n\nIncludes the Tags\n";
        let (name, id) = condition("conditions/a.md", condition_file).expect("a whole file");
        assert_eq!((&*name, &*id), ("Includes the Tags", "IncludesTags"));
        let other = ("Includes Regions".to_owned(), "IncludesRegions".to_owned());
        let ids = [(name, id), other].into();
        let line = |text: &str| column_line("1.5", "CostAndUsage", "columns/a.md", text, &ids);
        let billed = "1.5\tCostAndUsage\tBilledCost\tDecimal\tMandatory\tFalse\t\n";
        assert_eq!(line(BILLED_COST).expect("a whole file"), billed);
        assert_eq!(
            line(TAGS).expect("a whole file"),
            "1.5\tCostAndUsage\tTags\tJSON\tConditional\tTrue\t\n"
        );
        let without_type = BILLED_COST.replace("| Data type       | Decimal        |\n", "");
        assert_eq!(
            line(&without_type).expect_err("no type").to_string(),
            "columns/a.md: no data type"
        );

        // What a column says of its conditions.
        let tags = "[Includes the Tags](#conditions.includestags)";
        let regions = "[Includes Regions](#conditions.includesregions)";
        for (said, conditions) in [
            ("Not applicable".to_owned(), ""),
            (String::new(), ""),
            (tags.to_owned(), "IncludesTags"),
            (
                format!("{regions} and {tags}"),
                "IncludesRegions,IncludesTags",
            ),
        ] {
            let text = format!("{BILLED_COST}| Operating Model Conditions | {said} |\n");
            let expected = billed.replace("\t\n", &format!("\t{conditions}\n"));
            assert_eq!(line(&text).expect("a whole file"), expected, "{said}");
        }
        let unknown = "| Operating model conditions | [Includes Magic](#a) |\n";
        assert_eq!(
            line(&format!("{BILLED_COST}{unknown}"))
                .expect_err("no such condition")
                .to_string(),
            "columns/a.md: no condition is named Includes Magic"
        );

        let properties = "Allowed values: \"None\"\n\n\
            | Key       | Data Type | Unit of Measure or values           |\n\
            | Direction | String    | Allowed values: \"Input\", \"Output\" |\n\
            | Series    | String    | Examples: \"M5\", \"N2D\"             |\n";
        assert_eq!(
            value_lines("1.5", properties),
            ["1.5\tDirection\tInput\n", "1.5\tDirection\tOutput\n"]
        );
    }
}
