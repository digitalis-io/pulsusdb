//! `xtask focus-catalogue` (issue #1043): the columns of every dataset of
//! every FOCUS version PulsusDB reads, as one generated file.
//!
//! The specification keeps one Markdown file a column, whose "Content
//! Constraints" table states its type, its level and whether it allows
//! nulls. Each version is read at a fixed commit, never at a tag, because a
//! tag can move.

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

/// Where the table is written, from the repository's root.
const OUTPUT: &str = "crates/pulsus-costql/src/focus/catalogue.tsv";

/// The command line.
#[derive(clap::Parser)]
pub struct Args {
    /// A checkout of the FOCUS specification's repository.
    checkout: PathBuf,
}

pub fn run(args: Args) -> anyhow::Result<()> {
    let mut lines = Vec::new();
    for (version, commit) in VERSIONS {
        let listing = git(
            &args.checkout,
            &["ls-tree", "-r", "--name-only", commit, "specification"],
        )?;
        for path in listing.lines() {
            let Some(dataset) = dataset_of(path) else {
                continue;
            };
            let text = git(&args.checkout, &["show", &format!("{commit}:{path}")])?;
            lines.push(column_line(version, dataset, path, &text)?);
        }
    }
    lines.sort();
    std::fs::write(OUTPUT, lines.concat()).with_context(|| format!("write {OUTPUT}"))?;
    eprintln!("wrote {} columns to {OUTPUT}", lines.len());
    Ok(())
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

/// One column file as one line: version, dataset, column, type, level and
/// whether it allows nulls.
fn column_line(version: &str, dataset: &str, path: &str, text: &str) -> anyhow::Result<String> {
    let name = text
        .lines()
        .skip_while(|line| line.trim() != "## Column ID")
        .skip(1)
        .map(str::trim)
        .find(|line| !line.is_empty())
        .with_context(|| format!("{path}: no column ID"))?;
    let kind = constraint(path, text, "Data type")?;
    let level = constraint(path, text, "Feature level")?;
    let nullable = constraint(path, text, "Allows nulls")?;
    Ok(format!(
        "{version}\t{dataset}\t{name}\t{kind}\t{level}\t{nullable}\n"
    ))
}

/// The value beside `name` in the file's table of constraints.
fn constraint<'t>(path: &str, text: &'t str, name: &str) -> anyhow::Result<&'t str> {
    text.lines()
        .filter_map(|line| line.trim().strip_prefix('|'))
        .filter_map(|line| line.split_once('|'))
        .find(|(cell, _)| cell.trim().eq_ignore_ascii_case(name))
        .and_then(|(_, rest)| rest.split('|').next())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .with_context(|| format!("{path}: no {}", name.to_lowercase()))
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

    /// T2.
    #[test]
    fn reads_a_column_file() {
        let line = |text| column_line("1.5", "CostAndUsage", "columns/a.md", text);
        assert_eq!(
            line(BILLED_COST).expect("a whole file"),
            "1.5\tCostAndUsage\tBilledCost\tDecimal\tMandatory\tFalse\n"
        );
        assert_eq!(
            line(TAGS).expect("a whole file"),
            "1.5\tCostAndUsage\tTags\tJSON\tConditional\tTrue\n"
        );
        let without_type = BILLED_COST.replace("| Data type       | Decimal        |\n", "");
        assert_eq!(
            line(&without_type).expect_err("no type").to_string(),
            "columns/a.md: no data type"
        );
    }
}
