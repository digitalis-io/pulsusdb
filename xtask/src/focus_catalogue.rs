//! `xtask focus-catalogue` (issue #1043): the columns of every dataset of
//! every FOCUS version PulsusDB reads, as one generated file.
//!
//! The specification keeps one Markdown file a column, whose "Content
//! Constraints" table states its type, its level and whether it allows
//! nulls. Each version is read at a fixed commit, never at a tag, because a
//! tag can move.

/// The command line.
#[derive(clap::Parser)]
pub struct Args {
    /// A checkout of the FOCUS specification's repository.
    checkout: std::path::PathBuf,
}

pub fn run(args: Args) -> anyhow::Result<()> {
    anyhow::bail!("not built: {}", args.checkout.display())
}

/// Not built.
#[cfg(test)]
fn column_line(_: &str, _: &str, _: &str, _: &str) -> anyhow::Result<String> {
    Ok(String::new())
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
