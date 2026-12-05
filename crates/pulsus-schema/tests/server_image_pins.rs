//! Issue #624, part 3d (side change V): every pullable ClickHouse server or
//! keeper image reference in the tracked tree — `clickhouse/clickhouse-server`
//! or `-keeper` followed by `:` or `@` — is the supported floor,
//! 26.11.11.13, by tag or by its registry digest. A record of an earlier
//! measurement names its server in prose ("server 24.8"), never as a
//! reference, and a benchmark run's `clickhouse_image` record line names
//! the image that run measured. The one exception is the CI leg that proves
//! an older server is refused, which must be there exactly once.

// The image names are written without a tag here, so that this file, which
// the test reads like any other, holds no pullable reference of its own.
const SERVER: &str = "clickhouse/clickhouse-server";
const KEEPER: &str = "clickhouse/clickhouse-keeper";
const FLOOR_TAG: &str = "26.11.11.13";
const SERVER_DIGEST: &str =
    "sha256:4c55701c3f26819ccd96bdacee773dac685bd4362d9567c8d9117daaa5979ee3";
const KEEPER_DIGEST: &str =
    "sha256:b321d61271eed512bae2b2c88580ff98375e4a6dfe1a0bea728d388406361a3c";
/// The CI leg that proves an older server is refused: its file and tag.
const REFUSAL_LEG: (&str, &str) = (".github/workflows/ci.yml", "24.8");

fn floor(reference: &str) -> bool {
    reference == format!("{SERVER}:{FLOOR_TAG}")
        || reference == format!("{KEEPER}:{FLOOR_TAG}")
        || reference == format!("{SERVER}@{SERVER_DIGEST}")
        || reference == format!("{KEEPER}@{KEEPER_DIGEST}")
        || reference == format!("{SERVER}:{FLOOR_TAG}@{SERVER_DIGEST}")
}

#[test]
fn every_server_image_pin_is_the_floor() {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
    let out = std::process::Command::new("git")
        .args(["ls-files"])
        .current_dir(root)
        .output()
        .expect("git ls-files");
    let files = String::from_utf8(out.stdout).expect("utf-8");
    let mut refusal = 0usize;
    let mut pins = 0usize;
    let mut wrong: Vec<String> = Vec::new();
    for file in files.lines() {
        let Ok(text) = std::fs::read_to_string(format!("{root}/{file}")) else {
            continue;
        };
        for (n, line) in text.lines().enumerate() {
            // A benchmark run's record names the image that run measured
            // (`docs/TraceQL/measure/bench.sh` writes the field); it is a
            // record of the past, not a recipe to pull from.
            if line.starts_with("clickhouse_image\t") {
                continue;
            }
            let mut rest = line;
            while let Some(at) = rest.find("clickhouse/clickhouse-") {
                let tail = &rest[at..];
                let len = tail
                    .find(|c: char| !(c.is_ascii_alphanumeric() || "/._:@-".contains(c)))
                    .unwrap_or(tail.len());
                let reference = tail[..len].trim_end_matches(['.', ':']);
                rest = &tail[len.max(1)..];
                let named = reference
                    .strip_prefix(SERVER)
                    .or_else(|| reference.strip_prefix(KEEPER));
                if !matches!(named, Some(v) if v.starts_with(':') || v.starts_with('@')) {
                    continue;
                }
                pins += 1;
                if floor(reference) {
                    continue;
                }
                if file == REFUSAL_LEG.0 && reference == format!("{SERVER}:{}", REFUSAL_LEG.1) {
                    refusal += 1;
                } else {
                    wrong.push(format!("{file}:{}: {reference}", n + 1));
                }
            }
        }
    }
    if refusal != 1 {
        wrong.push(format!("the refusal leg found {refusal} times, want 1"));
    }
    // A floor on the finder, not on the tree: it proves the scan matches
    // the references it exists for, and sits below the tree's count so that
    // deleting a suite which names an image does not trip it.
    assert!(pins >= 80, "{pins} versioned references found");
    assert!(
        wrong.is_empty(),
        "{} findings:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
