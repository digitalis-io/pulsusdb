# Contract checks and the render boundary (target, step 6)

**Status:** planned. On `main` there are no pre-dispatch checks. Tenancy and windows are ensured by each builder and pinned by per-builder tests.

## 1. Checks before each phase

A plan is completed in phases: stage S sends lookups before shapes exist ([execution-and-explain.md](execution-and-explain.md)). So the checks run on **each phase's statements immediately before that phase is sent**:
- phase L before its lookups;
- phase R after stage S has finalized;
- each continuation before it runs.

A failed check is a `500`: it is a compiler defect, never a user error.

| # | check | rule |
|---|---|---|
| K1 | tenancy | every metrics-table `FROM` (or `hs.` alias) has `org_id = <plan tenant>`. The level build-marker disjunct `kind = 1 AND org_id = '' AND fingerprint = 0` is the only other permitted tenant, and it is checked as its own disjunct: tenant `''`, `kind = 1`, `fingerprint = 0` (`rollup.rs:809`, `grouped_sql.rs:1186`) |
| K2 | window | every sample, histogram and level read has its window predicate on the table's time column |
| K3 | membership | every physical read names the series of its designated source. A renderer's read uses its `Statement.form` over `naming`. A histogram-scope part uses `basis`, which `main` takes from the first resolution on purpose (`metrics/exec.rs:5739`) |
| K4 | budget | every statement whose rows are held in process has a charge rule that draws on the process budget |

**Proof obligations for the checks themselves:**
- each has a unit test that builds a plan breaking it and expects the `500`;
- a test runs every step 0 test case through the checks and expects no failure.

## 2. The render boundary

**Rule:** SQL text that reaches ClickHouse is produced only inside the render module. The rule is enforced by types, not by text search:
- `Statement` has a constructor private to `render`;
- the dispatcher's PromQL entry takes `Statement`, not `String`;
- inside `render`, only `table_read` writes a table read and only `names::render` writes a series set.

A builder outside `render` can produce text, but nothing that can be sent.

A keyword scan (rejecting `"SELECT"` in `format!` outside the module) was considered and rejected. It misses plain strings and appended fragments, and it rejects expected SQL in tests.

## 3. What the boundary does not do

It does not type every expression. Today's builders hold about 10,000 lines of SQL text, and steps 2–10 must reproduce every byte (the step 0 test data pins them). A typed expression tree would be a rewrite of all of them for no defect the boundary leaves open. Escaping is already in one function (`ch_string`, `logql/escape.rs:52`).
