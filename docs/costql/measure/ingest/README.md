# The statements of tid-ingest.md, as run

`run_ingest.py <tid-ingest.md> <out dir> single|cluster <endpoint> [<second endpoint>]` reads the document,
takes every SQL block labelled `[In]`, fills its placeholders and runs it on ClickHouse 26.8.21.10, in a
database `ctidi` it creates, through the scenarios of the document's §5, §6 and §11. It was run on
2026-12-03 on a single node and on a two-shard cluster (one replica a shard, one ClickHouse Keeper), the
cluster with its two nodes as the two endpoints. `parsegen.py` renders the parse statement of the
document's §4 for any header; the document's `[I13]` and `[I19]` are its output for fixture F's 1.2
header, and the runner uses them as the document writes them. `rules.txt`, `nullability.txt` and
`focus-columns.txt` are read from the FOCUS specification's column definitions at tags `v1.0` to `v1.4`.

| file | what it holds |
|---|---|
| `statements-single.txt`, `statements-cluster.txt` | every statement sent, its label, and its result; the last line lists the labels in the document and those not run (none) |
| `publish-*.txt` | fixture F through the attempt and publication steps: whole retries, an attempt stopped after its parse, a return to snapshot 1, a closed group replayed and with one added file, two timer-style copies, snapshot 2 after an append, an emptied scope twice, a two-file delivery with one bad file; the stored nulls; the delivery history's row counts; the published parts' expiry; on the cluster, the other node's totals and a retry while a replica fetches no delivery history |
| `validation-*.txt` | the refusal for a bad date; the version rules reported for 1.4 and 1.2 files, a missing mandatory column included |
| `record-read-*.txt` | `[I7]` over three scopes, one free |
| `cas-*.txt`, `cas-evicted.txt` | 20 races between two sources and 10 between two attempts of one source, each caller's outcome; a second take under a live lease; the one-block-window case |
| `samples-*.txt` | the published FOCUS 1.0 sample's 1,000-row file and the first 1,000 rows of a provider's published FOCUS 1.0 example export, through `[I21]`, `[I6]` and one parse into every scope: scopes, rows staged, null counts per nullable column in file and stage, `x_` values against the file's fields, `x_columns` keys |
| `ttl-*.txt`, `listing-*.txt` | a part's expiry published from a stage without and with the TTL; `[I20]` over the server's files |

Notes. The runner sends `async_insert = 0` with every statement, as PulsusDB's client does
(`crates/pulsus-clickhouse/src/client.rs:231`); the server's default would otherwise make the cluster's
quorum record write fail. It renders `{{cost_retention_months}}` as 120, so the samples' 2024 rows do not
expire on insert. The two sample files are read from the server's `user_files` directory, copied there as `focus_sample.csv` (the FOCUS project's published 1.0 sample) and `provider_b.csv` (the first 1,000 rows of generator B's published FOCUS 1.0 example export, with the header); they are not in the repository. The adapted copies the tests use, provider names replaced and notices kept, are committed by part 1.3 (owner's decision Q6). Its content key is a SHA-256 stand-in for `compose128`; the checks use only its
equality. On the cluster, a race's loser is refused by the quorum serialisation (code 286), which the
document counts as a loss.
