# Two ways to cache recent metrics across a cluster

Written for #917 on 2026-12-05. This is an explainer, not a plan. Every figure is labelled **measured** or **assumed**. Measured figures come from the dev cluster and #917's design and stage plans. Assumed figures describe a hypothetical company.

## An example first

A CPU chart with 200 series is refreshed every 30 seconds. The cluster has 6 nodes spread over 3 zones.

- **Approach 1, route by key:** every sample of those 200 series was already copied to its owner node, and to a replica, when it arrived. That happens to every sample the company sends, all day, whether anyone looks at it or not. The refresh then reads from the owners.
- **Approach 2, cache what you receive (#917):** nothing was copied when the samples arrived. The refresh asks the other 5 nodes for the 200 series. Each node sends back only the samples it holds for them, or a reply of about 175 bytes saying it has none.

For a company sending 300,000 samples a second, approach 1 moves about **19 TB a month across zones** and approach 2 moves about **3 TB**. At an assumed $0.02 per GB, that is **$380 against $59 a month**.

## The company we model

| Input | Value | Label |
|---|---|---|
| Active series | 6 million: a few thousand hosts and containers at 1,000–3,000 series each | assumed |
| Scrape interval | 20 s on average (a mix of 15 s and 30 s) | assumed |
| **Ingest** | 6,000,000 ÷ 20 s = **300,000 samples/s** | assumed |
| Cluster | 6 ingest nodes, 2 in each of 3 zones; clients push to any node through a load balancer | assumed |
| Cross-zone price | **$0.02 per GB** crossed (a typical $0.01/GB charged on each side) | assumed |
| Dashboards | 50 open at any time, 20 panels each, refreshed every 30 s: **33.3 panel refreshes/s** | assumed |
| Average panel | 200 series; 24 samples read per series per refresh | assumed (see below) |
| Alert rules | 5,000, each evaluated every 60 s: **83.3 instant queries/s** | assumed |
| Average alert query | 61.2 series (dev's mean), 15 samples per series (5 minutes at 20 s) | 61.2 **measured**; 15 assumed |

This query load is about twice dev's queries per ingested sample. Dev serves 389,140 queries a day (4.5/s) on 24,000 samples/s (**measured**, #917's design). We model 117 queries/s on 300,000 samples/s. A heavy query load makes approach 2 look worse, not better.

24 samples per series per refresh: dev's measured warm refresh read 25,284 samples for 1,582 series, 16 per series (#917's design). Dev scrapes mostly every 30 s, and we assume 20 s, so 16 × 1.5 = 24.

Units: GB = 10⁹ bytes and TB = 10¹² bytes. A month is 30 days and a year is 365.

## Bytes per sample on the wire

| Figure | Value | Label and source |
|---|---|---|
| A sample sent as part of a query answer, gzip | **3.25 B** | **measured**: 82,119 B gzip for 25,284 samples (#917's design). Each series id is sent once, then its run of samples as time deltas and value bits |
| A series id in a query request, gzip | **8.04 B** | **measured**: 19,524 B gzip for 2,429 ids (#917's design) |
| A sample forwarded at ingest, gzip | **17.2 B** | **measured** for this note on dev's own samples: the 10 % sample taken for #917 stage 1 part 3 (2,103,038 samples), in arrival order, split into 6 owners by hash, each sample sent as a 16 B id, 8 B time and 8 B value, gzip level 7 in batches of 1,000, 5,000 or 20,000 samples. The result was 17.16–17.36 B for every batch size |
| HTTP and TLS overhead on a forward batch | +0.1 B per sample | assumed: about 400 B of headers per 5,000-sample batch plus TLS framing |
| **Forwarded sample, total** | **17.3 B** | 17.2 + 0.1 |
| Peer call headers | 350 B per request, 150 B per reply | assumed: HTTP/1.1 keep-alive over TLS, as the merged peer client uses (#917 stage 1 part 2) |
| An empty "I don't have it" reply body | 25 B | assumed: status and zero counts, gzip |
| A sample in memory | **4.64 B** | **measured**: the compressed store (#917 stage 1 part 3) |

**Why a forwarded sample costs 5 times more than a read sample.** A scrape gives one sample per series, so every forwarded sample carries its own 16-byte id, and random ids do not compress. A query answer sends each id once, followed by that series' 16 to 24 samples, and gzip shrinks repeated values and steady time steps. 88.4 % of dev's consecutive values are unchanged (**measured**, #917 stage 1 part 3).

The 17.2 B assumes the cheapest forward that can work: an id, a time and a value, with no labels. A forward that carries labels costs more. Dev's mean label set is 402 B before compression (**measured**, #917's design).

## Approach 1: route by key

```mermaid
flowchart LR
  subgraph Z1[Zone 1]
    A[Node A]
    B[Node B]
  end
  subgraph Z2[Zone 2]
    C[Node C]
    D[Node D]
  end
  subgraph Z3[Zone 3]
    E[Node E]
    F[Node F]
  end
  P[Every push] --> A
  A -->|"forward to owner<br/>(hash of series)"| D
  A -->|forward to replica| E
  Q[Query] --> B
  B -->|ask the copy in my zone if there is one| A
  B -->|otherwise cross a zone| D
```

Each series has an owner node, chosen by hashing its id, and a replica in another zone so that losing one node or zone loses no data. A push lands on any node, and that node forwards each sample to the owner and to the replica.

### Ingest: the cost that never stops

| Step | Working | Result |
|---|---|---|
| Chance the owner is in another zone | 4 of the 6 nodes are outside the receiving node's zone | 2/3 |
| Chance the replica is in another zone | owner in the receiver's zone (1/3): the replica is always elsewhere; owner elsewhere (2/3): the replica is elsewhere half the time. 1/3 + 2/3 × 1/2 | 2/3 |
| Cross-zone copies per sample | 2/3 + 2/3 | 4/3 |
| Bytes/s | 300,000 × 4/3 × 17.3 B | **6.92 MB/s** |

Without a replica the forward costs half, 3.46 MB/s, but a node failure then loses its cache.

### Queries

The query node asks for each series' copy in its own zone, if there is one. With an owner and a replica in different zones, one of them is in the query's zone 2/3 of the time, so 1/3 of the read samples cross a zone. Each id goes to one node, and about 2 nodes in other zones are asked.

| Per query, bytes crossing zones | Ids | Headers and replies | Samples | Total |
|---|---|---|---|---|
| Panel: 200 series × 24 samples | 200 × 8.04 ÷ 3 + 2 × 350 = 1,236 | 2 × (150 + 25) = 350 | 4,800 × 1/3 × 3.25 = 5,200 | **6,786 B** |
| Alert: 61 series × 15 samples | 61 × 8.04 ÷ 3 + 700 = 863 | 350 | 915 × 1/3 × 3.25 = 991 | **2,205 B** |

Queries: 33.3 × 6,786 + 83.3 × 2,205 = **0.41 MB/s**.

### Approach 1 totals

| | Per second | Per day | Per month | Per year |
|---|---|---|---|---|
| Forwarding | 6.92 MB | 598 GB | 17.94 TB | 218.2 TB |
| Queries | 0.41 MB | 35 GB | 1.06 TB | 12.9 TB |
| **Total** | **7.33 MB** | **633 GB** | **19.00 TB** | **231.2 TB** |
| **Cost at $0.02/GB** | | **$12.67** | **$380** | **$4,623** |

94 % of this is forwarding, and it is paid whether or not anyone queries.

## Approach 2: cache what you receive, ask everyone at query time (#917)

```mermaid
flowchart LR
  subgraph Z1[Zone 1]
    A[Node A]
    B[Node B]
  end
  subgraph Z2[Zone 2]
    C[Node C]
    D[Node D]
  end
  subgraph Z3[Zone 3]
    E[Node E]
    F[Node F]
  end
  P[Push] --> C
  C -->|"keeps its own last 15 min, sends nothing"| C
  Q[Query] --> A
  A -->|ids| B
  A -->|ids| C
  A -->|ids| D
  A -->|ids| E
  A -->|ids| F
  C -.->|its samples for those ids| A
  B -.->|"empty reply, about 175 B"| A
```

Each node keeps the last 15 minutes of the samples it received itself, compressed in memory (#917's design). Nothing is sent between nodes when data arrives. A query sends the series ids it needs to every other node at once. Each node answers with the samples it holds for those ids, or with an empty reply. If any node does not answer within 200 ms, the query goes to the database instead, and the answer is the same (#917 stage 1 part 2).

The merged protocol sends the id list to every other node (#917 stage 1 part 2). This is the largest cost after the samples themselves: 4 of the 5 other nodes are in another zone.

### Queries: the only cost

The load balancer spreads pushes evenly, so 4 of 6 nodes, two thirds of the samples, sit in another zone from the query node.

| Per query, bytes crossing zones | Id requests to 4 nodes | Replies from 4 nodes | Samples | Total |
|---|---|---|---|---|
| Panel: 200 series × 24 samples | 4 × (350 + 200 × 8.04) = 7,832 | 4 × (150 + 25) = 700 | 4,800 × 2/3 × 3.25 = 10,400 | **18,932 B** |
| Alert: 61 series × 15 samples | 4 × (350 + 61 × 8.04) = 3,362 | 700 | 915 × 2/3 × 3.25 = 1,982 | **6,044 B** |

Check against dev (**measured**, #917's design): the 1,582-series refresh on 3 nodes moved 2 × 19.5 KB of ids and 2/3 × 82 KB of samples, about 94 KB. The per-sample and per-id figures above come from that refresh.

| Part | Working | Bytes/s |
|---|---|---|
| Panels | 33.3 × 18,932 | 0.63 MB |
| Alerts | 83.3 × 6,044 | 0.50 MB |
| Status calls | every node asks every other node every 2 s: 30 calls per 2 s, 24 of them cross a zone, so 12/s × about 700 B | 0.008 MB |
| **Total** | | **1.14 MB/s** |

### Approach 2 totals

| | Per second | Per day | Per month | Per year |
|---|---|---|---|---|
| **Total** | **1.14 MB** | **99 GB** | **2.96 TB** | **36.1 TB** |
| **Cost at $0.02/GB** | | **$1.98** | **$59** | **$721** |

## Side by side

| | Approach 1: route by key | Approach 2: cache what you receive |
|---|---|---|
| Cross-zone bytes per month | 19.00 TB | 2.96 TB |
| Cost per year at $0.02/GB | $4,623 | $721 |
| What drives the cost | every ingested sample, all the time | only what queries read |
| Memory per node, 15 min window | 2 × 300,000 ÷ 6 × 900 s × 4.64 B = **418 MB** (owner and replica copies) | 300,000 ÷ 6 × 900 s × 4.64 B = **209 MB** |
| Hot spots | even: hashing spreads series across nodes | follows the load balancer; a client that stays connected to one node loads only that node |
| Nodes joining or leaving | ownership moves; the new owner's cache is empty for 15 minutes unless it copies state from the old owner | edit the peer list on every node; nothing moves |
| Query latency | fans out to the nodes that own the series, which for a 200-series panel is nearly all of them | fans out to all nodes; waits for the slowest, up to 200 ms, then uses the database. Dev's round trip between nodes is 0.74–1.32 ms (**measured**, #917 stage 1 part 2) |
| A node fails | its replica serves; the forward path must buffer or drop samples for it, and a dropped forward leaves a gap the cache must report | queries that reach its data use the database until it is back and has refilled (about 6 minutes for a 5-minute alert window) |
| Write path | a forward that fails after the database insert succeeded leaves the cache incomplete | unchanged: a node caches only what its own insert committed |
| Complexity | hash ring, membership, forwarding, replicas and rebalancing | a static peer list and a query fan-out with a deadline |

## What changes with scale

| Change | Approach 1 per month | Approach 2 per month |
|---|---|---|
| As modelled | 19.00 TB, $380 | 2.96 TB, $59 |
| **Ingest ×10** (60 million series, same queries) | 180.4 TB, $3,609 | 2.96 TB, $59: unchanged, because queries read the same series |
| **Queries ×10** (same ingest) | 28.6 TB, $571 | 29.4 TB, $589 |

Approach 2 costs less until the query load is about **9.5 times** this model, which is about 19 times dev's queries per ingested sample. Above that, approach 1's in-zone replica reads win.

Skipping nodes by metric name (the name-prefix summary in #917's design) does not help. Pushes are load-balanced across every node, so a common metric such as node CPU, with hostname labels from every location, lands on every node. A name-level summary would let a node be skipped only for rare metrics. Making it discriminate would need ingest separated per zone, which adds complexity.

The remaining lever is returning partial sums instead of raw samples, which #917's design leaves for later. It cuts the sample bytes but not the id requests, so no lever cuts the id cost cheaply.

If scrapes get faster rather than more numerous, approach 2's sample bytes grow with them, but the id requests do not.

## What this note cannot see

- The query load, panel size and price are assumed. The break-even multiple (9.5) shows how far off they can be before the answer changes.
- The 17.2 B forward was measured on dev's samples, not on a forward that has been built. A forward that sends labels, or that cannot batch, costs more and widens the gap.
- The 3.25 B per read sample comes from one chart on dev. Panels with fewer samples per series send more id bytes per sample.
- Stage 1 (instant queries) is merged. Panel tails from memory are stage 2, whose plan has passed review but which is not merged.

## Bottom line

At 300,000 samples a second, caching what each node receives and asking every node at query time moves about one sixth of the cross-zone bytes that routing by key does: 3 TB against 19 TB a month, $59 against $380. That stays true until the query load is about ten times heavier than modelled.
