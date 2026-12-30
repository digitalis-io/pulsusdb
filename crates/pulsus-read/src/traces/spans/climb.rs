//! The climb of `>>` and `<<` (issue #1094): the spans of one trace that
//! have a seed span above them, or below them, in one statement without
//! recursion.
//!
//! A trace's spans are one array sorted by span id. Each element holds the
//! span its chain has reached, the links to it and what the chain met;
//! every round reads that of the span reached, so the reach doubles, and
//! `ceil(log2(spans + 1))` rounds walk every chain to its end. A round is a
//! sort of the array, never a lookup through a captured array, as
//! [`super::numbering`]'s is: memory grows with the trace's spans, not
//! their square.
//!
//! After the last round an element still pointing at a span is in, or
//! under, a loop; any other has walked its whole chain.

/// Which side of the climb the seed is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Seed {
    /// `seed >> candidate`: the candidates with a seed span above them.
    Above,
    /// `seed << candidate`: the spans with a seed span below them.
    Below,
}

/// Per trace of `{keys}` holding a seed and a candidate span: `nodes`, one
/// `(span_id, parent or empty, is seed, is candidate)` per span id, sorted by
/// it, and `hops`, one `(parent's index or 0, links, 1 when the parent is a
/// seed)` per node. A parent that is empty or the span itself is no link; one
/// not stored in the window is a link the chain ends at.
const NODES: &str = r"SELECT trace_id, nodes,
       arrayMap((x, y) -> (y.2, toUInt32(x.2 != toFixedString('', 8)), toUInt32(y.3)), nodes,
                arraySort(y -> y.1, arrayFilter(y -> y.1 > 0,
                  arrayMap((k, f) -> if(k.2 = 1 AND f.2 = 0 AND f.1 = k.1 AND k.1 != toFixedString('', 8), (k.3, f.3, f.4), (if(k.2 = 1, k.3, 0), 0, 0)),
                           linked, arrayFill(z -> z.2 = 0, linked))))) AS hops
FROM (SELECT trace_id, nodes,
             arraySort(arrayConcat(arrayMap((x, j) -> (x.1, 0, j, x.3), nodes, arrayEnumerate(nodes)),
                                   arrayMap((x, j) -> (x.2, 1, j, toUInt8(0)), nodes, arrayEnumerate(nodes)))) AS linked
      FROM (SELECT trace_id, arraySort(groupArray((span_id, up, is_seed, is_cand))) AS nodes
            FROM (SELECT trace_id, span_id,
                         max(if(parent_span_id = span_id, toFixedString('', 8), parent_span_id)) AS up,
                         toUInt8(countIf({seed}) > 0) AS is_seed, toUInt8(countIf({cand}) > 0) AS is_cand
                  FROM {spans} WHERE {read}
                    AND trace_id IN (SELECT trace_id FROM {spans} WHERE {read} GROUP BY trace_id
                                     HAVING countIf({seed}) > 0 AND countIf({cand}) > 0)
                  GROUP BY trace_id, span_id)
            GROUP BY trace_id
            SETTINGS max_block_size = 256))";

/// `(trace_id, span_id)` of the candidates with a seed above them. `acc` is
/// `(reached, links to it, links to the nearest seed or 0)`; the sorted
/// array holds each span before the spans asking for it.
const ABOVE: &str = r"SELECT trace_id, x.1
FROM (SELECT trace_id, nodes,
             arrayFold((acc, r) -> arrayMap(c -> arrayMap((t, y) -> (y.2, toUInt32(t.2 + y.3), if(t.3 > 0, t.3, if(y.4 > 0, toUInt32(t.2 + y.4), toUInt32(0)))),
                                              acc,
                                              arraySort(y -> y.1, arrayFilter(y -> y.1 > 0,
                                                arrayMap((k, f) -> (k.1, f.2, f.3, f.4), c, arrayFill(z -> z.1 = 0, c))))),
                                            [arraySort((v, k) -> k,
                                               arrayConcat(arrayMap(t -> (toUInt32(0), t.1, t.2, t.3), acc),
                                                           arrayMap((t, j) -> (j, toUInt32(0), toUInt32(0), toUInt32(0)), acc, arrayEnumerate(acc))),
                                               arrayConcat(arrayMap(j -> toUInt64(j) * 2, arrayEnumerate(acc)),
                                                           arrayMap(t -> toUInt64(t.1) * 2 + 1, acc)))])[1],
                       range({rounds}), hops) AS ends
      FROM ({nodes}))
ARRAY JOIN nodes AS x, ends AS y
WHERE (throwIf(x.4 = 1 AND y.1 = 0 AND y.2 > {depth} AND (y.3 = 0 OR y.3 > {depth}), '{overflow}') + (x.4 = 1 AND y.3 > 0)) = 1";

/// `(trace_id, span_id)` of the spans with a seed below them: the parents of
/// the spans that are, or have below them, a seed. `acc` is `(reached, links
/// to it, 1 when the span or one below it in reach is a seed)`; the sorted
/// array holds the marked spans pointing at a span, the span, and the spans
/// asking for it.
const BELOW: &str = r"SELECT trace_id, x.2
FROM (SELECT trace_id, nodes,
             arrayFold((acc, r) -> arrayMap(c -> arrayMap((t, y, m) -> (y.2, toUInt32(t.2 + y.3), m),
                                              acc,
                                              arraySort(y -> y.1, arrayFilter(y -> y.1 > 0,
                                                arrayMap((k, f) -> if(k.2 = 2 AND f.2 = 1, (k.3, f.4, f.5), (k.3, toUInt32(0), toUInt32(0))),
                                                         c, arrayFill(z -> z.2 = 1, c)))),
                                              arrayMap(y -> y.2, arrayFilter(y -> y.1 = 1,
                                                arrayMap((k, f) -> (k.2, toUInt32(k.6 = 1 OR (f.2 = 0 AND f.1 = k.1))),
                                                         c, arrayFill(z -> z.2 != 1, c))))),
                                            [arraySort((v, k) -> k,
                                               arrayConcat(arrayMap(t -> (t.1, 0, toUInt32(0), toUInt32(0), toUInt32(0), toUInt32(0)), arrayFilter(t -> t.3 = 1, acc)),
                                                           arrayMap((t, j) -> (j, 1, toUInt32(0), t.1, t.2, t.3), acc, arrayEnumerate(acc)),
                                                           arrayMap((t, j) -> (t.1, 2, j, toUInt32(0), toUInt32(0), toUInt32(0)), acc, arrayEnumerate(acc))),
                                               arrayConcat(arrayMap(t -> toUInt64(t.1) * 3, arrayFilter(t -> t.3 = 1, acc)),
                                                           arrayMap(j -> toUInt64(j) * 3 + 1, arrayEnumerate(acc)),
                                                           arrayMap(t -> toUInt64(t.1) * 3 + 2, acc)))])[1],
                       range({rounds}),
                       arrayMap((t, x) -> (t.1, t.2, toUInt32(x.3)), hops, nodes)) AS ends
      FROM ({nodes}))
ARRAY JOIN nodes AS x, ends AS y
WHERE (throwIf(x.3 = 1 AND y.1 = 0 AND y.2 > {depth}, '{overflow}') + (x.2 != toFixedString('', 8) AND y.3 = 1)) = 1";

/// The rounds that walk every chain of a trace to its end.
const ROUNDS: &str = "toUInt32(ceil(log2(length(nodes) + 1)))";

/// The climb over the rows of `spans` that `read` keeps.
pub(super) fn climb_sql(
    side: Seed,
    seed: &str,
    cand: &str,
    spans: &str,
    read: &str,
    max_depth: u32,
) -> String {
    let nodes = super::search::fill(
        NODES,
        &[
            ("seed", seed),
            ("cand", cand),
            ("spans", spans),
            ("read", read),
        ],
    );
    let depth = max_depth.to_string();
    super::search::fill(
        match side {
            Seed::Above => ABOVE,
            Seed::Below => BELOW,
        },
        &[
            ("nodes", &nodes),
            ("rounds", ROUNDS),
            ("depth", &depth),
            ("overflow", super::structural::CLIMB_OVERFLOW),
        ],
    )
}
