//! Issue #989 step P8b: the series of two results combined, matched once from
//! their labels, before the statement that reads them: the statement knows a
//! series by its match, the side it stands on and the group its result is in,
//! all numbers.

use std::borrow::Cow;
use std::collections::HashMap;

use pulsus_model::Fingerprint;
use pulsus_promql::{Grouping, KeptLabels, Labels, pair_keeps, result_has};
use xxhash_rust::xxh3::xxh3_128;

use super::grouped::{Combine, JoinShape, MOST_INPUTS};
use super::series_table::GroupKey;

/// Which labels of a pair's result one of its sides gives.
#[derive(Debug, Clone, Copy)]
enum Gives<'q> {
    /// The left of a one-to-one match: those it is matched by.
    Matched,
    /// The right of one: none.
    Nothing,
    /// The "many" side: its own, but those copied from the other.
    Own { copied: &'q [String] },
    /// The "one" side: those copied from it.
    Copied(&'q [String]),
}

/// What one side's labels are read for: to be matched by, and to give the
/// result, of which the aggregate's clause keeps some.
#[derive(Debug, Clone, Copy)]
pub struct SideRule<'q> {
    matched: KeptLabels<'q>,
    /// The side's metric, where the match is by name too.
    name: Option<&'q str>,
    gives: Gives<'q>,
    /// The operator takes the type and the unit away.
    drops_metadata: bool,
    clause: KeptLabels<'q>,
    /// Of more than two inputs, or of a set operator, no operator takes the
    /// type and the unit away.
    holds_metadata: bool,
    longer: bool,
    /// A result can be kept, so what it is given is.
    picks: bool,
}

impl<'q> SideRule<'q> {
    /// The rules of `join`'s sides, left first. The one place its matching is
    /// read for its labels.
    pub fn of(join: &'q JoinShape) -> impl Fn(usize) -> Self {
        let (on, labels) = join.matched_by();
        let (matched, by_name) = KeptLabels::matched_by(on, labels);
        let (leads, many_at) = (join.result.leads(), join.many_at());
        let changes = join.result.any(&Combine::changes_metric_schema);
        let gives = move |at: usize| match join.copied() {
            None if leads >> at & 1 == 1 => Gives::Matched,
            None => Gives::Nothing,
            Some(copied) if at == many_at => Gives::Own { copied },
            Some(copied) => Gives::Copied(copied),
        };
        move |at: usize| SideRule {
            matched,
            name: join.inputs[at].metric_name.as_deref().filter(|_| by_name),
            gives: gives(at),
            drops_metadata: join.is_pair() && changes,
            clause: KeptLabels::of(join.grouping.as_ref()),
            holds_metadata: !join.is_pair() && !changes,
            longer: !join.is_pair(),
            picks: join.op.pick().is_some(),
        }
    }

    /// An argument of a comparison (issue #873): a series is matched by all its
    /// labels, without its metric's name, and all of them are kept.
    pub fn whole() -> Self {
        SideRule {
            matched: KeptLabels::AllBut(&[]),
            name: None,
            gives: Gives::Own { copied: &[] },
            drops_metadata: false,
            clause: KeptLabels::AllBut(&[]),
            holds_metadata: false,
            longer: false,
            picks: false,
        }
    }

    /// The labels a lookup of the side's series has to return.
    pub fn looked_up(&self) -> Grouping {
        let copied = match self.gives {
            Gives::Own { .. } => {
                return Grouping::every_label();
            }
            Gives::Copied(copied) => copied,
            Gives::Matched | Gives::Nothing => &[],
        };
        let (without, labels) = match self.matched {
            KeptLabels::Only(names) => (false, names.iter().chain(copied).cloned().collect()),
            KeptLabels::AllBut(names) => {
                let unread = names.iter().filter(|name| !copied.contains(name));
                (true, unread.cloned().collect())
            }
            KeptLabels::Nothing => (false, copied.to_vec()),
        };
        Grouping { without, labels }
    }

    fn gives(&self, label: &str) -> bool {
        match self.gives {
            Gives::Matched => {
                self.matched.keeps(label) && pair_keeps(&[], self.drops_metadata, label)
            }
            Gives::Nothing => false,
            Gives::Own { copied } => pair_keeps(copied, self.drops_metadata, label),
            Gives::Copied(copied) => copied.iter().any(|name| name == label),
        }
    }
}

/// One series of a side: its match, and the labels it gives its result, each
/// as the hash of their text; and its part of its result's group.
#[derive(Debug, PartialEq)]
struct Met {
    id: Fingerprint,
    matched: u128,
    given: u128,
    part: u32,
}

/// A side's series, by ID, and its parts of the groups.
#[derive(Debug, Default, PartialEq)]
pub struct NumberedSide {
    met: Vec<Met>,
    /// Their labels; for a pick, the hash of them.
    parts: Vec<GroupKey>,
    /// For a pick: the labels a [`Met::given`] is the hash of.
    given: HashMap<u128, GroupKey>,
    /// Whether a series has a type or a unit its match would need gone.
    metadata: bool,
}

impl NumberedSide {
    pub fn len(&self) -> usize {
        self.met.len()
    }

    pub fn is_empty(&self) -> bool {
        self.met.is_empty()
    }

    /// Each series in the order of the IDs: its ID, its match, and the labels
    /// it gives its result's group.
    pub(super) fn series(&self) -> impl Iterator<Item = (Fingerprint, u128, &GroupKey)> {
        self.met
            .iter()
            .map(|one| (one.id, one.matched, &self.parts[one.part as usize]))
    }
}

/// A [`NumberedSide`] being made: series are met one at a time, in any order,
/// and no label is kept but the groups'.
pub struct SideNumbering<'q> {
    rule: SideRule<'q>,
    met: Vec<Met>,
    parts: HashMap<GroupKey, u32>,
    results: HashMap<u128, GroupKey>,
    metadata: bool,
    /// The texts of the series being met.
    matched: Vec<u8>,
    given: Vec<u8>,
    part: Vec<u8>,
}

impl<'q> SideNumbering<'q> {
    pub fn new(rule: SideRule<'q>, series: usize) -> Self {
        SideNumbering {
            rule,
            met: Vec::with_capacity(series),
            parts: HashMap::new(),
            results: HashMap::new(),
            metadata: false,
            matched: Vec::new(),
            given: Vec::new(),
            part: Vec::new(),
        }
    }

    /// One series, its labels sorted by name, as a series' stored labels are.
    pub fn meet<'l>(&mut self, id: Fingerprint, labels: impl Iterator<Item = (&'l str, &'l str)>) {
        let rule = self.rule;
        for text in [&mut self.matched, &mut self.given, &mut self.part] {
            text.clear();
        }
        // First, and on both sides or on neither.
        if let Some(name) = rule.name {
            GroupKey::put(&mut self.matched, name);
        }
        for (label, value) in labels {
            let put = |text: &mut Vec<u8>| {
                GroupKey::put(text, label);
                GroupKey::put(text, value);
            };
            self.metadata |= rule.longer
                && !pair_keeps(&[], true, label)
                && (!rule.holds_metadata || rule.clause.keeps(label));
            if rule.matched.keeps(label) {
                put(&mut self.matched);
            }
            if result_has(value) && rule.gives(label) {
                put(&mut self.given);
                if rule.clause.keeps(label) {
                    put(&mut self.part);
                }
            }
        }
        let given = xxh3_128(&self.given);
        if rule.picks {
            let labels = || GroupKey::of(&self.given);
            self.results.entry(given).or_insert_with(labels);
        }
        self.met.push(Met {
            id,
            matched: xxh3_128(&self.matched),
            given,
            part: GroupKey::number(&mut self.parts, &self.part, rule.picks),
        });
    }

    pub fn finish(self) -> NumberedSide {
        let SideNumbering {
            mut met,
            parts,
            results: given,
            metadata,
            ..
        } = self;
        met.sort_unstable_by_key(|series| series.id);
        let mut parts: Vec<(GroupKey, u32)> = parts.into_iter().collect();
        parts.sort_unstable_by_key(|(_, number)| *number);
        NumberedSide {
            met,
            parts: parts.into_iter().map(|(key, _)| key).collect(),
            given,
            metadata,
        }
    }
}

/// One series of a leaf, its number its place in it.
#[derive(Debug, Clone)]
pub struct PairRow {
    pub id: Fingerprint,
    /// Its match: the least number of the "many" side's series in it (the
    /// left's, one to one), or of all where that side has none.
    pub matched: u32,
    /// The inputs it is of, a bit each from the first.
    pub side: u8,
    /// On the "many" side, its result's group, or that side's part of it.
    pub grouped: u32,
    /// On the "one" side, its part of the group.
    pub copied: u32,
    /// On the "many" side, what two results with the same labels share.
    pub out: u32,
}

/// The groups the numbers of the answer stand for.
#[derive(Debug)]
enum Groups {
    /// Each known, in label order, from 1.
    Listed(Vec<GroupKey>),
    /// Told at each step, by its two sides' parts.
    Added(AddedParts),
}

/// A group told by the sum of two numbers, one of each side: a copied label
/// may be another one at each step, and a list of every pair of parts would
/// grow with their product. The one owner of what the numbers are.
#[derive(Debug)]
struct AddedParts {
    many: Vec<GroupKey>,
    one: Vec<GroupKey>,
}

impl AddedParts {
    /// How far apart the "one" side's numbers are: the "many" side's lie
    /// between two of them, from 1.
    fn stride(&self) -> u64 {
        self.many.len() as u64 + 1
    }

    /// Whether the greatest sum is a number a row can hold.
    fn fit(&self) -> bool {
        self.stride() * self.one.len() as u64 <= u64::from(u32::MAX)
    }

    /// The number of a "many" side's part.
    fn of_many(part: u32) -> u32 {
        part + 1
    }

    /// The number of a "one" side's part; cut short where the numbers do not
    /// [fit](Self::fit), and the table is not sent then.
    fn of_one(&self, part: u32) -> u32 {
        (self.stride() * u64::from(part)) as u32
    }

    /// The labels of the group the two numbers of which add up to `number`.
    fn group(&self, number: u32) -> Labels {
        let (number, stride) = (u64::from(number), self.stride());
        let (many, one) = ((number % stride) as usize - 1, (number / stride) as usize);
        self.many[many].with(&self.one[one]).labels()
    }
}

/// What a match's series are, all steps together.
#[derive(Debug, Default)]
struct Match {
    /// The inputs with a series in it, a bit each.
    there: u8,
    many: u32,
    one: u32,
    /// The part of its first "one" series, and whether another has another or,
    /// for a pick, gives another, so that a result is told by both its series.
    part: u32,
    varies: bool,
    /// [`PairRow::matched`], and whether a "many" series has given it.
    number: u32,
    of_many: bool,
}

/// For each series of the "many" side, the first with the same match that
/// gives its result the same labels: itself where no other does.
fn first_alike(met: &[Met]) -> Vec<u32> {
    let result = |at: u32| (met[at as usize].matched, met[at as usize].given);
    let mut by_result: Vec<u32> = (0..met.len() as u32).collect();
    by_result.sort_unstable_by_key(|at| (result(*at), *at));
    let mut first = vec![0; met.len()];
    for alike in by_result.chunk_by(|at, next| result(*at) == result(*next)) {
        for at in alike {
            first[*at as usize] = alike[0];
        }
    }
    first
}

/// Where a row's series stands in each input.
type Place = [Option<usize>; MOST_INPUTS];

/// What tells the group of a result: the input whose series it is, where that
/// can be more than one, that series' part, and the "one" side's.
fn group_parts(many_leads: bool, at: usize, series: &Met, met: &Match) -> [u32; 3] {
    match many_leads {
        true => [at as u32, series.part, 0],
        false => [0, series.part, met.part],
    }
}

/// The rows of the leaves in the order of their numbers, each with its leaf:
/// leaf after leaf, `leaf_of` telling each input's, and in a leaf by ID, a
/// series of more than one input once.
fn rows_of(sides: &[NumberedSide], leaf_of: &[usize]) -> impl Iterator<Item = (usize, Place)> {
    let (mut next, mut leaf) = ([0; MOST_INPUTS], 0);
    let leaves = leaf_of.iter().max().map_or(0, |last| last + 1);
    std::iter::from_fn(move || {
        while leaf < leaves {
            let head = |at: usize| {
                let series = sides[at].met.get(next[at])?;
                (leaf_of[at] == leaf).then_some(series.id)
            };
            if let Some(least) = (0..sides.len()).filter_map(head).min() {
                let mut place = [None; MOST_INPUTS];
                let taken: [bool; MOST_INPUTS] =
                    std::array::from_fn(|at| at < sides.len() && head(at) == Some(least));
                for (at, taken) in taken.into_iter().enumerate() {
                    if taken {
                        place[at] = Some(next[at]);
                        next[at] += 1;
                    }
                }
                return Some((leaf, place));
            }
            leaf += 1;
        }
        None
    })
}

/// A leaf's rows, and the first input it gives.
#[derive(Debug)]
struct LeafRows {
    input: u8,
    rows: Vec<PairRow>,
}

/// A pair's series matched: a table for each leaf, and what the numbers of its
/// answer stand for.
#[derive(Debug)]
pub struct PairTable {
    leaves: Vec<LeafRows>,
    /// Whether results can be the series of more than one input.
    many_leads: bool,
    metadata: bool,
    /// At some step a match may be one the evaluator gives an error for: every
    /// series is sent, and each step is judged. Otherwise only the series of a
    /// match with both sides are sent.
    pub checked: bool,
    groups: Groups,
    results: Option<Box<Results>>,
}

/// Issue #989 step P6b: what a pick's results are told by. No series' hashes
/// and no match are held while the statement runs.
#[derive(Debug, Default)]
struct Results {
    /// The labels each side gives, once for each distinct set.
    many: Vec<GroupKey>,
    one: Vec<GroupKey>,
    /// Of each row by its number: what it gives as a "many" series, and what
    /// it gives as a "one" series, or, where groups are listed, what its
    /// match's "one" series do.
    gives: Vec<[u32; 2]>,
    /// The metric's name, where the operator leaves it.
    name: Option<String>,
}

/// The sets of labels a side's results are given, numbered as they are met.
struct Given<'s> {
    texts: &'s mut HashMap<u128, GroupKey>,
    numbers: HashMap<u128, u32>,
    met: Vec<GroupKey>,
}

impl<'s> Given<'s> {
    fn new(texts: &'s mut HashMap<u128, GroupKey>) -> Self {
        Given {
            texts,
            numbers: HashMap::new(),
            met: Vec::new(),
        }
    }

    fn number(&mut self, hash: u128) -> u32 {
        *self.numbers.entry(hash).or_insert_with(|| {
            self.met
                .push(self.texts.remove(&hash).expect("given by a series"));
            self.met.len() as u32 - 1
        })
    }
}

impl PairTable {
    /// `leaf_of`: the read each input comes from, numbered as they are met.
    pub fn of(join: &JoinShape, mut sides: Vec<NumberedSide>, leaf_of: &[usize]) -> Self {
        let many_at = join.many_at();
        let one_at = 1 - many_at;
        let grouping = join.copied().is_some();
        let picks = join.op.pick().is_some();
        let leads = join.result.leads();
        let many_leads = leads.count_ones() > 1;
        let metadata = sides.iter().any(|side| side.metadata);
        let answers = |met: &Match| join.result.can(met.there);

        let mut matches: HashMap<u128, Match> = HashMap::with_capacity(sides[one_at].met.len());
        // For a pick, what each match's first "one" series gives.
        let mut ones: HashMap<u128, u128> = HashMap::new();
        for series in &sides[one_at].met {
            let met = matches.entry(series.matched).or_insert(Match {
                part: series.part,
                ..Match::default()
            });
            met.one += 1;
            met.there |= 1 << one_at;
            met.varies |= met.part != series.part;
            if picks {
                let first = *ones.entry(series.matched).or_insert(series.given);
                met.varies |= first != series.given;
            }
        }
        for series in &sides[many_at].met {
            let met = matches.entry(series.matched).or_default();
            met.many += 1;
            met.there |= 1 << many_at;
        }
        for (at, side) in sides.iter().enumerate().skip(2) {
            for series in &side.met {
                matches.entry(series.matched).or_default().there |= 1 << at;
            }
        }
        let first = if grouping {
            first_alike(&sides[many_at].met)
        } else {
            Vec::new()
        };
        let alike = first.iter().enumerate().any(|(at, first)| {
            at as u32 != *first && answers(&matches[&sides[many_at].met[at].matched])
        });
        let twice = |met: &Match| met.one > 1 || (!grouping && answers(met) && met.many > 1);
        let checked = alike || (!sides[many_at].is_empty() && matches.values().any(twice));
        let adds = alike || matches.values().any(|met| answers(met) && met.varies);
        if !checked {
            for side in &mut sides {
                side.met.retain(|series| answers(&matches[&series.matched]));
            }
        }

        // The groups listed, by the input whose series the result is and its
        // two parts; none where they are added.
        let mut listed: HashMap<[u32; 3], u32> = HashMap::new();
        let led_by = |at: usize| {
            if many_leads {
                leads >> at & 1 == 1
            } else {
                at == many_at
            }
        };
        let groups = if adds {
            Groups::Added(AddedParts {
                many: std::mem::take(&mut sides[many_at].parts),
                one: std::mem::take(&mut sides[one_at].parts),
            })
        } else {
            let mut keys: Vec<(GroupKey, [u32; 3])> = Vec::new();
            let mut parts_of: Vec<_> = sides
                .iter_mut()
                .map(|side| std::mem::take(&mut side.parts))
                .collect();
            let led = (0..sides.len()).filter(|at| led_by(*at));
            for (at, series) in led.flat_map(|at| sides[at].met.iter().map(move |met| (at, met))) {
                let met = &matches[&series.matched];
                let parts = group_parts(many_leads, at, series, met);
                if answers(met) && listed.insert(parts, 0).is_none() {
                    // A pick's parts have no text, and its groups no order.
                    let key = if picks {
                        GroupKey::default()
                    } else if many_leads {
                        // Met once, so moved: the labels can be long.
                        std::mem::take(&mut parts_of[at][parts[1] as usize])
                    } else {
                        let own = &parts_of[at][parts[1] as usize];
                        match parts_of[one_at].get(parts[2] as usize) {
                            Some(one) => own.with(one),
                            // Where the match has no such series.
                            None => GroupKey::of(own.bytes()),
                        }
                    };
                    keys.push((key, parts));
                }
            }
            keys.sort_unstable_by(|(key, _), (other, _)| key.order(other));
            // The same labels, given by the series of two inputs, are a group.
            let mut number = 0;
            for (at, (key, parts)) in keys.iter().enumerate() {
                number += u32::from(at == 0 || !many_leads || keys[at - 1].0 != *key);
                listed.insert(*parts, number);
            }
            let mut keys: Vec<GroupKey> = keys.into_iter().map(|(key, _)| key).collect();
            if many_leads {
                keys.dedup();
            }
            Groups::Listed(keys)
        };

        let mut series = vec![0; leaf_of.iter().max().map_or(0, |last| last + 1)];
        for ((leaf, place), number) in rows_of(&sides, leaf_of).zip(1..) {
            series[leaf] += 1;
            for (side, at) in place.iter().enumerate() {
                let Some(at) = at else { continue };
                let met = &sides[side].met[*at];
                let met = matches.get_mut(&met.matched).expect("a series' match");
                let of_many = side == many_at;
                if met.number == 0 || (of_many && !met.of_many) {
                    (met.number, met.of_many) = (number, of_many);
                }
            }
        }
        let input = |leaf: usize| leaf_of.iter().position(|of| *of == leaf);
        let mut leaves: Vec<LeafRows> = series
            .iter()
            .enumerate()
            .map(|(leaf, series)| LeafRows {
                input: input(leaf).expect("a leaf's input") as u8,
                rows: Vec::with_capacity(*series),
            })
            .collect();
        for (leaf, place) in rows_of(&sides, leaf_of) {
            let series = |side: usize| place[side].map(|at| &sides[side].met[at]);
            let other = series(one_at);
            let Some(any) = (0..sides.len()).find_map(series) else {
                continue;
            };
            let met = &matches[&any.matched];
            let own = (0..sides.len()).filter(|at| led_by(*at));
            let own = own.filter_map(|at| Some((at, series(at)?))).next();
            let grouped = own.map(|(at, series)| match &groups {
                Groups::Added(_) => AddedParts::of_many(series.part),
                Groups::Listed(_) if answers(met) => {
                    listed[&group_parts(many_leads, at, series, met)]
                }
                Groups::Listed(_) => 0,
            });
            let copied = other.map(|series| match &groups {
                Groups::Added(parts) => parts.of_one(series.part),
                Groups::Listed(_) => 0,
            });
            let out = place[many_at].filter(|_| adds).map(|at| first[at] + 1);
            leaves[leaf].rows.push(PairRow {
                id: any.id,
                matched: met.number,
                side: (0..sides.len())
                    .map(|at| u8::from(place[at].is_some()) << at)
                    .sum(),
                grouped: grouped.unwrap_or(0),
                copied: copied.unwrap_or(0),
                out: out.unwrap_or(0),
            });
        }
        let results = picks.then(|| {
            let mut texts = [0, 1].map(|side| std::mem::take(&mut sides[side].given));
            let [left, right] = &mut texts;
            let (many, one) = if many_at == 0 {
                (left, right)
            } else {
                (right, left)
            };
            let (mut many, mut one) = (Given::new(many), Given::new(one));
            let mut gives = Vec::with_capacity(series.iter().sum());
            for (_, place) in rows_of(&sides, leaf_of) {
                let [own, other] =
                    [many_at, one_at].map(|side| place[side].map(|at| &sides[side].met[at]));
                let own_one = match (adds, own) {
                    (false, Some(own)) => ones.get(&own.matched).copied(),
                    _ => other.map(|series| series.given),
                };
                gives.push([
                    own.map_or(0, |series| many.number(series.given)),
                    own_one.map_or(0, |given| one.number(given)),
                ]);
            }
            Box::new(Results {
                many: many.met,
                one: one.met,
                gives,
                name: join.result_name(),
            })
        });
        PairTable {
            many_leads,
            metadata,
            leaves,
            checked,
            groups,
            results,
        }
    }

    /// Whether its numbers are of results kept, not of groups.
    pub fn picks(&self) -> bool {
        self.results.is_some()
    }

    /// How far apart the numbers of a pick's results are, a "many" series'
    /// times it and a "one" series' added, where that side's labels can change
    /// ([`Self::adds`]); `None` where a result is its "many" series'. The one
    /// owner of what the numbers are: the statement writes it, and
    /// [`Self::result`] reads them by it.
    pub fn apart(&self) -> Option<u64> {
        let series: usize = self.leaves.iter().map(|leaf| leaf.rows.len()).sum();
        (self.picks() && self.adds()).then_some(series as u64 + 1)
    }

    /// The labels of the kept result numbered `number`.
    fn kept(&self, results: &Results, number: u32) -> GroupKey {
        let (many, one) = match self.apart().map(|apart| apart as u32) {
            Some(apart) => (number / apart, number % apart),
            None => (number, number),
        };
        let [own, _] = results.gives[many as usize - 1];
        let [_, given] = results.gives[one as usize - 1];
        results.many[own as usize].with(&results.one[given as usize])
    }

    /// How many reads its statement makes: one, or one for each side.
    pub fn leaves(&self) -> usize {
        self.leaves.len()
    }

    /// The first input leaf `leaf` gives.
    pub fn read_by(&self, leaf: usize) -> usize {
        usize::from(self.leaves[leaf].input)
    }

    /// How far apart the numbers of the results are that are two inputs'
    /// series, those of each in the order of its own; `None` where all are the
    /// first's.
    pub fn leads_apart(&self) -> Option<u64> {
        let series: usize = self.leaves.iter().map(|leaf| leaf.rows.len()).sum();
        self.many_leads.then_some(series as u64 + 1)
    }

    /// Whether a series has a type or a unit that a result it is matched with
    /// lost.
    pub fn metadata(&self) -> bool {
        self.metadata
    }

    /// How many series leaf `leaf` reads.
    pub fn rows(&self, leaf: usize) -> usize {
        self.leaves[leaf].rows.len()
    }

    /// Whether a group is two parts, added at each step.
    pub fn adds(&self) -> bool {
        matches!(self.groups, Groups::Added(_))
    }

    /// Whether some group, or a pick's result, would need a number greater
    /// than a row can hold.
    pub fn too_many(&self) -> bool {
        let told = self
            .apart()
            .is_none_or(|apart| apart.pow(2) <= u64::from(u32::MAX));
        matches!(&self.groups, Groups::Added(parts) if !(parts.fit() && told))
    }

    /// The labels of the group numbered `number`, which has no name, or the
    /// labels and the name of the result kept.
    pub fn told(&self, number: u32) -> (Labels, Option<String>) {
        if let Some(results) = &self.results {
            return (self.kept(results, number).labels(), results.name.clone());
        }
        let labels = match &self.groups {
            Groups::Listed(groups) => groups[number as usize - 1].labels(),
            Groups::Added(parts) => parts.group(number),
        };
        (labels, None)
    }

    /// Every number a listed group, or a pick's result, can have, in order,
    /// with its labels; none where a number is of two parts
    /// ([`Self::adds`]), for which of them meet is known at each step alone.
    pub(super) fn told_all(&self) -> Vec<(u32, Cow<'_, GroupKey>)> {
        let Groups::Listed(groups) = &self.groups else {
            return Vec::new();
        };
        if let Some(results) = &self.results {
            let rows = self.leaves.iter().flat_map(|leaf| &leaf.rows);
            return rows
                .zip(1..)
                .filter(|(row, _)| row.grouped > 0)
                .map(|(_, number)| (number, Cow::Owned(self.kept(results, number))))
                .collect();
        }
        (1..).zip(groups.iter().map(Cow::Borrowed)).collect()
    }

    /// The external table `name` its statement reads leaf `leaf`'s series
    /// from. `rank` is a series' place in the leaf.
    pub fn external(&self, leaf: usize, name: &str) -> clickhouse::query::ExternalTable {
        let adds = self.adds();
        let (structure, width) = if adds {
            (
                "fp UInt128, rank UInt64, matched UInt32, side UInt8, grouped UInt32, \
                 copied UInt32, out UInt32",
                41,
            )
        } else {
            (
                "fp UInt128, rank UInt64, matched UInt32, side UInt8, grouped UInt32",
                33,
            )
        };
        let rows = &self.leaves[leaf].rows;
        let mut data = Vec::with_capacity(rows.len() * width);
        for (row, rank) in rows.iter().zip(1u64..) {
            data.extend_from_slice(&pulsus_recent::wire::raw(row.id).to_le_bytes());
            data.extend_from_slice(&rank.to_le_bytes());
            data.extend_from_slice(&row.matched.to_le_bytes());
            data.push(row.side);
            data.extend_from_slice(&row.grouped.to_le_bytes());
            if adds {
                data.extend_from_slice(&row.copied.to_le_bytes());
                data.extend_from_slice(&row.out.to_le_bytes());
            }
        }
        clickhouse::query::ExternalTable {
            name: name.to_string(),
            structure,
            format: "RowBinary",
            data: data.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::stage::{Stage, node_verdicts};
    use super::*;
    use pulsus_promql::PlanParams;

    /// A side's series: `id`, then `name=value` for each label.
    type Series = &'static [(u128, &'static str)];

    /// The one node of `query`, its inputs' series matched, `leaf_of` the read
    /// each comes from.
    fn table(query: &str, sides: &[Series], leaf_of: &[usize]) -> (PairTable, String) {
        let params = PlanParams {
            start_ms: 1_000_000,
            end_ms: 2_000_000,
            step_ms: 60_000,
            lookback_ms: 300_000,
            experimental_functions: false,
        };
        let expr = pulsus_promql::parser::parse(query).expect("parse");
        let plan = pulsus_promql::plan(&expr, params).expect("plan");
        let verdicts = node_verdicts(&plan, &params, true, &HashMap::new());
        let shapes = super::super::shape::Candidates::new(verdicts);
        let shape = shapes.nodes().next().expect("a node");
        let Stage::Join(join) = &shape.kind else {
            panic!("{query}: not two results: {shape:?}");
        };
        let rules = SideRule::of(join);
        let met = sides.iter().enumerate().map(|(at, series)| {
            let mut side = SideNumbering::new(rules(at), 0);
            for (id, labels) in *series {
                let labels = labels.split(' ').filter_map(|pair| pair.split_once('='));
                side.meet(Fingerprint::from_raw(*id), labels);
            }
            side.finish()
        });
        let met = met.collect();
        let table = PairTable::of(join, met, leaf_of);
        let mut told = String::new();
        for (leaf, LeafRows { rows, .. }) in table.leaves.iter().enumerate() {
            for row in rows {
                let id = pulsus_recent::wire::raw(row.id);
                told += &format!("{leaf}:{id} {} {} {}", row.matched, row.side, row.grouped);
                if table.adds() {
                    told += &format!(" {} {}", row.copied, row.out);
                }
                told += "; ";
            }
        }
        (table, told)
    }

    fn group(pairs: &[(&str, &str)]) -> Labels {
        Labels::new(
            pairs
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string())),
        )
    }

    /// **T-P8b-2: each way of matching numbers its series as the labels
    /// say.** For each query and its two sides: whether a step's match is
    /// judged, whether the group is two parts, and every row, `leaf:id match
    /// side group`, with `copied out` where the parts are added.
    #[test]
    fn t_p8b_2_series_are_numbered_by_their_match() {
        let (pods, other): (Series, Series) = (
            &[(1, "ns=b pod=p1"), (2, "ns=a pod=p2"), (3, "ns=a pod=p3")],
            &[
                (11, "ns=a pod=p2"),
                (12, "ns=b pod=p1"),
                (13, "ns=a pod=p9"),
            ],
        );
        let (load, seen): (Series, Series) = (
            &[
                (1, "cpu=x node=own pod=r0"),
                (2, "cpu=y node=own pod=r0"),
                (3, "cpu=x pod=r1"),
            ],
            &[
                (11, "node=k1 pod=r0"),
                (12, "node=k2 pod=r0"),
                (13, "node=k2 pod=r1"),
            ],
        );
        let one: Series = &[(11, "node=k1 pod=r0"), (13, "node=k2 pod=r1")];
        type Case = (&'static str, [Series; 2], bool, bool, &'static str);
        let cases: [Case; 9] = [
            // A match without a check is its left series' number; `p3` and
            // `p9` match nothing and are not sent; `a` is before `b`.
            (
                "sum by (ns) (rate(a[5m]) / rate(b[5m]))",
                [pods, other],
                false,
                false,
                "0:1 1 1 2; 0:2 2 1 1; 0:11 2 2 0; 0:12 1 2 0; ",
            ),
            // One of the match's labels is no label of the result.
            (
                "sum by (ns) (rate(a[5m]) / on (pod) rate(b[5m]))",
                [pods, other],
                false,
                false,
                "0:1 1 1 1; 0:2 2 1 1; 0:11 2 2 0; 0:12 1 2 0; ",
            ),
            // A copied label that no pod has two of.
            (
                "sum by (node) (rate(a[5m]) * on (pod) group_left (node) rate(b[5m]))",
                [load, one],
                false,
                false,
                "0:1 1 1 1; 0:2 1 1 1; 0:3 3 1 2; 0:11 1 2 0; 0:13 3 2 0; ",
            ),
            // The "one" side on the left.
            (
                "sum by (node) (rate(a[5m]) * on (pod) group_right (node) rate(b[5m]))",
                [one, load],
                false,
                false,
                "0:1 1 2 1; 0:2 1 2 1; 0:3 3 2 2; 0:11 1 1 0; 0:13 3 1 0; ",
            ),
            // `r0` replaced: judged, and nothing copied: one group each.
            (
                "sum by (pod) (rate(a[5m]) * on (pod) group_left rate(b[5m]))",
                [load, seen],
                true,
                false,
                "0:1 1 1 1; 0:2 1 1 1; 0:3 3 1 2; 0:11 1 2 0; 0:12 1 2 0; 0:13 3 2 0; ",
            ),
            // The same with the label that changes: two parts, 1 + 2 × k.
            (
                "sum by (node) (rate(a[5m]) * on (pod) group_left (node) rate(b[5m]))",
                [load, seen],
                true,
                true,
                "0:1 1 1 1 0 1; 0:2 1 1 1 0 2; 0:3 3 1 1 0 3; 0:11 1 2 0 0 0; 0:12 1 2 0 2 0; 0:13 3 2 0 2 0; ",
            ),
            // The copied label alone told two results apart.
            (
                "sum by (pod) (rate(a[5m]) * on (pod) group_left (cpu) rate(b[5m]))",
                [load, one],
                true,
                true,
                "0:1 1 1 1 0 1; 0:2 1 1 1 0 1; 0:3 3 1 2 0 3; 0:11 1 2 0 0 0; 0:13 3 2 0 0 0; ",
            ),
            // Two on the left of a one-to-one match.
            (
                "sum(rate(a[5m]) / on (pod) rate(b[5m]))",
                [load, one],
                true,
                false,
                "0:1 1 1 1; 0:2 1 1 1; 0:3 3 1 1; 0:11 1 2 0; 0:13 3 2 0; ",
            ),
            // Nothing matches, and nothing can be wrong.
            (
                "sum(rate(a[5m]) / rate(b[5m]))",
                [load, one],
                false,
                false,
                "",
            ),
        ];
        let mut failures = Vec::new();
        for (query, sides, checked, adds, rows) in cases {
            let (table, told) = table(query, &sides, &[0, 0]);
            if (table.checked, table.adds(), &*told) != (checked, adds, rows) {
                failures.push(format!(
                    "{query}: {} {} {told}",
                    table.checked,
                    table.adds()
                ));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
        // A series on both sides of one leaf has one row; two leaves have a
        // row each, numbered on.
        let own = "sum by (ns) (rate(a[5m]) / rate(a[5m]))";
        assert_eq!(
            table(own, &[pods, pods], &[0, 0]).1,
            "0:1 1 3 2; 0:2 2 3 1; 0:3 3 3 1; "
        );
        let ranges = "sum by (ns) (rate(a[5m]) / rate(a[15m]))";
        assert_eq!(
            table(ranges, &[pods, pods], &[0, 1]).1,
            "0:1 1 1 2; 0:2 2 1 1; 0:3 3 1 1; 1:1 1 2 0; 1:2 2 2 0; 1:3 3 2 0; "
        );
        // Arithmetic takes the type and the unit from a result, a comparison
        // leaves them, and `by` reads what is left.
        let typed: Series = &[(1, "__type__=counter __unit__=bytes pod=p")];
        for (op, keeps) in [("/", false), (">", true), ("> bool", true)] {
            let query = format!("sum by (__type__, __unit__) (rate(a[5m]) {op} rate(b[5m]))");
            let kept = if keeps {
                &[("__type__", "counter"), ("__unit__", "bytes")][..]
            } else {
                &[]
            };
            assert_eq!(
                table(&query, &[typed, typed], &[0, 1]).0.told(1).0,
                group(kept),
                "{op}"
            );
        }
    }

    /// **T-P8c-4** (issue #1125): three inputs under `or`, by hand: a match is
    /// the least number of its first input's series, or of all; a row has a bit
    /// for each input it is of, and the group of its own labels, one whichever
    /// inputs give them; and the results number in the evaluator's order, the
    /// first input's, then the second's, then the third's.
    #[test]
    fn t_p8c_4_three_inputs_are_numbered_by_their_match() {
        let first: Series = &[(1, "ns=x pod=p1"), (2, "ns=y pod=p2")];
        let second: Series = &[(11, "ns=y pod=p2"), (12, "ns=y pod=p3")];
        let third: Series = &[
            (21, "ns=x pod=p1"),
            (22, "ns=y pod=p3"),
            (23, "ns=z pod=p4"),
        ];
        let query = "sum by (ns) (a or b or c)";
        let (apart, told) = table(query, &[first, second, third], &[0, 1, 2]);
        assert_eq!(
            told,
            "0:1 1 1 1; 0:2 2 1 2; 1:11 2 2 2; 1:12 4 2 2; 2:21 1 4 1; 2:22 4 4 2; 2:23 7 4 3; "
        );
        // Seven series: an input's numbers begin eight after the last's.
        assert_eq!(apart.leads_apart(), Some(8));
        // One read gives all three: a series of two inputs is one row.
        let again = table(query, &[first, second, first], &[0, 0, 0]).1;
        assert_eq!(again, "0:1 1 5 1; 0:2 2 5 2; 0:11 2 2 2; 0:12 4 2 2; ");
        let named = [1, 2, 3].map(|number| apart.told(number).0);
        assert_eq!(named, ["x", "y", "z"].map(|ns| group(&[("ns", ns)])));
    }

    /// **T-P8b-3: a group told by two parts has the labels of both.**
    #[test]
    fn t_p8b_3_two_parts_name_their_group() {
        let load: Series = &[(1, "ns=a pod=r0"), (2, "ns=b pod=r1")];
        let seen: Series = &[
            (11, "node=k1 pod=r0"),
            (12, "node=k2 pod=r0"),
            (13, "pod=r1"),
        ];
        let query = "sum by (ns, node) (rate(a[5m]) * on (pod) group_left (node) rate(b[5m]))";
        let (table, _) = table(query, &[load, seen], &[0, 0]);
        let named = [1, 2, 4, 5, 7, 8].map(|number| table.told(number).0);
        let want = [
            group(&[("node", "k1"), ("ns", "a")]),
            group(&[("node", "k1"), ("ns", "b")]),
            group(&[("node", "k2"), ("ns", "a")]),
            group(&[("node", "k2"), ("ns", "b")]),
            group(&[("ns", "a")]),
            group(&[("ns", "b")]),
        ];
        assert_eq!(named, want);
    }

    /// **T-P8b-4: more groups than a number tells are not asked for**: the
    /// parts' product one under the limit and one over it.
    #[test]
    fn t_p8b_4_groups_past_a_number_are_refused() {
        let table = |many: usize, one: usize| PairTable {
            many_leads: false,
            metadata: false,
            results: None,
            leaves: Vec::new(),
            checked: true,
            groups: Groups::Added(AddedParts {
                many: (0..many).map(|_| GroupKey::default()).collect(),
                one: (0..one).map(|_| GroupKey::default()).collect(),
            }),
        };
        assert!(!table(65_534, 65_537).too_many(), "4,294,967,295 numbers");
        assert!(table(65_535, 65_536).too_many(), "4,294,967,296 numbers");
        // A pick's results are told by a series of each side.
        let row = PairRow {
            id: Fingerprint::from_raw(1),
            matched: 1,
            side: 1,
            grouped: 1,
            copied: 0,
            out: 0,
        };
        let kept = |series: usize| PairTable {
            many_leads: false,
            metadata: false,
            leaves: vec![LeafRows {
                input: 0,
                rows: vec![row.clone(); series],
            }],
            results: Some(Box::default()),
            ..table(1, 1)
        };
        assert!(!kept(65_534).too_many(), "65,535 times 65,535 numbers");
        assert!(kept(65_535).too_many(), "65,536 times 65,536 numbers");
    }
}
