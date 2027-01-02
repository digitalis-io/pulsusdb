//! A question: what the clouds emitted in the months of a range (issue
//! #1147). It is answered by at most two statements, which the caller sends.
//!
//! | module | its one decision |
//! |---|---|
//! | [`registry`] | the names and labels there are |
//! | [`question`] | which months count, and the state of each account's month |
//! | [`render`] | the two statements |
//! | [`figures`] | whether every row was read, and the series |
//! | [`notes`] | what the reader is told beside the figures |

pub mod figures;
mod month;
pub mod notes;
pub mod question;
pub mod registry;
pub mod render;

#[cfg(test)]
mod testing;

use std::collections::BTreeMap;

use serde::Serialize;

use figures::{Figures, Series, months_of};
use month::Month;
use notes::{Methods, Note, methods, notes};
use question::{NoValue, Question};
use registry::Column;

/// What is answered.
#[derive(Debug, PartialEq, Eq)]
pub struct Answer {
    pub series: Vec<Series>,
    pub warnings: Vec<String>,
    /// JSON: the response's member.
    pub facts: String,
}

#[derive(Serialize)]
struct Facts<'a> {
    unit: &'static str,
    /// By basis, those with a figure.
    months: BTreeMap<&'a str, Vec<Month>>,
    methods: Vec<Methods>,
    notes: &'a [Note],
}

impl Answer {
    /// Where nothing was asked of the server.
    pub fn without_value(reason: NoValue) -> Answer {
        Answer::new(
            BTreeMap::new(),
            &Figures::default(),
            &[],
            &[Note::no_value(reason)],
        )
    }

    /// That to `question`, whose figures by `columns` are `figures`.
    pub fn of(question: &Question, figures: &Figures, columns: &[&Column]) -> Answer {
        let states = question.states(&figures.without_figure());
        let notes = notes(question, &states, figures, columns);
        let bases = question.bases.iter().map(|basis| basis.name.as_str());
        let months = bases.map(|name| {
            let whole = figures.wholes.get(name);
            (
                name,
                whole.map_or_else(Vec::new, |whole| months_of(&whole.months)),
            )
        });
        Answer::new(months.collect(), figures, columns, &notes)
    }

    fn new(
        months: BTreeMap<&str, Vec<Month>>,
        figures: &Figures,
        columns: &[&Column],
        notes: &[Note],
    ) -> Answer {
        let mut methods = methods(figures.wholes.values());
        for of_provider in &mut methods {
            of_provider.versions.retain(|version| !version.is_empty());
        }
        let facts = Facts {
            unit: "kgCO2e",
            months,
            methods,
            notes,
        };
        Answer {
            series: figures.series(columns),
            warnings: notes.iter().map(Note::text).collect(),
            facts: serde_json::to_string(&facts).unwrap_or_default(),
        }
    }
}
