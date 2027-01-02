//! The beginnings of names that belong to a language of its own. A metric
//! that is pushed cannot have such a name.

/// A language that is asked through PromQL, by names that begin alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Namespace {
    Cost,
}

impl Namespace {
    pub const ALL: &[Namespace] = &[Namespace::Cost];

    /// How its names begin.
    pub const fn prefix(self) -> &'static str {
        match self {
            Namespace::Cost => "costql:",
        }
    }

    /// What a message calls its names.
    pub const fn names(self) -> &'static str {
        match self {
            Namespace::Cost => "cost names",
        }
    }

    /// The one that a name belongs to.
    pub fn of_name(name: &str) -> Option<Namespace> {
        let mut all = Namespace::ALL.iter().copied();
        all.find(|namespace| name.starts_with(namespace.prefix()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whose_name() {
        for name in ["costql:x", "costql:"] {
            assert_eq!(Namespace::of_name(name), Some(Namespace::Cost), "{name}");
        }
        for name in ["costql_x", "costql", "xcostql:y", "CostQL:x", ""] {
            assert_eq!(Namespace::of_name(name), None, "{name}");
        }
    }
}
