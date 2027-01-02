//! Deliveries: a source of data is registered, and what it has is sent in
//! parts, checked as a whole and published (docs/architecture.md §3.7).
//!
//! What differs from one kind of data to another is asked of the kind
//! ([`kind::DataKind`]); nothing here knows any of them.
//!
//! | module | its one decision |
//! |---|---|
//! | [`kind`] | what a kind of data says of itself |
//! | [`log`] | what a kind is told to log |
//! | [`fields`] | how a body is held against the list of its fields |
//! | [`errors`] | the code, the HTTP status and the `errorType` of a refusal |
//! | [`sources`] | the claimed rows of the sources and their manifests, and the statements over them |
//! | [`register`] | what a registration is answered |
//! | [`secrets`] | the secret with which a tenant's personal data is masked |
//! | [`create`] | what a create may say, and which import it names |
//! | [`answer`] | what a create, a part, a commit and a replay are answered |
//! | [`part`] | the faults of a part, and the inserts of its lines |
//! | [`catalogue`] | the claimed rows of an import, the statements over them, and when rows that were read are complete |
//! | [`import`] | an import's state, when it expires, and how it is shown |
//! | [`verdict`] | what is wrong with a delivery as a whole |
//! | [`publish`] | whether a delivery may follow another, and when its lines are all there |
//! | [`removal`] | which lines no report can read any more, and their removal |
//! | [`publications`] | the epochs of a tenant, and the statements over the publications |

pub mod answer;
pub mod catalogue;
pub mod create;
pub mod errors;
pub mod fields;
pub mod import;
pub mod kind;
pub mod log;
pub mod part;
pub mod publications;
pub mod publish;
pub mod register;
pub mod removal;
pub mod secrets;
pub mod sources;
pub mod verdict;
