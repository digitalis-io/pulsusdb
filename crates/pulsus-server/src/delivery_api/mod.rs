//! The handlers by which a source of data is registered and delivers, the
//! same for every kind of data ([`pulsus_delivery::kind::DataKind`]). Which
//! kind a path is for is named where it is mounted.

pub(crate) mod imports;
mod request;
pub(crate) mod sources;

pub(crate) use request::{Storage, http_status, storage_over};
