//! Parsers and encoders shared by the API, configuration and replication protocols.

pub(crate) mod collections;
pub(crate) mod duration;
pub(crate) mod escape;
pub(crate) mod json;
pub(crate) mod kernel;
pub(crate) mod mysql;
pub mod seahash;
pub(crate) mod time;
pub(crate) mod uri;
