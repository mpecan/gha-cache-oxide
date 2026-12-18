//! HTTP route handlers.

pub mod blob;
pub(crate) mod errors;
pub mod forgejo;
pub mod health;
pub mod management;
pub(crate) mod proxy;
pub(crate) mod trace_span;
pub mod twirp;
