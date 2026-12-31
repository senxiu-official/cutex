//! Project work modes. Internal foundation only. Adapters must enforce the
//! original authority before this additional restriction and re-check at commit.
pub(crate) mod authority;
pub(crate) mod decision;
pub(crate) mod policy;
pub(crate) mod preview;
pub(crate) mod store;
#[cfg(test)]
mod tests;
