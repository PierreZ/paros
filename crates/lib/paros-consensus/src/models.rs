//! The model checkers (test only): each one runs a role against every
//! interleaving a seed draws and checks the role's safety properties. They
//! are not paper concepts, so they live apart from the protocol.
//!
//! - `handover` — the matchmaker-set handover (#125): the reconfigurer and
//!   the matchmakers.
//! - `support` — the scaffolding it draws its schedules with.

mod handover;
mod support;
