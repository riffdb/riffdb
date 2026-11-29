//! The multi-node endurance client history recorder and consistency oracle
//! (ADR-0385 decisions 12 to 16).
//!
//! Every client operation from the four language workers is recorded with
//! one monotonic clock ([`record`], [`recorder`]). The oracle checks the
//! history in two modes, after the manner of Jepsen's Knossos and Elle but
//! specialised to RiffDB's per-key append model, where unique elements and
//! returned positions make the check linear:
//!
//! - [`check_continuous`] over a sliding window, for items 1 to 6, 8, and 14
//!   of the design page's oracle, so a violation stops a run within minutes;
//! - [`check_complete`] over the whole history at the end, for every
//!   invariant, by sort-merge joins over scratch files.
//!
//! Both read only what public responses and supported export carry; neither
//! needs a kernel read or a server-side hook. A violation names the first
//! violated invariant and quotes a bounded minimal excerpt of the records
//! involved.

pub mod classify;
mod complete;
mod continuous;
mod global;
pub mod histogram;
mod meta;
pub mod record;
pub mod recorder;
pub mod report;
mod sort;
pub mod stream;

pub use complete::{CHECKER, check_complete};
pub use continuous::{ContinuousChecker, check_continuous};
pub use meta::Config;
pub use report::{Report, Violation, ViolationClass, Violations};
