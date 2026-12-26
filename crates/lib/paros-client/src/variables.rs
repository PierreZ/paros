//! The environment variables of the programs of a cell. `parosd` and
//! `parosctl` start from the same shell or the same Compose file, so each one
//! accepts the variables of both, and refuses a name that no program reads: a
//! typing error must not run with a default.

use std::ffi::OsString;
use std::fmt;

/// Every variable that a program of the cell reads.
pub const VARIABLES: [&str; 6] = [
    "PAROS_CELL",
    "PAROS_CELL_ID",
    "PAROS_UNIVERSE",
    "PAROS_TIMEOUT",
    "PAROSD_LOG",
    "PAROSD_METRICS",
];

/// A variable with a name of paros that no program reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnknownVariable(String);

impl fmt::Display for UnknownVariable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let known = VARIABLES.join(", ");
        write!(
            f,
            "unknown variable {}. The variables of paros are {known}",
            self.0
        )
    }
}

impl std::error::Error for UnknownVariable {}

/// Checks the names of the variables of a process.
///
/// # Errors
///
/// [`UnknownVariable`]: the first of `names` in the alphabet that starts with
/// `PAROS_`, `PAROSD_` or `PAROSCTL_` and is not in [`VARIABLES`].
pub fn check(names: impl IntoIterator<Item = OsString>) -> Result<(), UnknownVariable> {
    let ours = |name: &String| {
        ["PAROS_", "PAROSD_", "PAROSCTL_"]
            .iter()
            .any(|prefix| name.starts_with(prefix))
    };
    let names = names
        .into_iter()
        .map(|name| name.to_string_lossy().into_owned());
    let unknown = names.filter(|name| ours(name) && !VARIABLES.contains(&name.as_str()));
    unknown
        .min()
        .map_or(Ok(()), |name| Err(UnknownVariable(name)))
}
