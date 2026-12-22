//! The endpoint of a member: the opaque address that a configuration names
//! beside each member id (#1869 (pool refills)).

/// Where the deployment above the core reaches a member: opaque bytes that
/// the core stores, compares and carries with a configuration, and never
/// reads. A journal writes the text of an address here.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Endpoint(pub Vec<u8>);

impl From<&str> for Endpoint {
    fn from(text: &str) -> Self {
        Self(text.as_bytes().to_vec())
    }
}
