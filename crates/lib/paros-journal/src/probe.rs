//! The must-reach marks: `probe!(reachable, "msg")` marks a path of the
//! journal that the simulation must reach on some seed (journal-sim's
//! must-reach list judges each one every night).
//!
//! A mark only observes, like a `tracing` span: it decides nothing, draws no
//! random value and reads no clock. With the `assertions` feature on (the
//! default) a mark is moonpool's `reachable` accounting: outside a
//! simulation no assertion table is installed, and a mark is one pointer
//! read. With the feature off a mark compiles to nothing.
//!
//! The slot is the hash of the message, so journal-sim names a mark by its
//! message. Never reword a message without the list of journal-sim, and keep
//! it short with no value in it. Every message starts with
//! `paros-journal: `.

/// Marks a path that the simulation must reach (see the module doc).
macro_rules! probe {
    (reachable, $message:literal) => {{
        #[cfg(feature = "assertions")]
        ::moonpool_assertions::assertion_bool(
            ::moonpool_assertions::AssertKind::Reachable,
            true,
            true,
            $message,
        );
    }};
}
