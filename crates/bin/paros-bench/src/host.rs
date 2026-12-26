//! The host that a program runs on, for its report.

use std::fmt;
use std::fs;

use serde::{Deserialize, Serialize};

/// The hardware of a host. A part that nobody could read is `None`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Host {
    /// The name of the processor.
    pub processor: Option<String>,
    /// The threads that run at the same time.
    pub threads: Option<usize>,
    /// The memory in bytes.
    pub memory: Option<u64>,
    /// The operating system and the architecture.
    pub system: String,
}

impl Host {
    /// This host, as Linux describes it in `/proc`.
    #[must_use]
    pub fn read() -> Self {
        let processor = fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
        let memory = fs::read_to_string("/proc/meminfo").unwrap_or_default();
        Self {
            processor: field(&processor, "model name").map(ToOwned::to_owned),
            threads: std::thread::available_parallelism().ok().map(usize::from),
            memory: field(&memory, "MemTotal").and_then(kilobytes),
            system: format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
        }
    }
}

/// The value of the first line `name: value` of `text`.
fn field<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    let mut fields = text.lines().filter_map(|line| line.split_once(':'));
    let (_, value) = fields.find(|(key, _)| key.trim() == name)?;
    Some(value.trim())
}

/// The bytes of a value such as `16384 kB`.
fn kilobytes(value: &str) -> Option<u64> {
    value
        .strip_suffix("kB")?
        .trim()
        .parse::<u64>()
        .ok()?
        .checked_mul(1024)
}

impl fmt::Display for Host {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let processor = self.processor.as_deref().unwrap_or("unknown processor");
        write!(f, "{processor}, ")?;
        match self.threads {
            Some(threads) => write!(f, "{threads} threads, ")?,
            None => f.write_str("unknown threads, ")?,
        }
        match self.memory {
            Some(memory) => write!(f, "{} GiB, ", memory >> 30)?,
            None => f.write_str("unknown memory, ")?,
        }
        f.write_str(&self.system)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_files_of_linux_give_the_hardware() {
        let processors = "processor\t: 0\nmodel name\t: One CPU @ 2: 5\nmodel name\t: Other\n";
        assert_eq!(field(processors, "model name"), Some("One CPU @ 2: 5"));
        let memory = field("MemTotal:       16384 kB\nMemFree: 1 kB\n", "MemTotal");
        assert_eq!(memory.and_then(kilobytes), Some(16384 * 1024));
        assert_eq!(field("", "model name"), None);
        assert_eq!(kilobytes("12 MB"), None);
    }
}
