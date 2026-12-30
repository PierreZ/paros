//! The load of this machine: the last window between two readings of the
//! counters of its host. The controller asks for it with the report of the
//! machine, and a person sees it in `parosctl <thing> status`.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use moonpool_core::SystemSample;
use paros_control::cell::{Load, Room};

/// The last reading, and the load at that time.
#[derive(Default)]
pub(crate) struct Window(Mutex<(Option<SystemSample>, Load)>);

impl Window {
    fn lock(&self) -> MutexGuard<'_, (Option<SystemSample>, Load)> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The host said `now`, or nothing. After nothing, the load is unknown until
    /// two readings come again: old numbers would look like new ones.
    pub(crate) fn read(&self, now: Option<&SystemSample>) {
        let mut window = self.lock();
        let load = now.map(|now| between(window.0.as_ref(), now));
        *window = (now.cloned(), load.unwrap_or_default());
    }

    /// The load of the last window.
    pub(crate) fn load(&self) -> Load {
        self.lock().1.clone()
    }
}

/// The load from the reading `last` to `now`. The first reading gives no share.
#[must_use]
pub fn between(last: Option<&SystemSample>, now: &SystemSample) -> Load {
    let since = |of: fn(&SystemSample) -> Option<Duration>| of(now)?.checked_sub(of(last?)?);
    let window = since(|one| Some(one.at));
    let machine = since(|one| Some(one.machine_total));
    Load {
        process_cpu: since(|one| told(one.process_cpu)).and_then(|part| thousandths(part, window?)),
        run_loop: since(|one| told(one.run_loop_busy?)).and_then(|part| share(part, window?)),
        machine_cpu: since(|one| told(one.machine_busy)).and_then(|part| share(part, machine?)),
        disk_busy: since(|one| Some(one.disk.as_ref()?.io_ticks))
            .filter(|_| device(last) == device(Some(now)))
            .and_then(|part| share(part, window?)),
        disk_active: now.disk.as_ref().map(|disk| disk.in_flight),
        disk: now.space.map(|space| Room {
            free: space.free_bytes,
            total: space.total_bytes,
        }),
        process_memory: now.process_resident_bytes,
        memory: now.machine_memory.map(|memory| Room {
            free: memory.available_bytes,
            total: memory.total_bytes,
        }),
    }
}

/// The disk of a reading. Each disk has its own counters.
fn device(reading: Option<&SystemSample>) -> Option<&str> {
    Some(&reading?.disk.as_ref()?.device)
}

/// The CPU time `sum`. Zero means that this system does not tell it.
fn told(sum: Duration) -> Option<Duration> {
    (!sum.is_zero()).then_some(sum)
}

/// `part` in thousandths of `whole`, to the nearest one, and one at least for a part
/// that is not zero. `None` for no time.
fn thousandths(part: Duration, whole: Duration) -> Option<u32> {
    let whole = whole.as_nanos();
    let rounded = (part.as_nanos() * 1000 + whole / 2).checked_div(whole)?;
    let rounded = rounded.max(u128::from(!part.is_zero()));
    Some(u32::try_from(rounded).unwrap_or(u32::MAX))
}

/// As [`thousandths`], for a part that cannot be more than the whole. The host
/// reads its counters one after the other, so a full one can be a little above.
fn share(part: Duration, whole: Duration) -> Option<u32> {
    thousandths(part, whole).map(|share| share.min(1000))
}

#[cfg(test)]
mod tests;
