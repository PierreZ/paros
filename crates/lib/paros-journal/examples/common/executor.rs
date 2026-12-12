//! A small executor: the library starts no runtime, so the program brings
//! one. It polls the tasks that are awake, and when none is, it moves the
//! clock to the next timer.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use super::clock::VirtualClock;

/// A task's flag: set when its waker is called.
struct Awake(AtomicBool);

impl Wake for Awake {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// A task that the executor runs, with its flag.
type Task = (Pin<Box<dyn Future<Output = ()>>>, Arc<Awake>);

/// Runs futures on one thread until the main one is done.
#[derive(Default)]
pub struct Executor {
    tasks: Vec<Task>,
}

impl Executor {
    pub fn spawn(&mut self, task: impl Future<Output = ()> + 'static) {
        let awake = Arc::new(Awake(AtomicBool::new(true)));
        self.tasks.push((Box::pin(task), awake));
    }

    /// Polls the awake tasks, and moves `clock` when none is awake, until
    /// `main` is done.
    pub fn run<T>(mut self, clock: &VirtualClock, main: impl Future<Output = T>) -> T {
        let mut main = std::pin::pin!(main);
        let main_awake = Arc::new(Awake(AtomicBool::new(true)));
        loop {
            let mut polled = false;
            if main_awake.0.swap(false, Ordering::Relaxed) {
                polled = true;
                let waker = Waker::from(Arc::clone(&main_awake));
                if let Poll::Ready(value) = main.as_mut().poll(&mut Context::from_waker(&waker)) {
                    return value;
                }
            }
            // A task that is done leaves the executor: a node that retired.
            self.tasks.retain_mut(|(task, awake)| {
                if !awake.0.swap(false, Ordering::Relaxed) {
                    return true;
                }
                polled = true;
                let waker = Waker::from(Arc::clone(awake));
                task.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            });
            assert!(polled || clock.advance(), "every task waits on nothing");
        }
    }
}
