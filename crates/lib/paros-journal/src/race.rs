//! Two small tools of the loops, with the standard library only: wait for
//! the first of two futures, and hand one answer from a receiver of the
//! network to the call that waits for it.

use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};

/// Which of two futures finished first.
pub(crate) enum First<A, B> {
    /// The first one.
    Left(A),
    /// The second one.
    Right(B),
}

/// Waits for the first of `left` and `right`, and drops the other. `left`
/// is polled first, so it wins a tie.
pub(crate) async fn first<A, B>(
    left: impl Future<Output = A>,
    right: impl Future<Output = B>,
) -> First<A, B> {
    let mut left = pin!(left);
    let mut right = pin!(right);
    std::future::poll_fn(|cx| {
        if let Poll::Ready(value) = left.as_mut().poll(cx) {
            return Poll::Ready(First::Left(value));
        }
        if let Poll::Ready(value) = right.as_mut().poll(cx) {
            return Poll::Ready(First::Right(value));
        }
        Poll::Pending
    })
    .await
}

/// One value that a sender gives once and a receiver waits for.
pub(crate) struct Mailbox<T>(Arc<Mutex<Inner<T>>>);

struct Inner<T> {
    value: Option<T>,
    waker: Option<Waker>,
}

impl<T> Clone for Mailbox<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Mailbox<T> {
    pub(crate) fn new() -> Self {
        Self(Arc::new(Mutex::new(Inner {
            value: None,
            waker: None,
        })))
    }

    /// Puts `value` in the mailbox and wakes its receiver. A value already
    /// there stays: the first answer wins.
    pub(crate) fn put(&self, value: T) {
        let mut inner = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if inner.value.is_none() {
            inner.value = Some(value);
            if let Some(waker) = inner.waker.take() {
                waker.wake();
            }
        }
    }

    /// Puts `value` in the mailbox in place of a value already there, and
    /// wakes its receiver: a value that must not wait behind a weaker one.
    pub(crate) fn put_over(&self, value: T) {
        let mut inner = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        inner.value = Some(value);
        if let Some(waker) = inner.waker.take() {
            waker.wake();
        }
    }

    /// Takes the value out of the mailbox when `stale` says so.
    pub(crate) fn drop_if(&self, stale: impl FnOnce(&T) -> bool) {
        let mut inner = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if inner.value.as_ref().is_some_and(stale) {
            inner.value = None;
        }
    }

    /// Takes the value out of the mailbox, if one is there.
    pub(crate) fn try_take(&self) -> Option<T> {
        let mut inner = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        inner.value.take()
    }

    /// Waits for the value.
    pub(crate) async fn take(&self) -> T {
        std::future::poll_fn(|cx| self.poll_take(cx)).await
    }

    /// Takes the value, or wakes the task of `cx` once one is there.
    pub(crate) fn poll_take(&self, cx: &mut Context<'_>) -> Poll<T> {
        let mut inner = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(value) = inner.value.take() {
            return Poll::Ready(value);
        }
        inner.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}
