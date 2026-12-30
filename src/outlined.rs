//! Tasks of the multi-thread runtime whose code stays out of its workers.
//!
//! A worker polls a task through a pointer. A profile-guided build (`npm run
//! build:pgo`) has seen which tasks those are: it calls the frequent ones by
//! name, and what is called by name can be inlined. So every task a request
//! goes through, with hyper, h2 and rustls inside, became part of the
//! worker's loop (tokio's `worker::run`): one function of 890 KB, which took
//! the compiler eight minutes (most of it in the register coalescer) and
//! served nothing faster.
//!
//! `Outlined` is the one call that is not inlined: the task stays a function
//! of its own, laid out by the profile like any other.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// `future`, polled through a call that is never inlined
pub(crate) struct Outlined<F>(pub(crate) F);

impl<F: Future> Future for Outlined<F> {
  type Output = F::Output;

  #[inline(never)]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
    // SAFETY: the future is the only field, it is never moved out of the
    // wrapper and the wrapper has no Drop: it is pinned whenever the
    // wrapper is
    unsafe { self.map_unchecked_mut(|outlined| &mut outlined.0) }.poll(cx)
  }
}

/// `tokio::spawn()` for the tasks of the server
pub(crate) fn spawn<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
  F: Future + Send + 'static,
  F::Output: Send + 'static,
{
  tokio::spawn(Outlined(future))
}

/// hyper's executor (the tasks of HTTP/2 streams), with `spawn()`
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Executor;

impl<F> hyper::rt::Executor<F> for Executor
where
  F: Future + Send + 'static,
  F::Output: Send + 'static,
{
  fn execute(&self, future: F) {
    spawn(future);
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[tokio::test]
  async fn an_outlined_future_gives_what_the_future_gives() {
    assert_eq!(Outlined(async { 7 }).await, 7);
  }

  #[tokio::test]
  async fn a_spawned_task_runs_to_its_end() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let task = spawn(async move {
      // Pending once: the task is polled again after the wake
      tokio::task::yield_now().await;
      tx.send(()).unwrap();
      "done"
    });
    rx.await.unwrap();
    assert_eq!(task.await.unwrap(), "done");
  }

  #[tokio::test]
  async fn the_executor_spawns() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    hyper::rt::Executor::execute(&Executor, async move {
      tx.send(3).unwrap();
    });
    assert_eq!(rx.await.unwrap(), 3);
  }
}
