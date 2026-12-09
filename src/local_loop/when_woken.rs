//! A future that is only polled when it asked to be.
//!
//! `tokio::select!` polls every branch each time its task wakes, whichever
//! branch the wake was for. A connection's task wakes twice per request
//! (bytes to read, response to write), and each time it would poll the
//! branch that waits for its server to close: a `watch::Receiver::changed`
//! future, which takes a lock and looks its waiter up to answer "not yet".
//! `WhenWoken` gives such a future a waker of its own and looks at a flag
//! instead, until that waker is used.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use futures::task::{waker, ArcWake, AtomicWaker};

/// What the inner future's waker does: note it, and wake the task
struct Signal {
  woken: AtomicBool,
  task: AtomicWaker,
}

impl ArcWake for Signal {
  fn wake_by_ref(signal: &Arc<Self>) {
    signal.woken.store(true, Ordering::Release);
    signal.task.wake();
  }
}

pub(super) struct WhenWoken<F> {
  future: Pin<Box<F>>,
  signal: Arc<Signal>,
  /// The waker the inner future is polled with
  waker: Waker,
  /// The task's waker `signal` knows of
  task: Option<Waker>,
}

impl<F: Future> WhenWoken<F> {
  pub(super) fn new(future: F) -> Self {
    let signal = Arc::new(Signal {
      // The first poll is the inner future's first
      woken: AtomicBool::new(true),
      task: AtomicWaker::new(),
    });
    WhenWoken {
      future: Box::pin(future),
      waker: waker(signal.clone()),
      signal,
      task: None,
    }
  }
}

impl<F: Future> Future for WhenWoken<F> {
  type Output = F::Output;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
    let this = &mut *self;
    let woken = this.signal.woken.load(Ordering::Acquire);
    if woken {
      // Cleared before anything else: a wake from here on is for the next
      // poll
      this.signal.woken.store(false, Ordering::Release);
    }
    // A wake takes the task's waker out of the signal. Without one, the
    // signal still has it, unless the task changed its waker (rare).
    let known = this
      .task
      .as_ref()
      .is_some_and(|task| task.will_wake(cx.waker()));
    if woken || !known {
      this.signal.task.register(cx.waker());
      if !known {
        this.task = Some(cx.waker().clone());
      }
    }
    if !woken {
      return Poll::Pending;
    }
    this
      .future
      .as_mut()
      .poll(&mut Context::from_waker(&this.waker))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::cell::{Cell, RefCell};
  use std::rc::Rc;
  use std::sync::atomic::AtomicUsize;

  /// Counts its wakes
  struct Counter(AtomicUsize);

  impl ArcWake for Counter {
    fn wake_by_ref(counter: &Arc<Self>) {
      counter.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  fn counter() -> (Arc<Counter>, Waker) {
    let counter = Arc::new(Counter(AtomicUsize::new(0)));
    (counter.clone(), waker(counter))
  }

  /// A future that counts its polls, keeps the waker it was polled with,
  /// and is ready once `ready` holds a value
  struct Probe {
    polls: Rc<Cell<usize>>,
    waker: Rc<RefCell<Option<Waker>>>,
    ready: Rc<Cell<Option<u32>>>,
  }

  impl Future for Probe {
    type Output = u32;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u32> {
      self.polls.set(self.polls.get() + 1);
      *self.waker.borrow_mut() = Some(cx.waker().clone());
      match self.ready.take() {
        Some(value) => Poll::Ready(value),
        None => Poll::Pending,
      }
    }
  }

  struct Handles {
    polls: Rc<Cell<usize>>,
    waker: Rc<RefCell<Option<Waker>>>,
    ready: Rc<Cell<Option<u32>>>,
  }

  fn probe() -> (WhenWoken<Probe>, Handles) {
    let handles = Handles {
      polls: Rc::new(Cell::new(0)),
      waker: Rc::new(RefCell::new(None)),
      ready: Rc::new(Cell::new(None)),
    };
    let probe = Probe {
      polls: handles.polls.clone(),
      waker: handles.waker.clone(),
      ready: handles.ready.clone(),
    };
    (WhenWoken::new(probe), handles)
  }

  fn poll<F: Future>(future: &mut WhenWoken<F>, waker: &Waker) -> Poll<F::Output> {
    Pin::new(future).poll(&mut Context::from_waker(waker))
  }

  #[test]
  fn the_inner_future_is_polled_once_until_it_wakes() {
    let (mut future, inner) = probe();
    let (wakes, task) = counter();
    for _ in 0..5 {
      assert_eq!(poll(&mut future, &task), Poll::Pending);
    }
    assert_eq!(inner.polls.get(), 1);
    assert_eq!(wakes.0.load(Ordering::SeqCst), 0);
  }

  #[test]
  fn a_wake_of_the_inner_future_wakes_the_task_and_polls_it_again() {
    let (mut future, inner) = probe();
    let (wakes, task) = counter();
    assert_eq!(poll(&mut future, &task), Poll::Pending);

    inner.waker.borrow().as_ref().unwrap().wake_by_ref();
    assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
    assert_eq!(poll(&mut future, &task), Poll::Pending);
    assert_eq!(poll(&mut future, &task), Poll::Pending);
    assert_eq!(inner.polls.get(), 2);

    inner.ready.set(Some(7));
    // Not woken: not looked at
    assert_eq!(poll(&mut future, &task), Poll::Pending);
    inner.waker.borrow().as_ref().unwrap().wake_by_ref();
    assert_eq!(wakes.0.load(Ordering::SeqCst), 2);
    assert_eq!(poll(&mut future, &task), Poll::Ready(7));
    assert_eq!(inner.polls.get(), 3);
  }

  #[test]
  fn every_wake_of_the_inner_future_reaches_the_task() {
    let (mut future, inner) = probe();
    let (wakes, task) = counter();
    for round in 1..=10 {
      assert_eq!(poll(&mut future, &task), Poll::Pending);
      assert_eq!(poll(&mut future, &task), Poll::Pending);
      assert_eq!(inner.polls.get(), round);
      inner.waker.borrow().as_ref().unwrap().wake_by_ref();
      assert_eq!(wakes.0.load(Ordering::SeqCst), round);
    }
  }

  #[test]
  fn a_wake_before_the_task_polls_again_is_not_lost() {
    let (mut future, inner) = probe();
    let (_, task) = counter();
    assert_eq!(poll(&mut future, &task), Poll::Pending);
    // Twice, and with a waker that was cloned and dropped since
    let kept = inner.waker.borrow().as_ref().unwrap().clone();
    kept.wake_by_ref();
    kept.wake();
    inner.ready.set(Some(1));
    assert_eq!(poll(&mut future, &task), Poll::Ready(1));
  }

  #[test]
  fn a_task_that_changes_its_waker_is_woken_through_the_new_one() {
    let (mut future, inner) = probe();
    let (first_wakes, first) = counter();
    let (second_wakes, second) = counter();
    assert_eq!(poll(&mut future, &first), Poll::Pending);
    assert_eq!(poll(&mut future, &second), Poll::Pending);
    assert_eq!(inner.polls.get(), 1);

    inner.waker.borrow().as_ref().unwrap().wake_by_ref();
    assert_eq!(first_wakes.0.load(Ordering::SeqCst), 0);
    assert_eq!(second_wakes.0.load(Ordering::SeqCst), 1);
  }

  #[test]
  fn it_follows_a_watch_channel_like_the_future_it_wraps() {
    let (sender, mut receiver) = tokio::sync::watch::channel(false);
    let (wakes, task) = counter();
    {
      let mut changed = WhenWoken::new(receiver.changed());
      for _ in 0..3 {
        assert!(poll(&mut changed, &task).is_pending());
      }
      sender.send(true).unwrap();
      assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
      assert!(matches!(poll(&mut changed, &task), Poll::Ready(Ok(()))));
    }
    // The sender going away is seen too
    let mut changed = WhenWoken::new(receiver.changed());
    assert!(poll(&mut changed, &task).is_pending());
    drop(sender);
    assert_eq!(wakes.0.load(Ordering::SeqCst), 2);
    assert!(matches!(poll(&mut changed, &task), Poll::Ready(Err(_))));
  }
}
