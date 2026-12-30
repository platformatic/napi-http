//! Whether a request goes to JS where it was read.
//!
//! The requests a tick reads go to JS in one call, and their responses come
//! back in one: with dozens of connections sending at once that is what
//! makes a request cheap. A request that comes alone gains nothing from it
//! and pays for it. Its connection is polled to read it, a second task
//! takes it to JS, and the connection is polled again to write what JS
//! answered: a tenth of all the server does for a small request, and its
//! response waits for whatever else the tick does.
//!
//! So while requests come one at a time, each goes to JS from the service
//! call that hyper made for it, and a handler that answers at once has its
//! response written by the poll that read the request. Two requests in a
//! tick are better off together already (the second one finds the code of
//! the first still in the CPU's cache, which is worth more than the second
//! call costs), and a tick cannot know that a second request follows its
//! first. It goes by the ticks before it: after a few in a row that
//! brought a single request, the first request of a tick goes alone. A
//! tick that brings more ends that, for itself from its second request on
//! and for the ticks after it.
//!
//! The requests of a pipeline are a case of their own: hyper reads the
//! next one only once the one before it is answered, so they never share a
//! call with each other, however many there are. They count as one.

/// Ticks in a row that brought a single request before one goes to JS
/// where it is read. With three connections taking turns every other tick
/// brings a single request, and a wrong guess costs twice what a right one
/// saves: runs this long are rare there, and all there is with one
/// connection or two.
const CALM: u8 = 8;

#[derive(Clone, Copy)]
pub(super) struct Solo {
  /// Ticks in a row that brought a single request, up to CALM. Ticks that
  /// brought none do not count, either way.
  calm: u8,
  /// The requests of this tick so far (a pipeline's count once)
  arrivals: u32,
  /// The connection of the last request of this tick, if it went to JS
  /// where it was read: 0 if it did not. Never dereferenced.
  last: usize,
}

impl Solo {
  /// A server starts with nothing to batch
  pub(super) const fn new() -> Self {
    Solo {
      calm: CALM,
      arrivals: 0,
      last: 0,
    }
  }

  /// A tick begins
  pub(super) fn tick(&mut self) {
    if self.arrivals != 0 {
      self.calm = if self.arrivals == 1 {
        (self.calm + 1).min(CALM)
      } else {
        0
      };
      self.arrivals = 0;
    }
    self.last = 0;
  }

  /// A request was read on `connection`: whether it goes to JS now, from
  /// where it was read, and not with the rest of the tick. `in_turn`: its
  /// connection answers one request before it reads the next (HTTP/1).
  pub(super) fn arrives(&mut self, connection: usize, in_turn: bool) -> bool {
    if in_turn && connection == self.last {
      // The next request of a pipeline whose last one went this way
      return true;
    }
    self.arrivals = self.arrivals.saturating_add(1);
    let alone = self.calm >= CALM && self.arrivals == 1;
    self.last = if alone { connection } else { 0 };
    alone
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  /// A tick that reads one request on each of `connections`: how many
  /// went to JS where they were read
  fn tick(policy: &mut Solo, connections: std::ops::Range<usize>) -> usize {
    policy.tick();
    connections
      .filter(|connection| policy.arrives(connection + 1, true))
      .count()
  }

  #[test]
  fn requests_that_come_alone_go_to_js_where_they_are_read() {
    let mut policy = Solo::new();
    for _ in 0..100 {
      assert_eq!(tick(&mut policy, 0..1), 1);
    }
  }

  #[test]
  fn a_tick_with_more_takes_the_rest_together_and_the_next_ticks_whole() {
    let mut policy = Solo::new();
    // It is known to be busy from its second request on
    assert_eq!(tick(&mut policy, 0..64), 1);
    for _ in 0..100 {
      assert_eq!(tick(&mut policy, 0..64), 0);
    }
    // A request alone among them changes nothing
    assert_eq!(tick(&mut policy, 0..1), 0);
    assert_eq!(tick(&mut policy, 0..64), 0);
  }

  #[test]
  fn two_at_a_time_go_together() {
    let mut policy = Solo::new();
    assert_eq!(tick(&mut policy, 0..2), 1);
    for _ in 0..100 {
      assert_eq!(tick(&mut policy, 0..2), 0);
    }
  }

  #[test]
  fn single_requests_in_a_row_bring_it_back() {
    let mut policy = Solo::new();
    tick(&mut policy, 0..64);
    // The first of them is the tick that learns the one before was busy
    for _ in 0..CALM {
      assert_eq!(tick(&mut policy, 0..1), 0);
    }
    for _ in 0..10 {
      assert_eq!(tick(&mut policy, 0..1), 1);
    }
  }

  #[test]
  fn requests_that_come_alone_every_other_tick_never_go_alone() {
    // Three connections taking turns
    let mut policy = Solo::new();
    tick(&mut policy, 0..2);
    for _ in 0..100 {
      assert_eq!(tick(&mut policy, 0..1), 0);
      assert_eq!(tick(&mut policy, 0..2), 0);
    }
    // Nor with a few single ones between two pairs
    for _ in 0..100 {
      for _ in 0..CALM - 1 {
        assert_eq!(tick(&mut policy, 0..1), 0);
      }
      assert_eq!(tick(&mut policy, 0..2), 0);
    }
  }

  #[test]
  fn ticks_without_requests_do_not_count() {
    let mut policy = Solo::new();
    for _ in 0..10 {
      assert_eq!(tick(&mut policy, 0..0), 0);
      assert_eq!(tick(&mut policy, 0..1), 1);
    }
    tick(&mut policy, 0..64);
    for _ in 0..100 {
      tick(&mut policy, 0..0);
    }
    // Still busy: the ticks that wrote the responses said nothing
    assert_eq!(tick(&mut policy, 0..64), 0);
    for _ in 0..CALM {
      tick(&mut policy, 0..0);
      assert_eq!(tick(&mut policy, 0..1), 0);
    }
    tick(&mut policy, 0..0);
    assert_eq!(tick(&mut policy, 0..1), 1);
  }

  #[test]
  fn the_requests_of_a_pipeline_count_once() {
    let mut policy = Solo::new();
    for _ in 0..10 {
      policy.tick();
      for _ in 0..16 {
        assert!(policy.arrives(7, true));
      }
    }
  }

  #[test]
  fn pipelines_at_once_are_a_busy_tick() {
    let mut policy = Solo::new();
    policy.tick();
    let mut alone = 0;
    for connection in 1..=8 {
      for _ in 0..16 {
        if policy.arrives(connection, true) {
          alone += 1;
        }
      }
    }
    // The pipeline of the first connection, and no more
    assert_eq!(alone, 16);
    // From then on their requests go together, turn by turn
    policy.tick();
    for _ in 0..16 {
      for connection in 1..=8 {
        assert!(!policy.arrives(connection, true));
      }
    }
  }

  #[test]
  fn a_request_of_another_connection_ends_the_turn_of_a_pipeline() {
    let mut policy = Solo::new();
    policy.tick();
    assert!(policy.arrives(1, true));
    assert!(policy.arrives(1, true));
    assert!(!policy.arrives(2, true));
    assert!(!policy.arrives(1, true));
    assert!(!policy.arrives(1, true));
  }

  #[test]
  fn streams_of_one_connection_are_requests_like_any_other() {
    // HTTP/2 and HTTP/3 read the requests of a connection together
    let mut policy = Solo::new();
    policy.tick();
    let alone = (0..100).filter(|_| policy.arrives(1, false)).count();
    assert_eq!(alone, 1);
    policy.tick();
    assert!(!policy.arrives(1, false));
  }

  #[test]
  fn a_connection_is_not_remembered_across_ticks() {
    let mut policy = Solo::new();
    policy.tick();
    assert!(policy.arrives(1, true));
    // Its next request is the first of its tick, not one more of a
    // pipeline: a second connection is one too many
    policy.tick();
    assert!(policy.arrives(1, true));
    assert!(!policy.arrives(2, true));
  }
}
