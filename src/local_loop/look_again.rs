//! Whether a tick is followed by another one right away.
//!
//! A tick that brought JS a few requests took a while, and their responses
//! are on their way: with a few busy connections the next request is there
//! already, and looking for it at once (a tick polls the sockets) serves it
//! without a turn of the libuv loop in between, which costs about as much
//! as the request. With one connection, or clients that think between two
//! requests, there never is one: the look is a tick and a system call for
//! nothing, every time. So the looks stop once a few of them in a row found
//! nothing, but for one now and then, which notices that requests come back
//! to back again.

/// A tick that brought JS this many requests or fewer is worth a look.
/// After a large batch the turn of the loop is a small part of the work,
/// and libuv gets its own without delay.
const FEW: u64 = 8;
/// Looks in a row that find nothing before they stop
const PATIENCE: u8 = 2;
/// Once stopped, one occasion in this many gets a look
const PROBE_EVERY: u8 = 16;

#[derive(Clone, Copy, Default)]
pub(super) struct LookAgain {
  /// Looks in a row that found no request
  misses: u8,
  /// Occasions let go since the last look
  passed: u8,
}

impl LookAgain {
  pub(super) const fn new() -> Self {
    LookAgain {
      misses: 0,
      passed: 0,
    }
  }

  /// A tick brought `requests`: whether to tick again at once. The caller
  /// then says what that tick found (`looked`).
  pub(super) fn after(&mut self, requests: u64) -> bool {
    if !(1..=FEW).contains(&requests) {
      return false;
    }
    if self.misses < PATIENCE {
      return true;
    }
    self.passed += 1;
    if self.passed < PROBE_EVERY {
      return false;
    }
    self.passed = 0;
    true
  }

  /// What the tick that `after` asked for found
  pub(super) fn looked(&mut self, found: bool) {
    if found {
      *self = Self::default();
    } else {
      self.misses = self.misses.saturating_add(1);
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  /// The looks of `occasions` ticks with one request each, none of which
  /// finds anything
  fn looks_for_nothing(policy: &mut LookAgain, occasions: usize) -> usize {
    let mut looks = 0;
    for _ in 0..occasions {
      if policy.after(1) {
        looks += 1;
        policy.looked(false);
      }
    }
    looks
  }

  #[test]
  fn requests_that_come_back_to_back_are_looked_for_every_time() {
    let mut policy = LookAgain::default();
    for _ in 0..1000 {
      assert!(policy.after(1));
      policy.looked(true);
    }
  }

  #[test]
  fn looks_that_find_nothing_stop_but_for_one_now_and_then() {
    let mut policy = LookAgain::default();
    // The first ones, until it gives up
    assert_eq!(
      looks_for_nothing(&mut policy, PATIENCE as usize),
      PATIENCE as usize
    );
    // Then one in PROBE_EVERY
    assert_eq!(looks_for_nothing(&mut policy, PROBE_EVERY as usize - 1), 0);
    assert_eq!(looks_for_nothing(&mut policy, 1), 1);
    assert_eq!(
      looks_for_nothing(&mut policy, 10 * PROBE_EVERY as usize),
      10
    );
  }

  #[test]
  fn a_look_that_finds_a_request_starts_over() {
    let mut policy = LookAgain::default();
    looks_for_nothing(&mut policy, PATIENCE as usize + PROBE_EVERY as usize - 1);
    // The occasional look, and this time a request is there
    assert!(policy.after(1));
    policy.looked(true);
    for _ in 0..10 {
      assert!(policy.after(1));
      policy.looked(true);
    }
  }

  #[test]
  fn one_miss_among_hits_changes_nothing() {
    let mut policy = LookAgain::default();
    for round in 0..100 {
      assert!(policy.after(2));
      policy.looked(round % (PATIENCE as usize) != 0);
    }
  }

  #[test]
  fn an_empty_tick_or_a_large_batch_is_no_occasion() {
    let mut policy = LookAgain::default();
    assert!(!policy.after(0));
    assert!(!policy.after(FEW + 1));
    assert!(policy.after(FEW));
    policy.looked(false);
    // The rest of its patience
    assert_eq!(
      looks_for_nothing(&mut policy, PATIENCE as usize - 1),
      PATIENCE as usize - 1
    );
    // Stopped: ticks without a look to offer do not bring the next one closer
    for _ in 0..100 {
      assert!(!policy.after(0));
      assert!(!policy.after(1000));
    }
    assert_eq!(looks_for_nothing(&mut policy, PROBE_EVERY as usize - 1), 0);
    assert_eq!(looks_for_nothing(&mut policy, 1), 1);
  }
}
