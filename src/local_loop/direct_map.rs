//! Request id → value, for the requests in flight: a map's interface on a
//! direct-mapped table, like id-map.js on the other side of the bridge.
//!
//! Ids are handed out in sequence, so the low bits of the ids in flight
//! differ: an id's slot is its low bits, and a lookup is one comparison.
//! Nothing is hashed and nothing is probed, where a request looked itself
//! up in a hash map five times (insert, two polls, the response, remove).
//! An id whose slot is taken (a response that streams for long enough to
//! meet the id that is a table's length after its own) goes to a hash map
//! on the side. The table is at most half full, and follows the number of
//! requests in flight, so that it stays in the cache like the hash map did.

use std::collections::HashMap;
use std::hash::BuildHasher;

const MIN_CAPACITY: usize = 64;
/// A table that a burst of requests left this large shrinks again
const SHRINK_ABOVE: usize = 1024;

pub(super) struct DirectMap<V, S> {
  /// By the low bits of the id (a power of two of them, or none before
  /// the first insert)
  slots: Vec<Option<(u64, V)>>,
  /// Ids whose slot was taken
  overflow: HashMap<u64, V, S>,
  /// Entries, in the table and on the side
  len: usize,
}

impl<V, S: BuildHasher + Default> Default for DirectMap<V, S> {
  fn default() -> Self {
    DirectMap {
      slots: Vec::new(),
      overflow: HashMap::default(),
      len: 0,
    }
  }
}

impl<V, S: BuildHasher + Default> DirectMap<V, S> {
  /// The slot of `id` if it holds `id`
  fn held(&self, id: u64) -> Option<usize> {
    let slot = id as usize & self.slots.len().wrapping_sub(1);
    matches!(self.slots.get(slot), Some(Some((held, _))) if *held == id).then_some(slot)
  }

  pub(super) fn get(&self, id: u64) -> Option<&V> {
    match self.held(id) {
      Some(slot) => self.slots[slot].as_ref().map(|(_, value)| value),
      None if self.overflow.is_empty() => None,
      None => self.overflow.get(&id),
    }
  }

  pub(super) fn get_mut(&mut self, id: u64) -> Option<&mut V> {
    match self.held(id) {
      Some(slot) => self.slots[slot].as_mut().map(|(_, value)| value),
      None if self.overflow.is_empty() => None,
      None => self.overflow.get_mut(&id),
    }
  }

  /// Sets the value of `id`, and returns the one it had
  #[inline(always)]
  pub(super) fn insert(&mut self, id: u64, value: V) -> Option<V> {
    if self.slots.is_empty() {
      self.slots.resize_with(MIN_CAPACITY, || None);
    }
    let slot = id as usize & (self.slots.len() - 1);
    match &mut self.slots[slot] {
      Some((held, old)) if *held == id => return Some(std::mem::replace(old, value)),
      // Its slot is free, but it may have come when it was not
      free @ None if self.overflow.is_empty() || !self.overflow.contains_key(&id) => {
        *free = Some((id, value));
      }
      _ => {
        if let Some(old) = self.overflow.insert(id, value) {
          return Some(old);
        }
      }
    }
    self.len += 1;
    // At most half full, and few ids on the side: the ids in flight span
    // more than the table
    let capacity = self.slots.len();
    if self.len * 2 > capacity || self.overflow.len() * 4 > capacity {
      self.resize(capacity * 2);
    }
    None
  }

  pub(super) fn remove(&mut self, id: u64) -> Option<V> {
    let value = match self.held(id) {
      Some(slot) => self.slots[slot].take().map(|(_, value)| value),
      None if self.overflow.is_empty() => None,
      None => self.overflow.remove(&id),
    }?;
    self.len -= 1;
    // A burst of requests is over: its table goes
    let capacity = self.slots.len();
    if capacity > SHRINK_ABOVE && self.len * 8 <= capacity {
      self.resize(capacity / 2);
    }
    Some(value)
  }

  pub(super) fn clear(&mut self) {
    self.slots = Vec::new();
    self.overflow.clear();
    self.len = 0;
  }

  #[cfg(test)]
  pub(super) fn is_empty(&self) -> bool {
    self.len == 0
  }

  fn resize(&mut self, capacity: usize) {
    let slots = std::mem::take(&mut self.slots);
    let overflow = std::mem::take(&mut self.overflow);
    self.slots.resize_with(capacity, || None);
    for (id, value) in slots.into_iter().flatten().chain(overflow) {
      let slot = id as usize & (capacity - 1);
      if self.slots[slot].is_none() {
        self.slots[slot] = Some((id, value));
      } else {
        self.overflow.insert(id, value);
      }
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use std::collections::hash_map::RandomState;

  type Map<V> = DirectMap<V, RandomState>;

  #[test]
  fn ids_in_sequence_are_set_found_and_removed() {
    let mut map = Map::default();
    assert_eq!(map.get(1), None);
    assert_eq!(map.remove(1), None);
    for id in 1..=40u64 {
      assert_eq!(map.insert(id, id * 10), None);
    }
    for id in 1..=40u64 {
      assert_eq!(map.get(id), Some(&(id * 10)));
      *map.get_mut(id).unwrap() += 1;
    }
    assert_eq!(map.get(0), None);
    assert_eq!(map.get(41), None);
    for id in 1..=40u64 {
      assert_eq!(map.remove(id), Some(id * 10 + 1));
      assert_eq!(map.remove(id), None);
      assert_eq!(map.get(id), None);
    }
    assert!(map.is_empty());
    assert!(map.overflow.is_empty());
  }

  #[test]
  fn an_id_set_again_keeps_one_value() {
    let mut map = Map::default();
    assert_eq!(map.insert(7, "first"), None);
    assert_eq!(map.insert(7, "second"), Some("first"));
    assert_eq!(map.len, 1);
    assert_eq!(map.remove(7), Some("second"));
    assert!(map.is_empty());
  }

  #[test]
  fn ids_that_share_a_slot_are_told_apart() {
    let mut map = Map::default();
    let other = 3 + MIN_CAPACITY as u64;
    let third = 3 + 2 * MIN_CAPACITY as u64;
    map.insert(3, "long");
    map.insert(other, "later");
    map.insert(third, "last");
    assert_eq!(map.get(3), Some(&"long"));
    assert_eq!(map.get(other), Some(&"later"));
    assert_eq!(map.get(third), Some(&"last"));
    assert_eq!(map.overflow.len(), 2);

    // The slot is free again, and the ids on the side stay where they are
    assert_eq!(map.remove(3), Some("long"));
    assert_eq!(map.get(3), None);
    assert_eq!(map.get(other), Some(&"later"));
    assert_eq!(map.insert(other, "changed"), Some("later"));
    assert_eq!(map.len, 2);
    assert_eq!(map.get_mut(other), Some(&mut "changed"));
    assert_eq!(map.remove(other), Some("changed"));
    assert_eq!(map.get(other), None);
    assert_eq!(map.remove(third), Some("last"));
    assert!(map.is_empty());
    assert!(map.overflow.is_empty());
    assert!(map.slots.iter().all(|slot| slot.is_none()));
  }

  #[test]
  fn the_table_follows_the_requests_in_flight() {
    let mut map = Map::default();
    assert_eq!(map.slots.len(), 0);
    map.insert(1, 1);
    assert_eq!(map.slots.len(), MIN_CAPACITY);
    for id in 2..=5000u64 {
      map.insert(id, id);
    }
    // At most half full
    assert!(map.slots.len() >= 10_000);
    assert!(map.overflow.is_empty());
    for id in 1..=5000u64 {
      assert_eq!(map.get(id), Some(&id));
    }
    for id in 1..=4990u64 {
      assert_eq!(map.remove(id), Some(id));
    }
    assert_eq!(map.slots.len(), SHRINK_ABOVE);
    for id in 4991..=5000u64 {
      assert_eq!(map.get(id), Some(&id));
    }
  }

  #[test]
  fn ids_spread_over_more_than_the_table_grow_it() {
    let mut map = Map::default();
    // Long responses, every 64th id: they all want one slot
    for n in 0..40u64 {
      map.insert(5 + n * 64, n);
    }
    assert!(map.overflow.len() * 4 <= map.slots.len());
    for n in 0..40u64 {
      assert_eq!(map.get(5 + n * 64), Some(&n));
    }
  }

  #[test]
  fn clearing_forgets_everything() {
    let mut map = Map::default();
    for id in [1, 2, 65, 66, 129] {
      map.insert(id, id);
    }
    map.clear();
    assert!(map.is_empty());
    for id in [1, 2, 65, 66, 129] {
      assert_eq!(map.get(id), None);
    }
    map.insert(65, 1);
    assert_eq!(map.get(65), Some(&1));
    assert_eq!(map.get(1), None);
  }

  #[test]
  fn it_behaves_like_a_hash_map() {
    let mut map = Map::default();
    let mut model = HashMap::new();
    // Requests in sequence, some of them long, and ids nobody knows
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut random = move || {
      state ^= state << 13;
      state ^= state >> 7;
      state ^= state << 17;
      state
    };
    let mut next = 1u64;
    let mut live: Vec<u64> = Vec::new();
    for step in 0..200_000u64 {
      match random() % 10 {
        0..=3 => {
          assert_eq!(map.insert(next, step), model.insert(next, step));
          live.push(next);
          next += 1;
        }
        // The short ones end soon, the others stay
        4..=6 if !live.is_empty() => {
          let at = live.len() - 1 - (random() as usize % live.len().min(8));
          let id = live.swap_remove(at);
          assert_eq!(map.remove(id), model.remove(&id));
        }
        7 if !live.is_empty() => {
          let id = live[random() as usize % live.len()];
          assert_eq!(map.insert(id, step), model.insert(id, step));
        }
        8 => {
          let id = random() % (next + 100);
          assert_eq!(map.get(id), model.get(&id));
          assert_eq!(map.get_mut(id), model.get_mut(&id));
        }
        _ => {
          let id = random() % (next + 100);
          let removed = model.remove(&id);
          assert_eq!(map.remove(id), removed);
          if removed.is_some() {
            live.retain(|live| *live != id);
          }
        }
      }
      assert_eq!(map.len, model.len());
      // A burst now and then, and its end
      if step % 50_000 == 49_999 {
        for id in live.drain(..) {
          assert_eq!(map.remove(id), model.remove(&id));
        }
        assert!(map.is_empty());
      }
    }
    for (id, value) in &model {
      assert_eq!(map.get(*id), Some(value));
    }
  }
}
