'use strict'

// Request id → value, for the requests in flight: a Map's interface on a
// direct-mapped table. An id's slot is its low bits, and ids are handed
// out in sequence, so the requests in flight have a slot each and a lookup
// is one array read: nothing is hashed. An id whose slot is taken (a
// response that streams for long enough to meet the id that is a table's
// length after its own) goes to a Map on the side.
//
// Not a Map for everything, and not an object with the ids as keys:
// - when V8 rehashes a Map, the old hash table keeps its entries and a link
//   to the new table (for live iterators). A set and a delete per request
//   rehash the table every few hundred requests, so once one of the old
//   tables is in the old generation (promoted, or allocated during
//   incremental marking), every later table and the requests in them
//   survive the scavenges until the next full GC: under load the young
//   generation promotes almost everything.
// - an object keyed by ids that only grow is a dictionary to V8: every get,
//   set and delete hashes the id (4% of a hello world's instructions).
// - open addressing makes one run of the requests in flight, and closing
//   the hole a finished request leaves means walking the run.
//
// A value is never undefined: that is an empty slot.
const MIN_CAPACITY = 64
const SHRINK_ABOVE = 1024

class IdMap {
  constructor() {
    this.size = 0
    // Ids whose slot was taken
    this._overflow = new Map()
    this._allocate(MIN_CAPACITY)
  }

  // How many slots the table has (a power of two)
  get capacity() {
    return this._mask + 1
  }

  _allocate(capacity) {
    this._mask = capacity - 1
    // Ids go up to 2^53: doubles
    this._keys = new Float64Array(capacity)
    const values = []
    for (let i = 0; i < capacity; i++) values.push(undefined)
    this._values = values
  }

  get(id) {
    const slot = id & this._mask
    const value = this._values[slot]
    if (value !== undefined && this._keys[slot] === id) return value
    return this._overflow.size === 0 ? undefined : this._overflow.get(id)
  }

  has(id) {
    return this.get(id) !== undefined
  }

  set(id, value) {
    const slot = id & this._mask
    const overflow = this._overflow
    if (this._values[slot] === undefined) {
      // Its slot is free, but it may have come when it was not
      if (overflow.size !== 0 && overflow.has(id)) {
        overflow.set(id, value)
        return this
      }
      this._keys[slot] = id
      this._values[slot] = value
      this.size++
    } else if (this._keys[slot] === id) {
      this._values[slot] = value
      return this
    } else {
      if (!overflow.has(id)) this.size++
      overflow.set(id, value)
    }
    // At most half full, and few ids on the side: the ids in flight span
    // more than the table
    const capacity = this._mask + 1
    if (this.size * 2 > capacity || overflow.size * 4 > capacity) this._resize(capacity * 2)
    return this
  }

  delete(id) {
    const slot = id & this._mask
    if (this._values[slot] !== undefined && this._keys[slot] === id) {
      this._values[slot] = undefined
    } else if (this._overflow.size === 0 || !this._overflow.delete(id)) {
      return false
    }
    this.size--
    // A burst of requests is over: its table goes
    const capacity = this._mask + 1
    if (capacity > SHRINK_ABOVE && this.size * 8 <= capacity) this._resize(capacity >> 1)
    return true
  }

  _resize(capacity) {
    const entries = this._entries()
    this._overflow = new Map()
    this._allocate(capacity)
    for (const [id, value] of entries) {
      const slot = id & this._mask
      if (this._values[slot] === undefined) {
        this._keys[slot] = id
        this._values[slot] = value
      } else {
        this._overflow.set(id, value)
      }
    }
  }

  // [id, value] pairs, in ascending order of id
  _entries() {
    const entries = [...this._overflow]
    const values = this._values
    for (let slot = 0; slot < values.length; slot++) {
      if (values[slot] !== undefined) entries.push([this._keys[slot], values[slot]])
    }
    return entries.sort((a, b) => a[0] - b[0])
  }

  // The ids, in ascending order
  keys() {
    return this._entries().map((entry) => entry[0])
  }

  // As they were when the iteration started
  [Symbol.iterator]() {
    return this._entries()[Symbol.iterator]()
  }
}

module.exports = { IdMap }
