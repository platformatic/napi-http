'use strict'

// Request id → value, for the requests in flight: a Map's interface on a
// null-prototype object. Not a Map because when V8 rehashes one, the old
// hash table keeps its entries and a link to the new table (for live
// iterators). A set and a delete per request rehash the table every few
// hundred requests, so once one of the old tables is in the old generation
// (promoted, or allocated during incremental marking), every later table
// and the requests in them survive the scavenges until the next full GC:
// under load the young generation promotes almost everything.
class IdMap {
  constructor() {
    this._entries = Object.create(null)
    this.size = 0
  }

  get(id) {
    return this._entries[id]
  }

  has(id) {
    return this._entries[id] !== undefined
  }

  set(id, value) {
    if (this._entries[id] === undefined) this.size++
    this._entries[id] = value
    return this
  }

  delete(id) {
    if (this._entries[id] === undefined) return false
    delete this._entries[id]
    this.size--
    return true
  }

  keys() {
    return Object.keys(this._entries).map(Number)
  }

  *[Symbol.iterator]() {
    const entries = this._entries
    for (const key of Object.keys(entries)) yield [Number(key), entries[key]]
  }
}

module.exports = { IdMap }
