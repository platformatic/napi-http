// The full name of a test from node:test's events, which carry only the
// test's own name and how deep it is nested: `outer > inner`.
export class TestNames {
  constructor() {
    this.path = []
  }

  // A 'test:start' event
  start(name, nesting) {
    this.path.length = nesting
    this.path[nesting] = name
  }

  // The name for a 'test:pass' or 'test:fail' event
  full(name, nesting) {
    return [...this.path.slice(0, nesting), name].join(' > ')
  }
}
