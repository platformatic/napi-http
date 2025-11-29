import { Bench } from 'tinybench'

const b = new Bench()

await b.run()

console.table(b.table())
