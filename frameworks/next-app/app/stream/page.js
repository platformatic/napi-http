import { Suspense } from 'react'
export const dynamic = 'force-dynamic'
async function Slow({ ms, label }) {
  await new Promise((resolve) => setTimeout(resolve, ms))
  return (
    <p className="slow">
      {label} after {ms}ms
    </p>
  )
}
export default function Page() {
  return (
    <main>
      <h1>streamed</h1>
      <Suspense fallback={<p>loading one</p>}>
        <Slow ms={150} label="one" />
      </Suspense>
      <Suspense fallback={<p>loading two</p>}>
        <Slow ms={400} label="two" />
      </Suspense>
    </main>
  )
}
