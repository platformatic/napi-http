import Link from 'next/link'
export default function Home() {
  return (
    <main>
      <h1>static home</h1>
      <Link href="/dynamic">dynamic</Link>
    </main>
  )
}
