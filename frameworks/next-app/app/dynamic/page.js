import { headers, cookies } from 'next/headers'
export const dynamic = 'force-dynamic'
export default async function Page({ searchParams }) {
  const h = await headers()
  const c = await cookies()
  const q = await searchParams
  return (
    <main>
      <h1>dynamic</h1>
      <p id="ua">{h.get('user-agent')}</p>
      <p id="custom">{h.get('x-custom') ?? 'none'}</p>
      <p id="cookie">{c.get('session')?.value ?? 'no cookie'}</p>
      <p id="query">{JSON.stringify(q)}</p>
    </main>
  )
}
