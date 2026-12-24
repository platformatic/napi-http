import { cookies } from 'next/headers'
export const dynamic = 'force-dynamic'
export async function GET(request) {
  const url = new URL(request.url)
  const c = await cookies()
  c.set('seen', '1', { httpOnly: true, path: '/' })
  c.set('other', 'two', { path: '/api' })
  return Response.json(
    { method: 'GET', query: Object.fromEntries(url.searchParams), custom: request.headers.get('x-custom') },
    { headers: { 'x-route': 'echo', 'cache-control': 'no-store' } },
  )
}
export async function POST(request) {
  const type = request.headers.get('content-type') ?? ''
  if (type.includes('json')) {
    const body = await request.json()
    return Response.json(
      { method: 'POST', keys: Object.keys(body).length, size: JSON.stringify(body).length },
      { status: 201 },
    )
  }
  const bytes = new Uint8Array(await request.arrayBuffer())
  let sum = 0
  for (const b of bytes) sum = (sum + b) % 65521
  return Response.json({ method: 'POST', bytes: bytes.length, sum })
}
export async function DELETE() {
  return new Response(null, { status: 204 })
}
