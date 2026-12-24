export const dynamic = 'force-dynamic'
globalThis.__aborted ??= 0
export async function GET(request) {
  const url = new URL(request.url)
  if (url.searchParams.has('count')) return Response.json({ aborted: globalThis.__aborted })
  request.signal.addEventListener('abort', () => {
    globalThis.__aborted++
  })
  await new Promise((resolve) => setTimeout(resolve, 600))
  return new Response('late')
}
