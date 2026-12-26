export const dynamic = 'force-dynamic'
export async function GET(request) {
  const size = Number(new URL(request.url).searchParams.get('size') ?? 1048576)
  const bytes = new Uint8Array(size)
  for (let i = 0; i < size; i++) bytes[i] = (i * 31 + (i >> 8)) & 0xff
  return new Response(bytes, { headers: { 'content-type': 'application/octet-stream' } })
}
