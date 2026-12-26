export const dynamic = 'force-dynamic'
export async function GET() {
  const encoder = new TextEncoder()
  let n = 0
  const stream = new ReadableStream({
    async pull(controller) {
      if (n === 5) return controller.close()
      await new Promise((resolve) => setTimeout(resolve, 80))
      controller.enqueue(encoder.encode(`chunk ${n++}\n`))
    },
  })
  return new Response(stream, { headers: { 'content-type': 'text/plain; charset=utf-8', 'x-accel-buffering': 'no' } })
}
