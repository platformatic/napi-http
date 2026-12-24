import { NextResponse } from 'next/server'
export function proxy(request) {
  if (request.nextUrl.pathname === '/blocked') return new NextResponse('blocked by proxy', { status: 403 })
  const response = NextResponse.next()
  response.headers.set('x-proxy', 'ran')
  return response
}
export const config = { matcher: ['/api/:path*', '/blocked', '/dynamic'] }
