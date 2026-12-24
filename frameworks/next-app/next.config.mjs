export default {
  async headers() {
    return [{ source: '/api/:path*', headers: [{ key: 'x-from-config', value: 'yes' }] }]
  },
  async rewrites() {
    return [{ source: '/rewritten', destination: '/dynamic' }]
  },
}
