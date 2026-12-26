export default function handler(req, res) {
  if (req.method === 'POST') {
    res.setHeader('Set-Cookie', ['a=1; Path=/', 'b=2; Path=/; HttpOnly'])
    res.status(201).json({ got: req.body, type: req.headers['content-type'], query: req.query })
    return
  }
  if (req.query.redirect) return res.redirect(307, '/ssr?from=legacy')
  if (req.query.stream) {
    res.writeHead(200, { 'Content-Type': 'text/plain' })
    let n = 0
    const timer = setInterval(() => {
      res.write(`part ${n++}\n`)
      if (n === 4) {
        clearInterval(timer)
        res.end('done\n')
      }
    }, 60)
    return
  }
  res.status(200).json({ method: req.method, url: req.url, cookies: req.cookies, httpVersion: req.httpVersion })
}
