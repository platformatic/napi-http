// uWebSockets.js "Hello World" benchmark server
import uWS from 'uWebSockets.js'

const PORT = parseInt(process.env.PORT || '3002', 10)

const app = uWS.App()

app.get('/*', (res, _req) => {
  res.writeStatus('200 OK')
  res.writeHeader('Content-Type', 'text/plain')
  res.end('Hello World')
})

app.listen(PORT, (token) => {
  if (token) {
    console.log(`uWebSockets.js server listening on port ${PORT}`)
  } else {
    console.error(`Failed to listen on port ${PORT}`)
    process.exit(1)
  }
})
