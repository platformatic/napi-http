export async function getServerSideProps({ req, res, query }) {
  res.setHeader('x-ssr', 'yes')
  return { props: { ua: req.headers['user-agent'] ?? '', query, method: req.method } }
}
export default function Ssr({ ua, query, method }) {
  return (
    <main>
      <h1>pages ssr</h1>
      <p id="ua">{ua}</p>
      <p id="q">{JSON.stringify(query)}</p>
      <p>{method}</p>
    </main>
  )
}
