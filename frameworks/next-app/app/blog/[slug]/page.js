import { notFound } from 'next/navigation'
export const dynamic = 'force-dynamic'
export default async function Post({ params }) {
  const { slug } = await params
  if (slug === 'missing') notFound()
  return (
    <article>
      <h1>post {slug}</h1>
      <p>{'lorem ipsum '.repeat(2000)}</p>
    </article>
  )
}
