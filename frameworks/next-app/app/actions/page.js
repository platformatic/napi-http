export const dynamic = 'force-dynamic'
globalThis.__notes ??= []
async function add(formData) {
  'use server'
  globalThis.__notes.push(String(formData.get('note')))
}
export default function Page() {
  return (
    <main>
      <form action={add}>
        <input name="note" />
        <button type="submit">add</button>
      </form>
      <ul>
        {globalThis.__notes.map((note, i) => (
          <li key={i} className="note">
            {note}
          </li>
        ))}
      </ul>
    </main>
  )
}
