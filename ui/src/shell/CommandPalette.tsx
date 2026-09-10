import { useEffect, useRef, useState } from 'react'

interface Destination {
  id: string
  label: string
  eyebrow: string
}

/** Navigation only. No execution, mutation, or API requests live here. */
export function CommandPalette({ destinations, onNavigate, onClose }: {
  destinations: Destination[]
  onNavigate: (id: string) => void
  onClose: () => void
}) {
  const dialog = useRef<HTMLDialogElement>(null)
  const input = useRef<HTMLInputElement>(null)
  const [query, setQuery] = useState('')
  const [active, setActive] = useState(0)
  const results = destinations.filter((item) => `${item.label} ${item.eyebrow}`.toLowerCase().includes(query.trim().toLowerCase()))

  useEffect(() => {
    const previous = document.activeElement as HTMLElement | null
    dialog.current?.showModal()
    input.current?.focus()
    return () => {
      dialog.current?.close()
      if (previous?.isConnected && !previous.closest('[hidden]')) previous.focus()
      else document.getElementById('main-content')?.focus()
    }
  }, [])

  return (
    <dialog ref={dialog} className="command-palette" aria-labelledby="command-title"
      onCancel={(event) => { event.preventDefault(); onClose() }}
      onClick={(event) => { if (event.target === event.currentTarget) onClose() }}
      onKeyDown={(event) => {
        if (event.key === 'Escape') { event.preventDefault(); onClose() }
        if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
          event.preventDefault(); event.stopPropagation(); onClose()
        }
        if (event.key === 'Tab') {
          // Keep focus within the modal in both native and polyfilled dialogs.
          const focusable = Array.from(event.currentTarget.querySelectorAll<HTMLElement>('input, button'))
          const index = focusable.indexOf(document.activeElement as HTMLElement)
          event.preventDefault()
          focusable[(index + (event.shiftKey ? -1 : 1) + focusable.length) % focusable.length]?.focus()
        }
      }}>
      <div className="command-head">
        <h2 id="command-title">Go to a screen</h2>
        <button className="button small" onClick={onClose} aria-label="Close navigation">Esc</button>
      </div>
      <input ref={input} type="search" role="combobox" aria-label="Search screens"
        aria-expanded="true" aria-controls="command-results" aria-autocomplete="list"
        aria-activedescendant={results[active] ? `command-${results[active].id}` : undefined}
        placeholder="Search screens…" value={query}
        onChange={(event) => { setQuery(event.target.value); setActive(0) }}
        onKeyDown={(event) => {
          if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
            event.preventDefault()
            setActive((index) => results.length ? (index + (event.key === 'ArrowDown' ? 1 : -1) + results.length) % results.length : 0)
          }
          if (event.key === 'Enter' && results[active]) {
            event.preventDefault(); onNavigate(results[active].id)
          }
        }} />
      <ul id="command-results" role="listbox" aria-label="Screens">
        {results.map((item, index) => (
          <li key={item.id} id={`command-${item.id}`} role="option" aria-selected={index === active}
            onMouseMove={() => setActive(index)} onClick={() => onNavigate(item.id)}>
            <span>{item.label}<small>{item.eyebrow}</small></span><span aria-hidden="true">↵</span>
          </li>
        ))}
      </ul>
      {results.length === 0 && <p className="command-empty" role="status">No screens match “{query}”. Try another search.</p>}
      <div className="command-foot">↑ ↓ to browse · Enter to open · Escape to close<br />Navigation only. Your pipeline stays in this tab.</div>
    </dialog>
  )
}