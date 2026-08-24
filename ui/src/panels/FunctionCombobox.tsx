/**
 * Type-ahead picker for transform functions.
 *
 * The registry's functions (generated from the Go engine, see
 * scripts/gen_ui_registry.py), which a grouped `<select>`
 * cannot make navigable — you have to know the group and the name before you
 * can look either up. So this filters as you type and ranks what it finds:
 * exact name, then name prefix, then name substring, then description, with
 * curated signatures ahead of custom-tier entries at equal rank because those
 * are the ones the argument form can configure.
 *
 * Keyboard first: ↑/↓ move, Enter picks, Escape closes without changing
 * anything. The list is capped and says how many more matched, rather than
 * rendering hundreds of rows nobody reads.
 */

import { useEffect, useMemo, useRef, useState } from 'react'
import { FUNCTIONS, isCurated, type TransformFunction } from '../state/registry'

const VISIBLE_LIMIT = 40

interface Ranked {
  entry: TransformFunction
  rank: number
}

/** Lower is better. Anything above 4 is not a match. */
const rankOf = (entry: TransformFunction, query: string): number => {
  const name = entry.name
  if (name === query) return 0
  if (name.startsWith(query)) return 1
  if (name.includes(query)) return 2
  if (entry.group.startsWith(query)) return 3
  if (entry.description.toLowerCase().includes(query)) return 4
  return 99
}

const search = (query: string): TransformFunction[] => {
  const needle = query.trim().toLowerCase()
  if (!needle) {
    // No query: curated signatures first, since those carry argument metadata.
    return [...FUNCTIONS].sort((a, b) => {
      const tier = Number(isCurated(b)) - Number(isCurated(a))
      return tier !== 0 ? tier : a.name.localeCompare(b.name)
    })
  }

  const ranked: Ranked[] = []
  FUNCTIONS.forEach((entry) => {
    const rank = rankOf(entry, needle)
    if (rank < 99) ranked.push({ entry, rank })
  })
  ranked.sort((a, b) => {
    if (a.rank !== b.rank) return a.rank - b.rank
    const tier = Number(isCurated(b.entry)) - Number(isCurated(a.entry))
    return tier !== 0 ? tier : a.entry.name.localeCompare(b.entry.name)
  })
  return ranked.map((item) => item.entry)
}

/** Split a name around the typed run so the match can be shown in place. */
const highlight = (name: string, query: string) => {
  const needle = query.trim().toLowerCase()
  const at = needle ? name.toLowerCase().indexOf(needle) : -1
  if (at < 0) return <>{name}</>
  return (
    <>
      {name.slice(0, at)}
      <mark>{name.slice(at, at + needle.length)}</mark>
      {name.slice(at + needle.length)}
    </>
  )
}

interface FunctionComboboxProps {
  value?: string
  onPick: (name: string) => void
  onClear: () => void
  autoFocus?: boolean
}

export const FunctionCombobox = ({ value, onPick, onClear, autoFocus }: FunctionComboboxProps) => {
  const [query, setQuery] = useState('')
  const [open, setOpen] = useState(false)
  const [highlighted, setHighlighted] = useState(0)
  const container = useRef<HTMLDivElement>(null)
  const input = useRef<HTMLInputElement>(null)

  const matches = useMemo(() => search(query), [query])
  const visible = matches.slice(0, VISIBLE_LIMIT)

  useEffect(() => {
    if (autoFocus) input.current?.focus()
  }, [autoFocus])

  useEffect(() => {
    setHighlighted(0)
  }, [query])

  // Clicking anywhere else closes the list without committing a partial query.
  useEffect(() => {
    if (!open) return
    const close = (event: MouseEvent) => {
      if (!container.current?.contains(event.target as Node)) setOpen(false)
    }
    document.addEventListener('mousedown', close)
    return () => document.removeEventListener('mousedown', close)
  }, [open])

  const commit = (entry: TransformFunction) => {
    onPick(entry.name)
    setQuery('')
    setOpen(false)
  }

  const onKeyDown = (event: React.KeyboardEvent) => {
    if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      event.preventDefault()
      if (!open) return setOpen(true)
      const step = event.key === 'ArrowDown' ? 1 : -1
      setHighlighted((current) => (current + step + visible.length) % Math.max(visible.length, 1))
      return
    }
    if (event.key === 'Enter' && open && visible[highlighted]) {
      event.preventDefault()
      commit(visible[highlighted])
      return
    }
    if (event.key === 'Escape') {
      setQuery('')
      setOpen(false)
    }
  }

  return (
    <div className="combobox" ref={container}>
      <div className="combobox-field">
        <input
          ref={input}
          type="text"
          className="mono"
          role="combobox"
          aria-expanded={open}
          aria-autocomplete="list"
          placeholder={value ?? `search ${FUNCTIONS.length} functions…`}
          value={query}
          onChange={(event) => {
            setQuery(event.target.value)
            setOpen(true)
          }}
          onFocus={() => setOpen(true)}
          onKeyDown={onKeyDown}
          spellCheck={false}
        />
        {value && (
          <button
            className="row-remove"
            title="Remove the transform"
            onClick={() => {
              onClear()
              setQuery('')
            }}
          >
            ×
          </button>
        )}
      </div>

      {open && (
        <div className="combobox-list" role="listbox">
          {visible.length === 0 && <div className="combobox-empty">No function matches “{query}”.</div>}

          {visible.map((entry, index) => (
            <button
              key={entry.name}
              role="option"
              aria-selected={index === highlighted}
              className={`combobox-option${index === highlighted ? ' active' : ''}${
                entry.name === value ? ' current' : ''
              }`}
              onMouseEnter={() => setHighlighted(index)}
              onClick={() => commit(entry)}
            >
              <div className="combobox-option-head">
                <span className="mono name">{highlight(entry.name, query)}</span>
                <span className={`chip ${isCurated(entry) ? 'violet' : 'gray'}`}>
                  {isCurated(entry) ? entry.group : 'custom'}
                </span>
              </div>
              <div className="combobox-option-body">
                {entry.signature ?? entry.description}
              </div>
            </button>
          ))}

          {matches.length > visible.length && (
            <div className="combobox-empty">
              {matches.length - visible.length} more match — keep typing to narrow.
            </div>
          )}
        </div>
      )}
    </div>
  )
}
