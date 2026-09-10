import { useEffect, useState } from 'react'

type Theme = 'light' | 'dark'

const darkQuery = (): MediaQueryList | null => {
  try {
    return typeof window !== 'undefined' && typeof window.matchMedia === 'function'
      ? window.matchMedia('(prefers-color-scheme: dark)')
      : null
  } catch {
    return null
  }
}

const readTheme = (query: MediaQueryList | null): Theme => {
  try { return query?.matches === true ? 'dark' : 'light' }
  catch { return 'light' }
}

/** OS preference only: unsupported/no-preference environments stay light.
 * Historical browser-storage choices are deliberately never read or written. */
export const useSystemTheme = (): Theme => {
  const [query] = useState(darkQuery)
  const [theme, setTheme] = useState<Theme>(() => readTheme(query))

  useEffect(() => {
    if (!query) return
    let active = true
    const update = () => { if (active) setTheme(readTheme(query)) }
    let unsubscribe: (() => void) | undefined
    // Require matching removal support; partial browser shims must not leak listeners.
    try {
      if (typeof query.addEventListener === 'function' && typeof query.removeEventListener === 'function') {
        query.addEventListener('change', update)
        unsubscribe = () => query.removeEventListener('change', update)
      }
    } catch { /* Older browsers may expose unusable modern methods. */ }
    if (!unsubscribe) {
      try {
        if (typeof query.addListener === 'function' && typeof query.removeListener === 'function') {
          query.addListener(update)
          unsubscribe = () => query.removeListener(update)
        }
      } catch { /* The initial OS preference still works without notifications. */ }
    }
    // Catch a preference change between render and listener registration.
    update()
    return () => {
      active = false
      try { unsubscribe?.() } catch { /* Broken browser shims must not break unmount. */ }
    }
  }, [query])

  return theme
}