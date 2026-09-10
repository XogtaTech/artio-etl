import { StrictMode } from 'react'
import { act, cleanup, render, renderHook, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import '@testing-library/jest-dom/vitest'
import { SettingsScreen } from '../screens/OtherScreens'
import { useSystemTheme } from './useSystemTheme'

const media = (matches: boolean, legacy = false) => {
  const listeners = new Set<() => void>()
  const add = vi.fn((listener: () => void) => { listeners.add(listener) })
  const remove = vi.fn((listener: () => void) => { listeners.delete(listener) })
  const query = {
    matches,
    ...(legacy ? { addListener: add, removeListener: remove } : {
      addEventListener: vi.fn((_event: string, listener: () => void) => add(listener)),
      removeEventListener: vi.fn((_event: string, listener: () => void) => remove(listener)),
    }),
  }
  vi.stubGlobal('matchMedia', vi.fn(() => query))
  return {
    query, add, remove, listeners,
    change: (dark: boolean) => act(() => {
      query.matches = dark
      listeners.forEach((listener) => listener())
    }),
  }
}

beforeEach(() => {
  vi.stubGlobal('localStorage', { getItem: vi.fn(() => 'dark'), setItem: vi.fn() })
  vi.stubGlobal('matchMedia', undefined)
})
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.unstubAllGlobals() })

describe('system-only theme', () => {
  it.each([true, false])('uses the OS dark match %s immediately', (dark) => {
    media(dark)
    const { result } = renderHook(useSystemTheme)
    expect(result.current).toBe(dark ? 'dark' : 'light')
    expect(window.matchMedia).toHaveBeenCalledWith('(prefers-color-scheme: dark)')
    expect(window.localStorage.getItem).not.toHaveBeenCalled()
    expect(window.localStorage.setItem).not.toHaveBeenCalled()
  })

  it.each([false, true])('reacts both ways and removes the exact listener (legacy: %s)', (legacy) => {
    const mock = media(false, legacy)
    const { result, unmount } = renderHook(useSystemTheme)
    mock.change(true)
    expect(result.current).toBe('dark')
    mock.change(false)
    expect(result.current).toBe('light')
    expect(mock.listeners.size).toBe(1)
    const listener = mock.add.mock.calls[0][0]
    unmount()
    expect(mock.remove).toHaveBeenCalledTimes(1)
    expect(mock.remove).toHaveBeenCalledWith(listener)
    expect(mock.listeners.size).toBe(0)
  })

  it('does not leak subscriptions during StrictMode effect replay', () => {
    const mock = media(true)
    const { unmount } = renderHook(useSystemTheme, { wrapper: ({ children }) => <StrictMode>{children}</StrictMode> })
    expect(mock.listeners.size).toBe(1)
    unmount()
    expect(mock.listeners.size).toBe(0)
    expect(mock.add.mock.calls.length).toBe(mock.remove.mock.calls.length)
  })

  it.each([
    ['missing matchMedia', undefined],
    ['non-function matchMedia', {}],
    ['throwing matchMedia', () => { throw new Error('blocked') }],
    ['missing query result', () => null],
    ['no preference or unsupported media query', () => ({ matches: false })],
    ['missing matches', () => ({})],
    ['throwing matches', () => ({ get matches() { throw new Error('blocked') } })],
  ])('defaults to light with %s', (_name, matchMedia) => {
    vi.stubGlobal('matchMedia', matchMedia)
    const { result, unmount } = renderHook(useSystemTheme)
    expect(result.current).toBe('light')
    expect(() => unmount()).not.toThrow()
  })

  it('retains the initial preference when listener APIs are absent or incomplete', () => {
    const add = vi.fn()
    vi.stubGlobal('matchMedia', () => ({ matches: true, addEventListener: add, addListener: add }))
    const { result, unmount } = renderHook(useSystemTheme)
    expect(result.current).toBe('dark')
    expect(add).not.toHaveBeenCalled()
    expect(() => unmount()).not.toThrow()
  })

  it('falls back to legacy listeners when modern registration throws', () => {
    const mock = media(false, true)
    Object.assign(mock.query, {
      addEventListener: () => { throw new Error('not supported') },
      removeEventListener: vi.fn(),
    })
    const { result, unmount } = renderHook(useSystemTheme)
    mock.change(true)
    expect(result.current).toBe('dark')
    unmount()
    expect(mock.listeners.size).toBe(0)
  })

  it('survives both listener registration APIs throwing', () => {
    const fail = () => { throw new Error('blocked') }
    vi.stubGlobal('matchMedia', () => ({
      matches: true, addEventListener: fail, removeEventListener: fail,
      addListener: fail, removeListener: fail,
    }))
    const { result, unmount } = renderHook(useSystemTheme)
    expect(result.current).toBe('dark')
    expect(() => unmount()).not.toThrow()
  })

  it.each([false, true])('guards throwing cleanup (legacy: %s)', (legacy) => {
    const mock = media(true, legacy)
    mock.remove.mockImplementation(() => { throw new Error('blocked') })
    const { unmount } = renderHook(useSystemTheme)
    expect(() => unmount()).not.toThrow()
    expect(() => mock.change(false)).not.toThrow()
  })

  it('synchronizes changes between the initial read and subscription', () => {
    const mock = media(false)
    mock.add.mockImplementation((listener) => {
      mock.query.matches = true
      mock.listeners.add(listener)
    })
    const { result } = renderHook(useSystemTheme)
    expect(result.current).toBe('dark')
  })

  it.each(['dark', 'light'])('ignores a saved %s theme even when it conflicts with the OS', (saved) => {
    vi.mocked(window.localStorage.getItem).mockReturnValue(saved)
    media(saved === 'light')
    const { result } = renderHook(useSystemTheme)
    expect(result.current).toBe(saved === 'light' ? 'dark' : 'light')
    expect(window.localStorage.getItem).not.toHaveBeenCalled()
    expect(window.localStorage.setItem).not.toHaveBeenCalled()
  })
})

describe('Settings appearance', () => {
  it('explains OS control and displays a reactive noninteractive indicator', () => {
    const mock = media(false)
    const Settings = () => <SettingsScreen theme={useSystemTheme()} apiStatus="offline" />
    render(<Settings />)
    expect(screen.getByText(/Your operating system controls the theme/)).toBeVisible()
    expect(screen.getByText(/light is the default/)).toBeVisible()
    expect(screen.getByText('System theme: light')).toBeVisible()
    expect(screen.queryByRole('button', { name: /theme|switch to/i })).not.toBeInTheDocument()
    mock.change(true)
    expect(screen.getByText('System theme: dark')).toBeVisible()
  })
})