import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import '@testing-library/jest-dom/vitest'
import { document as pipelineDocument } from '../state/factories'
import type { PipelineSummary, SaveOutcome } from '../api/client'
import { listPipelines, savePipeline } from '../api/client'
import { App } from './App'
import { isTextEditing } from './shortcuts'

vi.mock('../api/client', () => ({ listPipelines: vi.fn(), savePipeline: vi.fn() }))
vi.mock('../screens/OtherScreens', () => ({
  OverviewScreen: () => <div>Workspace overview</div>,
  ConnectionsScreen: () => <div>Connection registry</div>,
  RunsScreen: () => <div>Run history</div>,
  SettingsScreen: () => <div>Workspace settings</div>,
}))
vi.mock('../screens/LineageScreen', () => ({
  LineageScreen: ({ onOpenPipeline }: { onOpenPipeline: (name: string) => void }) =>
    <button onClick={() => onOpenPipeline('second')}>Open second pipeline</button>,
}))
// Keep the real editor/inspector/shell; isolate React Flow's geometry from jsdom.
vi.mock('../canvas/Canvas', () => ({
  Canvas: ({ document, onSelect, focusRequest }: {
    document: ReturnType<typeof pipelineDocument>
    onSelect: (name: string | null) => void
    focusRequest?: { name: string } | null
  }) => <div>
    <button onClick={() => onSelect(null)}>Pipeline details</button>
    {document.pipeline.blocks.map((block) => <button key={block.name} onClick={() => onSelect(block.name)}>Select {block.name}</button>)}
    <output data-testid="canvas-document">{JSON.stringify(document)}</output>
    <output data-testid="focused-node">{focusRequest?.name}</output>
  </div>,
}))

const summaries = (): PipelineSummary[] => ['first', 'second'].map((name) => ({
  name, path: `${name}.json`, commitSha: 'local', document: pipelineDocument({ name }),
}))

beforeEach(() => {
  // Node 26 exposes its own localStorage; supply a deterministic browser facade.
  vi.stubGlobal('localStorage', { getItem: vi.fn(() => null), setItem: vi.fn() })
  vi.stubGlobal('matchMedia', undefined)
  vi.mocked(listPipelines).mockResolvedValue({ status: 'offline', pipelines: summaries() })
  vi.mocked(savePipeline).mockResolvedValue({ kind: 'unavailable', detail: 'Offline test' })
  // jsdom lacks the native dialog methods; browser smoke tests cover the real modal.
  Object.defineProperty(HTMLDialogElement.prototype, 'showModal', { configurable: true, value: function (this: HTMLDialogElement) { this.setAttribute('open', '') } })
  Object.defineProperty(HTMLDialogElement.prototype, 'close', { configurable: true, value: function (this: HTMLDialogElement) { this.removeAttribute('open') } })
})
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.clearAllMocks(); vi.unstubAllGlobals() })

const mount = async () => {
  render(<App />)
  await screen.findByRole('combobox', { name: 'Pipeline document' })
}
const nav = (name: string) => within(screen.getByRole('navigation', { name: 'Main navigation' })).getByRole('button', { name })
const description = () => screen.getByRole('textbox', { name: 'Pipeline description' })
const edit = (value: string) => fireEvent.change(description(), { target: { value } })
const currentDocument = () => JSON.parse(screen.getByTestId('canvas-document').textContent!)

describe('workbench navigation and document safety', () => {
  it('has skip navigation, active screen semantics, and an honest offline notice', async () => {
    await mount()
    expect(screen.getByRole('link', { name: 'Skip to main content' })).toHaveAttribute('href', '#main-content')
    expect(nav('Pipelines')).toHaveAttribute('aria-current', 'page')
    expect(screen.getByText(/Bundled examples \/ local drafts/)).toBeVisible()
  })

  it('keeps unsaved edits and undo history across sidebar and palette navigation', async () => {
    await mount()
    edit('keep this draft')
    fireEvent.click(nav('Overview'))
    expect(screen.queryByRole('combobox', { name: 'Pipeline document' })).not.toBeInTheDocument()
    fireEvent.keyDown(window, { key: 'k', ctrlKey: true })
    fireEvent.change(screen.getByRole('combobox', { name: 'Search screens' }), { target: { value: 'pipelines' } })
    fireEvent.keyDown(screen.getByRole('combobox', { name: 'Search screens' }), { key: 'Enter' })
    expect(description()).toHaveValue('keep this draft')
    fireEvent.click(screen.getByRole('button', { name: 'Undo' }))
    expect(description()).not.toHaveValue('keep this draft')
    expect(screen.getByRole('button', { name: 'Redo' })).toBeEnabled()
  })

  it('guards switching documents and starting a new draft; confirmed load resets history', async () => {
    await mount()
    const confirm = vi.spyOn(window, 'confirm').mockReturnValue(false)
    edit('do not lose')
    fireEvent.change(screen.getByRole('combobox', { name: 'Pipeline document' }), { target: { value: 'second.json' } })
    expect(description()).toHaveValue('do not lose')
    fireEvent.click(screen.getByRole('button', { name: 'New' }))
    expect(confirm).toHaveBeenCalledTimes(2)
    confirm.mockReturnValue(true)
    fireEvent.change(screen.getByRole('combobox', { name: 'Pipeline document' }), { target: { value: 'second.json' } })
    expect(currentDocument().pipeline.name).toBe('second')
    expect(screen.getByRole('button', { name: 'Undo' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Redo' })).toBeDisabled()
  })

  it('guards lineage arrivals and allows a repeated arrival after cancellation', async () => {
    await mount()
    const confirm = vi.spyOn(window, 'confirm').mockReturnValue(false)
    edit('kept from lineage')
    fireEvent.click(nav('Lineage'))
    fireEvent.click(screen.getByRole('button', { name: 'Open second pipeline' }))
    expect(description()).toHaveValue('kept from lineage')
    confirm.mockReturnValue(true)
    fireEvent.click(nav('Lineage'))
    fireEvent.click(screen.getByRole('button', { name: 'Open second pipeline' }))
    expect(currentDocument().pipeline.name).toBe('second')
  })

  it('keeps the open document if a refreshed listing no longer contains it', async () => {
    await mount()
    edit('survives refresh')
    vi.mocked(listPipelines).mockResolvedValue({ status: 'live', pipelines: [summaries()[1]] })
    fireEvent.click(screen.getByRole('button', { name: 'Refresh' }))
    await waitFor(() => expect(screen.getByText('live', { selector: '.sidebar-foot .chip' })).toBeVisible())
    expect(description()).toHaveValue('survives refresh')
    expect(screen.getByRole('combobox', { name: 'Pipeline document' })).toHaveValue('first.json')
  })

  it('guards tab close even while the editor is hidden', async () => {
    await mount()
    edit('dirty')
    fireEvent.click(nav('Overview'))
    const event = new Event('beforeunload', { cancelable: true })
    window.dispatchEvent(event)
    expect(event.defaultPrevented).toBe(true)
    fireEvent.click(nav('Pipelines'))
    fireEvent.click(screen.getByRole('button', { name: 'Undo' }))
    const cleanEvent = new Event('beforeunload', { cancelable: true })
    window.dispatchEvent(cleanEvent)
    expect(cleanEvent.defaultPrevented).toBe(false)
  })

  it('does not let hidden editor shortcuts change the pipeline', async () => {
    await mount()
    edit('keep')
    fireEvent.click(nav('Overview'))
    fireEvent.keyDown(window, { key: 'z', ctrlKey: true })
    fireEvent.click(nav('Pipelines'))
    expect(description()).toHaveValue('keep')
  })

  it('supports document undo/redo but respects native text undo', async () => {
    await mount()
    edit('first edit')
    const native = new KeyboardEvent('keydown', { key: 'z', metaKey: true, bubbles: true, cancelable: true })
    description().dispatchEvent(native)
    expect(native.defaultPrevented).toBe(false)
    expect(description()).toHaveValue('first edit')
    fireEvent.keyDown(window, { key: 'z', metaKey: true })
    expect(description()).not.toHaveValue('first edit')
    fireEvent.keyDown(window, { key: 'z', ctrlKey: true, shiftKey: true })
    expect(description()).toHaveValue('first edit')
  })

  it('routes real schema errors to the owning block and opens the inspector', async () => {
    await mount()
    fireEvent.click(screen.getByRole('button', { name: 'Select df_a' }))
    fireEvent.click(screen.getByRole('button', { name: 'Inspector' }))
    // An invalid source path is supplied by an actual reducer edit, not a mock problem.
    fireEvent.click(screen.getByRole('button', { name: 'Inspector' }))
    const sourcePath = screen.getByDisplayValue('customers')
    fireEvent.change(sourcePath, { target: { value: '' } })
    fireEvent.click(screen.getByRole('button', { name: /problem/ }))
    const problem = within(screen.getByRole('region', { name: 'Validation problems' })).getAllByRole('button')[0]
    fireEvent.click(problem)
    expect(screen.getByTestId('focused-node')).toHaveTextContent('df_a')
    expect(screen.getByRole('region', { name: 'Pipeline inspector' })).toBeVisible()
    expect(screen.getByRole('textbox', { name: 'Dataframe name' })).toHaveValue('df_a')
  })

  it('keeps edits made during a save and uses the returned commit for the next save', async () => {
    await mount()
    let resolve!: (outcome: SaveOutcome) => void
    vi.mocked(savePipeline).mockReturnValueOnce(new Promise((done) => { resolve = done }))
    edit('sent')
    fireEvent.click(screen.getByRole('button', { name: 'Save' }))
    edit('newer edit')
    await act(async () => resolve({ kind: 'saved', path: 'first.json', commitSha: 'next-sha' }))
    expect(description()).toHaveValue('newer edit')
    expect(screen.getByText('unsaved', { exact: true })).toBeVisible()
    fireEvent.click(screen.getByRole('button', { name: 'Save' }))
    expect(savePipeline).toHaveBeenLastCalledWith('first.json', expect.objectContaining({ pipeline: expect.objectContaining({ description: 'newer edit' }) }), 'next-sha')
  })
})

describe('command palette and theme resilience', () => {
  it('searches, wraps keyboard selection, and restores focus on Escape', async () => {
    await mount()
    const trigger = screen.getByRole('button', { name: /Search screens/ })
    trigger.focus()
    fireEvent.click(trigger)
    const input = screen.getByRole('combobox', { name: 'Search screens' })
    expect(input).toHaveFocus()
    fireEvent.keyDown(input, { key: 'ArrowUp' })
    expect(input).toHaveAttribute('aria-activedescendant', 'command-settings')
    fireEvent.change(input, { target: { value: 'registry' } })
    expect(within(screen.getByRole('dialog')).getAllByRole('option')).toHaveLength(1)
    expect(within(screen.getByRole('dialog')).getByRole('option')).toHaveTextContent('Connections')
    fireEvent.keyDown(input, { key: 'Escape' })
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(trigger).toHaveFocus()
    expect(savePipeline).not.toHaveBeenCalled()
  })

  it('announces no results and traps Tab in both directions', async () => {
    await mount()
    fireEvent.keyDown(window, { key: 'k', metaKey: true })
    const input = screen.getByRole('combobox', { name: 'Search screens' })
    fireEvent.change(input, { target: { value: 'delete everything' } })
    expect(screen.getByText(/No screens match/)).toHaveAttribute('role', 'status')
    fireEvent.keyDown(input, { key: 'Enter' })
    expect(screen.getByRole('dialog')).toBeVisible()
    fireEvent.keyDown(input, { key: 'Tab' })
    expect(screen.getByRole('button', { name: 'Close navigation' })).toHaveFocus()
    fireEvent.keyDown(document.activeElement!, { key: 'Tab', shiftKey: true })
    expect(input).toHaveFocus()
  })

  it('does not let the palette perform pipeline undo', async () => {
    await mount()
    edit('protected')
    fireEvent.keyDown(window, { key: 'k', ctrlKey: true })
    fireEvent.keyDown(screen.getByRole('button', { name: 'Close navigation' }), { key: 'z', ctrlKey: true })
    fireEvent.click(screen.getByRole('button', { name: 'Close navigation' }))
    expect(description()).toHaveValue('protected')
  })

  it('never accesses theme storage, even when reads and writes would throw', async () => {
    vi.mocked(window.localStorage.getItem).mockImplementation(() => { throw new Error('blocked') })
    const write = vi.mocked(window.localStorage.setItem).mockImplementation(() => { throw new Error('blocked') })
    await mount()
    expect(document.documentElement.dataset.theme).toBe('light')
    expect(screen.getByText('System theme: light')).toBeVisible()
    expect(screen.queryByRole('button', { name: /theme/i })).not.toBeInTheDocument()
    edit('not persisted')
    expect(window.localStorage.getItem).not.toHaveBeenCalled()
    expect(write).not.toHaveBeenCalled()
  })

  it.each(['dark', 'light', 'unexpected'])('ignores the old saved theme %s', async (saved) => {
    vi.mocked(window.localStorage.getItem).mockReturnValue(saved)
    await mount()
    expect(document.documentElement.dataset.theme).toBe('light')
    expect(window.localStorage.getItem).not.toHaveBeenCalled()
    expect(window.localStorage.setItem).not.toHaveBeenCalled()
  })

  it('applies system changes to the shell without a manual toggle or storage writes', async () => {
    const query = new EventTarget()
    Object.assign(query, { matches: true })
    vi.stubGlobal('matchMedia', vi.fn(() => query))
    await mount()
    expect(document.documentElement.dataset.theme).toBe('dark')
    expect(screen.getByText('System theme: dark')).toBeVisible()
    act(() => {
      Object.assign(query, { matches: false })
      query.dispatchEvent(new Event('change'))
    })
    expect(document.documentElement.dataset.theme).toBe('light')
    expect(screen.getByText('System theme: light')).toBeVisible()
    expect(window.localStorage.setItem).not.toHaveBeenCalled()
  })
})

describe('native undo targets', () => {
  it.each(['input', 'textarea', 'select'])('recognizes %s', (tag) => expect(isTextEditing(document.createElement(tag))).toBe(true))
  it('recognizes descendants of rich text editors', () => {
    const parent = document.createElement('div')
    parent.contentEditable = 'true'
    parent.setAttribute('contenteditable', 'true')
    const child = parent.appendChild(document.createElement('span'))
    expect(isTextEditing(child)).toBe(true)
    expect(isTextEditing(document.createElement('button'))).toBe(false)
  })
})