import { describe, expect, it } from 'vitest'
import { createHistory, historyReducer, HISTORY_LIMIT, serialize, type EditorAction } from './editor'
import { document } from './factories'
import { problemNode, validateDocument } from './validate'

describe('bounded document history', () => {
  it.each<EditorAction>([
    { type: 'setName', name: 'renamed' },
    { type: 'setDescription', description: 'A useful description' },
    { type: 'addBlock', kind: 'file' },
    { type: 'addPassthrough' },
    { type: 'renameNode', from: 'df_a', to: 'df_renamed' },
    { type: 'addColumn', block: 'df_a' },
    { type: 'setCache', block: 'df_a', cache: true },
    { type: 'removeTarget', index: 0 },
    { type: 'moveNode', name: 'df_a', x: 100, y: 200 },
  ])('round-trips $type without mutating the baseline', (action) => {
    const initial = createHistory(document(), 'sha-a')
    const before = serialize(initial.present.document)
    const edited = historyReducer(initial, action)
    expect(edited.present.dirty).toBe(true)
    const undone = historyReducer(edited, { type: 'undo' })
    expect(serialize(undone.present.document)).toBe(before)
    expect(undone.present.dirty).toBe(false)
    const redone = historyReducer(undone, { type: 'redo' })
    expect(redone.present.document).toEqual(edited.present.document)
    expect(redone.present.dirty).toBe(true)
    expect(redone.present.baseCommitSha).toBe('sha-a')
    expect(serialize(initial.present.document)).toBe(before)
  })

  it('ignores selection and semantic no-ops, including while redo is available', () => {
    const initial = createHistory(document())
    const edited = historyReducer(initial, { type: 'setDescription', description: 'changed' })
    const undone = historyReducer(edited, { type: 'undo' })
    const selected = historyReducer(undone, { type: 'select', name: 'df_a' })
    const noop = historyReducer(selected, { type: 'setName', name: selected.present.document.pipeline.name })
    expect(noop.past).toHaveLength(0)
    expect(noop.future).toHaveLength(1)
    expect(noop.present.dirty).toBe(false)
    expect(historyReducer(noop, { type: 'redo' }).present.selectedNodeName).toBe('df_a')
  })

  it('invalidates redo on a new edit', () => {
    let state = createHistory(document())
    state = historyReducer(state, { type: 'setName', name: 'one' })
    state = historyReducer(state, { type: 'undo' })
    state = historyReducer(state, { type: 'setDescription', description: 'another branch' })
    expect(state.future).toEqual([])
    expect(historyReducer(state, { type: 'redo' })).toBe(state)
  })

  it('retains at most 50 documents and only 48 undo steps', () => {
    let state = createHistory(document())
    for (let i = 0; i < 100; i++) state = historyReducer(state, { type: 'setName', name: `pipeline_${i}` })
    expect(state.past).toHaveLength(HISTORY_LIMIT)
    for (let i = 0; i < 60; i++) {
      state = historyReducer(state, { type: 'undo' })
      expect(state.past.length + state.future.length + 2).toBeLessThanOrEqual(50)
    }
    expect(state.present.document.pipeline.name).toBe('pipeline_51')
    expect(state.future).toHaveLength(HISTORY_LIMIT)
  })

  it('loading another document clears both histories, selection, and dirty state', () => {
    let state = createHistory(document())
    state = historyReducer(state, { type: 'addBlock', kind: 'file' })
    state = historyReducer(state, { type: 'undo' })
    state = historyReducer(state, { type: 'load', document: document({ name: 'different' }), commitSha: 'sha-b' })
    expect(state.past).toEqual([])
    expect(state.future).toEqual([])
    expect(state.present).toMatchObject({ selectedNodeName: null, dirty: false, baseCommitSha: 'sha-b' })
    expect(historyReducer(state, { type: 'undo' })).toBe(state)
  })

  it('does not restore a stale selected node when undo removes it', () => {
    const state = historyReducer(createHistory(document()), { type: 'addBlock', kind: 'file' })
    expect(state.present.selectedNodeName).toBe('df_file')
    expect(historyReducer(state, { type: 'undo' }).present.selectedNodeName).toBeNull()
  })

  it('acknowledges exactly the saved snapshot without dropping in-flight edits', () => {
    let state = historyReducer(createHistory(document()), { type: 'setDescription', description: 'sent' })
    const sent = state.present.document
    state = historyReducer(state, { type: 'setDescription', description: 'newer' })
    state = historyReducer(state, { type: 'saved', document: sent, commitSha: 'sha-new' })
    expect(state.present.document.pipeline.description).toBe('newer')
    expect(state.present.dirty).toBe(true)
    state = historyReducer(state, { type: 'undo' })
    expect(state.present.dirty).toBe(false)
    expect(state.present.baseCommitSha).toBe('sha-new')
    expect(JSON.parse(serialize(state.present.document))).not.toHaveProperty('past')
  })
})

describe('validation pointer navigation', () => {
  const doc = document({ joins: [{ name: 'df_join', left: 'df_a', type: 'passthrough', filters: ['true'] }] }, '1.3')
  it.each([
    ['/pipeline/blocks/0/columns/0/name', 'df_a'],
    ['/pipeline/joins/0/left', 'df_join'],
    ['/pipeline/targets/0/load', 'df_a'],
    ['/pipeline/name', null],
    ['/pipeline/blocks/100/name', null],
    ['/pipeline/blocks/0bad', null],
  ])('resolves %s to %s', (path, expected) => expect(problemNode(doc, path)).toBe(expected))

  it('resolves actual validator errors rather than guessing message text', () => {
    const invalid = document()
    invalid.pipeline.blocks[0].name = 'INVALID'
    const problems = validateDocument(invalid)
    const problem = problems.find((item) => item.path === '/pipeline/blocks/0/name')!
    expect(problem).toBeTruthy()
    expect(problemNode(invalid, problem.path)).toBe('INVALID')
  })

  it('falls back to pipeline details for a missing target dataframe', () => {
    const invalid = document()
    invalid.pipeline.targets[0].block = 'missing'
    expect(problemNode(invalid, '/pipeline/targets/0/block')).toBeNull()
  })
})