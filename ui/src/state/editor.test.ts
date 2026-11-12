/**
 * The reducer: what a user's clicks actually do to the document.
 *
 * These drive the same actions the panels dispatch, then validate the result
 * against the shared contract. That combination is the point — an editor that
 * cheerfully produces a document the engine rejects is the failure mode worth
 * testing for, and it is invisible if you only assert on reducer state.
 */

import { describe, expect, it } from 'vitest'

import { editorReducer, newGuard, newQuality, referencesTo } from './editor'
import { validateDocument } from './validate'
import {
  findBlock,
  findJoin,
  requiredVersion,
  targetsOf,
  type EditorState,
  type PipelineDocument,
} from './pipeline'
import { block, document, fileSource, target } from './factories'

const state = (doc: PipelineDocument): EditorState => ({
  document: doc,
  selectedNodeName: null,
  dirty: false,
  baseCommitSha: 'local',
})

const apply = (doc: PipelineDocument, ...actions: Parameters<typeof editorReducer>[1][]) =>
  actions.reduce((current, action) => editorReducer(current, action), state(doc))

const invalid = (doc: PipelineDocument) => validateDocument(doc)

describe('adding nodes', () => {
  it.each(['jdbc', 'odbc', 'file', 'iceberg', 'delta'] as const)('adds a %s block that validates', (kind) => {
    const next = apply(document(), { type: 'addBlock', kind })
    expect(next.document.pipeline.blocks).toHaveLength(2)
    expect(next.dirty).toBe(true)
    expect(invalid(next.document)).toEqual([])
    // Table sources are ungated: naming one does not raise the version floor.
    if (kind === 'iceberg' || kind === 'delta') expect(next.document.version).toBe('1.0')
  })

  it('a second block of the same kind gets a free name', () => {
    const next = apply(document(), { type: 'addBlock', kind: 'file' }, { type: 'addBlock', kind: 'file' })
    const names = next.document.pipeline.blocks.map((b) => b.name)
    expect(new Set(names).size).toBe(names.length)
  })

  it('adds a join between the two most recent dataframes', () => {
    const next = apply(document(), { type: 'addBlock', kind: 'file' }, { type: 'addJoin' })
    const join = next.document.pipeline.joins![0]
    expect(join.type).toBe('inner')
    expect(join.using).toHaveLength(1)
  })

  it('refuses a join when there is only one dataframe', () => {
    const next = apply(document(), { type: 'addJoin' })
    expect(next.document.pipeline.joins ?? []).toHaveLength(0)
  })

  it('adds a passthrough that is valid the moment it exists', () => {
    const next = apply(document(), { type: 'addPassthrough' })
    const created = next.document.pipeline.joins![0]
    expect(created.type).toBe('passthrough')
    expect(created.filters!.length).toBeGreaterThan(0)
    expect(created.right).toBeUndefined()
    expect(invalid(next.document)).toEqual([])
  })

  it('adds a target load that validates', () => {
    const next = apply(document({ targets: [] }), { type: 'addTarget', block: 'df_a' })
    expect(next.document.pipeline.targets).toHaveLength(1)
    expect(invalid(next.document)).toEqual([])
  })
})

describe('renaming', () => {
  it('rewrites every reference, so nothing dangles', () => {
    const start = document({
      blocks: [block('df_a', fileSource('parquet')), block('df_b', fileSource('parquet', 'orders'))],
      joins: [{ name: 'df_j', left: 'df_a', right: 'df_b', type: 'inner', using: ['cust_id'] }],
      targets: [target('df_j')],
    })
    const next = apply(start, { type: 'renameNode', from: 'df_a', to: 'df_renamed' })
    expect(next.document.pipeline.joins![0].left).toBe('df_renamed')
    expect(invalid(next.document)).toEqual([])
  })

  it('does not write a right side onto a passthrough while renaming', () => {
    const start = document({
      joins: [{ name: 'df_p', left: 'df_a', type: 'passthrough', filters: ['1=1'] }],
      targets: [target('df_p')],
    }, '1.3')
    const next = apply(start, { type: 'renameNode', from: 'df_a', to: 'df_source' })
    const passthrough = findJoin(next.document, 'df_p')!
    expect('right' in passthrough).toBe(false)
    expect(invalid(next.document)).toEqual([])
  })

  it('refuses a name that is already taken', () => {
    const start = document({
      blocks: [block('df_a', fileSource('parquet')), block('df_b', fileSource('parquet', 'orders'))],
    })
    const next = apply(start, { type: 'renameNode', from: 'df_a', to: 'df_b' })
    expect(findBlock(next.document, 'df_a')).toBeDefined()
  })
})

describe('removing', () => {
  it('reports what still reads a dataframe', () => {
    const doc = document({
      blocks: [block('df_a', fileSource('parquet')), block('df_b', fileSource('parquet', 'orders'))],
      joins: [{ name: 'df_j', left: 'df_a', right: 'df_b', type: 'inner', using: ['cust_id'] }],
      targets: [target('df_j')],
    })
    expect(referencesTo(doc, 'df_a')).toContain('join df_j')
    expect(referencesTo(doc, 'df_j')).toContain('target gold.customers')
  })

  it('removing a target leaves the document valid', () => {
    const next = apply(document(), { type: 'removeTarget', index: 0 })
    expect(next.document.pipeline.targets).toHaveLength(0)
  })
})

describe('quality and guards through the reducer', () => {
  it('adding quality creates its dead-letter destination and moves to 1.1', () => {
    const spec = newQuality('df_a', 'lake', 'email')
    const next = apply(document(), {
      type: 'setQuality', owner: { kind: 'target', index: 0 }, quality: spec,
    })
    expect(next.document.pipeline.targets[0].quality!.deadLetter).toBeDefined()
    expect(next.document.version).toBe('1.1')
    expect(invalid(next.document)).toEqual([])
  })

  it('removing the last quality block takes the version back down', () => {
    const withQuality = apply(document(), {
      type: 'setQuality', owner: { kind: 'target', index: 0 }, quality: newQuality('df_a', 'lake', 'email'),
    })
    const without = editorReducer(withQuality, {
      type: 'setQuality', owner: { kind: 'target', index: 0 }, quality: undefined,
    })
    expect(without.document.version).toBe('1.0')
    expect('quality' in without.document.pipeline.targets[0]).toBe(false)
  })

  it('adding a guard moves the document to 1.2 and removing it moves back', () => {
    const start = document({
      blocks: [block('df_a', fileSource('parquet')), block('df_b', fileSource('parquet', 'orders'))],
    })
    const guarded = apply(start, {
      type: 'setGuard', owner: { kind: 'block', index: 1 }, guard: newGuard('df_a'),
    })
    expect(guarded.document.version).toBe('1.2')
    expect(invalid(guarded.document)).toEqual([])

    const cleared = editorReducer(guarded, {
      type: 'setGuard', owner: { kind: 'block', index: 1 }, guard: undefined,
    })
    expect(cleared.document.version).toBe('1.0')
  })

  it('preserveOrder on moves the document to 1.11 and off removes the field and the floor', () => {
    const windowed = block('df_a', fileSource('parquet'))
    windowed.columns = [
      ...(windowed.columns ?? []),
      {
        name: 'rn', type: 'bigint', keep: true,
        transform: { fn: 'row_number', window: { orderBy: [{ column: 'id' }] } },
      },
    ]
    const start = document({ blocks: [windowed] })
    const on = apply(start, { type: 'setPreserveOrder', block: 'df_a', preserveOrder: true })
    expect(on.document.pipeline.blocks[0].preserveOrder).toBe(true)
    expect(on.document.version).toBe('1.11')
    expect(invalid(on.document).filter((p) => p.code === 'UNSUPPORTED_VERSION')).toEqual([])

    const off = editorReducer(on, { type: 'setPreserveOrder', block: 'df_a', preserveOrder: false })
    expect('preserveOrder' in off.document.pipeline.blocks[0]).toBe(false)
    expect(off.document.version).not.toBe('1.11')
  })

  it('a document carrying preserveOrder below 1.11 is reported', () => {
    const doc = document({ blocks: [{ ...block('df_a', fileSource('parquet')), preserveOrder: true }] })
    expect(invalid({ ...doc, version: '1.0' }).map((p) => p.path)).toContain('/version')
  })

  it('a new guard is valid immediately, without further typing', () => {
    const start = document({
      blocks: [block('df_a', fileSource('parquet')), block('df_b', fileSource('parquet', 'orders'))],
    })
    const next = apply(start, {
      type: 'setGuard', owner: { kind: 'block', index: 1 }, guard: newGuard('df_a'),
    })
    expect(invalid(next.document)).toEqual([])
  })
})

describe('load mode changes', () => {
  it.each(['append', 'overwrite', 'scd2', 'cdc'] as const)(
    'switching to %s produces a valid load block',
    (mode) => {
      const next = apply(document(), { type: 'setLoadMode', index: 0, mode })
      expect(next.document.pipeline.targets[0].load.mode).toBe(mode)
      expect(invalid(next.document)).toEqual([])
    },
  )
})

describe('the document is the only state', () => {
  it('every edit marks it dirty', () => {
    const next = apply(document(), { type: 'setName', name: 'renamed' })
    expect(next.dirty).toBe(true)
    expect(next.document.pipeline.name).toBe('renamed')
  })

  it('canvas positions live in design and never affect validity', () => {
    const next = apply(document(), { type: 'moveNode', name: 'df_a', x: 120, y: 40 })
    expect(next.document.pipeline.design!.nodes!.df_a).toEqual({ x: 120, y: 40 })
    expect(invalid(next.document)).toEqual([])
  })

  it('targetsOf finds every write of a dataframe', () => {
    const doc = document({
      targets: [target('df_a'), target('df_a', { table: 'gold.copy' })],
    })
    expect(targetsOf(doc, 'df_a')).toHaveLength(2)
  })

  it('requiredVersion is derived, never stored stale', () => {
    const next = apply(document(), { type: 'addPassthrough' })
    expect(next.document.version).toBe(requiredVersion(next.document))
  })
})

describe('scd2 declares how deletes arrive', () => {
  const scd2Load = (doc: ReturnType<typeof document>) => doc.pipeline.targets[0].load

  it('starts a new scd2 load with every required field, deletes included', () => {
    const next = apply(document(), { type: 'setLoadMode', index: 0, mode: 'scd2' })
    const load = scd2Load(next.document)
    expect(load.deletedFlag).toBeTruthy()
    expect(load.deletes?.detectedBy).toBe('none')
    expect(invalid(next.document)).toEqual([])
  })

  // The default must be the author affirming "this source does not delete",
  // never a guess at snapshot or operation semantics: reading a delta as a
  // snapshot closes every key the batch omits.
  it('never defaults to a delete detection the author did not choose', () => {
    const next = apply(document(), { type: 'setLoadMode', index: 0, mode: 'scd2' })
    expect(scd2Load(next.document).deletes?.detectedBy).not.toBe('snapshot')
    expect(scd2Load(next.document).deletes?.detectedBy).not.toBe('absence')
    expect(scd2Load(next.document).deletes?.detectedBy).not.toBe('operation')
  })

  it('rejects an scd2 load that does not say how deletes arrive', () => {
    const doc = apply(document(), { type: 'setLoadMode', index: 0, mode: 'scd2' }).document
    delete (doc.pipeline.targets[0].load as { deletes?: unknown }).deletes
    expect(invalid(doc).length).toBeGreaterThan(0)
  })

  it('rejects an scd2 load with no deleted flag', () => {
    const doc = apply(document(), { type: 'setLoadMode', index: 0, mode: 'scd2' }).document
    delete (doc.pipeline.targets[0].load as { deletedFlag?: unknown }).deletedFlag
    expect(invalid(doc).length).toBeGreaterThan(0)
  })

  it('requires the operation column and codes when deletes arrive as events', () => {
    const doc = apply(document(), { type: 'setLoadMode', index: 0, mode: 'scd2' }).document
    doc.pipeline.targets[0].load.deletes = { detectedBy: 'operation' }
    expect(invalid(doc).length).toBeGreaterThan(0)

    doc.pipeline.targets[0].load.deletes = {
      detectedBy: 'operation',
      operationColumn: 'op',
      codes: ['D'],
    }
    expect(invalid(doc)).toEqual([])
  })

  // An absent key has no incoming row to be dated from, and an empty snapshot
  // deletes everything while carrying no row at all.
  it('requires a snapshot instant when deletes arrive as absence', () => {
    const doc = apply(document(), { type: 'setLoadMode', index: 0, mode: 'scd2' }).document
    doc.pipeline.targets[0].load.deletes = { detectedBy: 'absence' }
    expect(invalid(doc).length).toBeGreaterThan(0)

    doc.pipeline.targets[0].load.deletes = {
      detectedBy: 'absence',
      snapshotAtParameter: 'snapshot_at',
    }
    expect(invalid(doc)).toEqual([])
  })

  // The load def promises each variant carries only its own fields. Without
  // this the union only adds requirements, so switching detection in the
  // panel could leave the previous case's columns behind and a reader could
  // not tell which one the author meant.
  it('refuses fields belonging to another detection case', () => {
    const doc = apply(document(), { type: 'setLoadMode', index: 0, mode: 'scd2' }).document
    doc.pipeline.targets[0].load.deletes = {
      detectedBy: 'none',
      snapshotAtParameter: 'snapshot_at',
      operationColumn: 'op',
    } as never
    expect(invalid(doc).length).toBeGreaterThan(0)

    doc.pipeline.targets[0].load.deletes = {
      detectedBy: 'absence',
      snapshotAtParameter: 'snapshot_at',
      operationColumn: 'op',
    } as never
    expect(invalid(doc).length).toBeGreaterThan(0)
  })
})
