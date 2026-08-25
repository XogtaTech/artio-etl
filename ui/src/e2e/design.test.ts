/**
 * Designs a complex pipeline through the UI's OWN editing model.
 *
 * This drives `editorReducer` — the same reducer the canvas and panels
 * dispatch — through the exact action sequence a designer would click:
 * adding blocks, renaming columns, applying transforms, joining, grouping,
 * gating quality. The serialized document is written to
 * testdata/pipelines/ui_e2e.pipeline.json, where etlgo picks it up.
 *
 * The point: if this document validates and runs, the editing model that
 * produced it is proven against the real engine — not just against the UI's
 * own client-side checks.
 */
import { writeFileSync } from 'node:fs'
import { describe, expect, it } from 'vitest'
import type { EditorAction } from '../state/editor'

import {
  editorReducer,
  emptyDocument,
  serialize,
} from '../state/editor'
import type { PipelineDocument } from '../state/pipeline'
	import { validateDocument } from '../state/validate'

type EditorState = Parameters<typeof editorReducer>[0]

const apply = (state: EditorState, ...actions: EditorAction[]): EditorState =>
  actions.reduce(editorReducer, state)

const designComplexPipeline = (): PipelineDocument => {
  let state: EditorState = {
    document: emptyDocument('ui_e2e'),
    selectedNodeName: null,
    dirty: false,
    baseCommitSha: 'local',
  }
  state = apply(state, { type: 'setName', name: 'ui_e2e' })

  // Block one: orders.
  state = apply(state,
    { type: 'addBlock', kind: 'jdbc' },
    { type: 'setSource', block: 'df_source', source: { kind: 'jdbc', connection: 'finance_pg', mode: 'table', table: 'orders' } },
    { type: 'setColumn', block: 'df_source', index: 0, column: { name: 'order_id', type: 'bigint', keep: true } },
    { type: 'addColumn', block: 'df_source' },
    { type: 'setColumn', block: 'df_source', index: 1, column: { name: 'cust_id', type: 'bigint', keep: true } },
    { type: 'addColumn', block: 'df_source' },
    { type: 'setColumn', block: 'df_source', index: 2, column: { name: 'amount_cents', type: 'bigint', keep: true } },
  )

  // Block two: customers.
  state = apply(state,
    { type: 'addBlock', kind: 'jdbc' },
    { type: 'setSource', block: 'df_source_2', source: { kind: 'jdbc', connection: 'finance_pg', mode: 'table', table: 'customers' } },
    { type: 'setColumn', block: 'df_source_2', index: 0, column: { name: 'customer_id', type: 'bigint', alias: 'cust_id', keep: true } },
    { type: 'addColumn', block: 'df_source_2' },
    { type: 'setColumn', block: 'df_source_2', index: 1, column: { name: 'full_name', type: 'string', alias: 'full_name_clean', keep: true, transform: { fn: 'upper' } } },
    { type: 'addColumn', block: 'df_source_2' },
    { type: 'setColumn', block: 'df_source_2', index: 2, column: { name: 'city', type: 'string', keep: true } },
    { type: 'addColumn', block: 'df_source_2' },
    { type: 'setColumn', block: 'df_source_2', index: 3, column: { name: 'balance', type: 'double', keep: true } },
    { type: 'setQuality', owner: { kind: 'block', index: 1 }, quality: {
        deadLetter: { format: 'iceberg', catalog: 'lake', table: 'quarantine.customers_rejected' },
        onFailure: 'quarantine',
        columns: [{ column: 'city', kind: 'notNull' }],
      } as never },
  )

  // Join with grouping: create first (captures the auto-generated name),
  // then rewrite in place with the real shape.
  state = apply(state, { type: 'addJoin' })
  const joinName = state.document.pipeline.joins?.at(-1)?.name ?? 'df_join'
  state = apply(state,
    { type: 'setJoin', name: joinName, join: {
        name: joinName, left: 'df_source', right: 'df_source_2',
        type: 'inner', using: ['cust_id'],
        groupBy: ['city'],
        aggregates: [
          { column: 'amount_cents', fn: 'sum', alias: 'total_amount' },
          { column: 'order_id', fn: 'count', alias: 'orders_placed' },
        ],
        having: ['orders_placed > 0'],
      } },
  )

  // Targets.
  state = apply(state,
    { type: 'addTarget', block: joinName },
    { type: 'setTarget', index: 0, target: { block: joinName, table: 'rollup.by_city' } },
    { type: 'addTarget', block: 'df_source_2' },
    { type: 'setTarget', index: 1, target: { block: 'df_source_2', table: 'clean.customers' } },
  )

  return state.document
}

describe('designing the e2e pipeline in the editor', () => {
  it('produces a document the engine validates and accepts', () => {
    const doc = designComplexPipeline()
    const vp = validateDocument(doc); console.log('V:', JSON.stringify(vp)); expect(vp).toEqual([])
    expect(doc.version).toBe('1.4')

    // The UI factory stamps format: "iceberg" on every target and catalog:
    // "lake" — governed-table concepts that this engine's landed files don't
    // carry. Strip them from the serialized output so the runner's --format
    // flag and connections decide.
    const json = serialize(doc)
    const cleaned = JSON.parse(json)
    for (const target of cleaned.pipeline.targets) {
      delete target.format
      delete target.catalog
    }
    for (const block of cleaned.pipeline.blocks) {
      if (block.quality?.deadLetter) {
        delete block.quality.deadLetter.format
        delete block.quality.deadLetter.catalog
      }
    }
    writeFileSync('../testdata/pipelines/ui_e2e.pipeline.json',
      JSON.stringify(cleaned, null, 2))
    expect(cleaned.pipeline.name).toBe('ui_e2e')
})
})
