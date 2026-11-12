/**
 * Editor state: one reducer over the pipeline document.
 *
 * Every edit is an action against `document`, so the canvas, the panels and the
 * JSON view are three renderings of one value rather than three states that
 * must be kept in step. `dirty` tracks whether the document has diverged from
 * the commit it was loaded at; a save sends `baseCommitSha` so the API can
 * refuse a stale write (§13) instead of silently overwriting a concurrent edit.
 *
 * Creation actions produce documents that satisfy the schema on arrival — a new
 * block carries a placeholder connection and table rather than empty strings,
 * and switching a load mode rebuilds the variant's own fields. The alternative,
 * creating something structurally invalid and relying on the author to fix it,
 * turns the validation pill into noise the moment you add anything.
 */

import { useCallback, useMemo, useReducer } from 'react'
import {
  dataframeNames,
  joinInputs,
  producedColumns,
  requiredVersion,
  type Block,
  type Column,
  type Design,
  type EditorState,
  type Join,
  type Load,
  type LoadMode,
  type PipelineDocument,
  type Guard,
  type Quality,
  type Source,
  type SourceKind,
  type Target,
  type Parameter,
} from './pipeline'
import { validateDocument, type Problem } from './validate'

/** Quality attaches to a block (what was read) or a target (what is written). */
export type QualityOwner = { kind: 'block' | 'target'; index: number }

/** A guard can hang off a join too, so it needs its own owner type. */
export type GuardOwner = { kind: 'block' | 'join' | 'target'; index: number }

export type EditorAction =
  | { type: 'load'; document: PipelineDocument; commitSha: string }
  | { type: 'select'; name: string | null }
  | { type: 'moveNode'; name: string; x: number; y: number }
  | { type: 'addBlock'; kind: SourceKind }
  | { type: 'addJoin' }
  | { type: 'addPassthrough'; input?: string }
  | { type: 'renameNode'; from: string; to: string }
  | { type: 'removeNode'; name: string }
  | { type: 'setSource'; block: string; source: Source }
  | { type: 'setCache'; block: string; cache: boolean }
  | { type: 'setPreserveOrder'; block: string; preserveOrder: boolean }
  | { type: 'setColumn'; block: string; index: number; column: Column }
  | { type: 'addColumn'; block: string }
  | { type: 'removeColumn'; block: string; index: number }
  | { type: 'setJoin'; name: string; join: Partial<Join> }
  | { type: 'addTarget'; block: string }
  | { type: 'removeTarget'; index: number }
  | { type: 'setTarget'; index: number; target: Partial<Target> }
  | { type: 'setLoadMode'; index: number; mode: LoadMode }
  | { type: 'setLoad'; index: number; load: Partial<Load> }
  | { type: 'setQuality'; owner: QualityOwner; quality: Quality | undefined }
  | { type: 'setGuard'; owner: GuardOwner; guard: Guard | undefined }
  | { type: 'setName'; name: string }
  | { type: 'setDescription'; description: string }
  | { type: 'setBlockFilters'; block: string; filters: string[] }
  | { type: 'setParameters'; parameters: Parameter[] }

const withPipeline = (
  state: EditorState,
  pipeline: Partial<PipelineDocument['pipeline']>,
  selected?: string | null,
): EditorState => ({
  ...state,
  document: { ...state.document, pipeline: { ...state.document.pipeline, ...pipeline } },
  selectedNodeName: selected === undefined ? state.selectedNodeName : selected,
  dirty: true,
})

const withDesign = (document: PipelineDocument, design: Design): PipelineDocument => ({
  ...document,
  pipeline: { ...document.pipeline, design: { ...document.pipeline.design, ...design } },
})

/** A name that is free, so a second `df_source` never collides with the first. */
const uniqueName = (document: PipelineDocument, stem: string): string => {
  const taken = new Set(dataframeNames(document))
  if (!taken.has(stem)) return stem
  for (let suffix = 2; ; suffix += 1) {
    const candidate = `${stem}_${suffix}`
    if (!taken.has(candidate)) return candidate
  }
}

/** Schema-valid placeholders: an author edits them, the validator stays quiet. */
export const newSource = (kind: SourceKind): Source =>
  kind === 'iceberg' || kind === 'delta'
    ? { kind, catalog: 'catalog', table: 'schema.table' }
    : kind === 'file'
    ? { kind: 'file', connection: 'new_connection', format: 'parquet', path: 'landing/data' }
    : { kind, connection: 'new_connection', mode: 'table', table: 'schema.table' }

const newBlock = (document: PipelineDocument, kind: SourceKind): Block => ({
  name: uniqueName(document, kind === 'file' ? 'df_file' : 'df_source'),
  source: newSource(kind),
  columns: [],
})

/**
 * Default load for a mode, filled from the dataframe's own columns where the
 * variant demands them. Each mode's `$def` forbids the others' fields, so this
 * builds a whole load rather than patching the previous one.
 */
export const defaultLoad = (mode: LoadMode, columns: string[]): Load => {
  const [first, second] = columns
  switch (mode) {
    case 'append':
      return { mode: 'append' }
    case 'overwrite':
      return { mode: 'overwrite', strategy: 'table' }
    case 'scd2':
      return {
        mode: 'scd2',
        keys: [first ?? 'id'],
        trackedColumns: [second ?? 'value'],
        effectiveFrom: columns.find((name) => /(_dt|_ts|date|time)$/i.test(name)) ?? first ?? 'updated_dt',
        effectiveTo: 'effective_to',
        currentFlag: 'is_current',
        deletedFlag: 'is_deleted',
        deletes: { detectedBy: 'none' },
      }
    case 'cdc':
      return {
        mode: 'cdc',
        keys: [first ?? 'id'],
        operationColumn: columns.find((name) => /^_?op/i.test(name)) ?? '_op',
        sequenceColumn: columns.find((name) => /seq/i.test(name)) ?? '_sequence',
        operations: { insert: ['I'], update: ['U'], delete: ['D'] },
        deleteMode: 'hard',
      }
  }
}

/**
 * The columns a dataframe produces, resolved through the whole chain.
 *
 * Delegates rather than walking the graph again: a resolver that stopped at the
 * first derived input returned nothing for `source -> a -> b`, which is how a
 * new passthrough over `b` ended up seeded with a predicate naming a column
 * that does not exist.
 */
const columnsOf = (document: PipelineDocument, name: string): string[] =>
  producedColumns(document, name)

/** Everything that names a dataframe, so a rename cannot leave a dangling ref. */
const renameReferences = (
  pipeline: PipelineDocument['pipeline'],
  from: string,
  to: string,
): PipelineDocument['pipeline'] => {
  const design = pipeline.design?.nodes
  const nodes = design
    ? Object.fromEntries(
        Object.entries(design).map(([name, position]) => [name === from ? to : name, position]),
      )
    : undefined

  // A rowCount guard names a dataframe; renaming the dataframe rewrites the
  // guard with it, or the document loses its own reference.
  const rewriteGuard = (guard: Guard | undefined): Guard | undefined =>
    guard?.kind === 'rowCount' && guard.dataframe === from ? { ...guard, dataframe: to } : guard

  return {
    ...pipeline,
    blocks: pipeline.blocks.map((block) =>
      block.name === from ? { ...block, name: to, when: rewriteGuard(block.when) } : block,
    ),
    joins: (pipeline.joins ?? []).map((join) => ({
      ...join,
      name: join.name === from ? to : join.name,
      left: join.left === from ? to : join.left,
      // Rewritten only when present: writing `right: undefined` onto a filter
      // would add the key the schema forbids on it.
      ...(join.right === undefined ? {} : { right: join.right === from ? to : join.right }),
      when: rewriteGuard(join.when),
    })),
    targets: pipeline.targets.map((target) =>
      target.block === from ? { ...target, block: to, when: rewriteGuard(target.when) } : target,
    ),
    design: nodes ? { ...pipeline.design, nodes } : pipeline.design,
  }
}

/** What would break if this dataframe disappeared. */
export const referencesTo = (document: PipelineDocument, name: string): string[] => [
  ...(document.pipeline.joins ?? [])
    .filter((join) => join.name !== name && joinInputs(join).includes(name))
    .map((join) => `join ${join.name}`),
  ...document.pipeline.targets
    .filter((target) => target.block === name)
    .map((target) => `target ${target.table}`),
]

export const editorReducer = (state: EditorState, action: EditorAction): EditorState => {
  const pipeline = state.document.pipeline

  switch (action.type) {
    case 'load':
      return {
        document: action.document,
        selectedNodeName: null,
        dirty: false,
        baseCommitSha: action.commitSha,
      }

    case 'select':
      // Selection is ephemeral: it never touches the document and never
      // marks it dirty.
      return { ...state, selectedNodeName: action.name }

    case 'moveNode': {
      const nodes = { ...(pipeline.design?.nodes ?? {}) }
      nodes[action.name] = { x: Math.round(action.x), y: Math.round(action.y) }
      return { ...state, document: withDesign(state.document, { nodes }), dirty: true }
    }

    case 'addBlock': {
      const block = newBlock(state.document, action.kind)
      const next = withPipeline(state, { blocks: [...pipeline.blocks, block] }, block.name)
      return {
        ...next,
        document: { ...next.document, version: requiredVersion(next.document) },
      }
    }

    case 'addJoin': {
      const names = dataframeNames(state.document)
      if (names.length < 2) return state
      const [left, right] = names.slice(-2)
      const shared = columnsOf(state.document, left).filter((column) =>
        columnsOf(state.document, right).includes(column),
      )
      const join: Join = {
        name: uniqueName(state.document, 'df_join'),
        left,
        right,
        type: 'inner',
        // A keyed join needs at least one key to satisfy the schema; the first
        // shared column is the one an author almost always wants.
        using: [shared[0] ?? columnsOf(state.document, left)[0] ?? 'id'],
      }
      return withPipeline(state, { joins: [...(pipeline.joins ?? []), join] }, join.name)
    }

    case 'addPassthrough': {
      const input = action.input ?? dataframeNames(state.document).slice(-1)[0]
      if (!input) return state
      const node: Join = {
        name: uniqueName(state.document, 'df_filtered'),
        left: input,
        type: 'passthrough',
        // The schema requires at least one predicate, so the node is created
        // valid rather than invalid-until-typed-into. With no column to name —
        // a source whose schema is discovered at read — the seed is a no-op
        // predicate the author replaces, never a fabricated column name, which
        // would validate here and fail in Spark.
        filters: [
          columnsOf(state.document, input)[0]
            ? `${columnsOf(state.document, input)[0]} is not null`
            : 'true',
        ],
      }
      const next = withPipeline(state, { joins: [...(pipeline.joins ?? []), node] }, node.name)
      return {
        ...next,
        document: { ...next.document, version: requiredVersion(next.document) },
      }
    }

    case 'renameNode': {
      if (action.to === action.from) return state
      if (dataframeNames(state.document).includes(action.to)) return state
      return withPipeline(
        state,
        renameReferences(pipeline, action.from, action.to),
        state.selectedNodeName === action.from ? action.to : state.selectedNodeName,
      )
    }

    case 'removeNode': {
      // Removing something another node reads would leave a dangling
      // reference; the panel refuses before offering the action, and this is
      // the backstop.
      if (referencesTo(state.document, action.name).length > 0) return state
      const nodes = { ...(pipeline.design?.nodes ?? {}) }
      delete nodes[action.name]
      return withPipeline(
        state,
        {
          blocks: pipeline.blocks.filter((block) => block.name !== action.name),
          joins: (pipeline.joins ?? []).filter((join) => join.name !== action.name),
          design: { ...pipeline.design, nodes },
        },
        null,
      )
    }

    case 'setSource': {
      const next = withPipeline(state, {
        blocks: pipeline.blocks.map((block) =>
          block.name === action.block ? { ...block, source: action.source } : block,
        ),
      })
      return {
        ...next,
        document: { ...next.document, version: requiredVersion(next.document) },
      }
    }

    case 'setPreserveOrder': {
      // Absent is the default (false); `true` is the only value written, and it
      // needs 1.11, so the document claims it and drops back when cleared.
      const next = withPipeline(state, {
        blocks: pipeline.blocks.map((block) => {
          if (block.name !== action.block) return block
          const { preserveOrder: _drop, ...rest } = block
          return action.preserveOrder ? { ...rest, preserveOrder: true } : rest
        }),
      })
      return {
        ...next,
        document: { ...next.document, version: requiredVersion(next.document) },
      }
    }

    case 'setCache':
      return withPipeline(state, {
        blocks: pipeline.blocks.map((block) =>
          block.name === action.block
            ? { ...block, cache: action.cache ? true : undefined }
            : block,
        ),
      })

    case 'setColumn':
      return withPipeline(state, {
        blocks: pipeline.blocks.map((block) => {
          if (block.name !== action.block) return block
          const columns = [...(block.columns ?? [])]
          columns[action.index] = action.column
          return { ...block, columns }
        }),
      })

    case 'addColumn':
      return withPipeline(state, {
        blocks: pipeline.blocks.map((block) => {
          if (block.name !== action.block) return block
          const columns = [...(block.columns ?? [])]
          const stem = 'column'
          const taken = new Set(columns.map((column) => column.name))
          let name = stem
          for (let suffix = 2; taken.has(name); suffix += 1) name = `${stem}_${suffix}`
          columns.push({ name, type: 'string', keep: true })
          return { ...block, columns }
        }),
      })

    case 'removeColumn':
      return withPipeline(state, {
        blocks: pipeline.blocks.map((block) => {
          if (block.name !== action.block) return block
          const columns = (block.columns ?? []).filter((_, index) => index !== action.index)
          return { ...block, columns }
        }),
      })

    case 'setJoin': {
      const next = withPipeline(state, {
        joins: (pipeline.joins ?? []).map((join) =>
          join.name === action.name ? { ...join, ...action.join } : join,
        ),
      })
      // Grouping arrived in 1.4 (ADR 0008), so adding or removing the last
      // aggregate moves the document's floor — the same treatment quality
      // and guards already get.
      return {
        ...next,
        document: { ...next.document, version: requiredVersion(next.document) },
      }
    }

    case 'addTarget': {
      const target: Target = {
        block: action.block,
        format: 'iceberg',
        catalog: 'catalog',
        table: `gold.${action.block.replace(/^df_/, '')}`,
        load: { mode: 'append' },
      }
      return withPipeline(state, { targets: [...pipeline.targets, target] })
    }

    case 'removeTarget':
      return withPipeline(state, {
        targets: pipeline.targets.filter((_, index) => index !== action.index),
      })

    case 'setTarget':
      return withPipeline(state, {
        targets: pipeline.targets.map((target, index) =>
          index === action.index ? { ...target, ...action.target } : target,
        ),
      })

    case 'setLoadMode':
      return withPipeline(state, {
        targets: pipeline.targets.map((target, index) =>
          index === action.index
            ? { ...target, load: defaultLoad(action.mode, columnsOf(state.document, target.block)) }
            : target,
        ),
      })

    case 'setLoad':
      return withPipeline(state, {
        targets: pipeline.targets.map((target, index) =>
          index === action.index ? { ...target, load: { ...target.load, ...action.load } } : target,
        ),
      })

    case 'setQuality': {
      const { owner } = action
      const patched = owner.kind === 'block'
        ? {
            blocks: pipeline.blocks.map((block, index) =>
              index === owner.index ? withQuality(block, action.quality) : block,
            ),
          }
        : {
            targets: pipeline.targets.map((target, index) =>
              index === owner.index ? withQuality(target, action.quality) : target,
            ),
          }
      const next = withPipeline(state, patched)
      // Quality arrived in 1.1: a document claims the version it needs, so a
      // pipeline that declares no rules stays readable by a 1.0 engine.
      return {
        ...next,
        document: { ...next.document, version: requiredVersion(next.document) },
      }
    }

    case 'setGuard': {
      const { owner } = action
      const patch = <T extends { when?: Guard }>(items: T[]): T[] =>
        items.map((item, index) => (index === owner.index ? withGuard(item, action.guard) : item))
      const patched =
        owner.kind === 'block'
          ? { blocks: patch(pipeline.blocks) }
          : owner.kind === 'join'
            ? { joins: patch(pipeline.joins ?? []) }
            : { targets: patch(pipeline.targets) }
      const next = withPipeline(state, patched)
      // `when` arrived in 1.2, and the document claims the version it needs —
      // removing the last guard takes it back down.
      return {
        ...next,
        document: { ...next.document, version: requiredVersion(next.document) },
      }
    }

    case 'setName':
      return withPipeline(state, { name: action.name })

    case 'setDescription':
      return withPipeline(state, {
        description: action.description || undefined,
      })

    case 'setBlockFilters':
      // A block's filters are pushed into the read — the partition of the day
      // a snapshot table holds, a status the source can prune by — which is
      // what makes them different from a join's.
      return withPipeline(state, {
        blocks: pipeline.blocks.map((block) =>
          block.name === action.block
            ? { ...block, filters: action.filters.length > 0 ? action.filters : undefined }
            : block,
        ),
      })

    case 'setParameters':
      return withPipeline(state, {
        parameters: action.parameters.length > 0 ? action.parameters : undefined,
      })

    default:
      return state
  }
}

// At most 50 document references: 48 history entries, present, and baseline.
// Documents stay immutable and in memory only; selection is never a snapshot.
export const HISTORY_LIMIT = 48
export interface EditorHistory {
  present: EditorState
  baseline: PipelineDocument
  past: PipelineDocument[]
  future: PipelineDocument[]
}
export type HistoryAction = EditorAction | { type: 'undo' } | { type: 'redo' }
  | { type: 'saved'; document: PipelineDocument; commitSha: string }

export const createHistory = (initial: PipelineDocument, commitSha = 'local'): EditorHistory => ({
  present: {
    document: initial,
    selectedNodeName: null,
    dirty: false,
    baseCommitSha: commitSha,
  },
  baseline: initial,
  past: [],
  future: [],
})

const equalDocument = (a: PipelineDocument, b: PipelineDocument) =>
  a === b || JSON.stringify(a) === JSON.stringify(b)

const restoreDocument = (state: EditorState, document: PipelineDocument, baseline: PipelineDocument): EditorState => ({
  ...state,
  document,
  dirty: !equalDocument(document, baseline),
  selectedNodeName: state.selectedNodeName && dataframeNames(document).includes(state.selectedNodeName)
    ? state.selectedNodeName : null,
})

export const historyReducer = (history: EditorHistory, action: HistoryAction): EditorHistory => {
  if (action.type === 'load') return createHistory(action.document, action.commitSha)
  if (action.type === 'saved') {
    // A late save response must not replace edits made while it was in flight.
    return { ...history, baseline: action.document, present: {
      ...history.present, baseCommitSha: action.commitSha,
      dirty: !equalDocument(history.present.document, action.document),
    } }
  }
  if (action.type === 'undo' || action.type === 'redo') {
    const undo = action.type === 'undo'
    const source = undo ? history.past : history.future
    const document = source.at(-1)
    if (!document) return history
    return {
      ...history,
      present: restoreDocument(history.present, document, history.baseline),
      past: undo ? history.past.slice(0, -1) : [...history.past, history.present.document],
      future: undo ? [...history.future, history.present.document] : history.future.slice(0, -1),
    }
  }
  const next = editorReducer(history.present, action)
  if (action.type === 'select') return { ...history, present: next }
  if (equalDocument(next.document, history.present.document)) return history
  return {
    ...history,
    present: restoreDocument(next, next.document, history.baseline),
    past: [...history.past, history.present.document].slice(-HISTORY_LIMIT),
    future: [],
  }
}

export const useEditor = (initial: PipelineDocument, commitSha = 'local') => {
  const [history, dispatch] = useReducer(historyReducer, undefined, () => createHistory(initial, commitSha))
  const state = history.present

  // Validation is derived, not stored: a stored copy can disagree with the
  // document it describes.
  const problems: Problem[] = useMemo(() => validateDocument(state.document), [state.document])

  const load = useCallback(
    (document: PipelineDocument, sha = 'local') =>
      dispatch({ type: 'load', document, commitSha: sha }),
    [],
  )

  return { state, dispatch, problems, load, canUndo: history.past.length > 0, canRedo: history.future.length > 0 }
}

/** Attach or remove a guard without leaving an empty key behind. */
const withGuard = <T extends { when?: Guard }>(owner: T, guard: Guard | undefined): T => {
  if (!guard) {
    const { when: _removed, ...rest } = owner
    return rest as T
  }
  return { ...owner, when: guard }
}

/**
 * A new guard, valid the moment it exists.
 *
 * It defaults to `rowCount > 0` on the dataframe in hand — the "don't write an
 * empty batch" case — because that needs no other declaration to be correct. A
 * parameter guard would open pointing at a parameter that may not exist.
 */
export const newGuard = (dataframe: string): Guard => ({
  kind: 'rowCount',
  dataframe,
  operator: 'greaterThan',
  value: 0,
})

/** Attach or remove a quality block without leaving an empty key behind. */
const withQuality = <T extends { quality?: Quality }>(owner: T, quality: Quality | undefined): T => {
  if (!quality) {
    const { quality: _removed, ...rest } = owner
    return rest as T
  }
  return { ...owner, quality }
}

/**
 * A new quality block, valid the moment it exists.
 *
 * The dead-letter destination is required by the contract, so it is created
 * with the rules rather than left for the author to remember — that ordering is
 * the whole point of ADR 0005.
 */
export const newQuality = (dataframe: string, catalog: string, column?: string): Quality => ({
  deadLetter: {
    format: 'iceberg',
    catalog: catalog || 'catalog',
    table: `quarantine.${dataframe.replace(/^df_/, '')}_rejected`,
  },
  onFailure: 'fail',
  columns: [{ column: column ?? 'id', kind: 'notNull' }],
})

/** Serialize for save or download: stable key order, no ephemeral state. */
export const serialize = (document: PipelineDocument): string =>
  `${JSON.stringify(document, null, 2)}\n`

/** A blank document. Invalid until it has a block and a target — as it should be. */
export const emptyDocument = (name: string): PipelineDocument => ({
  version: '1.0',
  pipeline: { name, blocks: [], targets: [] },
})
