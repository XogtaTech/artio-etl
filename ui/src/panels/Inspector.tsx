/**
 * Detail panel for the selected canvas element.
 *
 * The panel edits the document directly through dispatched actions — there is
 * no local draft copy to reconcile, so what the canvas shows and what would be
 * saved cannot disagree.
 *
 * The transform picker is fed by `schemas/transform-registry.json`, the same
 * file the engine validates against (ADR 0002: curated entries carry typed
 * arguments, custom ones carry a signature). Only functions whose arguments are
 * all optional can be chosen here, because an argument editor is row 29 — and
 * offering a function this panel cannot supply arguments for would produce a
 * document the engine must reject.
 */

import { useMemo } from 'react'
import registry from '@schemas/transform-registry.json'
import './panels.css'
import {
  describeSource,
  findBlock,
  findJoin,
  isFileSource,
  outputColumns,
  targetsOf,
  type Column,
  type PipelineDocument,
} from '../state/pipeline'
import type { EditorAction } from '../state/editor'
import type { Problem } from '../state/validate'
import { AlertIcon } from '../shell/icons'

interface RegistryFunction {
  name: string
  group: string
  description: string
  signature?: string
  curated?: boolean
  arguments?: Array<{ name: string; required?: boolean }>
}

const functions = (registry as { functions: RegistryFunction[] }).functions

/** Functions this panel can apply without an argument editor. */
const argumentFreeByGroup = (() => {
  const groups = new Map<string, RegistryFunction[]>()
  functions
    .filter((entry) => (entry.arguments ?? []).every((argument) => !argument.required))
    .forEach((entry) => {
      const list = groups.get(entry.group) ?? []
      list.push(entry)
      groups.set(entry.group, list)
    })
  return [...groups.entries()].sort(([a], [b]) => a.localeCompare(b))
})()

const byName = new Map(functions.map((entry) => [entry.name, entry]))

interface InspectorProps {
  document: PipelineDocument
  selected: string | null
  problems: Problem[]
  dispatch: (action: EditorAction) => void
}

export const Inspector = ({ document, selected, problems, dispatch }: InspectorProps) => {
  const block = selected ? findBlock(document, selected) : undefined
  const join = selected ? findJoin(document, selected) : undefined
  const targets = selected ? targetsOf(document, selected) : []

  const scopedProblems = useMemo(
    () =>
      selected
        ? problems.filter((problem) => problem.message.includes(`'${selected}'`))
        : problems,
    [problems, selected],
  )

  if (!selected) {
    return (
      <aside className="inspector">
        <div className="inspector-head">
          <div className="label">Inspector</div>
          <div className="inspector-title">Nothing selected</div>
        </div>
        <div className="inspector-body">
          <div className="panel-section">
            <p className="hint">
              Select a block or a join on the canvas to see its source, columns and target
              configuration. Dragging a node stores its position in{' '}
              <code className="mono">pipeline.design</code>, which the engine preserves and ignores.
            </p>
          </div>
          {problems.length > 0 && <ProblemsSection problems={problems} />}
        </div>
      </aside>
    )
  }

  return (
    <aside className="inspector">
      <div className="inspector-head">
        <div className="label">{block ? 'Source block' : 'Join'}</div>
        <div className="inspector-title">
          {selected}
          {block && <span className="chip">{block.source.kind}</span>}
          {join && <span className="chip violet">{join.type}</span>}
          {targets.map((target) => (
            <span className="chip green" key={target.table}>
              {target.load.mode}
            </span>
          ))}
        </div>
      </div>

      <div className="inspector-body">
        {block && <SourceSection block={block} />}
        {block && <ColumnsSection block={block} dispatch={dispatch} />}
        {join && <JoinSection join={join} document={document} dispatch={dispatch} />}
        {targets.map((target) => (
          <TargetSection
            key={`${target.catalog}.${target.table}`}
            target={target}
            index={document.pipeline.targets.indexOf(target)}
            dispatch={dispatch}
          />
        ))}
        {scopedProblems.length > 0 && <ProblemsSection problems={scopedProblems} />}
      </div>
    </aside>
  )
}

const ProblemsSection = ({ problems }: { problems: Problem[] }) => (
  <div className="panel-section">
    <h4>Validation</h4>
    <div className="problem-list">
      {problems.map((problem, index) => (
        <div className="problem" key={`${problem.path}-${index}`}>
          <AlertIcon />
          <div>
            <code>{problem.code}</code>
            <div>{problem.message}</div>
            <div className="mono" style={{ color: 'var(--text-faint)', fontSize: 10.5 }}>
              {problem.path}
            </div>
          </div>
        </div>
      ))}
    </div>
  </div>
)

const SourceSection = ({ block }: { block: NonNullable<ReturnType<typeof findBlock>> }) => {
  const source = block.source
  return (
    <div className="panel-section">
      <h4>Source</h4>
      <div className="field-row">
        <label>Connection</label>
        <span className="field-value">{source.connection}</span>
      </div>
      {isFileSource(source) ? (
        <>
          <div className="field-row">
            <label>Format</label>
            <span className="field-value">{source.format}</span>
          </div>
          <div className="field-row">
            <label>Path</label>
            <span className="field-value">{source.path}</span>
          </div>
          {source.layout && (
            <div className="field-row">
              <label>Layout</label>
              <span className="field-value">
                {source.layout.kind}
                {source.layout.ref ? ` · ${source.layout.ref}` : ''}
              </span>
            </div>
          )}
        </>
      ) : (
        <>
          <div className="field-row">
            <label>Mode</label>
            <span className="field-value">{source.mode}</span>
          </div>
          <div className="field-row">
            <label>{source.mode === 'sql' ? 'Query' : 'Table'}</label>
            <span className="field-value">{source.sql ?? source.table}</span>
          </div>
        </>
      )}
      {source.options && Object.keys(source.options).length > 0 && (
        <div className="field-row">
          <label>Options</label>
          <span className="field-value">
            {Object.entries(source.options)
              .map(([key, value]) => `${key}=${String(value)}`)
              .join(', ')}
          </span>
        </div>
      )}
      <p className="hint" style={{ marginTop: 12 }}>
        {describeSource(source)} — credentials live in the connection registry, never in the
        pipeline JSON.
      </p>
    </div>
  )
}

interface ColumnsSectionProps {
  block: NonNullable<ReturnType<typeof findBlock>>
  dispatch: (action: EditorAction) => void
}

const ColumnsSection = ({ block, dispatch }: ColumnsSectionProps) => {
  const columns = block.columns ?? []

  const update = (index: number, patch: Partial<Column>) => {
    dispatch({
      type: 'setColumn',
      block: block.name,
      index,
      column: { ...columns[index], ...patch },
    })
  }

  if (columns.length === 0) {
    return (
      <div className="panel-section">
        <h4>Columns</h4>
        <p className="hint">
          No columns declared. The schema is discovered at read time; declare columns to project,
          rename or transform them.
        </p>
      </div>
    )
  }

  return (
    <div className="panel-section">
      <h4>Columns · {outputColumns(block).length} kept of {columns.length}</h4>
      <table className="columns-table">
        <thead>
          <tr>
            <th style={{ width: 26 }}>Keep</th>
            <th>Column</th>
            <th>Alias</th>
            <th style={{ width: 108 }}>Transform</th>
          </tr>
        </thead>
        <tbody>
          {columns.map((column, index) => (
            <tr key={column.name} className={column.keep ? '' : 'dropped'}>
              <td>
                <input
                  className="check"
                  type="checkbox"
                  checked={column.keep}
                  onChange={(event) => update(index, { keep: event.target.checked })}
                  aria-label={`Keep ${column.name}`}
                />
              </td>
              <td className="name">
                {column.name}
                <div className="type" style={{ fontSize: 10.5 }}>
                  {column.type}
                </div>
              </td>
              <td>
                <input
                  className="alias-input"
                  type="text"
                  value={column.alias ?? ''}
                  placeholder="—"
                  onChange={(event) =>
                    update(index, { alias: event.target.value || undefined })
                  }
                />
              </td>
              <td>
                <TransformPicker column={column} onChange={(patch) => update(index, patch)} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

const TransformPicker = ({
  column,
  onChange,
}: {
  column: Column
  onChange: (patch: Partial<Column>) => void
}) => {
  const current = column.transform?.fn
  const known = current ? byName.get(current) : undefined
  const takesArguments = (known?.arguments ?? []).some((argument) => argument.required)

  if (takesArguments) {
    // Editing typed arguments is row 29; showing the call is honest, and the
    // picker never offers to replace it with something it cannot configure.
    return (
      <span className="chip violet" title={known?.description}>
        {current}(…)
      </span>
    )
  }

  return (
    <select
      value={current ?? ''}
      onChange={(event) =>
        onChange({
          transform: event.target.value ? { fn: event.target.value } : undefined,
        })
      }
    >
      <option value="">none</option>
      {argumentFreeByGroup.map(([group, entries]) => (
        <optgroup label={group} key={group}>
          {entries.map((entry) => (
            <option value={entry.name} key={entry.name} title={entry.description}>
              {entry.name}
            </option>
          ))}
        </optgroup>
      ))}
    </select>
  )
}

interface JoinSectionProps {
  join: NonNullable<ReturnType<typeof findJoin>>
  document: PipelineDocument
  dispatch: (action: EditorAction) => void
}

const JoinSection = ({ join, document, dispatch }: JoinSectionProps) => {
  const left = findBlock(document, join.left)
  const right = findBlock(document, join.right)
  const candidateKeys = [
    ...new Set([...(left ? outputColumns(left) : []), ...(right ? outputColumns(right) : [])]),
  ]

  return (
    <div className="panel-section">
      <h4>Join</h4>
      <div className="field-row">
        <label>Type</label>
        <select
          value={join.type}
          onChange={(event) =>
            dispatch({
              type: 'setJoin',
              name: join.name,
              join: {
                type: event.target.value as typeof join.type,
                // A cross join takes no keys; dropping them here keeps the
                // document valid rather than letting the validator complain.
                using: event.target.value === 'cross' ? undefined : join.using,
              },
            })
          }
        >
          {['inner', 'left', 'right', 'full', 'cross', 'semi', 'anti'].map((type) => (
            <option value={type} key={type}>
              {type}
            </option>
          ))}
        </select>
      </div>
      <div className="field-row">
        <label>Left</label>
        <span className="field-value">{join.left}</span>
      </div>
      <div className="field-row">
        <label>Right</label>
        <span className="field-value">{join.right}</span>
      </div>
      <div className="field-row">
        <label>Using</label>
        <span className="field-value">{(join.using ?? []).join(', ') || '—'}</span>
      </div>
      {(join.filters ?? []).length > 0 && (
        <div className="field-row">
          <label>Filters</label>
          <span className="field-value">{(join.filters ?? []).join(' AND ')}</span>
        </div>
      )}
      {join.type !== 'cross' && candidateKeys.length > 0 && (
        <p className="hint" style={{ marginTop: 10 }}>
          Keys available on both inputs: {candidateKeys.join(', ')}. Post-join filters run after the
          join; source-side filtering belongs in the source query.
        </p>
      )}
    </div>
  )
}

const TargetSection = ({
  target,
  index,
  dispatch,
}: {
  target: PipelineDocument['pipeline']['targets'][number]
  index: number
  dispatch: (action: EditorAction) => void
}) => (
  <div className="panel-section">
    <h4>Target load</h4>
    <div className="field-row">
      <label>Mode</label>
      <span className="field-value">{target.load.mode}</span>
    </div>
    <div className="field-row">
      <label>Destination</label>
      <span className="field-value">
        {target.catalog}.{target.table}
      </span>
    </div>
    <div className="field-row">
      <label>Format</label>
      <select
        value={target.format}
        onChange={(event) =>
          dispatch({
            type: 'setTarget',
            index,
            target: { format: event.target.value as 'iceberg' | 'delta' },
          })
        }
      >
        <option value="iceberg">iceberg</option>
        <option value="delta">delta</option>
      </select>
    </div>
    {target.load.keys && (
      <div className="field-row">
        <label>Keys</label>
        <span className="field-value">{target.load.keys.join(', ')}</span>
      </div>
    )}
    {target.load.trackedColumns && (
      <div className="field-row">
        <label>Tracked</label>
        <span className="field-value">{target.load.trackedColumns.join(', ')}</span>
      </div>
    )}
    {target.load.effectiveFrom && (
      <div className="field-row">
        <label>Effective</label>
        <span className="field-value">{target.load.effectiveFrom}</span>
      </div>
    )}
    {target.load.operationColumn && (
      <div className="field-row">
        <label>Operation</label>
        <span className="field-value">
          {target.load.operationColumn} · seq {target.load.sequenceColumn}
        </span>
      </div>
    )}
    {target.format === 'delta' && target.load.mode === 'cdc' && (
      <p className="hint" style={{ marginTop: 10, color: 'var(--amber-600)' }}>
        Delta CDC accepts inserts only in v1 — update and delete operations are rejected by the
        engine.
      </p>
    )}
  </div>
)
