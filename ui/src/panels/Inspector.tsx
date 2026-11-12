/**
 * Detail panel for the selected canvas element — and where a dataframe is
 * actually configured.
 *
 * The panel edits the document directly through dispatched actions; there is no
 * local draft to reconcile, so what the canvas shows and what would be saved
 * cannot disagree. Every control writes a value the schema accepts, or the
 * validation pill says why immediately.
 *
 * The transform picker is fed by `schemas/transform-registry.json`, the same
 * file the engine validates against (ADR 0002: curated entries carry typed
 * arguments, custom ones carry a signature). Only functions whose arguments are
 * all optional can be chosen here, because an argument editor is still to come —
 * and offering a function this panel cannot supply arguments for would produce a
 * document the engine must reject.
 */

import { useMemo, useState } from 'react'
import './panels.css'
import { GuardEditor } from './GuardEditor'
import { QualityEditor } from './QualityEditor'
import { TransformEditor } from './TransformEditor'
import { AGGREGATES, aggregateProblems, describeCall } from '../state/registry'
import {
  aggregateOutputName,
  dataframeNames,
  findBlock,
  findJoin,
  groupedOutput,
  isAggregating,
  isFileSource,
  isTableSource,
  outputColumns,
  preGroupColumns,
  producedColumns,
  hasWindowColumn,
  targetsOf,
  type Aggregate,
  type Block,
  type Column,
  type DeleteDetection,
  type FileFormat,
  type Join,
  type Load,
  type LoadMode,
  type PipelineDocument,
  type Source,
  type Target,
} from '../state/pipeline'
import { referencesTo, type EditorAction } from '../state/editor'
import { problemNode, type Problem } from '../state/validate'
import { AlertIcon } from '../shell/icons'

const FILE_FORMATS: FileFormat[] = ['parquet', 'orc', 'avro', 'csv', 'fixed', 'ebcdic']
const JOIN_TYPES = ['inner', 'left', 'right', 'full', 'cross', 'semi', 'anti', 'passthrough'] as const
const LOAD_MODES: LoadMode[] = ['append', 'overwrite', 'scd2', 'cdc']

const list = (value: string): string[] =>
  value
    .split(',')
    .map((part) => part.trim())
    .filter(Boolean)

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
    () => (selected ? problems.filter((problem) => problemNode(document, problem.path) === selected) : problems),
    [problems, selected, document],
  )

  if (!selected || (!block && !join)) {
    return (
      <aside className="inspector">
        <div className="inspector-head">
          <div className="label">Pipeline</div>
          <div className="inspector-title">{document.pipeline.name}</div>
        </div>
        <div className="inspector-body">
          <PipelineSection document={document} dispatch={dispatch} />
          <div className="panel-section">
            <h4>Editing</h4>
            <p className="hint" style={{ marginTop: 0 }}>
              Select a block or a join on the canvas to configure it, or use <b>Add source</b> and{' '}
              <b>Add join</b> in the toolbar to create one. Dragging a node stores its position in{' '}
              <code className="mono">pipeline.design</code>, which the engine preserves and ignores.
            </p>
          </div>
          {problems.length > 0 && <ProblemsSection problems={problems} />}
        </div>
      </aside>
    )
  }

  const references = referencesTo(document, selected)

  return (
    <aside className="inspector">
      <div className="inspector-head">
        <div className="label">{block ? 'Source block' : 'Join'}</div>
        <NameField
          key={selected}
          name={selected}
          onRename={(to) => dispatch({ type: 'renameNode', from: selected, to })}
        />
        <div className="inspector-head-row">
          {block && <span className="chip">{block.source.kind}</span>}
          {join && <span className="chip violet">{join.type}</span>}
          {targets.map((target) => (
            <span className="chip green" key={target.table}>
              {target.load.mode}
            </span>
          ))}
          <button
            className="button danger small"
            disabled={references.length > 0}
            title={
              references.length > 0
                ? `Still read by ${references.join(', ')}`
                : 'Remove this dataframe'
            }
            onClick={() => dispatch({ type: 'removeNode', name: selected })}
          >
            Delete
          </button>
        </div>
      </div>

      <div className="inspector-body">
        {block && <SourceSection block={block} dispatch={dispatch} />}
        {block && (
          <GuardEditor
            guard={block.when}
            owner={`Block '${block.name}'`}
            parameters={document.pipeline.parameters ?? []}
            // A block cannot count its own rows: it would have to exist first.
            dataframes={dataframeNames(document).filter((name) => name !== block.name)}
            defaultDataframe={
              dataframeNames(document).find((name) => name !== block.name) ?? block.name
            }
            onChange={(guard) =>
              dispatch({
                type: 'setGuard',
                owner: { kind: 'block', index: document.pipeline.blocks.indexOf(block) },
                guard,
              })
            }
          />
        )}
        {block && <ColumnsSection block={block} dispatch={dispatch} />}
        {block && (
          <QualityEditor
            quality={block.quality}
            columns={outputColumns(block)}
            dataframe={block.name}
            catalog={document.pipeline.targets[0]?.catalog ?? 'catalog'}
            onChange={(quality) =>
              dispatch({
                type: 'setQuality',
                owner: { kind: 'block', index: document.pipeline.blocks.indexOf(block) },
                quality,
              })
            }
          />
        )}
        {join && <JoinSection join={join} document={document} dispatch={dispatch} />}
        {join && (
          <GuardEditor
            guard={join.when}
            owner={`Join '${join.name}'`}
            parameters={document.pipeline.parameters ?? []}
            dataframes={dataframeNames(document).filter((name) => name !== join.name)}
            defaultDataframe={join.left}
            onChange={(guard) =>
              dispatch({
                type: 'setGuard',
                owner: { kind: 'join', index: (document.pipeline.joins ?? []).indexOf(join) },
                guard,
              })
            }
          />
        )}
        <TargetsSection
          document={document}
          name={selected}
          targets={targets}
          dispatch={dispatch}
          columns={producedColumns(document, selected)}
        />
        {scopedProblems.length > 0 && <ProblemsSection problems={scopedProblems} />}
      </div>
    </aside>
  )
}

const NameField = ({ name, onRename }: { name: string; onRename: (to: string) => void }) => {
  const [draft, setDraft] = useState(name)
  const valid = /^[a-z][a-z0-9_]*$/.test(draft)

  // Committed on blur or Enter: renaming on every keystroke would rewrite every
  // reference in the document for each character typed.
  const commit = () => {
    if (valid && draft !== name) onRename(draft)
    else if (!valid) setDraft(name)
  }

  return (
    <input
      className={`name-input mono${valid ? '' : ' invalid'}`}
      value={draft}
      onChange={(event) => setDraft(event.target.value)}
      onBlur={commit}
      onKeyDown={(event) => {
        if (event.key === 'Enter') event.currentTarget.blur()
        if (event.key === 'Escape') setDraft(name)
      }}
      spellCheck={false}
      aria-label="Dataframe name"
    />
  )
}

const PipelineSection = ({
  document,
  dispatch,
}: {
  document: PipelineDocument
  dispatch: (action: EditorAction) => void
}) => {
  const body = document.pipeline
  return (
    <div className="panel-section">
      <h4>Definition</h4>
      <div className="field-row">
        <label>Name</label>
        <input
          type="text"
          className="mono"
          value={body.name}
          onChange={(event) => dispatch({ type: 'setName', name: event.target.value })}
        />
      </div>
      <div className="field-row tall">
        <label>Description</label>
        <textarea
          aria-label="Pipeline description"
          rows={2}
          value={body.description ?? ''}
          onChange={(event) => dispatch({ type: 'setDescription', description: event.target.value })}
        />
      </div>
      <div className="field-row tall">
        <label>Parameters</label>
        <textarea
          rows={2}
          className="mono"
          placeholder="business_date: date"
          value={(body.parameters ?? []).map((parameter) => `${parameter.name}: ${parameter.type}`).join('\n')}
          onChange={(event) =>
            dispatch({
              type: 'setParameters',
              parameters: event.target.value
                .split('\n')
                .map((line) => line.trim())
                .filter(Boolean)
                .map((line) => {
                  const [name, type] = line.split(':').map((part) => part.trim())
                  return { name, type: type || 'string' }
                }),
            })
          }
        />
      </div>
      <p className="hint">
        Run parameters are supplied at launch and referenced as{' '}
        <code className="mono">${'{name}'}</code> in source SQL, paths and join filters — never
        pasted in as text.
      </p>
    </div>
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

interface SourceSectionProps {
  block: Block
  dispatch: (action: EditorAction) => void
}

const SourceSection = ({ block, dispatch }: SourceSectionProps) => {
  const source = block.source
  const set = (next: Source) => dispatch({ type: 'setSource', block: block.name, source: next })

  const switchKind = (kind: Source['kind']) => {
    if (kind === source.kind) return
    // Each source variant forbids the other's fields, so this builds a fresh
    // source rather than patching across the discriminator.
    if (kind === 'iceberg' || kind === 'delta') {
      set({ kind, catalog: 'catalog', table: 'schema.table' })
      return
    }
    const connection = isTableSource(source) ? 'new_connection' : source.connection
    set(kind === 'file'
      ? { kind: 'file', connection, format: 'parquet', path: 'landing/data' }
      : { kind, connection, mode: 'table', table: 'schema.table' })
  }

  return (
    <div className="panel-section">
      <h4>Source</h4>

      <div className="field-row">
        <label>Kind</label>
        <select value={source.kind} onChange={(event) => switchKind(event.target.value as Source['kind'])}>
          <option value="jdbc">jdbc</option>
          <option value="odbc">odbc</option>
          <option value="file">file</option>
          <option value="iceberg">iceberg</option>
          <option value="delta">delta</option>
        </select>
      </div>

      {!isTableSource(source) && (
        <div className="field-row">
          <label>Connection</label>
          <input
            type="text"
            value={source.connection}
            onChange={(event) => set({ ...source, connection: event.target.value })}
          />
        </div>
      )}

      {isTableSource(source) ? (
        <>
          <div className="field-row">
            <label>Catalog</label>
            <input
              type="text"
              value={source.catalog}
              onChange={(event) => set({ ...source, catalog: event.target.value })}
            />
          </div>
          <div className="field-row">
            <label>Table</label>
            <input
              type="text"
              value={source.table}
              onChange={(event) => set({ ...source, table: event.target.value })}
            />
          </div>
        </>
      ) : isFileSource(source) ? (
        <>
          <div className="field-row">
            <label>Format</label>
            <select
              value={source.format}
              onChange={(event) => {
                const format = event.target.value as FileFormat
                // Mainframe formats are read through a layout; self-describing
                // ones reject a layout ref outright.
                const layout =
                  format === 'ebcdic'
                    ? { kind: 'copybook' as const, ref: 'layouts/record.cpy' }
                    : format === 'fixed'
                      ? { kind: 'file-layout' as const, ref: 'layouts/record.json' }
                      : undefined
                set({ ...source, format, layout })
              }}
            >
              {FILE_FORMATS.map((format) => (
                <option value={format} key={format}>
                  {format}
                </option>
              ))}
            </select>
          </div>
          <div className="field-row">
            <label>Path</label>
            <input
              type="text"
              value={source.path}
              onChange={(event) => set({ ...source, path: event.target.value })}
            />
          </div>
          {source.layout && (
            <div className="field-row">
              <label>Layout ref</label>
              <input
                type="text"
                value={source.layout.ref ?? ''}
                onChange={(event) =>
                  set({ ...source, layout: { ...source.layout!, ref: event.target.value } })
                }
              />
            </div>
          )}
          {source.format === 'csv' && (block.columns ?? []).length === 0 && (
            <p className="hint warn">
              CSV has no reliable self-describing schema, so a deterministic run needs explicit
              columns — add them below.
            </p>
          )}
        </>
      ) : (
        <>
          <div className="field-row">
            <label>Mode</label>
            <select
              value={source.mode}
              onChange={(event) => {
                const mode = event.target.value as 'table' | 'sql'
                set(
                  mode === 'sql'
                    ? {
                        kind: source.kind,
                        connection: source.connection,
                        mode,
                        sql: source.sql ?? 'SELECT * FROM schema.table',
                        options: source.options,
                      }
                    : {
                        kind: source.kind,
                        connection: source.connection,
                        mode,
                        table: source.table ?? 'schema.table',
                        options: source.options,
                      },
                )
              }}
            >
              <option value="table">table</option>
              <option value="sql">sql</option>
            </select>
          </div>
          {source.mode === 'sql' ? (
            <div className="field-row tall">
              <label>Query</label>
              <textarea
                rows={4}
                className="mono"
                value={source.sql ?? ''}
                onChange={(event) => set({ ...source, sql: event.target.value })}
              />
            </div>
          ) : (
            <div className="field-row">
              <label>Table</label>
              <input
                type="text"
                value={source.table ?? ''}
                onChange={(event) => set({ ...source, table: event.target.value })}
              />
            </div>
          )}
        </>
      )}

      <div className="field-row tall">
        <label>Filters</label>
        <textarea
          rows={2}
          className="mono"
          placeholder="business_date = '${business_date}'"
          value={(block.filters ?? []).join('\n')}
          onChange={(event) =>
            dispatch({
              type: 'setBlockFilters',
              block: block.name,
              filters: event.target.value.split('\n').map((line) => line.trim()).filter(Boolean),
            })
          }
        />
      </div>
      <p className="hint">Pushed into the read: a snapshot table's day, a status the source can prune by.</p>
      <div className="field-row">
        <label>Cache</label>
        <label className="inline-check">
          <input
            className="check"
            type="checkbox"
            checked={block.cache === true}
            onChange={(event) =>
              dispatch({ type: 'setCache', block: block.name, cache: event.target.checked })
            }
          />
          <span className="hint" style={{ margin: 0 }}>
            force; anything read more than once is cached anyway
          </span>
        </label>
      </div>
      {(hasWindowColumn(block) || block.preserveOrder === true) && (
        <div className="field-row">
          <label>Preserve input order</label>
          <label className="inline-check">
            <input
              className="check"
              type="checkbox"
              checked={block.preserveOrder === true}
              onChange={(event) =>
                dispatch({
                  type: 'setPreserveOrder',
                  block: block.name,
                  preserveOrder: event.target.checked,
                })
              }
            />
            <span className="hint" style={{ margin: 0 }}>
              Off: rows may leave this block grouped by window partition, which uses less memory.
              On: rows keep the order they were read.
            </span>
          </label>
        </div>
      )}

      <p className="hint">
        {isTableSource(source)
          ? 'Catalog credentials and endpoints live in deployment configuration, never in pipeline JSON.'
          : 'Credentials live in the connection registry, never in pipeline JSON.'}
      </p>
    </div>
  )
}

interface ColumnsSectionProps {
  block: Block
  dispatch: (action: EditorAction) => void
}

const ColumnsSection = ({ block, dispatch }: ColumnsSectionProps) => {
  const columns = block.columns ?? []
  const [editing, setEditing] = useState<number | null>(null)

  const update = (index: number, patch: Partial<Column>) =>
    dispatch({ type: 'setColumn', block: block.name, index, column: { ...columns[index], ...patch } })

  return (
    <div className="panel-section">
      <h4>
        Columns · {outputColumns(block).length} kept of {columns.length}
      </h4>

      {columns.length === 0 ? (
        <p className="hint">
          No columns declared. The schema is then discovered at read time and every column flows
          through — declare columns to project, rename or transform them.
        </p>
      ) : (
        <table className="columns-table">
          <thead>
            <tr>
              <th style={{ width: 24 }} />
              <th>Column</th>
              <th style={{ width: 74 }}>Type</th>
              <th style={{ width: 74 }}>Alias</th>
              <th style={{ width: 96 }}>Transform</th>
              <th style={{ width: 20 }} />
            </tr>
          </thead>
          <tbody>
            {columns.map((column, index) => (
              <tr key={index} className={column.keep ? '' : 'dropped'}>
                <td>
                  <input
                    className="check"
                    type="checkbox"
                    checked={column.keep}
                    onChange={(event) => update(index, { keep: event.target.checked })}
                    aria-label={`Keep ${column.name}`}
                  />
                </td>
                <td>
                  <input
                    className="alias-input"
                    type="text"
                    value={column.name}
                    onChange={(event) => update(index, { name: event.target.value })}
                  />
                </td>
                <td>
                  <input
                    className="alias-input"
                    type="text"
                    value={column.type}
                    onChange={(event) => update(index, { type: event.target.value })}
                  />
                </td>
                <td>
                  <input
                    className="alias-input"
                    type="text"
                    value={column.alias ?? ''}
                    placeholder="—"
                    onChange={(event) => update(index, { alias: event.target.value || undefined })}
                  />
                </td>
                <td>
                  <button
                    className={`transform-button${column.transform ? ' set' : ''}${
                      editing === index ? ' open' : ''
                    }`}
                    onClick={() => setEditing(editing === index ? null : index)}
                    title={
                      column.transform ? describeCall(column.transform) : 'Apply a transform'
                    }
                  >
                    {column.transform ? describeCall(column.transform) : '+ transform'}
                  </button>
                </td>
                <td>
                  <button
                    className="row-remove"
                    title="Remove column"
                    onClick={() => {
                      setEditing(null)
                      dispatch({ type: 'removeColumn', block: block.name, index })
                    }}
                  >
                    ×
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      {editing !== null && columns[editing] && (
        <TransformEditor
          column={columns[editing]}
          onChange={(patch) => update(editing, patch)}
          onClose={() => setEditing(null)}
        />
      )}

      <button
        className="button small"
        style={{ marginTop: 10 }}
        onClick={() => dispatch({ type: 'addColumn', block: block.name })}
      >
        + Add column
      </button>
      <p className="hint">
        Names and types come from schema discovery once the control-plane API is running; until then
        they are entered here.
      </p>
    </div>
  )
}

interface JoinSectionProps {
  join: Join
  document: PipelineDocument
  dispatch: (action: EditorAction) => void
}

const JoinSection = ({ join, document, dispatch }: JoinSectionProps) => {
  const names = [
    ...document.pipeline.blocks.map((block) => block.name),
    ...(document.pipeline.joins ?? []).map((candidate) => candidate.name),
  ].filter((name) => name !== join.name)

  const set = (patch: Partial<Join>) => dispatch({ type: 'setJoin', name: join.name, join: patch })

  // Resolved through the whole chain, so an input that is itself derived still
  // reports its columns.
  const columnsOf = (name: string): string[] => producedColumns(document, name)
  const isPassthrough = join.type === 'passthrough'
  const grouping = isAggregating(join)
  const sharedWith = (right: string): string[] =>
    columnsOf(join.left).filter((column) => columnsOf(right).includes(column))
  const shared = join.right ? sharedWith(join.right) : []

  return (
    <div className="panel-section">
      <h4>{isPassthrough ? 'Passthrough' : 'Join'}</h4>

      <div className="field-row">
        <label>Type</label>
        <select
          value={join.type}
          onChange={(event) => {
            const type = event.target.value as Join['type']
            // Each type is switched *into* a valid shape rather than left for
            // the validator to complain about a choice the editor just made. A
            // passthrough has one input and no keys; everything else needs a
            // right side back, and a cross join takes no keys.
            if (type === 'passthrough') {
              return set({
                type,
                right: undefined,
                using: undefined,
                filters: (join.filters ?? []).length > 0
                  ? join.filters
                  : [`${columnsOf(join.left)[0] ?? 'column'} is not null`],
              })
            }
            const right = join.right ?? names.find((name) => name !== join.name) ?? join.left
            if (type === 'cross') return set({ type, right, using: undefined })
            // Keys are chosen against the *new* right-hand side. Reusing the
            // old `shared` list emitted `using: []` when converting away from a
            // passthrough — which has no right side, so nothing is shared —
            // and the schema requires at least one key on a keyed join.
            const existing = join.using ?? []
            set({
              type,
              right,
              using: existing.length > 0
                ? existing
                : [sharedWith(right)[0] ?? columnsOf(join.left)[0] ?? 'id'],
            })
          }}
        >
          {JOIN_TYPES.map((type) => (
            <option value={type} key={type}>
              {type}
            </option>
          ))}
        </select>
      </div>

      <div className="field-row">
        <label>{isPassthrough ? 'Input' : 'Left'}</label>
        <select value={join.left} onChange={(event) => set({ left: event.target.value })}>
          {names.map((name) => (
            <option value={name} key={name}>
              {name}
            </option>
          ))}
        </select>
      </div>

      {!isPassthrough && (
        <div className="field-row">
          <label>Right</label>
          <select value={join.right ?? ''} onChange={(event) => set({ right: event.target.value })}>
            {names.map((name) => (
              <option value={name} key={name}>
                {name}
              </option>
            ))}
          </select>
        </div>
      )}

      {!isPassthrough && join.type !== 'cross' && (
        <div className="field-row">
          <label>Using</label>
          <input
            type="text"
            className="mono"
            value={(join.using ?? []).join(', ')}
            placeholder="cust_id"
            onChange={(event) => set({ using: list(event.target.value) })}
          />
        </div>
      )}

      <div className="field-row tall">
        <label>Filters</label>
        <textarea
          rows={2}
          className="mono"
          placeholder="acct_status = 'A'"
          value={(join.filters ?? []).join('\n')}
          onChange={(event) =>
            set({ filters: event.target.value.split('\n').map((line) => line.trim()).filter(Boolean) })
          }
        />
      </div>

      {!isPassthrough && join.type !== 'cross' && shared.length > 0 && (
        <p className="hint">Available on both inputs: {shared.join(', ')}.</p>
      )}
      <p className="hint">
        {isPassthrough ? (
          <>
            One predicate per line; a row must satisfy all of them. This derives a
            named dataframe, so two filters over one source route rows to two
            targets — with the source read once.
          </>
        ) : (
          <>Filters run <b>after</b> the join; source-side filtering belongs in the source query.</>
        )}
        {grouping && <> They run <b>before</b> grouping — use <b>Having</b> for the rest.</>}
      </p>

      <GroupBySection join={join} document={document} set={set} />
    </div>
  )
}

interface GroupBySectionProps {
  join: Join
  document: PipelineDocument
  set: (patch: Partial<Join>) => void
}

/**
 * Grouping on a derived dataframe (ADR 0008).
 *
 * The keys and the aggregated columns are picked from the node's *pre-grouping*
 * columns, because those are the only names in scope at that point; everything
 * downstream sees the narrowed list instead. Aggregates come from the registry's
 * `aggregates`, which is a different list from the transform picker's — offering
 * `lower` here would offer something the engine will reject.
 */
const GroupBySection = ({ join, document, set }: GroupBySectionProps) => {
  const grouping = isAggregating(join)
  const available = preGroupColumns(document, join.name)
  const aggregates = join.aggregates ?? []

  const setAggregate = (index: number, patch: Partial<Aggregate>) =>
    set({ aggregates: aggregates.map((item, at) => (at === index ? { ...item, ...patch } : item)) })

  if (!grouping) {
    return (
      <div className="field-row">
        <label>Grouping</label>
        <button
          type="button"
          className="ghost"
          onClick={() =>
            // Switched straight into a valid shape: the contract requires keys
            // and aggregates together, so adding one adds both.
            set({
              groupBy: [available[0] ?? 'column'],
              aggregates: [{ column: available[1] ?? available[0] ?? 'column', fn: 'count' }],
            })
          }
        >
          Group and aggregate
        </button>
      </div>
    )
  }

  return (
    <>
      <div className="field-row">
        <label>Group by</label>
        <input
          type="text"
          className="mono"
          value={(join.groupBy ?? []).join(', ')}
          placeholder="region"
          onChange={(event) => set({ groupBy: list(event.target.value) })}
        />
      </div>

      {aggregates.map((aggregate, index) => {
        const problems = aggregateProblems(aggregate)
        return (
          <div className="field-row" key={index}>
            <label>{index === 0 ? 'Aggregates' : ''}</label>
            <div className="inline">
              <select
                value={aggregate.fn}
                onChange={(event) => setAggregate(index, { fn: event.target.value })}
              >
                {AGGREGATES.map((entry) => (
                  <option value={entry.name} key={entry.name} title={entry.description}>
                    {entry.name}
                  </option>
                ))}
              </select>
              <select
                value={aggregate.column}
                onChange={(event) => setAggregate(index, { column: event.target.value })}
              >
                {available.map((column) => (
                  <option value={column} key={column}>
                    {column}
                  </option>
                ))}
              </select>
              <input
                type="text"
                className="mono"
                value={aggregate.alias ?? ''}
                placeholder={aggregateOutputName({ ...aggregate, alias: undefined })}
                onChange={(event) =>
                  setAggregate(index, { alias: event.target.value.trim() || undefined })
                }
              />
              <button
                type="button"
                className="ghost"
                title="Remove this aggregate"
                onClick={() => {
                  const remaining = aggregates.filter((_, at) => at !== index)
                  // The last aggregate leaving takes the grouping with it: keys
                  // with nothing to aggregate is not a shape the contract has.
                  set(
                    remaining.length > 0
                      ? { aggregates: remaining }
                      : { aggregates: undefined, groupBy: undefined, having: undefined },
                  )
                }}
              >
                ×
              </button>
            </div>
            {problems.map((problem) => (
              <p className="hint error" key={problem.code}>
                {problem.message}
              </p>
            ))}
          </div>
        )
      })}

      <div className="field-row">
        <label />
        <button
          type="button"
          className="ghost"
          onClick={() =>
            set({
              aggregates: [...aggregates, { column: available[0] ?? 'column', fn: 'count' }],
            })
          }
        >
          Add aggregate
        </button>
      </div>

      <div className="field-row tall">
        <label>Having</label>
        <textarea
          rows={2}
          className="mono"
          placeholder="sum_amount > 1000"
          value={(join.having ?? []).join('\n')}
          onChange={(event) =>
            set({
              having: event.target.value.split('\n').map((line) => line.trim()).filter(Boolean),
            })
          }
        />
      </div>

      <p className="hint">
        This dataframe now produces <span className="mono">{groupedOutput(join).join(', ')}</span> —
        grouping drops every other column. <b>Having</b> filters the grouped rows and may name
        those output columns; <b>Filters</b> above still run on the rows going in.
      </p>
    </>
  )
}

interface TargetsSectionProps {
  document: PipelineDocument
  name: string
  targets: Target[]
  dispatch: (action: EditorAction) => void
  /** Output columns of the dataframe being written, for the rule pickers. */
  columns: string[]
}

const TargetsSection = ({ document, name, targets, dispatch, columns }: TargetsSectionProps) => (
  <div className="panel-section">
    <h4>Target loads · {targets.length}</h4>

    {targets.length === 0 && (
      <p className="hint">
        This dataframe is not written anywhere. Any named dataframe can be a target, not just the
        last one in a chain.
      </p>
    )}

    {targets.map((target) => {
      const index = document.pipeline.targets.indexOf(target)
      return (
        <div key={index}>
          <TargetEditor target={target} index={index} dispatch={dispatch} />
          <GuardEditor
            guard={target.when}
            owner={`This write to '${target.table}'`}
            parameters={document.pipeline.parameters ?? []}
            // A target may count the dataframe it writes — that is the point.
            dataframes={dataframeNames(document)}
            defaultDataframe={target.block}
            onChange={(guard) => dispatch({ type: 'setGuard', owner: { kind: 'target', index }, guard })}
          />
          <QualityEditor
            quality={target.quality}
            columns={columns}
            dataframe={target.block}
            catalog={target.catalog}
            onChange={(quality) =>
              dispatch({ type: 'setQuality', owner: { kind: 'target', index }, quality })
            }
          />
        </div>
      )
    })}

    <button
      className="button small"
      style={{ marginTop: 10 }}
      onClick={() => dispatch({ type: 'addTarget', block: name })}
    >
      + Add target load
    </button>
  </div>
)

const TargetEditor = ({
  target,
  index,
  dispatch,
}: {
  target: Target
  index: number
  dispatch: (action: EditorAction) => void
}) => {
  const load = target.load
  const setLoad = (patch: Partial<Load>) => dispatch({ type: 'setLoad', index, load: patch })

  return (
    <div className="target-card">
      <div className="target-card-head">
        <span className="chip green">{load.mode}</span>
        <button
          className="row-remove"
          title="Remove target"
          onClick={() => dispatch({ type: 'removeTarget', index })}
        >
          ×
        </button>
      </div>

      <div className="field-row">
        <label>Mode</label>
        <select
          value={load.mode}
          onChange={(event) =>
            dispatch({ type: 'setLoadMode', index, mode: event.target.value as LoadMode })
          }
        >
          {LOAD_MODES.map((mode) => (
            <option value={mode} key={mode}>
              {mode}
            </option>
          ))}
        </select>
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

      <div className="field-row">
        <label>Catalog</label>
        <input
          type="text"
          value={target.catalog}
          onChange={(event) => dispatch({ type: 'setTarget', index, target: { catalog: event.target.value } })}
        />
      </div>

      <div className="field-row">
        <label>Table</label>
        <input
          type="text"
          className="mono"
          value={target.table}
          onChange={(event) => dispatch({ type: 'setTarget', index, target: { table: event.target.value } })}
        />
      </div>

      {load.mode === 'overwrite' && (
        <div className="field-row">
          <label>Overwrite filter</label>
          <input
            type="text"
            className="mono"
            placeholder="business_date = '${business_date}'"
            value={load.overwriteFilter ?? ''}
            onChange={(event) => setLoad({ overwriteFilter: event.target.value || undefined })}
          />
        </div>
      )}

      {load.mode === 'scd2' && (
        <>
          <div className="field-row">
            <label>Keys</label>
            <input
              type="text"
              className="mono"
              value={(load.keys ?? []).join(', ')}
              onChange={(event) => setLoad({ keys: list(event.target.value) })}
            />
          </div>
          <div className="field-row">
            <label>Tracked</label>
            <input
              type="text"
              className="mono"
              value={(load.trackedColumns ?? []).join(', ')}
              onChange={(event) => setLoad({ trackedColumns: list(event.target.value) })}
            />
          </div>
          <div className="field-row">
            <label>Effective from</label>
            <input
              type="text"
              className="mono"
              value={load.effectiveFrom ?? ''}
              onChange={(event) => setLoad({ effectiveFrom: event.target.value })}
            />
          </div>
          <div className="field-row">
            <label>Effective to</label>
            <input
              type="text"
              className="mono"
              value={load.effectiveTo ?? ''}
              onChange={(event) => setLoad({ effectiveTo: event.target.value })}
            />
          </div>
          <div className="field-row">
            <label>Current flag</label>
            <input
              type="text"
              className="mono"
              value={load.currentFlag ?? ''}
              onChange={(event) => setLoad({ currentFlag: event.target.value })}
            />
          </div>
          <div className="field-row">
            <label>Deleted flag</label>
            <input
              type="text"
              className="mono"
              value={load.deletedFlag ?? ''}
              onChange={(event) => setLoad({ deletedFlag: event.target.value })}
            />
          </div>
          <p className="hint">
            Keys and tracked columns must be disjoint, and both name input columns. The deleted flag
            is a target column: a deletion closes the open version and marks it there, so no row is
            ever removed to express one.
          </p>

          <div className="field-row">
            <label>Deletes arrive by</label>
            <select
              value={load.deletes?.detectedBy ?? 'none'}
              onChange={(event) =>
                setLoad({
                  // A whole delete source, not a patch: each case forbids the
                  // others' fields, so switching must not leave the previous
                  // one's behind.
                  deletes: { detectedBy: event.target.value as DeleteDetection },
                })
              }
            >
              <option value="operation">an operation code</option>
              <option value="absence">absence from a full snapshot</option>
              <option value="none">this source never deletes</option>
            </select>
          </div>

          {load.deletes?.detectedBy === 'operation' && (
            <>
              <div className="field-row">
                <label>Operation column</label>
                <input
                  type="text"
                  className="mono"
                  value={load.deletes.operationColumn ?? ''}
                  onChange={(event) =>
                    setLoad({ deletes: { ...load.deletes!, operationColumn: event.target.value } })
                  }
                />
              </div>
              <div className="field-row">
                <label>Delete codes</label>
                <input
                  type="text"
                  className="mono"
                  value={(load.deletes.codes ?? []).join(', ')}
                  onChange={(event) =>
                    setLoad({ deletes: { ...load.deletes!, codes: list(event.target.value) } })
                  }
                />
              </div>
            </>
          )}

          {load.deletes?.detectedBy === 'absence' && (
            <>
              <div className="field-row">
                <label>Snapshot-at parameter</label>
                <input
                  type="text"
                  className="mono"
                  value={load.deletes.snapshotAtParameter ?? ''}
                  onChange={(event) =>
                    setLoad({
                      deletes: { ...load.deletes!, snapshotAtParameter: event.target.value },
                    })
                  }
                />
              </div>
              <p className="hint warn">
                Every run must carry the whole population. A partial batch loaded this way closes
                every key it omits, because absence is the delete signal. The parameter dates those
                closures — an empty snapshot deletes everything and has no row to read an instant
                from.
              </p>
            </>
          )}

          {load.deletes?.detectedBy === 'none' && (
            <p className="hint">
              Nothing in this source ever deletes. If records can disappear from it, say how above —
              they would otherwise stay open forever.
            </p>
          )}
        </>
      )}

      {load.mode === 'cdc' && (
        <>
          <div className="field-row">
            <label>Keys</label>
            <input
              type="text"
              className="mono"
              value={(load.keys ?? []).join(', ')}
              onChange={(event) => setLoad({ keys: list(event.target.value) })}
            />
          </div>
          <div className="field-row">
            <label>Operation</label>
            <input
              type="text"
              className="mono"
              value={load.operationColumn ?? ''}
              onChange={(event) => setLoad({ operationColumn: event.target.value })}
            />
          </div>
          <div className="field-row">
            <label>Sequence</label>
            <input
              type="text"
              className="mono"
              value={load.sequenceColumn ?? ''}
              onChange={(event) => setLoad({ sequenceColumn: event.target.value })}
            />
          </div>
          {(['insert', 'update', 'delete'] as const).map((group) => (
            <div className="field-row" key={group}>
              <label>{group}</label>
              <input
                type="text"
                className="mono"
                value={(load.operations?.[group] ?? []).join(', ')}
                onChange={(event) =>
                  setLoad({
                    operations: { ...(load.operations ?? {}), [group]: list(event.target.value) },
                  })
                }
              />
            </div>
          ))}
          {target.format === 'delta' && (
            <p className="hint warn">
              Delta CDC accepts inserts only in v1 — update and delete operations are rejected by the
              engine.
            </p>
          )}
        </>
      )}

      {load.mode === 'overwrite' && (
        <p className="hint">Whole-table overwrite; dynamic partition overwrite is a future addition.</p>
      )}
    </div>
  )
}
