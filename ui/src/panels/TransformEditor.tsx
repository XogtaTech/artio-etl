/**
 * Typed transform editor (blueprint row 29, §3.3).
 *
 * The owning column is the implicit first argument and is never shown as one —
 * `substring` on `email` renders as `substring(email, 1, 3)` but the document
 * holds only the two declared args. Getting that wrong is how a UI produces
 * calls the engine reads differently from how they were authored.
 *
 * Every input is built from the registry's own metadata: an enum becomes a
 * select, a numeric bound becomes min/max, a `literal-or-column` argument gets
 * a kind toggle, and a variadic tail can be extended. Raw SQL is not accepted
 * anywhere, because a tagged literal/column pair is the only argument shape the
 * contract has.
 */

import { useMemo } from 'react'
import { FunctionCombobox } from './FunctionCombobox'
import { isWindowFunction } from '../state/registry'
import type { WindowOrder, WindowSpec } from '../state/pipeline'
import {
  BY_NAME,
  defaultArguments,
  isCurated,
  specFor,
  transformProblems,
  type ArgumentSpec,
} from '../state/registry'
import type { Column, JsonValue, Transform, TransformArg } from '../state/pipeline'

interface TransformEditorProps {
  column: Column
  onChange: (patch: Partial<Column>) => void
  onClose: () => void
}

export const TransformEditor = ({ column, onChange, onClose }: TransformEditorProps) => {
  const transform = column.transform
  const entry = transform ? BY_NAME.get(transform.fn) : undefined
  const problems = useMemo(() => (transform ? transformProblems(transform) : []), [transform])

  const setTransform = (next: Transform | undefined) => onChange({ transform: next })

  const pick = (name: string) => {
    if (!name) return setTransform(undefined)
    const chosen = BY_NAME.get(name)
    if (!chosen) return
    // Arguments are rebuilt for the new signature: keeping the previous call's
    // arguments would silently produce a call that means something else.
    const args = defaultArguments(chosen)
    const next: Transform = args.length > 0 ? { fn: name, args } : { fn: name }
    // The OVER clause carries between window functions — retyping rank into
    // dense_rank should not lose the partition someone just declared. Moving
    // to a scalar function drops it, because a scalar has no position to be
    // in.
    if (isWindowFunction(name)) {
      next.window = isWindowFunction(transform?.fn ?? '') && transform?.window
        ? transform.window
        : { orderBy: [] }
    }
    setTransform(next)
  }

  const setArgument = (index: number, argument: TransformArg) => {
    if (!transform) return
    const args = [...(transform.args ?? [])]
    args[index] = argument
    setTransform({ ...transform, args })
  }

  const removeArgument = (index: number) => {
    if (!transform) return
    const args = (transform.args ?? []).filter((_, position) => position !== index)
    setTransform({ ...transform, args: args.length > 0 ? args : undefined })
  }

  const appendArgument = () => {
    if (!transform) return
    const args = [...(transform.args ?? [])]
    const spec = specFor(entry, args.length)
    args.push({
      kind: spec?.kind === 'column' ? 'column' : 'literal',
      value: spec?.kind === 'column' ? '' : '',
    })
    setTransform({ ...transform, args })
  }

  const declared = entry?.arguments ?? []
  const variadic = declared.length > 0 && declared[declared.length - 1].variadic === true
  const supplied = transform?.args ?? []
  const canAppend = Boolean(entry) && (!isCurated(entry!) || variadic || supplied.length < declared.length)

  return (
    <div className="transform-editor">
      <div className="transform-editor-head">
        <span className="label">Transform · {column.name}</span>
        <button className="row-remove" onClick={onClose} title="Close">
          ×
        </button>
      </div>

      <div className="field-row">
        <label>Function</label>
        <FunctionCombobox
          value={transform?.fn}
          onPick={pick}
          onClear={() => setTransform(undefined)}
          // A column with no transform is here to get one; typing should work
          // immediately rather than after a click.
          autoFocus={!transform}
        />
      </div>

      {transform && isWindowFunction(transform.fn) && (
        <WindowSection
          window={transform.window}
          onChange={(window) => setTransform({ ...transform, window })}
        />
      )}

      {entry && (
        <>
          <p className="hint" style={{ marginTop: 8 }}>
            {entry.description}
            {!isCurated(entry) && (
              <>
                {' '}
                <span className="chip gray" style={{ marginLeft: 4 }}>
                  custom tier
                </span>
              </>
            )}
          </p>

          <div className="call-preview mono">
            {entry.name}({[column.name, ...supplied.map(preview)].join(', ')})
          </div>

          {isCurated(entry) && declared.length === 0 && (
            <p className="hint">Takes no arguments beyond the column it applies to.</p>
          )}

          {!isCurated(entry) && (
            <p className="hint warn">
              No reviewed signature, so arguments are not type-checked here — the engine confirms the
              name and the tagged shape only. Promote it into the overlay to get a form.
            </p>
          )}

          {supplied.map((argument, index) => (
            <ArgumentRow
              key={index}
              index={index}
              argument={argument}
              spec={specFor(entry, index)}
              problem={problems.find((problem) => problem.argument === index)?.message}
              onChange={(next) => setArgument(index, next)}
              onRemove={
                specFor(entry, index)?.required && isCurated(entry)
                  ? undefined
                  : () => removeArgument(index)
              }
            />
          ))}

          {canAppend && (
            <button className="button small" style={{ marginTop: 8 }} onClick={appendArgument}>
              + Add argument
            </button>
          )}

          {problems
            .filter((problem) => problem.argument < 0)
            .map((problem) => (
              <p className="hint warn" key={problem.message}>
                {problem.message}
              </p>
            ))}
        </>
      )}
    </div>
  )
}

const preview = (argument: TransformArg): string =>
  argument.kind === 'column' ? String(argument.value) : JSON.stringify(argument.value)

// The OVER clause editor: optional partition keys and a required order list.
// Both reference source columns by name; existence is checked by the engine,
// which knows the block's inputs.
const WindowSection = ({
  window,
  onChange,
}: {
  window?: WindowSpec
  onChange: (next: WindowSpec) => void
}) => {
  const partitionText = (window?.partitionBy ?? []).join(', ')
  const orders = window?.orderBy ?? []

  const setPartition = (text: string) => {
    const names = text
      .split(',')
      .map((name) => name.trim())
      .filter((name) => name !== '')
    onChange({ ...window, partitionBy: names.length > 0 ? names : undefined })
  }

  const setOrders = (next: WindowOrder[]) => onChange({ ...window, orderBy: next })

  return (
    <div className="field" style={{ marginTop: 10 }}>
      <label>Partition by (optional, comma-separated)</label>
      <input
        value={partitionText}
        placeholder="e.g. cust_id, region"
        onChange={(event) => setPartition(event.target.value)}
      />

      <label style={{ marginTop: 8 }}>Order by</label>
      {orders.map((order, index) => (
        <div className="field-row" key={index}>
          <input
            value={order.column}
            placeholder="column"
            onChange={(event) => {
              const next = [...orders]
              next[index] = { ...order, column: event.target.value }
              setOrders(next)
            }}
          />
          <label style={{ whiteSpace: 'nowrap' }}>
            <input
              type="checkbox"
              checked={order.desc === true}
              onChange={(event) => {
                const next = [...orders]
                next[index] = { ...order, desc: event.target.checked || undefined }
                setOrders(next)
              }}
            />{' '}
            desc
          </label>
          <button
            className="row-remove"
            title="Remove"
            onClick={() => setOrders(orders.filter((_, position) => position !== index))}
          >
            ×
          </button>
        </div>
      ))}
      <button
        className="button small"
        onClick={() => setOrders([...orders, { column: '' }])}
      >
        + order by
      </button>
    </div>
  )
}

interface ArgumentRowProps {
  index: number
  argument: TransformArg
  spec?: ArgumentSpec
  problem?: string
  onChange: (argument: TransformArg) => void
  onRemove?: () => void
}

const ArgumentRow = ({ index, argument, spec, problem, onChange, onRemove }: ArgumentRowProps) => {
  const label = spec ? spec.name : `arg ${index + 1}`
  const kindLocked = spec && spec.kind !== 'literal-or-column'

  return (
    <div className="argument-row">
      <div className="argument-head">
        <span className="argument-name mono">{label}</span>
        {spec?.required && <span className="chip gray">required</span>}
        {spec?.variadic && <span className="chip gray">variadic</span>}
        {!kindLocked && (
          <select
            className="kind-select"
            value={argument.kind}
            onChange={(event) =>
              onChange({
                kind: event.target.value as TransformArg['kind'],
                // Switching kind changes what the value means, so it resets
                // rather than reinterpreting the previous one.
                value: event.target.value === 'column' ? '' : '',
              })
            }
          >
            <option value="literal">literal</option>
            <option value="column">column</option>
          </select>
        )}
        {kindLocked && <span className="chip gray">{spec!.kind}</span>}
        {onRemove && (
          <button className="row-remove" onClick={onRemove} title="Remove argument">
            ×
          </button>
        )}
      </div>

      <ValueInput
        argument={argument}
        spec={spec}
        onChange={(value) => onChange({ ...argument, value })}
      />

      {problem && <div className="argument-problem">{problem}</div>}
      {spec && !problem && (
        <div className="argument-hint">
          {argument.kind === 'column'
            ? 'a column present after projection'
            : [
                spec.types.join(' | '),
                spec.minimum !== undefined ? `min ${spec.minimum}` : '',
                spec.maximum !== undefined ? `max ${spec.maximum}` : '',
              ]
                .filter(Boolean)
                .join(' · ')}
        </div>
      )}
    </div>
  )
}

const ValueInput = ({
  argument,
  spec,
  onChange,
}: {
  argument: TransformArg
  spec?: ArgumentSpec
  onChange: (value: JsonValue) => void
}) => {
  if (argument.kind === 'column') {
    return (
      <input
        type="text"
        className="mono"
        placeholder="column_name"
        value={String(argument.value ?? '')}
        onChange={(event) => onChange(event.target.value)}
      />
    )
  }

  if (spec?.enum && spec.enum.length > 0) {
    return (
      <select
        value={String(argument.value)}
        onChange={(event) => {
          const chosen = spec.enum!.find((option) => String(option) === event.target.value)
          onChange(chosen ?? event.target.value)
        }}
      >
        {spec.enum.map((option) => (
          <option value={String(option)} key={String(option)}>
            {String(option)}
          </option>
        ))}
      </select>
    )
  }

  const numeric = spec?.types.every((type) => type === 'integer' || type === 'number')
  if (numeric) {
    return (
      <input
        type="number"
        min={spec?.minimum}
        max={spec?.maximum}
        step={spec?.types.includes('number') ? 'any' : 1}
        value={typeof argument.value === 'number' ? argument.value : ''}
        onChange={(event) =>
          onChange(event.target.value === '' ? '' : Number(event.target.value))
        }
      />
    )
  }

  const boolean = spec?.types.length === 1 && spec.types[0] === 'boolean'
  if (boolean) {
    return (
      <label className="inline-check">
        <input
          className="check"
          type="checkbox"
          checked={argument.value === true}
          onChange={(event) => onChange(event.target.checked)}
        />
        <span className="hint" style={{ margin: 0 }}>
          {String(argument.value === true)}
        </span>
      </label>
    )
  }

  return (
    <input
      type="text"
      className="mono"
      value={typeof argument.value === 'string' ? argument.value : String(argument.value ?? '')}
      onChange={(event) => onChange(event.target.value)}
    />
  )
}
