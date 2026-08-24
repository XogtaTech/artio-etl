/**
 * Authoring a `when` guard — the condition deciding whether a node runs.
 *
 * The panel is built around the one distinction that matters (ADR 0006): a
 * parameter guard is answered before the run starts, so the engine's plan shows
 * which branch will execute; a row-count guard is a fact about data and is only
 * answered mid-run. An author choosing between them is choosing whether they
 * can see the decision in advance, so the panel says so rather than presenting
 * two interchangeable options.
 *
 * There is no expression box. A guard is one comparison, which is what lets the
 * editor check it against the parameter's declared type while it is being typed
 * instead of discovering at 3am that a branch silently never ran.
 */

import type {
  Guard,
  GuardOperator,
  Parameter,
} from '../state/pipeline'
import {
  GUARD_OPERATOR_LABELS,
  MEMBERSHIP_OPERATORS,
  ROW_COUNT_OPERATORS,
} from '../state/pipeline'
import { newGuard } from '../state/editor'

const PARAMETER_OPERATORS: GuardOperator[] = [
  'equals',
  'notEquals',
  'in',
  'notIn',
  'greaterThan',
  'greaterOrEqual',
  'lessThan',
  'lessOrEqual',
]

const list = (value: string): string[] =>
  value.split(',').map((part) => part.trim()).filter(Boolean)

interface GuardEditorProps {
  guard?: Guard
  /** What this guard is attached to, for the empty-state wording. */
  owner: string
  /** Declared parameters, the only ones a parameter guard may name. */
  parameters: Parameter[]
  /** Dataframes whose rows can be counted. Excludes the owner where illegal. */
  dataframes: string[]
  /** The dataframe a new guard should count by default. */
  defaultDataframe: string
  onChange: (guard: Guard | undefined) => void
}

export const GuardEditor = ({
  guard,
  owner,
  parameters,
  dataframes,
  defaultDataframe,
  onChange,
}: GuardEditorProps) => {
  if (!guard) {
    return (
      <div className="panel-section">
        <h4>Condition</h4>
        <p className="hint" style={{ marginTop: 0 }}>
          {owner} always runs. A condition can skip it — on a run parameter, so
          the plan shows which branch executes before anything starts, or on
          another dataframe's row count, which is the "don't write an empty
          batch" case.
        </p>
        <button
          className="button small"
          style={{ marginTop: 10 }}
          onClick={() => onChange(newGuard(defaultDataframe))}
        >
          + Add condition
        </button>
      </div>
    )
  }

  const set = (patch: Partial<Guard>) => onChange({ ...guard, ...patch })
  const operators = guard.kind === 'rowCount' ? ROW_COUNT_OPERATORS : PARAMETER_OPERATORS
  const membership = MEMBERSHIP_OPERATORS.includes(guard.operator)
  const declaredType = parameters.find((entry) => entry.name === guard.parameter)?.type

  /** Switching kind rebuilds the guard: the two shapes share no fields. */
  const switchKind = (kind: Guard['kind']) => {
    if (kind === guard.kind) return
    onChange(
      kind === 'rowCount'
        ? newGuard(dataframes[0] ?? defaultDataframe)
        : {
            kind: 'parameter',
            parameter: parameters[0]?.name ?? '',
            operator: 'equals',
            value: '',
          },
    )
  }

  return (
    <div className="panel-section">
      <h4>Condition</h4>

      <div className="field-row">
        <label>Depends on</label>
        <select value={guard.kind} onChange={(event) => switchKind(event.target.value as Guard['kind'])}>
          <option value="parameter">a run parameter</option>
          <option value="rowCount">a dataframe's row count</option>
        </select>
      </div>
      <p className="hint" style={{ marginTop: 0 }}>
        {guard.kind === 'parameter'
          ? 'Known before the run starts, so the plan already shows whether this runs.'
          : 'Known only once that dataframe has been built, so the plan keeps both branches and the engine decides during the run. Counting costs one pass over the data.'}
      </p>

      {guard.kind === 'parameter' ? (
        <div className="field-row">
          <label>Parameter</label>
          {parameters.length > 0 ? (
            <select
              value={guard.parameter ?? ''}
              onChange={(event) => set({ parameter: event.target.value })}
            >
              {parameters.map((parameter) => (
                <option value={parameter.name} key={parameter.name}>
                  {parameter.name} ({parameter.type})
                </option>
              ))}
            </select>
          ) : (
            <input
              type="text"
              className="mono"
              value={guard.parameter ?? ''}
              placeholder="declare a parameter first"
              onChange={(event) => set({ parameter: event.target.value })}
            />
          )}
        </div>
      ) : (
        <div className="field-row">
          <label>Rows in</label>
          <select
            value={guard.dataframe ?? ''}
            onChange={(event) => set({ dataframe: event.target.value })}
          >
            {dataframes.map((name) => (
              <option value={name} key={name}>
                {name}
              </option>
            ))}
          </select>
        </div>
      )}

      <div className="field-row">
        <label>Comparison</label>
        <select
          value={guard.operator}
          onChange={(event) => {
            const operator = event.target.value as GuardOperator
            // The two shapes of `value` are not interchangeable, so moving
            // between them converts rather than leaving a list where a scalar
            // belongs.
            const wasList = Array.isArray(guard.value)
            const nowList = MEMBERSHIP_OPERATORS.includes(operator)
            if (wasList === nowList) return set({ operator })
            set({
              operator,
              value: nowList
                ? [guard.value as string | number | boolean].filter((item) => item !== '')
                : (guard.value as Array<string | number | boolean>)[0] ?? '',
            })
          }}
        >
          {operators.map((operator) => (
            <option value={operator} key={operator}>
              {GUARD_OPERATOR_LABELS[operator]}
            </option>
          ))}
        </select>
      </div>

      <div className="field-row">
        <label>{membership ? 'One of' : 'Value'}</label>
        {guard.kind === 'rowCount' ? (
          <input
            type="number"
            min={0}
            value={typeof guard.value === 'number' ? guard.value : ''}
            onChange={(event) => {
              const n = Number(event.target.value)
              // A half-typed value renders as blank rather than NaN; the
              // clamp still applies once a number exists.
              if (event.target.value !== '' && !Number.isNaN(n)) {
                set({ value: Math.max(0, n) })
              }
            }}
          />
        ) : membership ? (
          <input
            type="text"
            className="mono"
            value={(guard.value as Array<string | number | boolean>).join(', ')}
            placeholder="full, delta"
            onChange={(event) => set({ value: list(event.target.value) })}
          />
        ) : declaredType === 'boolean' ? (
          <select
            value={String(guard.value)}
            onChange={(event) => set({ value: event.target.value === 'true' })}
          >
            <option value="true">true</option>
            <option value="false">false</option>
          </select>
        ) : (
          <input
            type="text"
            className="mono"
            value={String(guard.value)}
            onChange={(event) => set({ value: event.target.value })}
          />
        )}
      </div>
      {guard.kind === 'parameter' && declaredType && (
        <p className="hint" style={{ marginTop: 0 }}>
          Compared as <code className="mono">{declaredType}</code>, the type the
          parameter declares.
        </p>
      )}

      <button
        className="button danger small"
        style={{ marginTop: 12 }}
        onClick={() => onChange(undefined)}
      >
        Remove condition
      </button>
    </div>
  )
}
