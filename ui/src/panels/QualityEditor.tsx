/**
 * Authoring data quality rules, and the destination they require.
 *
 * The dead-letter fields are not a section an author can skip: adding rules
 * creates them, and clearing them makes the document invalid immediately rather
 * than at 3am (ADR 0005). That is the same reasoning the schema encodes — this
 * panel just makes it visible while typing instead of on save.
 *
 * Column rules pick from the columns the dataframe actually produces, so a rule
 * cannot name a column that will not exist. Row rules are SQL predicates, the
 * same shape as a join filter, with `${parameter}` rendered as an escaped
 * literal by the engine rather than pasted in.
 */

import { useState } from 'react'
import type {
  ColumnRule,
  FailureAction,
  Quality,
  RowRule,
  RuleKind,
} from '../state/pipeline'
import { newQuality } from '../state/editor'

const KINDS: Array<{ kind: RuleKind; label: string; hint: string }> = [
  { kind: 'notNull', label: 'not null', hint: 'every row has a value' },
  { kind: 'unique', label: 'unique', hint: 'no value appears twice' },
  { kind: 'inSet', label: 'in set', hint: 'one of the listed values' },
  { kind: 'between', label: 'between', hint: 'within a numeric range' },
  { kind: 'matches', label: 'matches', hint: 'matches a regular expression' },
  { kind: 'maxLength', label: 'max length', hint: 'no longer than n characters' },
]

const ACTIONS: Array<{ action: FailureAction; hint: string }> = [
  { action: 'fail', hint: 'stop before the write; rejected rows are still captured' },
  { action: 'warn', hint: 'write everything and record the failures' },
  { action: 'quarantine', hint: 'write the passing rows, divert the rest' },
]

const list = (value: string): string[] =>
  value.split(',').map((part) => part.trim()).filter(Boolean)

interface QualityEditorProps {
  quality?: Quality
  columns: string[]
  dataframe: string
  catalog: string
  onChange: (quality: Quality | undefined) => void
}

export const QualityEditor = ({
  quality,
  columns,
  dataframe,
  catalog,
  onChange,
}: QualityEditorProps) => {
  const [confirmingRemoval, setConfirmingRemoval] = useState(false)

  if (!quality) {
    return (
      <div className="panel-section">
        <h4>Data quality</h4>
        <p className="hint" style={{ marginTop: 0 }}>
          No rules. Adding them also creates a dead-letter table — the contract
          requires one, because a rule that rejects rows without saying where they
          went turns a data problem into an invisible one.
        </p>
        <button
          className="button small"
          style={{ marginTop: 10 }}
          onClick={() => onChange(newQuality(dataframe, catalog, columns[0]))}
        >
          + Add quality rules
        </button>
      </div>
    )
  }

  const set = (patch: Partial<Quality>) => onChange({ ...quality, ...patch })
  const columnRules = quality.columns ?? []
  const rowRules = quality.rows ?? []

  const setColumnRule = (index: number, patch: Partial<ColumnRule>) =>
    set({ columns: columnRules.map((rule, at) => (at === index ? { ...rule, ...patch } : rule)) })

  const setRowRule = (index: number, patch: Partial<RowRule>) =>
    set({ rows: rowRules.map((rule, at) => (at === index ? { ...rule, ...patch } : rule)) })

  return (
    <div className="panel-section">
      <h4>Data quality · {columnRules.length + rowRules.length} rule(s)</h4>

      <div className="field-row">
        <label>On failure</label>
        <select
          value={quality.onFailure ?? 'fail'}
          onChange={(event) => set({ onFailure: event.target.value as FailureAction })}
        >
          {ACTIONS.map(({ action }) => (
            <option value={action} key={action}>
              {action}
            </option>
          ))}
        </select>
      </div>
      <p className="hint" style={{ marginTop: 0 }}>
        {ACTIONS.find(({ action }) => action === (quality.onFailure ?? 'fail'))?.hint}
      </p>

      {/* Required, and shown first: the rules mean nothing without it. */}
      <div className="dead-letter">
        <div className="label">Dead-letter table</div>
        <div className="field-row">
          <label>Catalog</label>
          <input
            type="text"
            value={quality.deadLetter.catalog}
            onChange={(event) =>
              set({ deadLetter: { ...quality.deadLetter, catalog: event.target.value } })
            }
          />
        </div>
        <div className="field-row">
          <label>Table</label>
          <input
            type="text"
            className="mono"
            value={quality.deadLetter.table}
            onChange={(event) =>
              set({ deadLetter: { ...quality.deadLetter, table: event.target.value } })
            }
          />
        </div>
        <div className="field-row">
          <label>Format</label>
          <select
            value={quality.deadLetter.format}
            onChange={(event) =>
              set({
                deadLetter: {
                  ...quality.deadLetter,
                  format: event.target.value as 'iceberg' | 'delta',
                },
              })
            }
          >
            <option value="iceberg">iceberg</option>
            <option value="delta">delta</option>
          </select>
        </div>
        <p className="hint">
          Rejected rows land here under every action, including <b>fail</b> — a run
          stopped by a rule is the one whose rows you need to see.
        </p>
      </div>

      <h4 style={{ marginTop: 16 }}>Column rules</h4>
      {columnRules.map((rule, index) => (
        <div className="rule-card" key={index}>
          <div className="rule-head">
            <select
              value={rule.column}
              onChange={(event) => setColumnRule(index, { column: event.target.value })}
              aria-label="Column"
            >
              {[rule.column, ...columns.filter((name) => name !== rule.column)].map((name) => (
                <option value={name} key={name}>
                  {name}
                </option>
              ))}
            </select>
            <select
              value={rule.kind}
              onChange={(event) =>
                // A kind change drops the previous kind's fields; leaving them
                // would let a `matches` pattern travel silently into a `between`.
                setColumnRule(index, {
                  ...blankRule(rule.column),
                  kind: event.target.value as RuleKind,
                })
              }
              aria-label="Rule"
            >
              {KINDS.map(({ kind, label }) => (
                <option value={kind} key={kind}>
                  {label}
                </option>
              ))}
            </select>
            <button
              className="row-remove"
              title="Remove rule"
              onClick={() => set({ columns: columnRules.filter((_, at) => at !== index) })}
            >
              ×
            </button>
          </div>

          <RuleArguments rule={rule} onChange={(patch) => setColumnRule(index, patch)} />

          <div className="field-row">
            <label>Tolerance</label>
            <input
              type="number"
              min={0}
              max={1}
              step={0.001}
              value={rule.tolerance ?? 0}
              onChange={(event) => {
                // An explicit 0 is a real answer ("no failures tolerated"),
                // not an empty field; only blank clears it.
                const v = event.target.value
                setColumnRule(index, { tolerance: v === '' ? undefined : Number(v) })
              }}
            />
          </div>
          <div className="argument-hint">
            {rule.tolerance
              ? `up to ${(rule.tolerance * 100).toFixed(1)}% of rows may fail`
              : 'zero: one bad row fails the rule'}
          </div>
        </div>
      ))}

      <button
        className="button small"
        onClick={() =>
          set({ columns: [...columnRules, { column: columns[0] ?? 'id', kind: 'notNull' }] })
        }
      >
        + Column rule
      </button>

      <h4 style={{ marginTop: 16 }}>Row rules</h4>
      {rowRules.map((rule, index) => (
        <div className="rule-card" key={index}>
          <div className="rule-head">
            <input
              type="text"
              className="mono"
              value={rule.name}
              placeholder="rule_name"
              onChange={(event) => setRowRule(index, { name: event.target.value })}
              aria-label="Rule name"
            />
            <button
              className="row-remove"
              title="Remove rule"
              onClick={() => set({ rows: rowRules.filter((_, at) => at !== index) })}
            >
              ×
            </button>
          </div>
          <textarea
            rows={2}
            className="mono"
            placeholder="amount > 0"
            value={rule.expression}
            onChange={(event) => setRowRule(index, { expression: event.target.value })}
          />
        </div>
      ))}

      <button
        className="button small"
        onClick={() =>
          set({
            rows: [...rowRules, { name: `rule_${rowRules.length + 1}`, expression: '1 = 1' }],
          })
        }
      >
        + Row rule
      </button>
      <p className="hint">
        A row rule is SQL, like a join filter. <code className="mono">${'{parameter}'}</code>{' '}
        becomes an escaped literal — it is never pasted in as text.
      </p>

      <div style={{ marginTop: 14 }}>
        {confirmingRemoval ? (
          <>
            <span className="hint">Remove all rules and the dead-letter table?</span>
            <div style={{ display: 'flex', gap: 6, marginTop: 6 }}>
              <button className="button small danger" onClick={() => onChange(undefined)}>
                Remove
              </button>
              <button className="button small" onClick={() => setConfirmingRemoval(false)}>
                Keep
              </button>
            </div>
          </>
        ) : (
          <button className="button small" onClick={() => setConfirmingRemoval(true)}>
            Remove quality
          </button>
        )}
      </div>
    </div>
  )
}

/** A rule stripped back to its identity, so a kind change carries nothing over. */
const blankRule = (column: string): ColumnRule => ({ column, kind: 'notNull' })

const RuleArguments = ({
  rule,
  onChange,
}: {
  rule: ColumnRule
  onChange: (patch: Partial<ColumnRule>) => void
}) => {
  if (rule.kind === 'inSet') {
    return (
      <div className="field-row">
        <label>Values</label>
        <input
          type="text"
          className="mono"
          placeholder="SAVINGS, CHECKING"
          value={(rule.values ?? []).join(', ')}
          onChange={(event) => onChange({ values: list(event.target.value) })}
        />
      </div>
    )
  }

  if (rule.kind === 'between') {
    return (
      <>
        <div className="field-row">
          <label>Minimum</label>
          <input
            type="number"
            value={rule.minimum ?? ''}
            onChange={(event) =>
              onChange({ minimum: event.target.value === '' ? undefined : Number(event.target.value) })
            }
          />
        </div>
        <div className="field-row">
          <label>Maximum</label>
          <input
            type="number"
            value={rule.maximum ?? ''}
            onChange={(event) =>
              onChange({ maximum: event.target.value === '' ? undefined : Number(event.target.value) })
            }
          />
        </div>
      </>
    )
  }

  if (rule.kind === 'matches') {
    return (
      <div className="field-row">
        <label>Pattern</label>
        <input
          type="text"
          className="mono"
          placeholder="^[^@]+@[^@]+$"
          value={rule.pattern ?? ''}
          onChange={(event) => onChange({ pattern: event.target.value })}
        />
      </div>
    )
  }

  if (rule.kind === 'maxLength') {
    return (
      <div className="field-row">
        <label>Length</label>
        <input
          type="number"
          min={1}
          value={rule.length ?? ''}
          onChange={(event) => {
            // Clamped here rather than left to validation: a typed 0 would
            // reject every non-empty value once the run got there.
            const n = Number(event.target.value)
            onChange({ length: event.target.value === '' || n < 1 ? undefined : n })
          }}
        />
      </div>
    )
  }

  return (
    <p className="argument-hint" style={{ marginTop: 0 }}>
      {KINDS.find(({ kind }) => kind === rule.kind)?.hint}
    </p>
  )
}
