/**
 * The transform registry, read by the editor exactly as the engine reads it.
 *
 * `schemas/transform-registry.json` is imported, not copied, so the picker
 * offers precisely what the engine can execute (ADR 0002). Curated entries
 * carry typed `arguments` and drive both the argument form and the checks
 * below; custom entries carry a signature only, so their arguments are entered
 * as tagged literal/column values and go unchecked per-argument — the same
 * bargain the engine makes.
 *
 * The checks mirror `validation/semantic._check_transforms`: same codes, same
 * conditions. An author should see a problem while editing, not in CI.
 */

import registry from '@schemas/transform-registry.json'
import type { Aggregate, JsonValue, Transform, TransformArg } from './pipeline'

/**
 * The aggregate vocabulary is a *separate* list from `functions`, and the
 * picker keeps them apart for the same reason the registry does: an aggregate
 * in a block's column transform has no group to reduce, and a transform in a
 * join's aggregates has nothing to do (ADR 0002, ADR 0008).
 */
export interface AggregateFunction {
  name: string
  description: string
  returnType: string
  inputTypes: string[]
  enabled: boolean
  disabledReason?: string
}

export const AGGREGATES: AggregateFunction[] = (
  (registry as { aggregates?: AggregateFunction[] }).aggregates ?? []
).filter((entry) => entry.enabled)

export const AGGREGATE_BY_NAME = new Map(AGGREGATES.map((entry) => [entry.name, entry]))

export type ArgumentKind = 'literal' | 'column' | 'literal-or-column'
export type JsonType = 'string' | 'integer' | 'number' | 'boolean' | 'null'

export interface ArgumentSpec {
  name: string
  kind: ArgumentKind
  types: JsonType[]
  required: boolean
  variadic?: boolean
  enum?: JsonValue[]
  minimum?: number
  maximum?: number
  pattern?: string
  default?: JsonValue
}

export interface TransformFunction {
  name: string
  group: string
  description: string
  returnType: string
  inputTypes: string[]
  enabled: boolean
  curated?: boolean
  signature?: string
  disabledReason?: string
  arguments?: ArgumentSpec[]
}

export const FUNCTIONS: TransformFunction[] = (
  registry as { functions: TransformFunction[] }
).functions.filter((entry) => entry.enabled)

export const BY_NAME = new Map(FUNCTIONS.map((entry) => [entry.name, entry]))

// Window functions register outside the scalar registry on the Go side; the
// generated catalog marks them so the picker and the editor can treat them
// as the OVER-clause family they are.
const WINDOW_ONLY = new Set(
  FUNCTIONS.filter((entry) => (entry as { windowOnly?: boolean }).windowOnly === true)
    .map((entry) => entry.name),
)

// The aggregates that run over a window (sum, avg, count, min, max) may omit
// the orderBy: the frame is then the whole partition.
const ORDER_OPTIONAL = new Set(
  FUNCTIONS.filter((entry) => (entry as { orderOptional?: boolean }).orderOptional === true)
    .map((entry) => entry.name),
)

/** True for the functions that require an OVER clause. */
export const isWindowFunction = (name: string): boolean => WINDOW_ONLY.has(name)

export const isCurated = (entry: TransformFunction): boolean => entry.curated !== false

/** Grouped for the picker: curated groups first, the custom tier last. */
export const GROUPED: Array<[string, TransformFunction[]]> = (() => {
  const groups = new Map<string, TransformFunction[]>()
  FUNCTIONS.forEach((entry) => {
    const list = groups.get(entry.group) ?? []
    list.push(entry)
    groups.set(entry.group, list)
  })
  return [...groups.entries()]
    .map(([group, entries]) => [group, entries.sort((a, b) => a.name.localeCompare(b.name))] as [string, TransformFunction[]])
    .sort(([a], [b]) => (a === 'custom' ? 1 : b === 'custom' ? -1 : a.localeCompare(b)))
})()

/** The spec that governs argument `index`, honouring a variadic tail. */
export const specFor = (
  entry: TransformFunction | undefined,
  index: number,
): ArgumentSpec | undefined => {
  const declared = entry?.arguments ?? []
  if (declared.length === 0) return undefined
  if (index < declared.length) return declared[index]
  const last = declared[declared.length - 1]
  return last.variadic ? last : undefined
}

const defaultValue = (spec: ArgumentSpec): JsonValue => {
  if (spec.default !== undefined) return spec.default
  if (spec.enum && spec.enum.length > 0) return spec.enum[0]
  const type = spec.types[0]
  if (type === 'integer' || type === 'number') return spec.minimum ?? 0
  if (type === 'boolean') return false
  if (type === 'null') return null
  return ''
}

/** Arguments a function needs to be well-formed the moment it is chosen. */
export const defaultArguments = (entry: TransformFunction): TransformArg[] =>
  (entry.arguments ?? [])
    .filter((spec) => spec.required)
    .map((spec) => ({
      kind: spec.kind === 'column' ? 'column' : 'literal',
      value: spec.kind === 'column' ? '' : defaultValue(spec),
    }))

export const describeCall = (transform: Transform): string => {
  const values = (transform.args ?? []).map((argument) =>
    argument.kind === 'column' ? String(argument.value) : JSON.stringify(argument.value),
  )
  const call = `${transform.fn}(${values.join(', ')})`
  if (!transform.window) return call
  // The OVER clause is part of what the call means; leaving it out would make
  // two different transforms read identically in the column table.
  const partition = transform.window.partitionBy ?? []
  const order = (transform.window.orderBy ?? [])
    .map((o) => (o.desc ? `${o.column} desc` : o.column))
  const parts = [
    partition.length > 0 ? `partition by ${partition.join(', ')}` : '',
    order.length > 0 ? `order by ${order.join(', ')}` : '',
  ].filter((part) => part !== '')
  // An empty clause still renders: the validation flags it, but the label
  // should already be honest about a half-declared transform.
  return `${call} over (${parts.join(' ')})`
}

export interface TransformProblem {
  code: string
  message: string
  /** Index into `args`, or -1 when the problem is about the call itself. */
  argument: number
}

export interface AggregateProblem {
  code: string
  message: string
}

/**
 * Why one aggregate would be rejected. Mirrors
 * `validation/semantic._check_aggregate_names`: same codes, same conditions,
 * including the message that distinguishes a transform from an unknown name.
 */
export const aggregateProblems = (aggregate: Aggregate): AggregateProblem[] => {
  const entry = AGGREGATE_BY_NAME.get(aggregate.fn)
  if (entry) return []
  if (BY_NAME.has(aggregate.fn)) {
    return [
      {
        code: 'UNKNOWN_AGGREGATE',
        message: `'${aggregate.fn}' is a transform, not an aggregate; it has no group to reduce. Apply it in a block's column transform instead.`,
      },
    ]
  }
  return [
    {
      code: 'UNKNOWN_AGGREGATE',
      message: `Aggregate '${aggregate.fn}' is not in the registry.`,
    },
  ]
}

const typeOf = (value: JsonValue): JsonType => {
  if (value === null) return 'null'
  if (typeof value === 'boolean') return 'boolean'
  if (typeof value === 'number') return Number.isInteger(value) ? 'integer' : 'number'
  return 'string'
}

const valueProblems = (spec: ArgumentSpec, argument: TransformArg, index: number): TransformProblem[] => {
  if (argument.kind === 'column') return []
  const problems: TransformProblem[] = []
  const actual = typeOf(argument.value)
  // An integer satisfies a `number` argument; the reverse does not hold.
  const accepted = spec.types.includes(actual) || (actual === 'integer' && spec.types.includes('number'))

  if (!accepted) {
    problems.push({
      code: 'TRANSFORM_ARGUMENT_TYPE',
      message: `Argument '${spec.name}' must be ${spec.types.join(' or ')}, not ${actual}.`,
      argument: index,
    })
    return problems
  }
  if (spec.enum && !spec.enum.some((option) => option === argument.value)) {
    problems.push({
      code: 'TRANSFORM_ARGUMENT_VALUE',
      message: `Argument '${spec.name}' must be one of ${spec.enum.map(String).join(', ')}.`,
      argument: index,
    })
  }
  if (typeof argument.value === 'number') {
    if (spec.minimum !== undefined && argument.value < spec.minimum) {
      problems.push({
        code: 'TRANSFORM_ARGUMENT_VALUE',
        message: `Argument '${spec.name}' must be at least ${spec.minimum}.`,
        argument: index,
      })
    }
    if (spec.maximum !== undefined && argument.value > spec.maximum) {
      problems.push({
        code: 'TRANSFORM_ARGUMENT_VALUE',
        message: `Argument '${spec.name}' must be at most ${spec.maximum}.`,
        argument: index,
      })
    }
  }
  if (spec.pattern && typeof argument.value === 'string' && !new RegExp(spec.pattern).test(argument.value)) { // nosemgrep: javascript.lang.security.audit.detect-non-literal-regexp.detect-non-literal-regexp -- the pattern comes from the bundled transform registry, not user input
    problems.push({
      code: 'TRANSFORM_ARGUMENT_VALUE',
      message: `Argument '${spec.name}' does not match ${spec.pattern}.`,
      argument: index,
    })
  }
  return problems
}

/** Every reason this call would be rejected. Mirrors the engine's checks. */
export const transformProblems = (transform: Transform): TransformProblem[] => {
  const entry = BY_NAME.get(transform.fn)
  if (!entry) {
    return [
      {
        code: 'UNKNOWN_TRANSFORM',
        message: `Transform '${transform.fn}' is not in the registry.`,
        argument: -1,
      },
    ]
  }
  // The window clause and the window functions are two halves of one
  // feature; either half alone is refused here exactly as the engine's
  // capability check refuses it at run time.
  const windowFn = WINDOW_ONLY.has(transform.fn)
  if (windowFn && !transform.window) {
    return [
      {
        code: 'WINDOW_REQUIRED',
        message: `'${transform.fn}' is a window function and needs an OVER clause with at least one order by.`,
        argument: -1,
      },
    ]
  }
  if (!windowFn && transform.window) {
    return [
      {
        code: 'WINDOW_ON_NON_WINDOW',
        message: `'${transform.fn}' is not a window function; it cannot have an OVER clause.`,
        argument: -1,
      },
    ]
  }
  if (windowFn && !ORDER_OPTIONAL.has(transform.fn) && (transform.window?.orderBy ?? []).length === 0) {
    return [
      {
        code: 'WINDOW_ORDER_REQUIRED',
        message: `Window functions need at least one order by column.`,
        argument: -1,
      },
    ]
  }
  if (!isCurated(entry)) return [] // No signature to check against (ADR 0002).

  const declared = entry.arguments ?? []
  const variadic = declared.length > 0 && declared[declared.length - 1].variadic === true
  const required = declared.filter((spec) => spec.required).length
  const supplied = transform.args ?? []

  if (supplied.length < required || (!variadic && supplied.length > declared.length)) {
    return [
      {
        code: 'TRANSFORM_ARGUMENT_COUNT',
        message: `Transform '${entry.name}' takes ${declared.length} argument(s) but ${supplied.length} were supplied.`,
        argument: -1,
      },
    ]
  }

  return supplied.flatMap((argument, index) => {
    const spec = specFor(entry, index)
    if (!spec) return []
    if (spec.kind !== 'literal-or-column' && argument.kind !== spec.kind) {
      return [
        {
          code: 'TRANSFORM_ARGUMENT_KIND',
          message: `Argument '${spec.name}' must be a ${spec.kind}.`,
          argument: index,
        },
      ]
    }
    return valueProblems(spec, argument, index)
  })
}
