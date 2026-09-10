/**
 * Client-side validation against the shared contract (blueprint §14).
 *
 * The schema imported here is the same file the engine validates with — not a
 * copy — so the editor cannot accept a document the engine will reject. Ajv
 * covers structure; the semantic rules JSON Schema cannot express (unique
 * names, resolved references, no cycles) are checked below, mirroring the
 * engine's semantic stage so the author sees them while editing rather than in
 * CI.
 */

// Draft 2020-12 specifically: Ajv's default export is draft-07 and would
// reject the contract's `$schema`. The editor validates with the same dialect
// the engine does.
import Ajv2020 from 'ajv/dist/2020'
import type { ErrorObject } from 'ajv'
import schema from '@schemas/pipeline.schema.json'
import {
  dataframeNames,
  joinInputs,
  outputColumns,
  producedColumns,
  requiredVersion,
  ruleNames,
  type Guard,
  type PipelineDocument,
  type Quality,
} from './pipeline'
import { transformProblems } from './registry'

export interface Problem {
  code: string
  path: string
  message: string
}

/** Resolve the validator's JSON pointer, not human-readable error wording.
 * Targets are configured on their producing dataframe; pipeline-wide or
 * dangling references deliberately fall back to the pipeline inspector. */
export const problemNode = (document: PipelineDocument, path: string): string | null => {
  const match = /^\/pipeline\/(blocks|joins|targets)\/(0|[1-9]\d*)(?:\/|$)/.exec(path)
  if (!match) return null
  const index = Number(match[2])
  const name = match[1] === 'blocks' ? document.pipeline.blocks[index]?.name
    : match[1] === 'joins' ? document.pipeline.joins?.[index]?.name
      : document.pipeline.targets[index]?.block
  return name && dataframeNames(document).includes(name) ? name : null
}

// `strict: false`: the schema uses if/then discriminators (ADR 0001) that Ajv's
// strict mode flags as ambiguous even though they are exactly what the contract
// specifies.
const ajv = new Ajv2020({ allErrors: true, strict: false })
const validator = ajv.compile(schema as object)

const structural = (document: PipelineDocument): Problem[] => {
  if (validator(document)) return []
  return (validator.errors ?? []).map((error: ErrorObject) => ({
    code: 'SCHEMA_VIOLATION',
    path: error.instancePath || '/',
    message: `${error.message ?? 'is invalid'}${
      error.params && 'additionalProperty' in error.params
        ? ` (${String(error.params.additionalProperty)})`
        : ''
    }`,
  }))
}

const semantic = (document: PipelineDocument): Problem[] => {
  const problems: Problem[] = []
  const seen = new Set<string>()

  document.pipeline.blocks.forEach((block, index) => {
    if (seen.has(block.name)) {
      problems.push({
        code: 'DUPLICATE_DATAFRAME_NAME',
        path: `/pipeline/blocks/${index}/name`,
        message: `Dataframe '${block.name}' is already produced by another block or join.`,
      })
    }
    seen.add(block.name)

    const outputs = new Set<string>()
    outputColumns(block).forEach((name) => {
      if (outputs.has(name)) {
        problems.push({
          code: 'DUPLICATE_OUTPUT_COLUMN',
          path: `/pipeline/blocks/${index}/columns`,
          message: `Block '${block.name}' produces column '${name}' more than once.`,
        })
      }
      outputs.add(name)
    })

    // Registry membership and argument constraints, checked with the same
    // registry the engine executes from.
    ;(block.columns ?? []).forEach((column, position) => {
      if (!column.transform) return
      transformProblems(column.transform).forEach((problem) => {
        problems.push({
          code: problem.code,
          path:
            problem.argument >= 0
              ? `/pipeline/blocks/${index}/columns/${position}/transform/args/${problem.argument}`
              : `/pipeline/blocks/${index}/columns/${position}/transform/fn`,
          message: `Column '${column.name}': ${problem.message}`,
        })
      })
    })
  })

  const names = new Set(dataframeNames(document))
  ;(document.pipeline.joins ?? []).forEach((join, index) => {
    if (seen.has(join.name)) {
      problems.push({
        code: 'DUPLICATE_DATAFRAME_NAME',
        path: `/pipeline/joins/${index}/name`,
        message: `Dataframe '${join.name}' is already produced by another block or join.`,
      })
    }
    seen.add(join.name)

    joinInputs(join).forEach((reference, position) => {
      const side = position === 0 ? 'left' : 'right'
      if (!names.has(reference)) {
        problems.push({
          code: 'JOIN_REFERENCE_NOT_FOUND',
          path: `/pipeline/joins/${index}/${side}`,
          message: `Join '${join.name}' references unknown dataframe '${reference}'.`,
        })
      }
    })

    if (join.type === 'cross' && (join.using ?? []).length > 0) {
      problems.push({
        code: 'JOIN_KEY_NOT_FOUND',
        path: `/pipeline/joins/${index}/using`,
        message: 'A cross join does not take join keys.',
      })
    }
  })

  document.pipeline.targets.forEach((target, index) => {
    if (!names.has(target.block)) {
      problems.push({
        code: 'TARGET_REFERENCE_NOT_FOUND',
        path: `/pipeline/targets/${index}/block`,
        message: `Target references unknown dataframe '${target.block}'.`,
      })
    }
  })

  problems.push(...cycles(document))
  problems.push(...quality(document))
  problems.push(...guards(document))
  return problems
}

/**
 * `when` guards, checked the way the engine's semantic stage checks them.
 *
 * A guard is the field whose mistakes hide: a comparison against a value the
 * parameter can never hold does not fail, it silently skips a branch, and the
 * pipeline "works" while quietly writing nothing (ADR 0006). Catching it here
 * is the difference between a red squiggle and an empty table.
 */
const guards = (document: PipelineDocument): Problem[] => {
  const problems: Problem[] = []
  const declared = new Map(
    (document.pipeline.parameters ?? []).map((parameter) => [parameter.name, parameter.type]),
  )
  const names = new Set(dataframeNames(document))

  const check = (guard: Guard | undefined, path: string, owner: string | null) => {
    if (!guard) return
    if (guard.kind === 'rowCount') {
      if (!guard.dataframe || !names.has(guard.dataframe)) {
        problems.push({
          code: 'GUARD_REFERENCE_NOT_FOUND',
          path,
          message: `Guard references unknown dataframe '${guard.dataframe ?? ''}'.`,
        })
        return
      }
      // A target may count the dataframe it writes; a block or join cannot
      // count itself, because it would have to exist before it runs.
      if (owner !== null && guard.dataframe === owner) {
        problems.push({
          code: 'GUARD_SELF_REFERENCE',
          path,
          message: `Guard on '${owner}' counts its own rows, which cannot be known before it runs.`,
        })
      }
      return
    }

    const type = guard.parameter ? declared.get(guard.parameter) : undefined
    if (!type) {
      problems.push({
        code: 'GUARD_PARAMETER_NOT_FOUND',
        path,
        message: `Guard references undeclared parameter '${guard.parameter ?? ''}'.`,
      })
      return
    }

    const message = guardValueProblem(guard, type)
    if (message) {
      problems.push({ code: 'GUARD_VALUE_TYPE_MISMATCH', path, message })
    }
  }

  document.pipeline.blocks.forEach((block, index) =>
    check(block.when, `/pipeline/blocks/${index}/when`, block.name),
  )
  ;(document.pipeline.joins ?? []).forEach((join, index) =>
    check(join.when, `/pipeline/joins/${index}/when`, join.name),
  )
  document.pipeline.targets.forEach((target, index) =>
    check(target.when, `/pipeline/targets/${index}/when`, null),
  )

  return problems
}

/** Whether a guard's literal is something its parameter's type could hold. */
const guardValueProblem = (guard: Guard, type: string): string | null => {
  if (ORDERED_OPERATORS.includes(guard.operator) && type === 'boolean') {
    return `Operator '${guard.operator}' needs an ordering, and 'boolean' has none — use 'is' or 'is not'.`
  }
  const literals = Array.isArray(guard.value) ? guard.value : [guard.value]
  if (literals.length === 0) return 'A membership guard needs at least one value.'
  for (const literal of literals) {
    if (!literalFits(literal, type)) {
      return `Value '${String(literal)}' is not a valid ${type}, so parameter '${guard.parameter}' could never equal it.`
    }
  }
  return null
}

const ORDERED_OPERATORS = ['greaterThan', 'greaterOrEqual', 'lessThan', 'lessOrEqual']

/**
 * Mirrors the engine's coercion: a literal is accepted if a supplied value of
 * that type could have been written the same way. A looser rule here would let
 * the editor pass a guard the engine rejects.
 */
const literalFits = (literal: string | number | boolean, type: string): boolean => {
  const text = String(literal)
  switch (type) {
    case 'boolean':
      return typeof literal === 'boolean'
    case 'int':
    case 'bigint':
      return typeof literal !== 'boolean' && /^-?\d+$/.test(text.trim())
    case 'decimal':
      return typeof literal !== 'boolean' && !Number.isNaN(Number(text.trim())) && text.trim() !== ''
    case 'date':
      return /^\d{4}-\d{2}-\d{2}$/.test(text.trim())
    case 'timestamp':
      return !Number.isNaN(Date.parse(text.trim()))
    default:
      return typeof literal === 'string'
  }
}

/**
 * Quality rules, checked the way the engine's semantic stage checks them: a
 * rule must name a column the dataframe produces, a rule name must be unique,
 * and the dead-letter table must not be the target it protects.
 */
const quality = (document: PipelineDocument): Problem[] => {
  const problems: Problem[] = []

  const check = (spec: Quality | undefined, available: string[], path: string, owner: string) => {
    if (!spec) return
    const columns = new Set(available)
    ;(spec.columns ?? []).forEach((rule, index) => {
      if (available.length > 0 && !columns.has(rule.column)) {
        problems.push({
          code: 'COLUMN_NOT_FOUND',
          path: `${path}/columns/${index}/column`,
          message: `Quality rule names column '${rule.column}', which '${owner}' does not produce.`,
        })
      }
    })

    const names = ruleNames(spec)
    names.forEach((name, index) => {
      if (names.indexOf(name) !== index) {
        problems.push({
          code: 'DUPLICATE_OUTPUT_COLUMN',
          path,
          message: `Rule '${name}' is declared more than once; its results would be indistinguishable.`,
        })
      }
    })
  }

  document.pipeline.blocks.forEach((block, index) =>
    check(block.quality, outputColumns(block), `/pipeline/blocks/${index}/quality`, block.name),
  )

  document.pipeline.targets.forEach((target, index) => {
    const path = `/pipeline/targets/${index}/quality`
    // The target may write a join, not only a block.
    check(target.quality, producedColumns(document, target.block), path, target.block)

    const deadLetter = target.quality?.deadLetter
    if (deadLetter && deadLetter.catalog === target.catalog && deadLetter.table === target.table) {
      problems.push({
        code: 'UNSUPPORTED_TARGET_COMBINATION',
        path: `${path}/deadLetter`,
        message:
          'The dead-letter table is the target itself; rejected rows would be written into the data they were rejected from.',
      })
    }
  })

  if (document.version !== requiredVersion(document)) {
    problems.push({
      code: 'UNSUPPORTED_VERSION',
      path: '/version',
      message: `This document needs version ${requiredVersion(document)}; it declares ${document.version}.`,
    })
  }

  return problems
}

/** Report one concrete cycle rather than the whole unresolved set. */
const cycles = (document: PipelineDocument): Problem[] => {
  // A guard's row count is a real dependency — the counted dataframe has to
  // exist first — so a guard can close a cycle just as a join can. A guard
  // naming its own node is left out: `guards` already reports that, and two
  // codes for one mistake would make an author fix it twice.
  const guardEdge = (guard: Guard | undefined, owner: string): string[] =>
    guard?.kind === 'rowCount' && guard.dataframe && guard.dataframe !== owner
      ? [guard.dataframe]
      : []

  const edges = new Map<string, string[]>()
  document.pipeline.blocks.forEach((block) => edges.set(block.name, guardEdge(block.when, block.name)))
  ;(document.pipeline.joins ?? []).forEach((join) =>
    edges.set(join.name, [...joinInputs(join), ...guardEdge(join.when, join.name)]),
  )

  const state = new Map<string, number>()
  const trail: string[] = []
  let found: string[] | null = null

  const visit = (name: string): boolean => {
    if (state.get(name) === 1) {
      found = [...trail.slice(trail.indexOf(name)), name]
      return true
    }
    if (state.get(name) === 2) return false
    state.set(name, 1)
    trail.push(name)
    for (const edge of edges.get(name) ?? []) {
      if (edges.has(edge) && visit(edge)) return true
    }
    trail.pop()
    state.set(name, 2)
    return false
  }

  for (const name of edges.keys()) {
    if (visit(name)) break
  }
  return found
    ? [
        {
          code: 'DEPENDENCY_CYCLE',
          path: '/pipeline/joins',
          message: `Dataframes form a cycle: ${(found as string[]).join(' -> ')}.`,
        },
      ]
    : []
}

/** Structural problems first: a semantic check on a malformed document lies. */
export const validateDocument = (document: PipelineDocument): Problem[] => {
  const structuralProblems = structural(document)
  return structuralProblems.length > 0 ? structuralProblems : semantic(document)
}
