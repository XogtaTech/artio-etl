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
  outputColumns,
  producedColumns,
  requiredVersion,
  ruleNames,
  type PipelineDocument,
  type Quality,
} from './pipeline'
import { transformProblems } from './registry'

export interface Problem {
  code: string
  path: string
  message: string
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

    ;(['left', 'right'] as const).forEach((side) => {
      if (!names.has(join[side])) {
        problems.push({
          code: 'JOIN_REFERENCE_NOT_FOUND',
          path: `/pipeline/joins/${index}/${side}`,
          message: `Join '${join.name}' references unknown dataframe '${join[side]}'.`,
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
  return problems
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
  const edges = new Map<string, string[]>()
  document.pipeline.blocks.forEach((block) => edges.set(block.name, []))
  ;(document.pipeline.joins ?? []).forEach((join) => edges.set(join.name, [join.left, join.right]))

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
