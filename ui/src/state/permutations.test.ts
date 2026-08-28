/**
 * Permutation coverage for documents the designer can produce.
 *
 * Every case validates against `schemas/pipeline.schema.json` — the same file
 * the engine validates with, imported rather than copied — so a passing test
 * here means the engine would accept the document, not merely that the editor
 * is pleased with itself.
 *
 * The permutations are data, not prose: adding a source kind or a guard
 * operator is one line, which is why the matrix is exhaustive instead of
 * illustrative.
 */

import { describe, expect, it } from 'vitest'

import { validateDocument } from './validate'
import {
  dataframeNames,
  joinInputs,
  producedColumns,
  requiredVersion,
  ruleCount,
  type JoinType,
  type PipelineDocument,
} from './pipeline'
import {
  block,
  column,
  databaseSource,
  document,
  fileSource,
  join,
  load,
  parameterGuard,
  quality,
  rowCountGuard,
  target,
} from './factories'

const codes = (doc: PipelineDocument) => validateDocument(doc).map((problem) => problem.code)
const valid = (doc: PipelineDocument) => validateDocument(doc).length === 0

// --- 1. sources ------------------------------------------------------------

describe('source kinds', () => {
  it.each([
    ['jdbc table', databaseSource('jdbc', 'table')],
    ['jdbc sql', databaseSource('jdbc', 'sql')],
    ['odbc table', databaseSource('odbc', 'table')],
    ['odbc sql', databaseSource('odbc', 'sql')],
    ['file parquet', fileSource('parquet')],
    ['file orc', fileSource('orc')],
    ['file avro', fileSource('avro')],
  ])('%s produces a valid document', (_label, source) => {
    expect(valid(document({ blocks: [block('df_a', source)] }))).toBe(true)
  })

  it.each(['iceberg', 'delta'] as const)('%s catalog table produces a valid document', (kind) => {
    const source = { kind, catalog: 'lake', table: 'bronze.customers' }
    expect(valid(document({ blocks: [block('df_a', source)] }, '1.5'))).toBe(true)
  })

  it('csv requires explicit columns, because it has no reliable self-describing schema', () => {
    const withColumns = document({ blocks: [block('df_a', fileSource('csv'))] })
    expect(valid(withColumns)).toBe(true)

    const withoutColumns = document({
      blocks: [{ name: 'df_a', source: fileSource('csv') }],
    })
    expect(valid(withoutColumns)).toBe(false)
  })

  it('a connection reference may never be a URL', () => {
    const doc = document({
      blocks: [block('df_a', { ...fileSource('parquet'), connection: 's3://bucket' } as never)],
    })
    expect(valid(doc)).toBe(false)
  })
})

// --- 2. load modes ---------------------------------------------------------

describe('load modes', () => {
  it.each(['append', 'overwrite', 'scd2', 'cdc'])('%s validates', (mode) => {
    const doc = document({ targets: [target('df_a', { load: load(mode) })] })
    expect(validateDocument(doc)).toEqual([])
  })

  it('overwrite without its strategy is refused', () => {
    const doc = document({
      targets: [target('df_a', { load: { mode: 'overwrite' } as never })],
    })
    expect(valid(doc)).toBe(false)
  })

  it('scd2 without keys is refused', () => {
    const doc = document({
      targets: [target('df_a', {
        load: { mode: 'scd2', trackedColumns: ['email'], effectiveFrom: 'updated_dt' } as never,
      })],
    })
    expect(valid(doc)).toBe(false)
  })
})

// --- 3. join types ---------------------------------------------------------

const KEYED: JoinType[] = ['inner', 'left', 'right', 'full', 'semi', 'anti']

describe('join types', () => {
  const twoBlocks = [
    block('df_a', fileSource('parquet')),
    block('df_b', fileSource('parquet', 'orders')),
  ]

  it.each(KEYED)('%s joins two inputs on a key', (type) => {
    const doc = document({
      blocks: twoBlocks,
      joins: [join('df_j', type)],
      targets: [target('df_j')],
    })
    expect(validateDocument(doc)).toEqual([])
    expect(joinInputs(doc.pipeline.joins![0])).toEqual(['df_a', 'df_b'])
  })

  it('a cross join takes no keys', () => {
    const doc = document({
      blocks: twoBlocks, joins: [join('df_j', 'cross')], targets: [target('df_j')],
    })
    expect(validateDocument(doc)).toEqual([])

    // Caught structurally, by the schema's discriminator on `type`, before any
    // semantic check runs — validateDocument reports structural problems first
    // because a semantic check on a malformed document lies.
    const keyed = document({
      blocks: twoBlocks,
      joins: [{ ...join('df_j', 'cross'), using: ['cust_id'] }],
      targets: [target('df_j')],
    })
    expect(codes(keyed)).toContain('SCHEMA_VIOLATION')
  })

  it('a passthrough reads one input and needs no right side', () => {
    const doc = document({
      blocks: twoBlocks, joins: [join('df_p', 'passthrough')], targets: [target('df_p')],
    }, '1.3')
    expect(validateDocument(doc)).toEqual([])
    expect(joinInputs(doc.pipeline.joins![0])).toEqual(['df_a'])
  })

  it.each([
    ['semi', ['cust_id', 'email', 'region', 'updated_dt']],
    ['anti', ['cust_id', 'email', 'region', 'updated_dt']],
  ] as const)('%s contributes only its left columns', (type, expected) => {
    const doc = document({
      blocks: twoBlocks, joins: [join('df_j', type)], targets: [target('df_j')],
    })
    expect(producedColumns(doc, 'df_j')).toEqual(expected)
  })

  it('a passthrough chain resolves columns through every hop', () => {
    const doc = document({
      blocks: [block('df_a', fileSource('parquet'))],
      joins: [
        { name: 'df_1', left: 'df_a', type: 'passthrough', filters: ['1=1'] },
        { name: 'df_2', left: 'df_1', type: 'passthrough', filters: ['1=1'] },
        { name: 'df_3', left: 'df_2', type: 'passthrough', filters: ['1=1'] },
      ],
      targets: [target('df_3')],
    }, '1.3')
    expect(producedColumns(doc, 'df_3')).toEqual(['cust_id', 'email', 'region', 'updated_dt'])
  })

  it('a cycle in the derivation graph is reported, not followed forever', () => {
    const doc = document({
      blocks: [block('df_a', fileSource('parquet'))],
      joins: [
        { name: 'df_1', left: 'df_2', type: 'passthrough', filters: ['1=1'] },
        { name: 'df_2', left: 'df_1', type: 'passthrough', filters: ['1=1'] },
      ],
      targets: [target('df_1')],
    }, '1.3')
    expect(codes(doc)).toContain('DEPENDENCY_CYCLE')
  })
})

// --- 4. guards -------------------------------------------------------------

describe('guards', () => {
  const parameters = [{ name: 'load_mode', type: 'string' }]

  it.each(['equals', 'notEquals', 'greaterThan', 'greaterOrEqual', 'lessThan', 'lessOrEqual'])(
    'parameter guard with %s takes a scalar',
    (operator) => {
      const doc = document({
        parameters,
        blocks: [block('df_a', fileSource('parquet'), { when: parameterGuard(operator, 'full') })],
      }, '1.2')
      expect(validateDocument(doc)).toEqual([])
    },
  )

  it.each(['in', 'notIn'])('membership guard with %s takes a list', (operator) => {
    const doc = document({
      parameters,
      blocks: [block('df_a', fileSource('parquet'), {
        when: parameterGuard(operator, ['full', 'delta']),
      })],
    }, '1.2')
    expect(validateDocument(doc)).toEqual([])
  })

  it.each(['in', 'notIn'])('%s with a scalar is refused', (operator) => {
    const doc = document({
      parameters,
      blocks: [block('df_a', fileSource('parquet'), { when: parameterGuard(operator, 'full') })],
    }, '1.2')
    expect(valid(doc)).toBe(false)
  })

  it.each(['equals', 'notEquals', 'greaterThan', 'greaterOrEqual', 'lessThan', 'lessOrEqual'])(
    'rowCount guard with %s validates',
    (operator) => {
      const doc = document({
        blocks: [
          block('df_a', fileSource('parquet')),
          block('df_b', fileSource('parquet', 'orders'), { when: rowCountGuard(operator, 1) }),
        ],
        targets: [target('df_b')],
      }, '1.2')
      expect(validateDocument(doc)).toEqual([])
    },
  )

  it('a rowCount guard may not count its own rows', () => {
    const doc = document({
      blocks: [block('df_a', fileSource('parquet'), { when: rowCountGuard('greaterThan', 0, 'df_a') })],
    }, '1.2')
    expect(codes(doc)).toContain('GUARD_SELF_REFERENCE')
  })

  it('a target may count the dataframe it writes', () => {
    const doc = document({
      targets: [target('df_a', { when: rowCountGuard('greaterThan', 0, 'df_a') })],
    }, '1.2')
    expect(validateDocument(doc)).toEqual([])
  })

  it('a guard on an undeclared parameter is reported', () => {
    const doc = document({
      blocks: [block('df_a', fileSource('parquet'), { when: parameterGuard('equals', 'full') })],
    }, '1.2')
    expect(codes(doc)).toContain('GUARD_PARAMETER_NOT_FOUND')
  })

  it('a literal the declared type could never hold is reported', () => {
    const doc = document({
      parameters: [{ name: 'load_mode', type: 'bigint' }],
      blocks: [block('df_a', fileSource('parquet'), { when: parameterGuard('equals', 'not-a-number') })],
    }, '1.2')
    expect(codes(doc)).toContain('GUARD_VALUE_TYPE_MISMATCH')
  })

  it('ordering a boolean is refused, because it has no order', () => {
    const doc = document({
      parameters: [{ name: 'load_mode', type: 'boolean' }],
      blocks: [block('df_a', fileSource('parquet'), { when: parameterGuard('greaterThan', true) })],
    }, '1.2')
    expect(codes(doc)).toContain('GUARD_VALUE_TYPE_MISMATCH')
  })

  it('a guard naming an unknown dataframe is reported', () => {
    const doc = document({
      blocks: [block('df_a', fileSource('parquet'), { when: rowCountGuard('greaterThan', 0, 'nowhere') })],
    }, '1.2')
    expect(codes(doc)).toContain('GUARD_REFERENCE_NOT_FOUND')
  })
})

// --- 5. quality ------------------------------------------------------------

describe('quality rules', () => {
  it.each([
    ['notNull', { column: 'email', kind: 'notNull' }],
    ['unique', { column: 'cust_id', kind: 'unique' }],
    ['inSet', { column: 'region', kind: 'inSet', values: ['US', 'EU'] }],
    ['between', { column: 'cust_id', kind: 'between', minimum: 0, maximum: 10 }],
    ['matches', { column: 'email', kind: 'matches', pattern: '.+@.+' }],
    ['maxLength', { column: 'email', kind: 'maxLength', length: 64 }],
  ] as const)('%s validates', (_label, rule) => {
    const doc = document({
      targets: [target('df_a', { quality: quality([rule as never]) })],
    }, '1.1')
    expect(validateDocument(doc)).toEqual([])
  })

  it.each(['fail', 'warn', 'quarantine'] as const)('onFailure %s validates', (action) => {
    const doc = document({
      targets: [target('df_a', {
        quality: quality([{ column: 'email', kind: 'notNull' }], { onFailure: action }),
      })],
    }, '1.1')
    expect(validateDocument(doc)).toEqual([])
  })

  it('a rule naming a column the dataframe does not produce is reported', () => {
    const doc = document({
      targets: [target('df_a', { quality: quality([{ column: 'nowhere', kind: 'notNull' }]) })],
    }, '1.1')
    expect(codes(doc)).toContain('COLUMN_NOT_FOUND')
  })

  it('the dead-letter table may not be the target it protects', () => {
    const doc = document({
      targets: [target('df_a', {
        quality: quality([{ column: 'email', kind: 'notNull' }], {
          deadLetter: { format: 'iceberg', catalog: 'lake', table: 'gold.customers' },
        }),
      })],
    }, '1.1')
    expect(codes(doc)).toContain('UNSUPPORTED_TARGET_COMBINATION')
  })

  it('quality without a dead-letter destination cannot be expressed', () => {
    const doc = document({
      targets: [target('df_a', {
        quality: { columns: [{ column: 'email', kind: 'notNull' }] } as never,
      })],
    }, '1.1')
    expect(valid(doc)).toBe(false)
  })

  it('counts every rule for the canvas badge', () => {
    const spec = quality([
      { column: 'email', kind: 'notNull' },
      { column: 'cust_id', kind: 'unique' },
    ], { rows: [{ name: 'positive', expression: 'cust_id > 0' }] })
    expect(ruleCount(spec)).toBe(3)
  })
})

// --- 6. version derivation -------------------------------------------------

describe('the document claims the version it needs', () => {
  it('plain documents stay at 1.0', () => {
    expect(requiredVersion(document())).toBe('1.0')
  })

  it('quality moves it to 1.1', () => {
    const doc = document({
      targets: [target('df_a', { quality: quality([{ column: 'email', kind: 'notNull' }]) })],
    })
    expect(requiredVersion(doc)).toBe('1.1')
  })

  it('a guard moves it to 1.2', () => {
    const doc = document({
      parameters: [{ name: 'load_mode', type: 'string' }],
      blocks: [block('df_a', fileSource('parquet'), { when: parameterGuard('equals', 'full') })],
    })
    expect(requiredVersion(doc)).toBe('1.2')
  })

  it('a passthrough moves it to 1.3', () => {
    const doc = document({
      joins: [join('df_p', 'passthrough')], targets: [target('df_p')],
    })
    expect(requiredVersion(doc)).toBe('1.3')
  })

  it('a grouping join moves it to 1.4', () => {
    const doc = document({
      joins: [join('df_g', 'inner', {
        groupBy: ['region'], aggregates: [{ column: 'amount', fn: 'sum' }],
      })],
      targets: [target('df_g')],
    })
    expect(requiredVersion(doc)).toBe('1.4')
  })

  it('a catalog table source moves it to 1.5', () => {
    const doc = document({
      blocks: [block('df_a', { kind: 'iceberg', catalog: 'lake', table: 'bronze.customers' })],
    })
    expect(requiredVersion(doc)).toBe('1.5')
  })

  it('a document using both features claims the higher of the two', () => {
    // Grouping and table sources were built in parallel and both landed
    // claiming 1.4. They are separate versions now, so a document using both
    // has to ask for the later engine rather than the earlier one.
    const doc = document({
      blocks: [block('df_a', { kind: 'iceberg', catalog: 'lake', table: 'bronze.customers' })],
      joins: [join('df_g', 'inner', {
        groupBy: ['region'], aggregates: [{ column: 'amount', fn: 'sum' }],
      })],
      targets: [target('df_g')],
    })
    expect(requiredVersion(doc)).toBe('1.5')
  })

  it('a document declaring the wrong version is reported', () => {
    const doc = document({
      joins: [join('df_p', 'passthrough')], targets: [target('df_p')],
    }, '1.0')
    expect(codes(doc)).toContain('UNSUPPORTED_VERSION')
  })
})

// --- 7. graph and reference failures ---------------------------------------

describe('graph invariants', () => {
  it('duplicate dataframe names are reported', () => {
    const doc = document({
      blocks: [block('df_a', fileSource('parquet')), block('df_a', fileSource('parquet', 'orders'))],
    })
    expect(codes(doc)).toContain('DUPLICATE_DATAFRAME_NAME')
  })

  it('a join output may not reuse a block name', () => {
    const doc = document({
      blocks: [block('df_a', fileSource('parquet')), block('df_b', fileSource('parquet', 'orders'))],
      joins: [join('df_a', 'inner')],
      targets: [target('df_a')],
    })
    expect(codes(doc)).toContain('DUPLICATE_DATAFRAME_NAME')
  })

  it('an unknown join reference is reported', () => {
    const doc = document({
      blocks: [block('df_a', fileSource('parquet'))],
      joins: [{ name: 'df_j', left: 'df_a', right: 'nowhere', type: 'inner', using: ['cust_id'] }],
      targets: [target('df_j')],
    })
    expect(codes(doc)).toContain('JOIN_REFERENCE_NOT_FOUND')
  })

  it('an unknown target reference is reported', () => {
    expect(codes(document({ targets: [target('nowhere')] }))).toContain('TARGET_REFERENCE_NOT_FOUND')
  })

  it('a duplicate output column is reported', () => {
    const doc = document({
      blocks: [{
        name: 'df_a',
        source: fileSource('parquet'),
        columns: [column('cust_id', 'bigint'), column('email', 'string', { alias: 'cust_id' })],
      }],
    })
    expect(codes(doc)).toContain('DUPLICATE_OUTPUT_COLUMN')
  })

  it('names every dataframe, blocks before joins', () => {
    const doc = document({
      blocks: [block('df_a', fileSource('parquet')), block('df_b', fileSource('parquet', 'orders'))],
      joins: [join('df_j', 'inner')],
      targets: [target('df_j')],
    })
    expect(dataframeNames(doc)).toEqual(['df_a', 'df_b', 'df_j'])
  })
})
