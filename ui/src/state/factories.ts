/**
 * Document builders shared by the permutation tests.
 *
 * Kept out of the test files so a permutation is one line of data rather than
 * twenty lines of literal, which is what makes it practical to cover every
 * source kind, load mode, join type, guard operator and rule kind rather than
 * the two or three someone had patience for.
 */

import type {
  Block,
  ColumnRule,
  Guard,
  Join,
  JoinType,
  Load,
  PipelineDocument,
  Quality,
  Source,
  Target,
} from './pipeline'

export const column = (name: string, type = 'string', extra: object = {}) => ({
  name,
  type,
  keep: true,
  ...extra,
})

export const CUSTOMER_COLUMNS = [
  column('cust_id', 'bigint'),
  column('email'),
  column('region'),
  column('updated_dt'),
]

export const fileSource = (format: string, path = 'customers'): Source =>
  ({ kind: 'file', connection: 'lake', format, path } as Source)

export const databaseSource = (kind: 'jdbc' | 'odbc', mode: 'table' | 'sql'): Source =>
  ({
    kind,
    connection: 'warehouse',
    mode,
    ...(mode === 'table' ? { table: 'schema.customers' } : { sql: 'SELECT 1 AS cust_id' }),
  } as Source)

export const block = (name: string, source: Source, extra: Partial<Block> = {}): Block => ({
  name,
  source,
  columns: CUSTOMER_COLUMNS,
  ...extra,
})

export const join = (
  name: string,
  type: JoinType,
  extra: Partial<Join> = {},
): Join => {
  const base: Join = { name, left: 'df_a', type }
  if (type === 'passthrough') return { ...base, filters: ["region = 'US'"], ...extra }
  if (type === 'cross') return { ...base, right: 'df_b', ...extra }
  return { ...base, right: 'df_b', using: ['cust_id'], ...extra }
}

export const load = (mode: string): Load => {
  switch (mode) {
    case 'overwrite':
      return { mode: 'overwrite', strategy: 'table' } as Load
    case 'scd2':
      return {
        mode: 'scd2',
        keys: ['cust_id'],
        trackedColumns: ['email'],
        effectiveFrom: 'updated_dt',
        effectiveTo: 'effective_to',
        currentFlag: 'is_current',
        deletedFlag: 'is_deleted',
        // Required, and deliberately not guessed: `none` is the author
        // stating this source does not delete, which is the only answer
        // safe to start from. See ADR 0003.
        deletes: { detectedBy: 'none' },
      } as Load
    case 'cdc':
      return {
        mode: 'cdc',
        keys: ['cust_id'],
        operationColumn: '_op',
        sequenceColumn: '_seq',
        operations: { insert: ['I'], update: ['U'], delete: ['D'] },
      } as Load
    default:
      return { mode: 'append' } as Load
  }
}

export const deadLetter = (table = 'quarantine.rejects') => ({
  format: 'iceberg' as const,
  catalog: 'lake',
  table,
})

export const quality = (columns: ColumnRule[], extra: Partial<Quality> = {}): Quality => ({
  deadLetter: deadLetter(),
  onFailure: 'quarantine',
  columns,
  ...extra,
})

export const target = (blockName: string, extra: Partial<Target> = {}): Target => ({
  block: blockName,
  format: 'iceberg',
  catalog: 'lake',
  table: 'gold.customers',
  load: load('append'),
  ...extra,
})

export const parameterGuard = (operator: string, value: unknown): Guard =>
  ({ kind: 'parameter', parameter: 'load_mode', operator, value } as Guard)

export const rowCountGuard = (operator: string, value = 0, dataframe = 'df_a'): Guard =>
  ({ kind: 'rowCount', dataframe, operator, value } as Guard)

/** A document with one block and one target, plus whatever a case overrides. */
export const document = (overrides: Partial<PipelineDocument['pipeline']> = {},
                         version: PipelineDocument['version'] = '1.0'): PipelineDocument => ({
  version,
  pipeline: {
    name: 'p',
    blocks: [block('df_a', fileSource('parquet'))],
    targets: [target('df_a')],
    ...overrides,
  },
})
