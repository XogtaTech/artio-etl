/**
 * Pipeline document types and the editor's state shape (blueprint §14).
 *
 * The document *is* the state. Components read from it and dispatch edits back
 * into it; nothing keeps a parallel copy of a name, a column list, or a join
 * key, because two copies of the truth is how a canvas and its JSON drift apart.
 *
 * Canvas positions live in `pipeline.design`, which the engine preserves and
 * ignores. Selection, open panels and hover are ephemeral and never serialized.
 */

export type JsonValue = string | number | boolean | null | JsonValue[] | { [key: string]: JsonValue }

export type SourceKind = 'jdbc' | 'odbc' | 'file' | 'iceberg' | 'delta'
export type FileFormat = 'ebcdic' | 'csv' | 'fixed' | 'avro' | 'parquet' | 'orc'
export type JoinType =
  | 'inner'
  | 'left'
  | 'right'
  | 'full'
  | 'cross'
  | 'semi'
  | 'anti'
  /** One input, no keys: passes through the rows its predicates admit (ADR 0007). */
  | 'passthrough'
export type LoadMode = 'append' | 'overwrite' | 'scd2' | 'cdc'

export interface TransformArg {
  kind: 'literal' | 'column'
  value: JsonValue
}

export interface WindowOrder {
  column: string
  desc?: boolean
}

/**
 * The OVER clause a window function runs under. Ordering is required by both
 * engines — every window function answers a question about position among
 * peers; partitioning is optional.
 */
export interface WindowSpec {
  partitionBy?: string[]
  orderBy?: WindowOrder[]
}

export interface Transform {
  fn: string
  args?: TransformArg[]
  window?: WindowSpec
}

export interface Column {
  name: string
  type: string
  keep: boolean
  alias?: string
  transform?: Transform
}

export interface DatabaseSource {
  kind: 'jdbc' | 'odbc'
  connection: string
  mode: 'table' | 'sql'
  table?: string
  sql?: string
  options?: Record<string, string | number | boolean>
}

export interface FileSource {
  kind: 'file'
  connection: string
  format: FileFormat
  path: string
  layout?: { kind: 'copybook' | 'file-layout' | 'extracted'; ref?: string }
  options?: Record<string, string | number | boolean>
}

export interface TableSource {
  kind: 'iceberg' | 'delta'
  catalog: string
  table: string
  options?: Record<string, string | number | boolean>
}

export type Source = DatabaseSource | FileSource | TableSource

export type GuardKind = 'parameter' | 'rowCount'
export type GuardOperator =
  | 'equals'
  | 'notEquals'
  | 'in'
  | 'notIn'
  | 'greaterThan'
  | 'greaterOrEqual'
  | 'lessThan'
  | 'lessOrEqual'

/**
 * One comparison deciding whether a node runs at all (ADR 0006).
 *
 * `parameter` is answered before the run starts, so the engine's plan already
 * shows which branch executes; `rowCount` is a fact about data and is answered
 * mid-run. The distinction is visible in the editor because it is the whole
 * difference between a decision an author can preview and one they cannot.
 */
export interface Guard {
  kind: GuardKind
  parameter?: string
  dataframe?: string
  operator: GuardOperator
  value: string | number | boolean | Array<string | number | boolean>
}

export interface Block {
  name: string
  source: Source
  columns?: Column[]
  cache?: boolean
  quality?: Quality
  when?: Guard
  /** Pushed into the read: a snapshot table's day, a status the source can prune by. */
  filters?: string[]
  /**
   * 1.11. Only meaningful with a window column: true keeps rows in the order they
   * were read; absent lets the Go engine emit them in window-partition order.
   */
  preserveOrder?: boolean
}

/** Whether any column of the block runs a window function. */
export const hasWindowColumn = (block: Block): boolean =>
  (block.columns ?? []).some((column) => column.transform?.window !== undefined)

export interface Aggregate {
  /** A column the node produces *before* grouping. */
  column: string
  fn: string
  alias?: string
}

export interface Join {
  name: string
  left: string
  /** Absent for a `passthrough`, which reads one input. */
  right?: string
  type: JoinType
  using?: string[]
  /** Predicates over the ungrouped rows — SQL's WHERE (ADR 0008). */
  filters?: string[]
  groupBy?: string[]
  aggregates?: Aggregate[]
  /** Predicates over the grouped rows — SQL's HAVING (ADR 0008). */
  having?: string[]
  when?: Guard
}

/**
 * The projected name of one aggregate: `alias ?? fn_column`.
 *
 * Mirrors `AggregateSpec.output_name` in the engine. The two must agree, or the
 * canvas offers a column the engine will not produce.
 */
export const aggregateOutputName = (aggregate: Aggregate): string =>
  aggregate.alias && aggregate.alias.length > 0
    ? aggregate.alias
    : `${aggregate.fn}_${aggregate.column}`

/** Whether a derived dataframe reduces its rows. */
export const isAggregating = (join: Join): boolean =>
  (join.groupBy?.length ?? 0) > 0 || (join.aggregates?.length ?? 0) > 0

/** Output columns after grouping: the keys, then the aggregates. */
export const groupedOutput = (join: Join): string[] => [
  ...(join.groupBy ?? []),
  ...(join.aggregates ?? []).map(aggregateOutputName),
]

/**
 * How a deletion reaches an scd2 load.
 *
 * A batch does not reveal this and it cannot be inferred: a delta and a full
 * snapshot look identical, and guessing "snapshot" for a delta closes every key
 * the batch omits. So the designer asks, and the answer is part of the
 * document (ADR 0003).
 */
export type DeleteDetection = 'operation' | 'absence' | 'none'

export interface DeleteSource {
  detectedBy: DeleteDetection
  /** `operation`: the input column carrying the operation code. */
  operationColumn?: string
  /** `operation`: the codes that mean delete. */
  codes?: string[]
  /** `absence`: the run parameter carrying when the snapshot was taken. */
  snapshotAtParameter?: string
}

export interface Load {
  mode: LoadMode
  strategy?: string
  /** overwrite: only the rows this filter names are replaced — the day's rows, not the table. */
  overwriteFilter?: string
  keys?: string[]
  trackedColumns?: string[]
  effectiveFrom?: string
  effectiveTo?: string
  currentFlag?: string
  /** scd2: target column marking a version closed by a deletion. */
  deletedFlag?: string
  /** scd2: how a deletion arrives. */
  deletes?: DeleteSource
  operationColumn?: string
  sequenceColumn?: string
  operations?: Record<string, string[]>
  deleteMode?: 'hard' | 'soft'
}

export type RuleKind = 'notNull' | 'unique' | 'inSet' | 'between' | 'matches' | 'maxLength'
export type FailureAction = 'fail' | 'warn' | 'quarantine'

export interface DeadLetter {
  format: 'iceberg' | 'delta'
  catalog: string
  table: string
}

export interface ColumnRule {
  column: string
  kind: RuleKind
  values?: Array<string | number | boolean>
  minimum?: number
  maximum?: number
  pattern?: string
  length?: number
  tolerance?: number
}

export interface RowRule {
  name: string
  expression: string
  tolerance?: number
}

/** Rules, and — required by the contract — where rejected rows go. */
export interface Quality {
  deadLetter: DeadLetter
  onFailure?: FailureAction
  columns?: ColumnRule[]
  rows?: RowRule[]
}

export interface Target {
  block: string
  format: 'iceberg' | 'delta'
  catalog: string
  table: string
  load: Load
  quality?: Quality
  when?: Guard
  /**
   * Properties the target must have, answered by the engine before a run
   * starts (schema 1.8). The editor preserves them across an edit — a target
   * update spreads the existing object — and does not yet offer a control for
   * setting them, so today they are authored in the JSON.
   */
  guarantees?: ('exact-numbers' | 'no-delete-files' | 'replayable')[]
}

export interface Parameter {
  name: string
  type: string
  description?: string
}

export interface Design {
  viewport?: { x: number; y: number; zoom: number }
  nodes?: Record<string, { x: number; y: number }>
}

export interface PipelineBody {
  name: string
  description?: string
  design?: Design
  parameters?: Parameter[]
  blocks: Block[]
  joins?: Join[]
  targets: Target[]
}

/** The versions this editor claims; 1.11 is a block's `preserveOrder`. */
export type ContractVersion = '1.0' | '1.1' | '1.2' | '1.3' | '1.4' | '1.11'

export interface PipelineDocument {
  /** 1.1 `quality`, 1.2 `when`, 1.3 `passthrough`, 1.4 grouping (ADR 0008). Table sources are ungated in both engines' contracts. */
  version: ContractVersion
  pipeline: PipelineBody
}

/** Everything the editor holds. `document` is the only semantic state. */
export interface EditorState {
  document: PipelineDocument
  selectedNodeName: string | null
  dirty: boolean
  baseCommitSha: string
}

export const isFileSource = (source: Source): source is FileSource => source.kind === 'file'
export const isTableSource = (source: Source): source is TableSource =>
  source.kind === 'iceberg' || source.kind === 'delta'

/** Blocks first, then joins — declaration order, which is presentation order. */
export const dataframeNames = (document: PipelineDocument): string[] => [
  ...document.pipeline.blocks.map((block) => block.name),
  ...(document.pipeline.joins ?? []).map((join) => join.name),
]

export const findBlock = (document: PipelineDocument, name: string): Block | undefined =>
  document.pipeline.blocks.find((block) => block.name === name)

export const findJoin = (document: PipelineDocument, name: string): Join | undefined =>
  (document.pipeline.joins ?? []).find((join) => join.name === name)

/**
 * Every dataframe a derived node reads: one for a passthrough, two otherwise.
 *
 * The canvas, the reducer and the validator all ask here rather than reaching
 * for `right`, so arity is decided once — the same reason `JoinSpec.inputs`
 * exists in the engine (ADR 0007).
 */
export const joinInputs = (join: Join): string[] =>
  join.right === undefined ? [join.left] : [join.left, join.right]

/** Every target that writes this dataframe. Any named dataframe may be one. */
export const targetsOf = (document: PipelineDocument, name: string): Target[] =>
  document.pipeline.targets.filter((target) => target.block === name)

/** Output columns of a block: `alias ?? name`, kept ones only. */
export const outputColumns = (block: Block): string[] =>
  (block.columns ?? []).filter((column) => column.keep).map((column) => column.alias ?? column.name)

/**
 * The columns a dataframe produces, whether it is a block or a join.
 *
 * A target may write either, so anything checking rules against "the columns
 * available" has to resolve both — a validator that only understood blocks
 * would pass every rule attached to a join.
 */
export const producedColumns = (
  document: PipelineDocument,
  name: string,
  // Guards the recursion. A half-edited document can hold a cycle — the
  // validator reports it, but rendering must survive long enough to show that
  // report rather than blowing the stack first.
  seen: Set<string> = new Set(),
): string[] => {
  if (seen.has(name)) return []
  seen.add(name)

  const block = findBlock(document, name)
  if (block) return outputColumns(block)

  const join = findJoin(document, name)
  if (!join) return []
  // Grouping is the one derivation that *narrows*: the output is the keys plus
  // the aggregates, and nothing else survives (ADR 0008).
  if (isAggregating(join)) return groupedOutput(join)
  const left = findBlock(document, join.left)
  const leftColumns = left ? outputColumns(left) : producedColumns(document, join.left, seen)
  // A semi or anti join contributes only its left input's columns; a
  // passthrough changes which rows survive, never which columns exist.
  if (join.right === undefined || join.type === 'semi' || join.type === 'anti') return leftColumns
  const right = findBlock(document, join.right)
  const rightColumns = right ? outputColumns(right) : producedColumns(document, join.right, seen)
  return [...new Set([...leftColumns, ...rightColumns])]
}

/**
 * The columns a derived dataframe has available *before* grouping.
 *
 * The group-key and aggregate pickers need this rather than `producedColumns`,
 * which for a grouped node already answers with the reduced list.
 */
export const preGroupColumns = (document: PipelineDocument, name: string): string[] => {
  const join = findJoin(document, name)
  if (!join) return producedColumns(document, name)
  const left = producedColumns(document, join.left)
  if (join.right === undefined || join.type === 'semi' || join.type === 'anti') return left
  return [...new Set([...left, ...producedColumns(document, join.right)])]
}

/** How many rules a quality block declares, for a canvas badge. */
export const ruleCount = (quality?: Quality): number =>
  (quality?.columns?.length ?? 0) + (quality?.rows?.length ?? 0)

/** Every rule's name, matching how the engine names them. */
export const ruleNames = (quality?: Quality): string[] => [
  ...(quality?.columns ?? []).map((rule) => `${rule.column}_${rule.kind}`),
  ...(quality?.rows ?? []).map((rule) => rule.name),
]

/**
 * The version a document needs.
 *
 * Quality arrived in 1.1, so a document only claims it when it uses one — a
 * pipeline that never declares a rule stays readable by a 1.0 engine.
 *
 * Table sources (iceberg, delta) are deliberately absent: both engines accept
 * them at every declared version, so naming one does not raise the floor.
 */
export const requiredVersion = (document: PipelineDocument): ContractVersion => {
  const body = document.pipeline
  if (body.blocks.some((block) => block.preserveOrder === true)) return '1.11'
  if ((body.joins ?? []).some(isAggregating)) return '1.4'
  if ((body.joins ?? []).some((join) => join.type === 'passthrough')) return '1.3'
  const usesGuards =
    body.blocks.some((block) => block.when) ||
    (body.joins ?? []).some((join) => join.when) ||
    body.targets.some((target) => target.when)
  if (usesGuards) return '1.2'
  const usesQuality =
    body.blocks.some((block) => block.quality) || body.targets.some((target) => target.quality)
  return usesQuality ? '1.1' : '1.0'
}

/** Operators taking a list rather than one value. */
export const MEMBERSHIP_OPERATORS: GuardOperator[] = ['in', 'notIn']

/** Operators a `rowCount` guard may use: a count has an order, not a set. */
export const ROW_COUNT_OPERATORS: GuardOperator[] = [
  'equals',
  'notEquals',
  'greaterThan',
  'greaterOrEqual',
  'lessThan',
  'lessOrEqual',
]

export const GUARD_OPERATOR_LABELS: Record<GuardOperator, string> = {
  equals: 'is',
  notEquals: 'is not',
  in: 'is one of',
  notIn: 'is not one of',
  greaterThan: 'is more than',
  greaterOrEqual: 'is at least',
  lessThan: 'is less than',
  lessOrEqual: 'is at most',
}

/** `only if load_mode is "full"` — the guard as a sentence, for the canvas. */
export const describeGuard = (guard: Guard): string => {
  const subject = guard.kind === 'parameter' ? guard.parameter : `rows in ${guard.dataframe}`
  const value = Array.isArray(guard.value) ? guard.value.join(', ') : String(guard.value)
  return `${subject} ${GUARD_OPERATOR_LABELS[guard.operator]} ${value}`
}

/** The guard on any dataframe, wherever it is declared. */
export const guardOf = (document: PipelineDocument, name: string): Guard | undefined =>
  findBlock(document, name)?.when ?? findJoin(document, name)?.when

/** A short, credential-free description of where a block reads from. */
export const describeSource = (source: Source): string => {
  if (isTableSource(source)) return `${source.catalog}.${source.table}`
  if (isFileSource(source)) return `${source.format} · ${source.path}`
  return source.mode === 'sql' ? 'sql query' : `table ${source.table ?? ''}`
}
