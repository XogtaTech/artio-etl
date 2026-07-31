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

export type SourceKind = 'jdbc' | 'odbc' | 'file'
export type FileFormat = 'ebcdic' | 'csv' | 'fixed' | 'avro' | 'parquet' | 'orc'
export type JoinType = 'inner' | 'left' | 'right' | 'full' | 'cross' | 'semi' | 'anti'
export type LoadMode = 'append' | 'overwrite' | 'scd2' | 'cdc'

export interface TransformArg {
  kind: 'literal' | 'column'
  value: JsonValue
}

export interface Transform {
  fn: string
  args?: TransformArg[]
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

export type Source = DatabaseSource | FileSource

export interface Block {
  name: string
  source: Source
  columns?: Column[]
  cache?: boolean
  quality?: Quality
}

export interface Join {
  name: string
  left: string
  right: string
  type: JoinType
  using?: string[]
  filters?: string[]
}

export interface Load {
  mode: LoadMode
  strategy?: string
  keys?: string[]
  trackedColumns?: string[]
  effectiveFrom?: string
  effectiveTo?: string
  currentFlag?: string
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

export interface PipelineDocument {
  /** 1.1 once anything uses `quality`; the engine reads both. */
  version: '1.0' | '1.1'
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

/** Blocks first, then joins — declaration order, which is presentation order. */
export const dataframeNames = (document: PipelineDocument): string[] => [
  ...document.pipeline.blocks.map((block) => block.name),
  ...(document.pipeline.joins ?? []).map((join) => join.name),
]

export const findBlock = (document: PipelineDocument, name: string): Block | undefined =>
  document.pipeline.blocks.find((block) => block.name === name)

export const findJoin = (document: PipelineDocument, name: string): Join | undefined =>
  (document.pipeline.joins ?? []).find((join) => join.name === name)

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
export const producedColumns = (document: PipelineDocument, name: string): string[] => {
  const block = findBlock(document, name)
  if (block) return outputColumns(block)

  const join = findJoin(document, name)
  if (!join) return []
  const left = findBlock(document, join.left)
  const right = findBlock(document, join.right)
  const leftColumns = left ? outputColumns(left) : producedColumns(document, join.left)
  // A semi or anti join contributes only its left input's columns.
  if (join.type === 'semi' || join.type === 'anti') return leftColumns
  const rightColumns = right ? outputColumns(right) : producedColumns(document, join.right)
  return [...new Set([...leftColumns, ...rightColumns])]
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
 */
export const requiredVersion = (document: PipelineDocument): '1.0' | '1.1' => {
  const body = document.pipeline
  const usesQuality =
    body.blocks.some((block) => block.quality) || body.targets.some((target) => target.quality)
  return usesQuality ? '1.1' : '1.0'
}

/** A short, credential-free description of where a block reads from. */
export const describeSource = (source: Source): string => {
  if (isFileSource(source)) return `${source.format} · ${source.path}`
  return source.mode === 'sql' ? 'sql query' : `table ${source.table ?? ''}`
}
