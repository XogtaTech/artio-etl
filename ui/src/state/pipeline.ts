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

export interface Target {
  block: string
  format: 'iceberg' | 'delta'
  catalog: string
  table: string
  load: Load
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
  version: '1.0'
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

/** A short, credential-free description of where a block reads from. */
export const describeSource = (source: Source): string => {
  if (isFileSource(source)) return `${source.format} · ${source.path}`
  return source.mode === 'sql' ? 'sql query' : `table ${source.table ?? ''}`
}
