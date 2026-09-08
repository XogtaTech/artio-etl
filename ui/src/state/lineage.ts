/**
 * The project-wide lineage graph: datasets and the pipelines between them.
 *
 * The per-pipeline canvas answers "what does this pipeline do". It cannot
 * answer "who else reads this table", which is the question asked whenever a
 * change is proposed, and the reason a graph across documents exists at all.
 *
 * Dataset names are the join key: an edge exists because one pipeline's output
 * string equals another's input string. The spelling is decided by the engine
 * (internal/lineage in Go) and mirrored here, with `lineage.golden.json` —
 * emitted by `snook-etl lineage --dir` — pinning the two together. Two
 * spellings of one table are two nodes, and the graph comes apart into
 * disconnected halves while still looking perfectly reasonable.
 */

import { isFileSource, isTableSource, type PipelineDocument, type Source, type Target } from './pipeline'

/** Mirrors lineage.SourceDataset. */
export const sourceDataset = (source: Source): string => {
  if (isTableSource(source)) return `${source.kind}://${source.catalog}/${source.table}`
  if (isFileSource(source)) return `file:${source.connection}/`
  // A query has no table to name, and naming the SQL would make every edit a
  // different dataset.
  const name = source.mode === 'sql' ? '(query)' : (source.table ?? '')

  return `${source.kind}:${source.connection}/${name}`
}

/**
 * Mirrors lineage.TargetDataset.
 *
 * A target with no catalog is landed output — files under the run's warehouse
 * directory — with no catalog to name and no warehouse in the document, so it
 * is named as landed rather than given an empty one.
 */
export const targetDataset = (target: Target): string =>
  target.catalog ? `${target.format}://${target.catalog}/${target.table}` : `landed:/${target.table}`

export interface PipelineEdges {
  job: string
  inputs: string[]
  outputs: string[]
}

export const edgesOf = (document: PipelineDocument): PipelineEdges => ({
  job: document.pipeline.name,
  inputs: document.pipeline.blocks.map((block) => sourceDataset(block.source)),
  outputs: document.pipeline.targets.map(targetDataset),
})

export type LineageNodeKind = 'pipeline' | 'dataset'

export interface LineageNode {
  id: string
  kind: LineageNodeKind
  label: string
  /** Datasets only: the scheme, so a table and a landing directory read apart. */
  scheme?: string
  /** Datasets only: written by no pipeline here, so it enters from outside. */
  external?: boolean
  /** Datasets only: read by no pipeline here, so nothing downstream uses it. */
  terminal?: boolean
}

export interface LineageEdge {
  id: string
  from: string
  to: string
}

export interface LineageGraph {
  nodes: LineageNode[]
  edges: LineageEdge[]
}

const datasetId = (name: string) => `dataset:${name}`
const pipelineId = (name: string) => `pipeline:${name}`

/**
 * The scheme of a dataset name — `iceberg`, `jdbc`, `file` — used to colour a
 * node by where it lives rather than by what it is called.
 */
export const schemeOf = (dataset: string): string => {
  const cut = dataset.indexOf(':')

  return cut < 0 ? '' : dataset.slice(0, cut)
}

/** The readable half of a dataset name, without the scheme and connection. */
export const shortLabel = (dataset: string): string => {
  const withoutScheme = dataset.replace(/^[a-z]+:\/{0,2}/, '')
  const slash = withoutScheme.indexOf('/')
  const tail = slash < 0 ? withoutScheme : withoutScheme.slice(slash + 1)

  return tail === '' ? withoutScheme.replace(/\/$/, '') : tail
}

/**
 * Build the graph. Pipelines are nodes too, rather than edges between
 * datasets: a pipeline with two inputs and two outputs would otherwise draw
 * four edges that each imply a dependency the document never declared.
 */
export const buildLineage = (documents: PipelineDocument[]): LineageGraph => {
  const all = documents.map(edgesOf)
  const written = new Set<string>()
  const read = new Set<string>()
  all.forEach((p) => {
    p.outputs.forEach((o) => written.add(o))
    p.inputs.forEach((i) => read.add(i))
  })

  const nodes: LineageNode[] = []
  const seen = new Set<string>()
  const addDataset = (name: string) => {
    if (seen.has(datasetId(name))) return
    seen.add(datasetId(name))
    nodes.push({
      id: datasetId(name),
      kind: 'dataset',
      label: shortLabel(name),
      scheme: schemeOf(name),
      external: !written.has(name),
      terminal: !read.has(name),
    })
  }

  const edges: LineageEdge[] = []
  all.forEach((p) => {
    nodes.push({ id: pipelineId(p.job), kind: 'pipeline', label: p.job })
    // A pipeline reading the same dataset in two blocks is one edge, not two.
    new Set(p.inputs).forEach((input) => {
      addDataset(input)
      edges.push({ id: `${input}->${p.job}`, from: datasetId(input), to: pipelineId(p.job) })
    })
    new Set(p.outputs).forEach((output) => {
      addDataset(output)
      edges.push({ id: `${p.job}->${output}`, from: pipelineId(p.job), to: datasetId(output) })
    })
  })

  return { nodes, edges }
}

/**
 * Everything reachable from a node, in one direction.
 *
 * Selection is the point of the graph rather than decoration on it: a graph of
 * forty pipelines is unreadable as a whole, and the question being asked is
 * always about one dataset's neighbourhood. Cycles terminate because a node is
 * only expanded once — pipelines can and do form them, one writing a table
 * another reads and back again through a different table.
 */
export const reachable = (
  graph: LineageGraph,
  start: string,
  direction: 'upstream' | 'downstream',
): Set<string> => {
  const next = new Map<string, string[]>()
  graph.edges.forEach((edge) => {
    const [from, to] = direction === 'downstream' ? [edge.from, edge.to] : [edge.to, edge.from]
    next.set(from, [...(next.get(from) ?? []), to])
  })

  const found = new Set<string>()
  const queue = [start]
  while (queue.length > 0) {
    const id = queue.shift()!
    for (const neighbour of next.get(id) ?? []) {
      if (found.has(neighbour)) continue
      found.add(neighbour)
      queue.push(neighbour)
    }
  }

  return found
}

/** A node's neighbourhood: itself, everything above it and everything below. */
export const neighbourhood = (graph: LineageGraph, start: string): Set<string> => {
  const found = new Set<string>([start])
  reachable(graph, start, 'upstream').forEach((id) => found.add(id))
  reachable(graph, start, 'downstream').forEach((id) => found.add(id))

  return found
}
