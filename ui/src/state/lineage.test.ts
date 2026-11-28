import { readFileSync, readdirSync } from 'node:fs'
import { join } from 'node:path'
import { describe, expect, it } from 'vitest'
import {
  buildLineage,
  edgesOf,
  neighbourhood,
  reachable,
  shortLabel,
  type PipelineEdges,
} from './lineage'
import type { PipelineDocument } from './pipeline'

/**
 * The engine decides how a dataset is spelled and this file mirrors it. These
 * goldens are emitted by `artio-etl lineage --dir`, so the two cannot drift
 * apart quietly: a change to either side fails here rather than showing up as
 * a lineage graph that has silently come into two halves.
 *
 * Regenerate with:
 *   go run ./cmd/artio-etl lineage --dir examples > ui/src/state/lineage.examples.golden.json
 *   go run ./cmd/artio-etl lineage --dir testdata/pipelines > ui/src/state/lineage.testdata.golden.json
 */
const goldens: Array<{ dir: string; golden: string }> = [
  { dir: '../../../examples', golden: './lineage.examples.golden.json' },
  { dir: '../../../testdata/pipelines', golden: './lineage.testdata.golden.json' },
]

const documentsIn = (dir: string): PipelineDocument[] =>
  readdirSync(join(__dirname, dir))
    .filter((name) => name.endsWith('.json'))
    .map((name) => JSON.parse(readFileSync(join(__dirname, dir, name), 'utf8')))
    .filter((parsed) => parsed?.pipeline)

describe('dataset names match the engine', () => {
  goldens.forEach(({ dir, golden }) => {
    it(`agrees with artio-etl lineage for ${dir}`, () => {
      const expected: { pipelines: PipelineEdges[] } = JSON.parse(
        readFileSync(join(__dirname, golden), 'utf8'),
      )
      const actual = documentsIn(dir)
        .map(edgesOf)
        .sort((a, b) => a.job.localeCompare(b.job))

      expect(actual).toEqual(expected.pipelines)
    })
  })
})

const pipeline = (name: string, inputs: string[], outputs: string[]): PipelineDocument =>
  ({
    version: '1.4',
    pipeline: {
      name,
      blocks: inputs.map((table, i) => ({
        name: `b${i}`,
        source: { kind: 'iceberg', catalog: 'lake', table },
        columns: [],
      })),
      targets: outputs.map((table) => ({
        block: 'b0',
        format: 'iceberg',
        catalog: 'lake',
        table,
        load: { mode: 'overwrite' },
      })),
    },
  }) as unknown as PipelineDocument

describe('the graph across pipelines', () => {
  // The whole point: one pipeline writes what another reads, and no single
  // pipeline's canvas can show it.
  const chain = [
    pipeline('bronze_load', ['raw.events'], ['silver.events']),
    pipeline('gold_build', ['silver.events'], ['gold.daily']),
  ]

  it('joins two pipelines through the table between them', () => {
    const graph = buildLineage(chain)
    const shared = graph.nodes.filter((n) => n.id === 'dataset:iceberg://lake/silver.events')
    expect(shared).toHaveLength(1)
    expect(graph.edges.map((e) => `${e.from} -> ${e.to}`)).toContain(
      'pipeline:bronze_load -> dataset:iceberg://lake/silver.events',
    )
    expect(graph.edges.map((e) => `${e.from} -> ${e.to}`)).toContain(
      'dataset:iceberg://lake/silver.events -> pipeline:gold_build',
    )
  })

  it('marks what enters from outside and what nothing reads', () => {
    const graph = buildLineage(chain)
    const byId = new Map(graph.nodes.map((n) => [n.id, n]))
    expect(byId.get('dataset:iceberg://lake/raw.events')?.external).toBe(true)
    expect(byId.get('dataset:iceberg://lake/silver.events')?.external).toBe(false)
    expect(byId.get('dataset:iceberg://lake/silver.events')?.terminal).toBe(false)
    expect(byId.get('dataset:iceberg://lake/gold.daily')?.terminal).toBe(true)
  })

  it('walks upstream and downstream across pipeline boundaries', () => {
    const graph = buildLineage(chain)
    expect([...reachable(graph, 'dataset:iceberg://lake/gold.daily', 'upstream')]).toContain(
      'dataset:iceberg://lake/raw.events',
    )
    expect([...reachable(graph, 'dataset:iceberg://lake/raw.events', 'downstream')]).toContain(
      'dataset:iceberg://lake/gold.daily',
    )
  })

  // Pipelines do form cycles — one writes a table another reads and back
  // again through a different table — and a walk that does not stop hangs the
  // browser rather than drawing a graph.
  it('terminates on a cycle', () => {
    const cyclic = [
      pipeline('a', ['t.one'], ['t.two']),
      pipeline('b', ['t.two'], ['t.one']),
    ]
    const graph = buildLineage(cyclic)
    const found = neighbourhood(graph, 'dataset:iceberg://lake/t.one')
    expect(found.has('pipeline:a')).toBe(true)
    expect(found.has('pipeline:b')).toBe(true)
  })

  // A pipeline reading one table in two blocks is one dependency, not two.
  it('does not double an edge when a dataset is read twice', () => {
    const graph = buildLineage([pipeline('p', ['t.same', 't.same'], ['t.out'])])
    const into = graph.edges.filter((e) => e.to === 'pipeline:p')
    expect(into).toHaveLength(1)
  })
})

describe('labels', () => {
  it('keeps the part a reader needs', () => {
    expect(shortLabel('iceberg://polaris_prod/gold.customer_dim')).toBe('gold.customer_dim')
    expect(shortLabel('jdbc:postgres_oltp/sales.orders_cdc')).toBe('sales.orders_cdc')
    expect(shortLabel('landed:/rollup.by_region')).toBe('rollup.by_region')
    // A file source names a connection and no table; the connection is the
    // only thing there is to show.
    expect(shortLabel('file:mainframe_landing/')).toBe('mainframe_landing')
  })
})
