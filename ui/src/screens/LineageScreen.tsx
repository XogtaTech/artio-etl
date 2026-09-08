/**
 * The project-wide lineage graph.
 *
 * The pipeline canvas shows one document. This shows the estate: every
 * pipeline, every dataset, and the edges between them, so the question a
 * per-pipeline view cannot answer — "who else reads this table, and what
 * breaks if I change it" — has somewhere to be asked.
 *
 * The graph is derived from the documents themselves rather than from run
 * history, so a pipeline that has never run appears, and an edge exists
 * because a document declares it rather than because something happened to
 * flow last night.
 */

import { useEffect, useMemo, useState } from 'react'
import {
  Background,
  BackgroundVariant,
  Controls,
  ReactFlow,
  type Edge,
  type Node,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import '../canvas/canvas.css'
import './lineage.css'
import { lineageNodeTypes } from '../canvas/lineageNodes'
import { listPipelines, type PipelineSummary } from '../api/client'
import { buildLineage, neighbourhood, reachable, type LineageGraph } from '../state/lineage'
import './screens.css'

const COLUMN_WIDTH = 260
const ROW_HEIGHT = 104

/**
 * Depth = longest path from a dataset nothing here writes.
 *
 * Longest rather than shortest, so a dataset always sits to the right of
 * everything that feeds it however many ways round the graph they arrive.
 * The loop is bounded by the node count because pipelines do form cycles, and
 * a relaxation that runs until nothing changes would not stop on one.
 */
const layout = (graph: LineageGraph): Record<string, { x: number; y: number }> => {
  const depth = new Map<string, number>(graph.nodes.map((n) => [n.id, 0]))
  for (let pass = 0; pass < graph.nodes.length; pass += 1) {
    let moved = false
    graph.edges.forEach((edge) => {
      const want = (depth.get(edge.from) ?? 0) + 1
      if (want > (depth.get(edge.to) ?? 0)) {
        depth.set(edge.to, want)
        moved = true
      }
    })
    if (!moved) break
  }

  const layers = new Map<number, string[]>()
  graph.nodes.forEach((n) => {
    const d = depth.get(n.id) ?? 0
    layers.set(d, [...(layers.get(d) ?? []), n.id])
  })

  const positions: Record<string, { x: number; y: number }> = {}
  ;[...layers.keys()]
    .sort((a, b) => a - b)
    .forEach((d) => {
      ;(layers.get(d) ?? []).forEach((id, row) => {
        positions[id] = { x: 40 + d * COLUMN_WIDTH, y: 40 + row * ROW_HEIGHT }
      })
    })

  return positions
}

interface LineageScreenProps {
  offline: boolean
  onOpenPipeline: (name: string) => void
}

export const LineageScreen = ({ offline, onOpenPipeline }: LineageScreenProps) => {
  const [pipelines, setPipelines] = useState<PipelineSummary[]>([])
  const [selected, setSelected] = useState<string | null>(null)
  const [filter, setFilter] = useState('')

  useEffect(() => {
    listPipelines().then((listing) => setPipelines(listing.pipelines))
  }, [])

  const graph = useMemo(
    () => buildLineage(pipelines.map((p) => p.document)),
    [pipelines],
  )

  // Which nodes stay lit. Nothing selected means everything.
  const lit = useMemo(
    () => (selected ? neighbourhood(graph, selected) : null),
    [graph, selected],
  )

  const positions = useMemo(() => layout(graph), [graph])

  // Everything, or everything matching the filter. Sorted so the list does not
  // reorder as characters are typed.
  const matches = useMemo(() => {
    const needle = filter.trim().toLowerCase()
    return graph.nodes
      .filter((node) => needle === '' || node.label.toLowerCase().includes(needle))
      .sort((a, b) => a.label.localeCompare(b.label))
  }, [graph, filter])

  const nodes = useMemo<Node[]>(
    () =>
      graph.nodes.map((node) => ({
        id: node.id,
        type: node.kind === 'pipeline' ? 'lineagePipeline' : 'dataset',
        position: positions[node.id] ?? { x: 0, y: 0 },
        draggable: false,
        data: { node, dimmed: lit !== null && !lit.has(node.id), focused: selected === node.id },
      })),
    [graph, positions, lit, selected],
  )

  const edges = useMemo<Edge[]>(
    () =>
      graph.edges.map((edge) => ({
        id: edge.id,
        source: edge.from,
        target: edge.to,
        animated: false,
        // Three states, not two: with nothing selected an edge is ordinary;
        // inside a selected neighbourhood it is part of the traced path and
        // is drawn in the accent; outside it recedes.
        className:
          lit === null ? '' : lit.has(edge.from) && lit.has(edge.to) ? 'lit' : 'dimmed',
      })),
    [graph, lit],
  )

  const detail = useMemo(() => {
    if (!selected) return null
    const node = graph.nodes.find((n) => n.id === selected)
    if (!node) return null

    return {
      node,
      upstream: [...reachable(graph, selected, 'upstream')]
        .map((id) => graph.nodes.find((n) => n.id === id)!)
        .filter(Boolean),
      downstream: [...reachable(graph, selected, 'downstream')]
        .map((id) => graph.nodes.find((n) => n.id === id)!)
        .filter(Boolean),
    }
  }, [graph, selected])

  if (graph.nodes.length === 0) {
    return (
      <div className="card">
        <div className="empty">
          <div className="empty-diamond" />
          <h3>No lineage to draw</h3>
          <p>
            {offline
              ? 'Pipelines come from the control-plane API, which is not running. The bundled examples are shown when it is unavailable; there are none here.'
              : 'The graph is built from the pipeline documents themselves. Author one and it appears here without being run.'}
          </p>
        </div>
      </div>
    )
  }

  return (
    <div className="lineage-layout">
      <div className="canvas-wrap lineage-canvas">
        <ReactFlow
          nodes={nodes}
          edges={edges}
          nodeTypes={lineageNodeTypes}
          onNodeClick={(_, node) => setSelected(node.id === selected ? null : node.id)}
          onPaneClick={() => setSelected(null)}
          fitView
          fitViewOptions={{ padding: 0.2, maxZoom: 1 }}
          proOptions={{ hideAttribution: true }}
          minZoom={0.2}
          maxZoom={1.6}
          nodesDraggable={false}
        >
          <Background variant={BackgroundVariant.Dots} gap={18} size={1.4} color="var(--canvas-dot)" />
          <Controls showInteractive={false} position="bottom-right" />
        </ReactFlow>
        <div className="canvas-legend">
          <span>
            <span className="legend-swatch" style={{ background: 'var(--blue-600)' }} />
            dataset
          </span>
          <span>
            <span className="legend-swatch" style={{ background: 'var(--violet-600)' }} />
            pipeline
          </span>
          <span className="lineage-hint">
            {selected ? 'showing one neighbourhood — click the background to clear' : 'click a node to trace it'}
          </span>
        </div>
      </div>

      <aside className="lineage-detail">
        {detail === null ? (
          <div className="lineage-summary">
            <h3>{graph.nodes.filter((n) => n.kind === 'pipeline').length} pipelines</h3>
            <p className="description">
              {graph.nodes.filter((n) => n.kind === 'dataset').length} datasets,{' '}
              {graph.edges.length} dependencies. Select a node to see everything above and below
              it.
            </p>
            <dl className="lineage-counts">
              <div>
                <dt>Entering from outside</dt>
                <dd>{graph.nodes.filter((n) => n.external).length}</dd>
              </div>
              <div>
                <dt>Read by nothing here</dt>
                <dd>{graph.nodes.filter((n) => n.terminal).length}</dd>
              </div>
            </dl>

            {/* Finding a node by name, because hunting for one table on a
                canvas of forty pipelines is not a thing anyone should have to
                do, and the canvas is the wrong tool for "where is X". */}
            <div className="lineage-list lineage-find">
              <label className="label" htmlFor="lineage-find">
                Find
              </label>
              <input
                id="lineage-find"
                className="input"
                placeholder="table or pipeline name"
                value={filter}
                onChange={(event) => setFilter(event.target.value)}
              />
              <LineageList title="Matching" nodes={matches} onPick={setSelected} />
            </div>
          </div>
        ) : (
          <div className="lineage-summary">
            <div className="label">{detail.node.kind}</div>
            <h3>{detail.node.label}</h3>
            <p className="description mono" style={{ fontSize: 11 }}>
              {detail.node.id.replace(/^(dataset|pipeline):/, '')}
            </p>
            {detail.node.kind === 'pipeline' && (
              <button className="btn" onClick={() => onOpenPipeline(detail.node.label)}>
                Open in the designer
              </button>
            )}
            <LineageList title="Upstream" nodes={detail.upstream} onPick={setSelected} />
            <LineageList title="Downstream" nodes={detail.downstream} onPick={setSelected} />
          </div>
        )}
      </aside>
    </div>
  )
}

const LineageList = ({
  title,
  nodes,
  onPick,
}: {
  title: string
  nodes: Array<{ id: string; label: string; kind: string }>
  onPick: (id: string) => void
}) => (
  <div className="lineage-list">
    <div className="label">
      {title} · {nodes.length}
    </div>
    {nodes.length === 0 ? (
      <p className="description">Nothing.</p>
    ) : (
      <ul>
        {nodes.map((node) => (
          <li key={node.id}>
            <button className="link-button" onClick={() => onPick(node.id)}>
              <span className={`dot ${node.kind}`} />
              {node.label}
            </button>
          </li>
        ))}
      </ul>
    )}
  </div>
)
