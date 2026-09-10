/**
 * The block canvas: the visual form of `blocks` + `joins` + `targets`.
 *
 * Nodes and edges are derived from the document on every render rather than
 * stored alongside it. A dragged node writes its position straight into
 * `pipeline.design.nodes`, which is the one piece of canvas state the document
 * carries — the engine preserves it and ignores it (blueprint §3.1).
 *
 * Missing positions are laid out deterministically by dependency depth, so a
 * hand-edited JSON committed straight to Bitbucket opens as a readable graph
 * instead of a pile of nodes at the origin. A layer wider than a screenful
 * wraps into sub-columns rather than running off the bottom.
 */

import { useCallback, useEffect, useMemo, useState } from 'react'
import {
  Background,
  BackgroundVariant,
  Controls,
  ReactFlow,
  type Edge,
  type Node,
  type NodeChange,
  type ReactFlowInstance,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import './canvas.css'
import { nodeTypes } from './nodes'
import { joinInputs, type PipelineDocument, targetsOf } from '../state/pipeline'
import type { LiveNode } from '../state/live'

const COLUMN_WIDTH = 300
const ROW_HEIGHT = 150
// How tall a dependency layer is allowed to get before it wraps. A pipeline
// reading forty tables has forty blocks at depth zero: in one column that is a
// six-thousand-pixel strip, and fitView answers by zooming out until no node
// can be read. Wrapping keeps a layer roughly as wide as it is tall, so the
// graph stays square enough to frame.
const MAX_ROWS_PER_LAYER = 8

/** Below this many nodes the whole graph fits on screen, so a minimap is noise. */

/** Depth = longest path from a source, so joins sit right of their inputs. */
const layout = (document: PipelineDocument): Record<string, { x: number; y: number }> => {
  const depth = new Map<string, number>()
  document.pipeline.blocks.forEach((block) => depth.set(block.name, 0))

  const joins = document.pipeline.joins ?? []
  // Repeat until stable: joins may reference joins declared later, because
  // array order is presentation order, not execution order.
  for (let pass = 0; pass < joins.length + 1; pass += 1) {
    joins.forEach((join) => {
      const inputs = joinInputs(join).map((name) => depth.get(name) ?? 0)
      depth.set(join.name, Math.max(...inputs) + 1)
    })
  }

  const positions: Record<string, { x: number; y: number }> = {}
  const order = [
    ...document.pipeline.blocks.map((block) => block.name),
    ...joins.map((join) => join.name),
  ]

  // Group by dependency depth, keeping each layer in document order so a
  // hand-edited file opens the way it reads.
  const layers = new Map<number, string[]>()
  order.forEach((name) => {
    const d = depth.get(name) ?? 0
    layers.set(d, [...(layers.get(d) ?? []), name])
  })

  // Layers left to right; a layer wider than MAX_ROWS_PER_LAYER wraps into
  // however many sub-columns it needs, and the next layer starts clear of it.
  let x = 40
  ;[...layers.keys()]
    .sort((a, b) => a - b)
    .forEach((d) => {
      const names = layers.get(d) ?? []
      const subColumns = Math.max(1, Math.ceil(names.length / MAX_ROWS_PER_LAYER))
      names.forEach((name, i) => {
        const sub = Math.floor(i / MAX_ROWS_PER_LAYER)
        const row = i % MAX_ROWS_PER_LAYER
        positions[name] = { x: x + sub * COLUMN_WIDTH, y: 40 + row * ROW_HEIGHT }
      })
      x += subColumns * COLUMN_WIDTH
    })
  return positions
}

interface CanvasProps {
  focusRequest?: { name: string; sequence: number } | null
  document: PipelineDocument
  selected: string | null
  onSelect: (name: string | null) => void
  onMove: (name: string, x: number, y: number) => void
  /** Live per-node counts while a run is being watched; empty otherwise. */
  live?: Map<string, LiveNode>
  /** A node's share of the busiest node's rows, for the bar on each node. */
  heat?: (name: string) => number
}

export const Canvas = ({ document, selected, onSelect, onMove, live, heat, focusRequest }: CanvasProps) => {
  const [flow, setFlow] = useState<ReactFlowInstance | null>(null)
  useEffect(() => {
    if (!flow || !focusRequest) return
    void flow.fitView({ nodes: [{ id: focusRequest.name }], padding: 0.5, maxZoom: 1 })
  }, [flow, focusRequest])
  const nodes = useMemo<Node[]>(() => {
    const fallback = layout(document)
    const saved = document.pipeline.design?.nodes ?? {}
    const at = (name: string) => saved[name] ?? fallback[name] ?? { x: 0, y: 0 }

    const blockNodes: Node[] = document.pipeline.blocks.map((block) => ({
      id: block.name,
      type: 'block',
      position: at(block.name),
      selected: selected === block.name,
      data: {
        block,
        targets: targetsOf(document, block.name),
        live: live?.get(block.name),
        heat: heat?.(block.name),
      },
    }))

    const joinNodes: Node[] = (document.pipeline.joins ?? []).map((join) => ({
      id: join.name,
      type: 'join',
      position: at(join.name),
      selected: selected === join.name,
      data: {
        join,
        targets: targetsOf(document, join.name),
        live: live?.get(join.name),
        heat: heat?.(join.name),
      },
    }))

    return [...blockNodes, ...joinNodes]
  }, [document, selected, live, heat])

  const edges = useMemo<Edge[]>(
    () =>
      (document.pipeline.joins ?? []).flatMap((join) =>
        // A self-join contributes two edges, matching how the planner counts
        // consumption; a filter contributes one, because it reads one input.
        joinInputs(join).map((source, position) => ({
          id: `${source}->${join.name}:${position === 0 ? 'left' : 'right'}`,
          source,
          target: join.name,
          animated: false,
        })),
      ),
    [document],
  )

  const onNodesChange = useCallback(
    (changes: NodeChange[]) => {
      changes.forEach((change) => {
        if (change.type === 'position' && change.position && change.dragging === false) {
          onMove(change.id, change.position.x, change.position.y)
        }
      })
    },
    [onMove],
  )

  return (
    <div className="canvas-wrap">
      <ReactFlow
        onInit={setFlow}
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        onNodesChange={onNodesChange}
        onNodeClick={(_, node) => onSelect(node.id)}
        onPaneClick={() => onSelect(null)}
        fitView
        fitViewOptions={{ padding: 0.25, maxZoom: 1 }}
        proOptions={{ hideAttribution: true }}
        minZoom={0.3}
        maxZoom={1.8}
      >
        <Background variant={BackgroundVariant.Dots} gap={18} size={1.4} color="var(--canvas-dot)" />
        <Controls showInteractive={false} position="bottom-right" />
      </ReactFlow>
      <div className="canvas-legend">
        <span>
          <span className="legend-swatch" style={{ background: 'var(--blue-600)' }} />
          source block
        </span>
        <span>
          <span className="legend-swatch" style={{ background: 'var(--violet-600)' }} />
          join
        </span>
        <span>
          <span className="legend-swatch" style={{ background: 'var(--green-600)' }} />
          target load
        </span>
      </div>
    </div>
  )
}
