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
 * instead of a pile of nodes at the origin.
 */

import { useCallback, useMemo } from 'react'
import {
  Background,
  BackgroundVariant,
  Controls,
  MiniMap,
  ReactFlow,
  type Edge,
  type Node,
  type NodeChange,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import './canvas.css'
import { nodeTypes } from './nodes'
import { type PipelineDocument, targetsOf } from '../state/pipeline'

const COLUMN_WIDTH = 300
const ROW_HEIGHT = 150

/** Below this many nodes the whole graph fits on screen, so a minimap is noise. */
const MINIMAP_THRESHOLD = 6

/** Depth = longest path from a source, so joins sit right of their inputs. */
const layout = (document: PipelineDocument): Record<string, { x: number; y: number }> => {
  const depth = new Map<string, number>()
  document.pipeline.blocks.forEach((block) => depth.set(block.name, 0))

  const joins = document.pipeline.joins ?? []
  // Repeat until stable: joins may reference joins declared later, because
  // array order is presentation order, not execution order.
  for (let pass = 0; pass < joins.length + 1; pass += 1) {
    joins.forEach((join) => {
      const left = depth.get(join.left) ?? 0
      const right = depth.get(join.right) ?? 0
      depth.set(join.name, Math.max(left, right) + 1)
    })
  }

  const perColumn = new Map<number, number>()
  const positions: Record<string, { x: number; y: number }> = {}
  const order = [
    ...document.pipeline.blocks.map((block) => block.name),
    ...joins.map((join) => join.name),
  ]
  order
    .slice()
    .sort((a, b) => (depth.get(a) ?? 0) - (depth.get(b) ?? 0))
    .forEach((name) => {
      const column = depth.get(name) ?? 0
      const row = perColumn.get(column) ?? 0
      perColumn.set(column, row + 1)
      positions[name] = { x: 40 + column * COLUMN_WIDTH, y: 40 + row * ROW_HEIGHT }
    })
  return positions
}

interface CanvasProps {
  document: PipelineDocument
  selected: string | null
  onSelect: (name: string | null) => void
  onMove: (name: string, x: number, y: number) => void
}

export const Canvas = ({ document, selected, onSelect, onMove }: CanvasProps) => {
  const nodes = useMemo<Node[]>(() => {
    const fallback = layout(document)
    const saved = document.pipeline.design?.nodes ?? {}
    const at = (name: string) => saved[name] ?? fallback[name] ?? { x: 0, y: 0 }

    const blockNodes: Node[] = document.pipeline.blocks.map((block) => ({
      id: block.name,
      type: 'block',
      position: at(block.name),
      selected: selected === block.name,
      data: { block, targets: targetsOf(document, block.name) },
    }))

    const joinNodes: Node[] = (document.pipeline.joins ?? []).map((join) => ({
      id: join.name,
      type: 'join',
      position: at(join.name),
      selected: selected === join.name,
      data: { join, targets: targetsOf(document, join.name) },
    }))

    return [...blockNodes, ...joinNodes]
  }, [document, selected])

  const edges = useMemo<Edge[]>(
    () =>
      (document.pipeline.joins ?? []).flatMap((join) => {
        // A self-join contributes two edges, matching how the planner counts
        // consumption.
        const sides: Array<['left' | 'right', string]> = [
          ['left', join.left],
          ['right', join.right],
        ]
        return sides.map(([side, source]) => ({
          id: `${source}->${join.name}:${side}`,
          source,
          target: join.name,
          animated: false,
        }))
      }),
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
        {/* A minimap of four nodes is furniture: it only earns its place once
            the graph outgrows the viewport. Nodes are coloured by kind, and the
            mask is visible — without both it renders as an empty white box. */}
        {nodes.length > MINIMAP_THRESHOLD && (
          <MiniMap
            pannable
            zoomable
            position="top-right"
            nodeStrokeWidth={2}
            nodeColor={(node) => (node.type === 'join' ? 'var(--violet-600)' : 'var(--blue-600)')}
            nodeStrokeColor="var(--border-strong)"
            maskColor="rgba(102, 112, 133, 0.12)"
          />
        )}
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
