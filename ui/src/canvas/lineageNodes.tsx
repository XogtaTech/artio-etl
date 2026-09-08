/**
 * Node renderers for the project-wide lineage graph.
 *
 * Datasets and pipelines are drawn differently on purpose: the graph is read
 * to answer "what happens to this table", and a picture where the thing and
 * the process that made it look alike makes that question harder, not easier.
 */

import { Handle, Position, type NodeProps } from '@xyflow/react'
import { PipelineIcon, TargetIcon } from '../shell/icons'
import type { LineageNode } from '../state/lineage'

export interface LineageNodeData extends Record<string, unknown> {
  node: LineageNode
  /** Outside the selected node's neighbourhood, so drawn back. */
  dimmed: boolean
  /** The selected node itself. */
  focused: boolean
}

const classes = (base: string, data: LineageNodeData) =>
  [base, data.dimmed ? 'dimmed' : '', data.focused ? 'focused' : ''].filter(Boolean).join(' ')

export const DatasetNode = ({ data }: NodeProps) => {
  const { node } = data as LineageNodeData

  return (
    <div className={classes('lineage-node dataset', data as LineageNodeData)} title={node.id.replace('dataset:', '')}>
      <Handle type="target" position={Position.Left} />
      <div className="lineage-scheme">
        <TargetIcon />
        {node.scheme}
      </div>
      <div className="lineage-label">{node.label}</div>
      {(node.external || node.terminal) && (
        <div className="lineage-flags">
          {/* An external dataset is written by nothing here: it enters the
              estate from a system this graph does not contain. */}
          {node.external && <span className="chip gray">external</span>}
          {/* A terminal dataset is read by nothing here — a leaf, which is
              either the point of the pipeline or something nobody uses. */}
          {node.terminal && <span className="chip gray">terminal</span>}
        </div>
      )}
      <Handle type="source" position={Position.Right} />
    </div>
  )
}

export const LineagePipelineNode = ({ data }: NodeProps) => {
  const { node } = data as LineageNodeData

  return (
    <div className={classes('lineage-node pipeline', data as LineageNodeData)} title={node.label}>
      <Handle type="target" position={Position.Left} />
      <div className="lineage-scheme">
        <PipelineIcon />
        pipeline
      </div>
      <div className="lineage-label">{node.label}</div>
      <Handle type="source" position={Position.Right} />
    </div>
  )
}

export const lineageNodeTypes = { dataset: DatasetNode, lineagePipeline: LineagePipelineNode }
