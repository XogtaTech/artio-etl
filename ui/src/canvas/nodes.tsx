/**
 * Canvas node renderers.
 *
 * A node shows only what the JSON can express (see ui/src/canvas/README.md):
 * the dataframe's name, where it comes from, and whether it is written. Nothing
 * on the canvas may represent a state the document cannot hold.
 */

import { Handle, Position, type NodeProps } from '@xyflow/react'
import { TargetIcon } from '../shell/icons'
import {
  describeSource,
  ruleCount,
  type Block,
  type Join,
  type Target,
} from '../state/pipeline'

export interface BlockNodeData extends Record<string, unknown> {
  block: Block
  targets: Target[]
}

export interface JoinNodeData extends Record<string, unknown> {
  join: Join
  targets: Target[]
}

const TargetBadges = ({ targets }: { targets: Target[] }) => (
  <>
    {targets.map((target) => (
      <span className="chip green" key={`${target.table}-${target.load.mode}`} title={target.table}>
        <TargetIcon />
        {target.load.mode}
      </span>
    ))}
  </>
)

/** Rules on the dataframe itself or on anything that writes it. */
const QualityBadge = ({ quality, targets }: { quality?: Block['quality']; targets: Target[] }) => {
  const rules = ruleCount(quality) + targets.reduce((total, target) => total + ruleCount(target.quality), 0)
  if (!rules) return null
  return (
    <span className="chip amber" title="data quality rules">
      {rules} rule{rules === 1 ? '' : 's'}
    </span>
  )
}

export const BlockNode = ({ data, selected }: NodeProps) => {
  const { block, targets } = data as BlockNodeData
  const kept = (block.columns ?? []).filter((column) => column.keep).length
  const transformed = (block.columns ?? []).filter((column) => column.transform).length

  return (
    <div className={`node${selected ? ' selected' : ''}`}>
      <div className="node-accent" />
      <div className="node-body">
        <div className="node-top">
          <span className="node-name">{block.name}</span>
          <span className="chip">{block.source.kind}</span>
        </div>
        <div className="node-meta">
          <div className="node-meta-row">
            <span className="key">from</span>
            <span className="value">{describeSource(block.source)}</span>
          </div>
          <div className="node-meta-row">
            <span className="key">via</span>
            <span className="value">{block.source.connection}</span>
          </div>
        </div>
        <div className="node-foot">
          <span className="chip gray">
            {kept}/{(block.columns ?? []).length || 0} cols
          </span>
          {transformed > 0 && <span className="chip violet">{transformed} transform</span>}
          {block.cache && <span className="chip amber">cached</span>}
          <QualityBadge quality={block.quality} targets={targets} />
          <TargetBadges targets={targets} />
        </div>
      </div>
      <Handle type="source" position={Position.Right} />
      <Handle type="target" position={Position.Left} />
    </div>
  )
}

export const JoinNode = ({ data, selected }: NodeProps) => {
  const { join, targets } = data as JoinNodeData
  const keys = (join.using ?? []).join(', ')

  return (
    <div className={`node join${selected ? ' selected' : ''}`}>
      <div className="node-accent" />
      <div className="node-body">
        <div className="node-top">
          <span className="node-name">{join.name}</span>
          <span className="chip violet">{join.type} join</span>
        </div>
        <div className="node-meta">
          <div className="node-meta-row">
            <span className="key">using</span>
            <span className="value">{keys || '—'}</span>
          </div>
          <div className="node-meta-row">
            <span className="key">inputs</span>
            <span className="value">
              {join.left} · {join.right}
            </span>
          </div>
        </div>
        {(targets.length > 0 || (join.filters ?? []).length > 0) && (
          <div className="node-foot">
            {(join.filters ?? []).length > 0 && (
              <span className="chip gray">{(join.filters ?? []).length} filter</span>
            )}
            <QualityBadge targets={targets} />
            <TargetBadges targets={targets} />
          </div>
        )}
      </div>
      <Handle type="source" position={Position.Right} />
      <Handle type="target" position={Position.Left} />
    </div>
  )
}

export const nodeTypes = { block: BlockNode, join: JoinNode }
