/**
 * Canvas node renderers.
 *
 * A node shows only what the JSON can express (see ui/src/canvas/README.md):
 * the dataframe's name, where it comes from, and whether it is written. Nothing
 * on the canvas may represent a state the document cannot hold.
 */

import { Handle, Position, type NodeProps } from '@xyflow/react'
import { TargetIcon } from '../shell/icons'
import { compactBytes, compactRows, type LiveNode } from '../state/live'
import {
  describeGuard,
  describeSource,
  isTableSource,
  ruleCount,
  type Block,
  type Guard,
  type Join,
  type Target,
} from '../state/pipeline'

export interface BlockNodeData extends Record<string, unknown> {
  block: Block
  targets: Target[]
  live?: LiveNode
  heat?: number
}

export interface JoinNodeData extends Record<string, unknown> {
  join: Join
  targets: Target[]
  live?: LiveNode
  heat?: number
}

/**
 * What has come through this point, while it is coming.
 *
 * Shown on the node rather than in a side panel because the question is about
 * a place in the pipeline, and the canvas is where places are. The bar is the
 * node's share of the busiest node's rows, so a glance finds where the volume
 * actually is rather than requiring five numbers to be compared.
 */
const LiveCount = ({ live, heat }: { live?: LiveNode; heat?: number }) => {
  if (!live) return null

  return (
    <div className={`live-count${live.done ? ' done' : ''}`}>
      <div className="live-bar">
        <span style={{ width: `${Math.round((heat ?? 0) * 100)}%` }} />
      </div>
      <div className="live-figures">
        <span className="live-rows">{compactRows(live.rows)}</span>
        <span className="live-note">
          {live.done
            ? compactBytes(live.bytes)
            : `${compactRows(Math.round(live.rowsPerSecond))}/s`}
        </span>
      </div>
    </div>
  )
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

/**
 * A guard on this node, or on anything that writes it.
 *
 * Shown on the node rather than only in the inspector because "this might not
 * run" changes how the whole graph reads, and a canvas that draws a
 * conditional branch identically to an unconditional one is telling the author
 * something untrue (ADR 0006).
 */
const GuardBadge = ({ guard, targets }: { guard?: Guard; targets: Target[] }) => {
  const written = targets.filter((target) => target.when)
  if (!guard && written.length === 0) return null
  // The node's own guard decides whether it runs at all, so it wins the label.
  const shown = guard ?? written[0].when!
  const scope = guard ? 'runs only if' : 'writes only if'
  return (
    <span className="chip conditional" title={`${scope} ${describeGuard(shown)}`}>
      {scope} {describeGuard(shown)}
    </span>
  )
}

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
  const { block, targets, live, heat } = data as BlockNodeData
  const kept = (block.columns ?? []).filter((column) => column.keep).length
  const transformed = (block.columns ?? []).filter((column) => column.transform).length

  const conditional = Boolean(block.when) || targets.some((target) => target.when)

  return (
    <div className={`node${selected ? ' selected' : ''}${conditional ? ' conditional' : ''}`}>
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
            <span className="key">{isTableSource(block.source) ? 'catalog' : 'via'}</span>
            <span className="value">
              {isTableSource(block.source) ? block.source.catalog : block.source.connection}
            </span>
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
          <GuardBadge guard={block.when} targets={targets} />
        </div>
        <LiveCount live={live} heat={heat} />
      </div>
      <Handle type="source" position={Position.Right} />
      <Handle type="target" position={Position.Left} />
    </div>
  )
}

export const JoinNode = ({ data, selected }: NodeProps) => {
  const { join, targets, live, heat } = data as JoinNodeData
  const keys = (join.using ?? []).join(', ')
  const isPassthrough = join.type === 'passthrough'

  const conditional = Boolean(join.when) || targets.some((target) => target.when)

  return (
    <div className={`node join${selected ? ' selected' : ''}${conditional ? ' conditional' : ''}`}>
      <div className="node-accent" />
      <div className="node-body">
        <div className="node-top">
          <span className="node-name">{join.name}</span>
          <span className="chip violet">{isPassthrough ? 'passthrough' : `${join.type} join`}</span>
        </div>
        <div className="node-meta">
          {isPassthrough ? (
            // The predicates are what this node *is*, so they take the line the
            // join keys would have used rather than hiding in a footer count.
            <div className="node-meta-row">
              <span className="key">where</span>
              <span className="value" title={(join.filters ?? []).join(' AND ')}>
                {(join.filters ?? []).join(' AND ') || '—'}
              </span>
            </div>
          ) : (
            <div className="node-meta-row">
              <span className="key">using</span>
              <span className="value">{keys || '—'}</span>
            </div>
          )}
          <div className="node-meta-row">
            <span className="key">{isPassthrough ? 'from' : 'inputs'}</span>
            <span className="value">
              {isPassthrough ? join.left : `${join.left} · ${join.right}`}
            </span>
          </div>
        </div>
        {(targets.length > 0 || (!isPassthrough && (join.filters ?? []).length > 0) || join.when) && (
          <div className="node-foot">
            {!isPassthrough && (join.filters ?? []).length > 0 && (
              <span className="chip gray">{(join.filters ?? []).length} filter</span>
            )}
            <QualityBadge targets={targets} />
            <TargetBadges targets={targets} />
            <GuardBadge guard={join.when} targets={targets} />
          </div>
        )}
        <LiveCount live={live} heat={heat} />
      </div>
      <Handle type="source" position={Position.Right} />
      <Handle type="target" position={Position.Left} />
    </div>
  )
}

export const nodeTypes = { block: BlockNode, join: JoinNode }
