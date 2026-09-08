/**
 * Watching a run while it happens.
 *
 * The engine serves its own progress over server-sent events — see
 * internal/progress in the Go tree — so this connects straight to the process
 * doing the work. There is no control plane in the middle, which is what makes
 * it useful for a run on a laptop or in a pod: the thing being watched is the
 * thing being run.
 *
 * Node names here are block and join names from the document, which is what
 * lets the canvas overlay a count on the node the reader is already looking
 * at without any mapping between the two.
 */

import { useEffect, useMemo, useRef, useState } from 'react'

export interface LiveNode {
  name: string
  rows: number
  bytes: number
  rowsPerSecond: number
  done: boolean
}

export interface LiveReport {
  runId: string
  pipeline: string
  status: 'running' | 'succeeded' | 'failed' | 'cancelled' | 'unknown'
  elapsedMs: number
  totalRows: number
  nodes: LiveNode[]
  at: string
}

export type LiveState =
  | { kind: 'idle' }
  | { kind: 'connecting'; url: string }
  | { kind: 'watching'; url: string; report: LiveReport }
  | { kind: 'ended'; url: string; report: LiveReport }
  | { kind: 'unreachable'; url: string }

/**
 * Subscribe to a run's progress endpoint.
 *
 * `url` is the base address the engine printed, e.g. http://127.0.0.1:8791.
 * Passing null disconnects, which is also what unmounting does — an open event
 * stream holds a connection on the engine, and the engine is trying to exit.
 */
export const useLiveRun = (url: string | null): LiveState => {
  const [state, setState] = useState<LiveState>({ kind: 'idle' })
  // The last report survives the stream closing, so a finished run keeps its
  // final numbers on screen instead of blanking at the moment of most
  // interest.
  const last = useRef<LiveReport | null>(null)

  useEffect(() => {
    if (!url) {
      last.current = null
      setState({ kind: 'idle' })

      return
    }
    last.current = null
    setState({ kind: 'connecting', url })

    const source = new EventSource(`${url.replace(/\/$/, '')}/progress`)
    source.onmessage = (event) => {
      try {
        const report = JSON.parse(event.data) as LiveReport
        last.current = report
        setState({ kind: 'watching', url, report })
      } catch {
        // A frame we cannot parse is not a reason to tear down a live view;
        // the next tick is 250ms away.
      }
    }
    source.onerror = () => {
      // EventSource reports a closed stream and an unreachable server the same
      // way. Having seen a report tells them apart: the engine closes the
      // stream when the run ends, which is a normal ending, not a failure.
      source.close()
      setState(
        last.current
          ? { kind: 'ended', url, report: last.current }
          : { kind: 'unreachable', url },
      )
    }

    return () => source.close()
  }, [url])

  return state
}

/** The report's nodes by name, for a canvas looking one up per node. */
export const liveByNode = (state: LiveState): Map<string, LiveNode> => {
  const report = state.kind === 'watching' || state.kind === 'ended' ? state.report : null

  return new Map((report?.nodes ?? []).map((node) => [node.name, node]))
}

/** Compact row counts: 1_250_000 reads as 1.25M at a glance, 942 as 942. */
export const compactRows = (rows: number): string => {
  if (rows < 1000) return String(rows)
  if (rows < 1_000_000) return `${(rows / 1000).toFixed(rows < 10_000 ? 1 : 0)}k`

  return `${(rows / 1_000_000).toFixed(2)}M`
}

/** Bytes in the units an operator reads them in. */
export const compactBytes = (bytes: number): string => {
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB']
  let value = bytes
  let unit = 0
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024
    unit += 1
  }

  return `${value.toFixed(value < 10 && unit > 0 ? 1 : 0)} ${units[unit]}`
}

/** A stable colour scale for throughput, hottest at the busiest node. */
export const useHeat = (nodes: Map<string, LiveNode>) =>
  useMemo(() => {
    const peak = Math.max(1, ...[...nodes.values()].map((node) => node.rows))

    return (name: string): number => (nodes.get(name)?.rows ?? 0) / peak
  }, [nodes])
