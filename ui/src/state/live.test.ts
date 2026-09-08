import { describe, expect, it } from 'vitest'
import { compactBytes, compactRows, liveByNode, type LiveReport, type LiveState } from './live'

const report = (nodes: Array<[string, number]>): LiveReport => ({
  runId: 'r',
  pipeline: 'p',
  status: 'running',
  elapsedMs: 1200,
  totalRows: nodes.reduce((t, [, rows]) => t + rows, 0),
  nodes: nodes.map(([name, rows]) => ({ name, rows, bytes: rows * 8, rowsPerSecond: rows, done: false })),
  at: '2026-09-08T18:00:00.000Z',
})

describe('reading a live report', () => {
  it('indexes nodes by the name the canvas already uses', () => {
    const state: LiveState = { kind: 'watching', url: 'u', report: report([['df_o', 400], ['j_inner', 50]]) }
    const byNode = liveByNode(state)
    expect(byNode.get('df_o')?.rows).toBe(400)
    expect(byNode.get('j_inner')?.rows).toBe(50)
  })

  // A finished run keeps its numbers. The moment the stream closes is the
  // moment the totals matter most, and blanking them then is the one thing
  // this view must not do.
  it('keeps the last report after the run ends', () => {
    const state: LiveState = { kind: 'ended', url: 'u', report: report([['df_o', 7]]) }
    expect(liveByNode(state).get('df_o')?.rows).toBe(7)
  })

  it('has nothing to show before a run is watched', () => {
    expect(liveByNode({ kind: 'idle' }).size).toBe(0)
    expect(liveByNode({ kind: 'unreachable', url: 'u' }).size).toBe(0)
  })
})

describe('formatting', () => {
  it('keeps small counts exact and large ones readable', () => {
    expect(compactRows(942)).toBe('942')
    expect(compactRows(1500)).toBe('1.5k')
    expect(compactRows(399905)).toBe('400k')
    expect(compactRows(1249709)).toBe('1.25M')
  })

  it('reports bytes in the unit an operator reads', () => {
    expect(compactBytes(512)).toBe('512 B')
    expect(compactBytes(2048)).toBe('2.0 KiB')
    expect(compactBytes(5 * 1024 * 1024)).toBe('5.0 MiB')
  })
})
