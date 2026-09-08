/**
 * The Runs table, against manifests of both shapes.
 *
 * This exists because of a specific failure. The engine marshalled its own
 * runner.Result, where `pipeline` is a bare string, while this screen read
 * `run.pipeline.commitSha.slice(0, 10)`. That is `undefined.slice` — a
 * TypeError that takes the whole screen down rather than leaving a blank
 * cell, and nothing anywhere checked that the two agreed.
 *
 * The engine now emits the documented shape, so the first test is the one
 * that matters. The second holds the door shut: this screen renders data from
 * an API serving two engines, and a manifest it cannot understand must be a
 * row that says so.
 */
import { cleanup, render, screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { RunManifest } from '../api/client'

const conformant: RunManifest = {
  manifestVersion: '1.0',
  runId: '01a08213-f851-7362-858d-17d11eb4c258',
  pipeline: { name: 'pruned_read', commitSha: 'local' },
  mode: 'run',
  status: 'succeeded',
  startedAt: '2026-09-08T17:32:21.969Z',
  finishedAt: '2026-09-08T17:32:22.372Z',
  targets: [{ block: 'df_c', table: 'pruned.us_positive', mode: 'overwrite', status: 'succeeded', rowsWritten: 2 }],
}

// What the engine used to write: runner.Result, marshalled raw.
const legacy = {
  pipeline: 'aggregate_rollup',
  runId: 'go-1788878633449419765',
  startedAt: '2026-09-08T13:04:05-04:00',
  status: 'failed',
  nodeRowCounts: { df_j: 3 },
} as unknown as RunManifest

const serve = (runs: RunManifest[]) =>
  vi.doMock('../api/client', () => ({
    listRuns: vi.fn(async () => ({ status: 'live' as const, runs })),
    listConnections: vi.fn(async () => ({ status: 'live' as const, connections: [] })),
  }))

describe('the runs table', () => {
  afterEach(() => {
    cleanup()
    vi.resetModules()
  })

  it('shows a conformant manifest with the rows it wrote', async () => {
    serve([conformant])
    const { RunsScreen } = await import('./OtherScreens')
    render(<RunsScreen offline={false} />)

    await waitFor(() => expect(screen.getByText('pruned_read')).toBeTruthy())
    expect(screen.getByText('succeeded')).toBeTruthy()
    expect(screen.getByText('2')).toBeTruthy()
    expect(screen.getByText('local')).toBeTruthy()
  })

  it('survives a manifest of the shape the engine used to emit', async () => {
    serve([legacy])
    const { RunsScreen } = await import('./OtherScreens')
    render(<RunsScreen offline={false} />)

    // The row renders rather than the screen going white. The pipeline is
    // unreadable in this shape, and saying so is the honest answer.
    await waitFor(() => expect(screen.getByText('unknown')).toBeTruthy())
    expect(screen.getByText('failed')).toBeTruthy()
  })

  // A Go run carries no stages, and a bare 0 in a rows column would read as a
  // run that wrote nothing rather than one that did not report.
  it('shows a dash when nothing reported a row count', async () => {
    serve([{ ...conformant, targets: [{ table: 't', mode: 'append', status: 'skipped' }] }])
    const { RunsScreen } = await import('./OtherScreens')
    render(<RunsScreen offline={false} />)

    await waitFor(() => expect(screen.getByText('pruned_read')).toBeTruthy())
    expect(screen.getByText('—')).toBeTruthy()
  })
})
