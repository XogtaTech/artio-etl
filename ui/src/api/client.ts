/**
 * Client for the control-plane API (services/api).
 *
 * Every call degrades to what the browser can prove on its own — the pipelines
 * bundled from `examples/`, and empty lists elsewhere — and reports that it
 * did. A missing backend must show up as an explicit "offline" state, not as an
 * empty screen that looks like a working system with no data.
 *
 * Nothing sensitive passes through the browser: no Spark, no git, no
 * credentials. Saving is a local-file PUT; remote Git publishing is separate.
 */

import customerDimLoad from '@examples/customer_dim_load.pipeline.json'
import ordersCdcLoad from '@examples/orders_cdc_load.pipeline.json'
import type { PipelineDocument } from '../state/pipeline'

export interface PipelineSummary {
  path: string
  name: string
  description?: string
  commitSha: string
  document: PipelineDocument
}

export type ApiStatus = 'live' | 'offline'

export interface PipelineListing {
  status: ApiStatus
  pipelines: PipelineSummary[]
}

// TypeScript widens an imported JSON literal to its structural type — `kind:
// string` rather than the union — so the cast goes through `unknown`. The
// documents are validated against the schema at load either way, which is the
// check that actually matters.
const asDocument = (value: unknown): PipelineDocument => value as unknown as PipelineDocument

const summarise = (path: string, value: unknown): PipelineSummary => {
  const document = asDocument(value)
  return {
    path,
    name: document.pipeline.name,
    description: document.pipeline.description,
    commitSha: 'local',
    document,
  }
}

const bundled: PipelineSummary[] = [
  summarise('examples/customer_dim_load.pipeline.json', customerDimLoad),
  summarise('examples/orders_cdc_load.pipeline.json', ordersCdcLoad),
]

export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly body: unknown,
  ) {
    super(`${status}`)
  }
}

const request = async <T,>(path: string, init?: RequestInit): Promise<T> => {
  const response = await fetch(`/v1${path}`, {
    headers: { 'Content-Type': 'application/json' },
    ...init,
  })
  if (!response.ok) {
    throw new ApiError(response.status, await response.json().catch(() => null))
  }
  return (await response.json()) as T
}

interface RemoteSummary {
  path: string
  name: string
  description?: string
  commitSha: string
}

interface RemotePipeline extends RemoteSummary {
  document: PipelineDocument
}

/**
 * List, then fetch each document.
 *
 * The list deliberately carries metadata only — a repository of a thousand
 * pipelines should not serialise a thousand documents to render a picker — so
 * the editor pays one request per pipeline it is about to show.
 */
/** A list, whatever the control plane actually sent.
 *
 *  The promise at the top of this file is that a call degrades rather than
 *  breaks. It held for a request that fails and not for one that succeeds with
 *  a body of the wrong shape: `page.runs` on a response that is an array gives
 *  undefined, and the screen reading `.length` off it goes white. A proxy
 *  answering 200 with an error page is enough to do it.
 */
const asList = <T,>(value: unknown): T[] => (Array.isArray(value) ? (value as T[]) : [])

export const listPipelines = async (): Promise<PipelineListing> => {
  try {
    const summaries = asList<RemoteSummary>(await request('/pipelines'))
    const pipelines = await Promise.all(
      summaries.map(async (summary) => {
        const full = await request<RemotePipeline>(`/pipelines/${summary.path}`)
        return { ...summary, document: full.document }
      }),
    )
    return { status: 'live', pipelines }
  } catch {
    return { status: 'offline', pipelines: bundled }
  }
}

export interface SaveResult {
  path: string
  commitSha: string
}

export interface SaveConflict {
  kind: 'conflict'
  currentCommitSha: string
  detail: string
}

export interface SaveRejected {
  kind: 'invalid'
  stage: string
  errors: Array<{ code: string; path: string; message: string }>
}

export type SaveOutcome =
  | ({ kind: 'saved' } & SaveResult)
  | SaveConflict
  | SaveRejected
  | { kind: 'unavailable'; detail: string }

/**
 * Save with the SHA the document was loaded at. A stale value comes back as a
 * 409 carrying the current SHA, so the editor can re-read and merge — the API
 * never silently overwrites a concurrent edit (blueprint §13).
 */
export const savePipeline = async (
  path: string,
  document: PipelineDocument,
  expectedCommitSha: string,
): Promise<SaveOutcome> => {
  try {
    const result = await request<SaveResult>(`/pipelines/${path}`, {
      method: 'PUT',
      body: JSON.stringify({ document, expectedCommitSha }),
    })
    return { kind: 'saved', ...result }
  } catch (failure) {
    if (failure instanceof ApiError && failure.status === 409) {
      const body = failure.body as { detail: string; currentCommitSha: string }
      return { kind: 'conflict', detail: body.detail, currentCommitSha: body.currentCommitSha }
    }
    if (failure instanceof ApiError && failure.status === 422) {
      const body = failure.body as SaveRejected
      return { kind: 'invalid', stage: body.stage, errors: body.errors ?? [] }
    }
    return { kind: 'unavailable', detail: 'The control-plane API did not answer.' }
  }
}

export interface Connection {
  name: string
  kind: 'jdbc' | 'odbc' | 'file'
  description?: string
  target: string
  driver?: string
  propertyNames: string[]
  hasCredentials: boolean
}

export const listConnections = async (): Promise<{ status: ApiStatus; connections: Connection[] }> => {
  try {
    return { status: 'live', connections: asList<Connection>(await request('/connections')) }
  } catch {
    return { status: 'offline', connections: [] }
  }
}

export interface RunStage {
  name: string
  kind: string
  status: string
  durationSeconds: number
  rowsWritten?: number
}

export interface RunManifest {
  manifestVersion?: string
  runId: string
  /**
   * Optional in the type, required by the schema. The API serves manifests
   * written by two engines and this screen must survive one that is wrong —
   * reading `pipeline.commitSha` off a manifest whose `pipeline` was a bare
   * string is what used to take the Runs screen down.
   */
  pipeline?: { name: string; commitSha: string }
  mode?: string
  status: 'running' | 'succeeded' | 'failed' | 'cancelled'
  startedAt: string
  finishedAt?: string | null
  parameters?: Record<string, string>
  /** Only the PySpark engine times individual stages; the Go engine omits them. */
  stages?: RunStage[]
  targets?: Array<{
    block?: string
    table: string
    catalog?: string
    format?: string
    mode: string
    status: string
    rowsWritten?: number
  }>
  error?: { code: string; message: string; stage: string; retryable: boolean; path?: string } | null
}

export const listRuns = async (): Promise<{ status: ApiStatus; runs: RunManifest[] }> => {
  try {
    const page = await request<{ runs: RunManifest[] } | RunManifest[]>('/runs')
    return { status: 'live', runs: asList<RunManifest>(Array.isArray(page) ? page : page?.runs) }
  } catch {
    return { status: 'offline', runs: [] }
  }
}
