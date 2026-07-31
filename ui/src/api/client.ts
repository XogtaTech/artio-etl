/**
 * Client for the control-plane API (services/api).
 *
 * The routers land in blueprint row 26, so every call here degrades to the
 * pipelines bundled from `examples/` and reports that it did. That is
 * deliberate: the editor is developed against the real contract shape, and a
 * missing backend shows up as an explicit "offline" state rather than as an
 * empty screen that looks like a working system with no data.
 *
 * Nothing sensitive passes through the browser — no Spark, no git, no
 * credentials. Saving is a POST the API turns into a Bitbucket commit.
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

const request = async <T,>(path: string, init?: RequestInit): Promise<T> => {
  const response = await fetch(`/v1${path}`, {
    headers: { 'Content-Type': 'application/json' },
    ...init,
  })
  if (!response.ok) throw new Error(`${response.status} ${response.statusText}`)
  return (await response.json()) as T
}

export const listPipelines = async (): Promise<PipelineListing> => {
  try {
    const pipelines = await request<PipelineSummary[]>('/pipelines')
    return { status: 'live', pipelines }
  } catch {
    return { status: 'offline', pipelines: bundled }
  }
}

export const health = async (): Promise<ApiStatus> => {
  try {
    await fetch('/health').then((response) => {
      if (!response.ok) throw new Error(String(response.status))
    })
    return 'live'
  } catch {
    return 'offline'
  }
}

export interface SaveResult {
  commitSha: string
}

/**
 * Save with the SHA the document was loaded at. A stale value returns 409 and
 * the API never silently overwrites a concurrent edit (blueprint §13).
 */
export const savePipeline = async (
  path: string,
  document: PipelineDocument,
  expectedCommitSha: string,
): Promise<SaveResult> =>
  request<SaveResult>(`/pipelines/${encodeURIComponent(path)}`, {
    method: 'PUT',
    body: JSON.stringify({ document, expectedCommitSha }),
  })

export const listConnections = async (): Promise<{ status: ApiStatus; connections: unknown[] }> => {
  try {
    return { status: 'live', connections: await request<unknown[]>('/connections') }
  } catch {
    return { status: 'offline', connections: [] }
  }
}

export const listRuns = async (): Promise<{ status: ApiStatus; runs: unknown[] }> => {
  try {
    return { status: 'live', runs: await request<unknown[]>('/runs') }
  } catch {
    return { status: 'offline', runs: [] }
  }
}
