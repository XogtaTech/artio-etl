/**
 * Overview, Connections, Runs and Settings.
 *
 * Connections and Runs are served by the control-plane API (blueprint row 26).
 * Until it runs they show the standard empty state and say why — inventing
 * plausible rows would make a screen that looks finished and reports nothing
 * real.
 */

import { useEffect, useMemo, useState } from 'react'
import {
  listConnections,
  listRuns,
  type Connection,
  type PipelineSummary,
  type RunManifest,
} from '../api/client'
import { dataframeNames } from '../state/pipeline'
import { validateDocument } from '../state/validate'
import { AlertIcon, CheckIcon } from '../shell/icons'
import './screens.css'

const OfflineBanner = ({ what }: { what: string }) => (
  <div className="status-banner">
    <AlertIcon />
    <span>
      {what} come from the control-plane API, which is not running. Start it with{' '}
      <code>etl-control-plane</code> — its routers land in blueprint row 26.
    </span>
  </div>
)

const Empty = ({ title, body }: { title: string; body: string }) => (
  <div className="card">
    <div className="empty">
      <div className="empty-diamond" />
      <h3>{title}</h3>
      <p>{body}</p>
    </div>
  </div>
)

export const OverviewScreen = ({
  pipelines,
  offline,
}: {
  pipelines: PipelineSummary[]
  offline: boolean
}) => {
  const stats = useMemo(() => {
    const documents = pipelines.map((pipeline) => pipeline.document)
    return {
      pipelines: documents.length,
      dataframes: documents.reduce((total, document) => total + dataframeNames(document).length, 0),
      targets: documents.reduce((total, document) => total + document.pipeline.targets.length, 0),
      invalid: documents.filter((document) => validateDocument(document).length > 0).length,
    }
  }, [pipelines])

  return (
    <>
      {offline && <OfflineBanner what="Pipelines, connections and runs" />}
      <div className="tiles">
        <div className="card tile">
          <div className="label">Pipelines</div>
          <div className="tile-value">{stats.pipelines}</div>
          <div className="tile-note">loaded from {offline ? 'examples/' : 'the repository'}</div>
        </div>
        <div className="card tile">
          <div className="label">Dataframes</div>
          <div className="tile-value">{stats.dataframes}</div>
          <div className="tile-note">source blocks and join outputs</div>
        </div>
        <div className="card tile">
          <div className="label">Targets</div>
          <div className="tile-value">{stats.targets}</div>
          <div className="tile-note">append · overwrite · scd2 · cdc</div>
        </div>
        <div className="card tile">
          <div className="label">Schema</div>
          <div className="tile-value" style={{ color: stats.invalid ? 'var(--red-600)' : 'var(--green-600)' }}>
            {stats.invalid === 0 ? 'valid' : `${stats.invalid} invalid`}
          </div>
          <div className="tile-note">validated against pipeline.schema.json</div>
        </div>
      </div>

      <div className="section">
        <div className="section-head">
          <h2>Pipelines</h2>
          <span className="label">{offline ? 'bundled examples' : 'from bitbucket'}</span>
        </div>
        <div className="card list-card">
          {pipelines.map((pipeline) => {
            const problems = validateDocument(pipeline.document)
            return (
              <div className="pipeline-row" key={pipeline.path}>
                <div>
                  <div className="name">{pipeline.name}</div>
                  <div className="description">{pipeline.description ?? pipeline.path}</div>
                </div>
                <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
                  <span className="chip gray">
                    {dataframeNames(pipeline.document).length} dataframes
                  </span>
                  <span className="chip gray">
                    {pipeline.document.pipeline.targets.length} targets
                  </span>
                  {problems.length === 0 ? (
                    <span className="chip green">
                      <CheckIcon /> valid
                    </span>
                  ) : (
                    <span className="chip red">
                      <AlertIcon /> {problems.length}
                    </span>
                  )}
                </div>
              </div>
            )
          })}
        </div>
      </div>
    </>
  )
}

export const ConnectionsScreen = ({ offline }: { offline: boolean }) => {
  const [connections, setConnections] = useState<Connection[]>([])
  const [live, setLive] = useState(!offline)

  useEffect(() => {
    listConnections().then((result) => {
      setConnections(result.connections)
      setLive(result.status === 'live')
    })
  }, [])

  if (!live) return <><OfflineBanner what="Connections" /><ConnectionsEmpty /></>
  if (connections.length === 0) return <ConnectionsEmpty />

  return (
    <div className="card list-card">
      <table className="grid">
        <thead>
          <tr>
            <th>Name</th>
            <th>Kind</th>
            <th>Target</th>
            <th>Credentials</th>
          </tr>
        </thead>
        <tbody>
          {connections.map((connection) => (
            <tr key={connection.name}>
              <td>
                <span className="mono">{connection.name}</span>
                {connection.description && <div className="description">{connection.description}</div>}
              </td>
              <td>
                <span className="chip gray">{connection.kind}</span>
              </td>
              {/* Redacted server-side: userinfo and query are never returned. */}
              <td className="mono" style={{ color: 'var(--text-muted)' }}>
                {connection.target}
              </td>
              <td>
                {connection.hasCredentials ? (
                  <span className="chip green" title={connection.propertyNames.join(', ')}>
                    {connection.propertyNames.length} stored
                  </span>
                ) : (
                  <span className="chip amber">none</span>
                )}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

const ConnectionsEmpty = () => (
  <Empty
    title="No connections"
    body="Named connections hold the URLs and vault-backed credentials a pipeline refers to by name. A pipeline never describes a connection, which is why the repository holds no secrets."
  />
)

export const RunsScreen = ({ offline }: { offline: boolean }) => {
  const [runs, setRuns] = useState<RunManifest[]>([])
  const [live, setLive] = useState(!offline)

  useEffect(() => {
    listRuns().then((result) => {
      setRuns(result.runs)
      setLive(result.status === 'live')
    })
  }, [])

  if (!live) return <><OfflineBanner what="Runs" /><RunsEmpty /></>
  if (runs.length === 0) return <RunsEmpty />

  return (
    <div className="card list-card">
      <table className="grid">
        <thead>
          <tr>
            <th>Run</th>
            <th>Pipeline</th>
            <th>Started</th>
            <th>Rows written</th>
            <th>Status</th>
          </tr>
        </thead>
        <tbody>
          {runs.map((run) => (
            <tr key={run.runId}>
              <td className="mono" style={{ fontSize: 11 }}>
                {run.runId.slice(0, 18)}…
              </td>
              <td>
                {/* Read defensively. These come from an API serving manifests
                    written by two engines, and a run that cannot be rendered
                    should be a row that says so, not a screen that goes
                    white. */}
                <span className="mono">{run.pipeline?.name ?? 'unknown'}</span>
                <div className="description mono" style={{ fontSize: 10.5 }}>
                  {run.pipeline?.commitSha?.slice(0, 10) ?? '—'}
                </div>
              </td>
              <td style={{ color: 'var(--text-muted)' }}>{run.startedAt.replace('T', ' ').replace('Z', '')}</td>
              <td style={{ color: 'var(--text-muted)', fontVariantNumeric: 'tabular-nums' }}>
                {/* Rows rather than a stage count: every manifest carries
                    targets, only one of the two engines carries stages, and a
                    bare "0" for the other would read as a run that did
                    nothing. */}
                {rowsWritten(run) ?? '—'}
                {run.error && <div className="description">{run.error.code}</div>}
              </td>
              <td>
                <span className={`chip ${statusTone(run.status)}`}>
                  {run.status === 'succeeded' ? <CheckIcon /> : run.status === 'failed' ? <AlertIcon /> : null}
                  {run.status}
                </span>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

/** Total rows a run wrote, or null when no target reported any. */
const rowsWritten = (run: RunManifest): number | null => {
  const counted = (run.targets ?? []).filter((target) => typeof target.rowsWritten === 'number')
  if (counted.length === 0) return null

  return counted.reduce((total, target) => total + (target.rowsWritten ?? 0), 0)
}

const statusTone = (status: RunManifest['status']): string =>
  status === 'succeeded' ? 'green' : status === 'failed' ? 'red' : status === 'running' ? 'amber' : 'gray'

const RunsEmpty = () => (
  <Empty
    title="No runs recorded"
    body="The engine emits a run manifest per run — stages, durations, rows written, and a stable error code when one fails. The API ingests them and serves them here."
  />
)

export const SettingsScreen = ({
  theme,
  onToggleTheme,
  apiStatus,
}: {
  theme: 'light' | 'dark'
  onToggleTheme: () => void
  apiStatus: string
}) => (
  <div className="card list-card">
    <div className="settings-row">
      <div>
        <div style={{ fontWeight: 600 }}>Appearance</div>
        <div className="description">
          Theme tokens are defined once in the shell and consumed everywhere, so both modes stay
          consistent without per-component overrides.
        </div>
      </div>
      <button className="button" onClick={onToggleTheme}>
        {theme === 'dark' ? 'Switch to light' : 'Switch to dark'}
      </button>
    </div>
    <div className="settings-row">
      <div>
        <div style={{ fontWeight: 600 }}>Control-plane API</div>
        <div className="description">
          Proxied at <code className="mono">/v1</code> in development, so the browser stays
          same-origin and no CORS configuration is needed.
        </div>
      </div>
      <span className={`chip ${apiStatus === 'live' ? 'green' : 'amber'}`}>{apiStatus}</span>
    </div>
    <div className="settings-row">
      <div>
        <div style={{ fontWeight: 600 }}>Contract</div>
        <div className="description">
          The editor validates against <code className="mono">schemas/pipeline.schema.json</code> and
          picks transforms from <code className="mono">schemas/transform-registry.json</code> — the
          same files the engine uses, imported rather than copied.
        </div>
      </div>
      <span className="chip">v1.0</span>
    </div>
  </div>
)
