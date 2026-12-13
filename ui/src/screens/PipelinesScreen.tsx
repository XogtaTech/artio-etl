/**
 * Pipelines: the list, and the canvas editor for the selected one.
 *
 * The editor holds one document. The canvas, the inspector and the JSON tab are
 * three renderings of it, which is what makes round-trip fidelity a property of
 * the design rather than something to test for separately: what you see is the
 * document, and the document is what saves.
 */

import { useEffect, useMemo, useRef, useState, type MutableRefObject } from 'react'
import { Canvas } from '../canvas/Canvas'
import { compactRows, liveByNode, useHeat, useLiveRun, type LiveState } from '../state/live'
import { Inspector } from '../panels/Inspector'
import { emptyDocument, serialize, useEditor } from '../state/editor'
import { dataframeNames, type PipelineDocument, type SourceKind } from '../state/pipeline'
import { savePipeline, type PipelineSummary, type SaveOutcome } from '../api/client'
import { CheckIcon, AlertIcon, DownloadIcon } from '../shell/icons'
import { isTextEditing } from '../shell/shortcuts'
import { problemNode } from '../state/validate'
import { GitPublishPanel } from '../panels/GitPublishPanel'
import './screens.css'

/** A draft lives only in the browser until the API gives it a path. */
const DRAFT_PREFIX = 'draft:'

interface PipelinesScreenProps {
  active?: boolean
  gitRefreshKey?: number
  onConfigureGit?: () => void
  pipelines: PipelineSummary[]
  offline: boolean
  /** Re-read the list from the API, after a save creates or moves a file. */
  onReload: () => void
  /**
   * A pipeline to open, by name, when arriving from somewhere else — the
   * lineage graph sends the reader here after they click a pipeline node.
   * Carried as a name rather than a path because that is what lineage knows;
   * a document's identity there is its pipeline name, not the file it sits in.
   */
  openName?: string | null
  onOpenHandled?: () => void
}

export const PipelinesScreen = ({ pipelines, offline, onReload, openName, onOpenHandled, active: visible = true, gitRefreshKey = 0, onConfigureGit = () => {} }: PipelinesScreenProps) => {
  const [drafts, setDrafts] = useState<PipelineSummary[]>([])
  const [chosen, setChosen] = useState<PipelineSummary | null>(null)
  const [editorKey, setEditorKey] = useState(0)
  const beforeReplace = useRef<() => boolean>(() => true)

  const all = useMemo(() => [...pipelines, ...drafts], [pipelines, drafts])
  // Pin the open document: a listing refresh must not silently replace it,
  // even if the server has removed its path or switches to offline examples.
  const active = chosen ?? all[0]
  useEffect(() => { if (!chosen && all[0]) setChosen(all[0]) }, [chosen, all])
  const pick = (path: string) => {
    const next = all.find((pipeline) => pipeline.path === path)
    if (!next || next.path === active?.path || !beforeReplace.current()) return
    setChosen(next)
    setEditorKey((key) => key + 1)
  }

  // Follow an arrival from the lineage graph. Keyed on the name so returning
  // to the same pipeline twice works, and silent when the name matches
  // nothing rather than clearing whatever was open.
  useEffect(() => {
    if (!openName) return
    const match = all.find((pipeline) => pipeline.name === openName)
    if (!match) return
    pick(match.path)
    onOpenHandled?.()
  }, [openName, all, onOpenHandled])

  // A draft exists only in the browser until the control-plane API saves it,
  // so it is kept beside the fetched list rather than pretending to be one.
  const startDraft = () => {
    if (!beforeReplace.current()) return
    const name = `new_pipeline${drafts.length ? `_${drafts.length + 1}` : ''}`
    const draft: PipelineSummary = {
      path: `${DRAFT_PREFIX}${name}`,
      name,
      description: 'Unsaved draft',
      commitSha: 'local',
      document: emptyDocument(name),
    }
    setDrafts((current) => [...current, draft])
    setChosen(draft)
    setEditorKey((key) => key + 1)
  }

  if (!active) {
    return (
      <div className="empty">
        <div className="empty-diamond" />
        <h3>No pipelines</h3>
        <p>
          Pipelines are JSON documents in the runtime repository.{' '}
          {offline
            ? 'The control-plane API is not answering, so nothing can be listed or saved yet.'
            : 'The control-plane API lists them; a new local file is created on save.'}
        </p>
        <button className="button primary" onClick={startDraft}>
          New pipeline
        </button>
      </div>
    )
  }

  // A saved draft stops being a draft: it now has a path in the repository, so
  // the next save is an update rather than a second create.
  const adopt = (path: string, document: PipelineDocument, commitSha: string) => {
    setDrafts((current) => current.filter((draft) => draft.path !== active.path))
    setChosen({ path, document, commitSha, name: document.pipeline.name, description: document.pipeline.description })
    onReload()
  }

  return (
    <Editor
      key={editorKey}
      active={visible}
      offline={offline}
      gitRefreshKey={gitRefreshKey}
      onConfigureGit={onConfigureGit}
      beforeReplace={beforeReplace}
      summary={active}
      pipelines={all.some((item) => item.path === active.path) ? all : [active, ...all]}
      onPick={pick}
      onNew={startDraft}
      onSaved={adopt}
    />
  )
}

interface EditorProps {
  active: boolean
  offline: boolean
  gitRefreshKey: number
  onConfigureGit: () => void
  beforeReplace: MutableRefObject<() => boolean>
  summary: PipelineSummary
  pipelines: PipelineSummary[]
  onPick: (path: string) => void
  onNew: () => void
  onSaved: (path: string, document: PipelineDocument, commitSha: string) => void
}

const Editor = ({ summary, pipelines, onPick, onNew, onSaved, active, offline, beforeReplace, gitRefreshKey, onConfigureGit }: EditorProps) => {
  const { state, dispatch, problems, canUndo, canRedo } = useEditor(summary.document, summary.commitSha)
  // The address the engine printed when started with --progress-addr. Null
  // disconnects; the engine closes the stream itself when the run ends.
  const [watching, setWatching] = useState<string | null>(null)
  const liveState = useLiveRun(watching)
  const liveNodes = useMemo(() => liveByNode(liveState), [liveState])
  const heat = useHeat(liveNodes)
  const [tab, setTab] = useState<'canvas' | 'json'>('canvas')
  const [sourceKind, setSourceKind] = useState<SourceKind>('jdbc')
  const [inspectorOpen, setInspectorOpen] = useState(true)
  const [showProblems, setShowProblems] = useState(false)
  const [focusRequest, setFocusRequest] = useState<{ name: string; sequence: number } | null>(null)

  useEffect(() => {
    if (!active) return
    const shortcut = (event: KeyboardEvent) => {
      if (event.defaultPrevented || event.isComposing || event.altKey || isTextEditing(event.target)) return
      if (!(event.metaKey || event.ctrlKey) || event.key.toLowerCase() !== 'z') return
      event.preventDefault()
      dispatch({ type: event.shiftKey ? 'redo' : 'undo' })
    }
    window.addEventListener('keydown', shortcut)
    return () => window.removeEventListener('keydown', shortcut)
  }, [active, dispatch])

  const counts = useMemo(() => {
    const body = state.document.pipeline
    return {
      blocks: body.blocks.length,
      joins: (body.joins ?? []).length,
      targets: body.targets.length,
      dataframes: dataframeNames(state.document).length,
    }
  }, [state.document])

  const [saving, setSaving] = useState(false)
  const [publishing, setPublishing] = useState(false)
  const operation = useRef<'save' | 'publish' | null>(null)
  const [saveOutcome, setSaveOutcome] = useState<SaveOutcome | null>(null)

  const isDraft = summary.path.startsWith(DRAFT_PREFIX)
  useEffect(() => {
    beforeReplace.current = () => operation.current ? false : !(state.dirty || isDraft) || window.confirm(
      'Discard this pipeline’s unsaved changes and open another document? Download it first to keep a copy.',
    )
    return () => { beforeReplace.current = () => true }
  }, [state.dirty, isDraft, beforeReplace])

  useEffect(() => {
    if (!state.dirty && !isDraft && !saving && !publishing) return
    const guard = (event: BeforeUnloadEvent) => { event.preventDefault(); event.returnValue = '' }
    window.addEventListener('beforeunload', guard)
    return () => window.removeEventListener('beforeunload', guard)
  }, [state.dirty, isDraft, saving, publishing])
  // A draft has no path in the repository yet; it takes one from its name, and
  // an empty base SHA is how the API is told this is a create.
  const savePath = isDraft ? `${state.document.pipeline.name}.pipeline.json` : summary.path
  const baseCommitSha = isDraft ? '' : state.baseCommitSha

  const save = async () => {
    if (operation.current || problems.length || (!state.dirty && !isDraft)) return
    operation.current = 'save'
    setSaving(true)
    const outcome = await savePipeline(savePath, state.document, baseCommitSha)
    operation.current = null
    setSaving(false)
    setSaveOutcome(outcome)
    if (outcome.kind === 'saved') {
      // Acknowledge the sent snapshot at its new SHA; preserve newer edits.
      dispatch({ type: 'saved', document: state.document, commitSha: outcome.commitSha })
      onSaved(outcome.path, state.document, outcome.commitSha)
    }
  }

  const download = () => {
    const blob = new Blob([serialize(state.document)], { type: 'application/json' })
    const url = URL.createObjectURL(blob)
    const anchor = document.createElement('a')
    anchor.href = url
    anchor.download = `${state.document.pipeline.name}.pipeline.json`
    anchor.click()
    URL.revokeObjectURL(url)
  }

  return (
    <div className="editor">
      {offline && <div className="editor-notice" role="status"><span className="chip amber">Offline</span> Bundled examples / local drafts · edits stay in this tab. Download to keep a copy; saving requires the control plane.</div>}
      <div className="editor-bar">
        <div className="editor-bar-left">
          <select
            aria-label="Pipeline document"
            disabled={saving || publishing}
            value={summary.path}
            onChange={(event) => onPick(event.target.value)}
            style={{ width: 200 }}
          >
            {pipelines.map((pipeline) => (
              <option value={pipeline.path} key={pipeline.path}>
                {pipeline.name}
              </option>
            ))}
          </select>

          <button className="button" disabled={saving || publishing} onClick={onNew} title="Start an empty pipeline">
            New
          </button>

          <div className="history-actions" role="group" aria-label="Document history">
            <button className="button" disabled={!canUndo} onClick={() => dispatch({ type: 'undo' })} title="Undo pipeline edit (⌘/Ctrl+Z)">Undo</button>
            <button className="button" disabled={!canRedo} onClick={() => dispatch({ type: 'redo' })} title="Redo pipeline edit (⌘/Ctrl+Shift+Z)">Redo</button>
          </div>

          <div className="split-button">
            <button
              className="button"
              onClick={() => dispatch({ type: 'addBlock', kind: sourceKind })}
              title={`Add a ${sourceKind} source block`}
            >
              + Add source
            </button>
            <select
              value={sourceKind}
              onChange={(event) => setSourceKind(event.target.value as SourceKind)}
              aria-label="Source kind"
            >
              <option value="jdbc">jdbc</option>
              <option value="odbc">odbc</option>
              <option value="file">file</option>
              <option value="iceberg">iceberg</option>
              <option value="delta">delta</option>
            </select>
          </div>

          <button
            className="button"
            disabled={counts.dataframes < 2}
            title={
              counts.dataframes < 2
                ? 'A join needs two dataframes'
                : 'Join the two most recent dataframes'
            }
            onClick={() => dispatch({ type: 'addJoin' })}
          >
            + Add join
          </button>

          <button
            className="button"
            disabled={counts.dataframes < 1}
            title={
              counts.dataframes < 1
                ? 'A passthrough needs a dataframe to read'
                : 'Derive a filtered dataframe from the most recent one'
            }
            onClick={() => dispatch({ type: 'addPassthrough' })}
          >
            + Add passthrough
          </button>

          <span className="chip gray">{counts.dataframes} dataframes</span>
          <span className="chip gray">{counts.joins} joins</span>
          <span className="chip gray">{counts.targets} targets</span>
          {state.dirty && <span className="chip amber">unsaved</span>}
        </div>

        <div className="editor-bar-right">
          <button className="validation-button" aria-expanded={showProblems} aria-controls="editor-problems" onClick={() => setShowProblems((value) => !value)}>
            <ValidationPill problems={problems.length} />
          </button>
          <div className="tabs inline">
            <button
              className={`tab${tab === 'canvas' ? ' active' : ''}`}
              aria-pressed={tab === 'canvas'}
              onClick={() => setTab('canvas')}
            >
              Canvas
            </button>
            <button
              className={`tab${tab === 'json' ? ' active' : ''}`}
              aria-pressed={tab === 'json'}
              onClick={() => setTab('json')}
            >
              JSON
            </button>
          </div>
          <button className="button" aria-expanded={inspectorOpen} aria-controls="pipeline-inspector" onClick={() => setInspectorOpen((value) => !value)}>Inspector</button>
          <details className="watch-details"><summary>Watch a run</summary><LiveControl
              state={liveState}
              onWatch={setWatching}
              editing={state.document.pipeline.name}
            /></details>
          <button className="button" onClick={download}>
            <DownloadIcon /> Download
          </button>
          <button
            className="button primary"
            // Not disabled when the API looked absent at page load: that state
            // is a snapshot, and a button that is dead because of a stale check
            // gives an author nothing to act on. Pressing it says what happened.
            disabled={problems.length > 0 || (!state.dirty && !isDraft) || saving || publishing}
            title={
              problems.length > 0
                ? 'Fix the validation problems first; the API would refuse this document'
                : isDraft
                  ? `Save local file as ${savePath}`
                  : `Save local pipeline file ${savePath}; does not publish to Git`
            }
            onClick={save}
          >
            {saving ? 'Saving…' : isDraft ? 'Save as new' : 'Save'}
          </button>
        </div>
      </div>

      {saveOutcome && <SaveBanner outcome={saveOutcome} onDismiss={() => setSaveOutcome(null)} />}

      <GitPublishPanel active={active} refreshKey={gitRefreshKey} path={summary.path} commitSha={state.baseCommitSha}
        publishing={publishing} onConfigure={onConfigureGit}
        blockedReason={saving ? 'Wait for the local save to finish.'
          : isDraft || !state.baseCommitSha || state.baseCommitSha === 'local' || offline ? 'Publishing requires a saved control-plane document, not a local draft or bundled example.'
            : state.dirty ? 'Save unsaved changes before publishing.'
              : problems.length ? 'Fix validation problems before publishing.' : ''}
        begin={() => {
          if (operation.current) return false
          operation.current = 'publish'; setPublishing(true); return true
        }}
        end={() => { operation.current = null; setPublishing(false) }} />

      {showProblems && <section id="editor-problems" className="editor-problems" aria-label="Validation problems">
        <strong>{problems.length ? `${problems.length} validation problems` : 'Schema valid — runtime checks still happen when executed.'}</strong>
        {problems.map((problem, index) => {
          const node = problemNode(state.document, problem.path)
          return <button className="problem-link" key={`${problem.path}:${index}`} onClick={() => {
            dispatch({ type: 'select', name: node })
            setInspectorOpen(true)
            setTab('canvas')
            if (node) setFocusRequest((previous) => ({ name: node, sequence: (previous?.sequence ?? 0) + 1 }))
            requestAnimationFrame(() => document.getElementById('pipeline-inspector')?.focus())
          }}><span>{node ?? 'Pipeline'}</span><code>{problem.path}</code><span>{problem.message}</span></button>
        })}
      </section>}

      <div className="editor-body">
        <div className="editor-main">
          {tab === 'canvas' ? (
            <Canvas
              document={state.document}
              selected={state.selectedNodeName}
              onSelect={(name) => dispatch({ type: 'select', name })}
              onMove={(name, x, y) => dispatch({ type: 'moveNode', name, x, y })}
              live={liveNodes}
              heat={heat}
              focusRequest={focusRequest}
            />
          ) : (
            <JsonView document={state.document} />
          )}
        </div>
        <div id="pipeline-inspector" className="inspector-region" hidden={!inspectorOpen} tabIndex={-1} aria-label="Pipeline inspector" role="region">
          <Inspector
          document={state.document}
          selected={state.selectedNodeName}
          problems={problems}
          dispatch={dispatch}
          />
        </div>
      </div>
    </div>
  )
}

const SaveBanner = ({ outcome, onDismiss }: { outcome: SaveOutcome; onDismiss: () => void }) => {
  const tone =
    outcome.kind === 'saved' ? 'save-banner ok' : outcome.kind === 'conflict' ? 'save-banner warn' : 'save-banner bad'

  return (
    <div className={tone}>
      <span>
        {outcome.kind === 'saved' && <>Saved revision {outcome.commitSha.slice(0, 10)} · {outcome.path}. Not published to Git.</>}
        {/* A conflict is not an error to retry blindly: someone else's edit is
            in the repository, and this one has to be re-based on it. */}
        {outcome.kind === 'conflict' && (
          <>
            {outcome.detail} Re-open it to load {outcome.currentCommitSha.slice(0, 10)} before saving
            again — nothing was overwritten.
          </>
        )}
        {outcome.kind === 'invalid' && (
          <>
            Refused at the {outcome.stage} stage: {outcome.errors[0]?.code} {outcome.errors[0]?.path}
          </>
        )}
        {outcome.kind === 'unavailable' && (
          <>
            {outcome.detail} Start it with <code>etl-control-plane</code>, then press Save again —
            nothing was lost.
          </>
        )}
      </span>
      <button className="row-remove" onClick={onDismiss} title="Dismiss">
        ×
      </button>
    </div>
  )
}

const ValidationPill = ({ problems }: { problems: number }) =>
  problems === 0 ? (
    <span className="chip green">
      <CheckIcon /> schema valid
    </span>
  ) : (
    <span className="chip red">
      <AlertIcon /> {problems} problem{problems === 1 ? '' : 's'}
    </span>
  )

const JsonView = ({ document }: { document: PipelineDocument }) => (
  <div className="json-scroll">
    <pre className="json-view">{serialize(document)}</pre>
  </div>
)

/**
 * Attach the canvas to a running engine.
 *
 * The address is asked for rather than discovered because there is no control
 * plane to ask: `artio-etl run --progress-addr` prints the URL it is serving,
 * and this is where it goes. A run watched this way needs nothing between the
 * browser and the process doing the work, but the engine must be started with
 * `--progress-origin` set to this page's origin or the browser refuses the
 * stream.
 */
const LiveControl = ({
  state,
  onWatch,
  editing,
}: {
  state: LiveState
  onWatch: (url: string | null) => void
  /** The pipeline on the canvas, to check the run being watched is the same one. */
  editing: string
}) => {
  const [address, setAddress] = useState('http://127.0.0.1:8791')

  if (state.kind === 'idle') {
    return (
      <div className="live-control">
        <input
          className="input"
          aria-label="Progress endpoint"
          value={address}
          onChange={(event) => setAddress(event.target.value)}
          placeholder="http://127.0.0.1:8791"
        />
        <button className="btn" onClick={() => onWatch(address)}>
          Watch a run
        </button>
      </div>
    )
  }

  const report = state.kind === 'watching' || state.kind === 'ended' ? state.report : null
  // Watching a run of a different pipeline is silent otherwise: the counts
  // are keyed by node name, none of them match, and the canvas simply shows
  // nothing while the header cheerfully counts millions of rows.
  const mismatched = report !== null && report.pipeline !== '' && report.pipeline !== editing

  return (
    <div className="live-control">
      {mismatched && (
        <span className="chip amber" title={`Watching ${report.pipeline}, editing ${editing}`}>
          {report.pipeline}, not this pipeline
        </span>
      )}
      <span className={`chip ${liveTone(state)}`}>
        {state.kind === 'connecting' && 'connecting'}
        {state.kind === 'unreachable' && 'nothing there'}
        {report && `${report.status} · ${compactRows(report.totalRows)} rows`}
      </span>
      {report && (
        <span className="description mono" style={{ fontSize: 11 }}>
          {(report.elapsedMs / 1000).toFixed(1)}s
        </span>
      )}
      <button className="btn ghost" onClick={() => onWatch(null)}>
        Stop watching
      </button>
    </div>
  )
}

const liveTone = (state: LiveState): string => {
  if (state.kind === 'unreachable') return 'red'
  if (state.kind === 'watching') return state.report.status === 'failed' ? 'red' : 'amber'
  if (state.kind === 'ended') return state.report.status === 'succeeded' ? 'green' : 'red'

  return 'gray'
}
