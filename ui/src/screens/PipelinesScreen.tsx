/**
 * Pipelines: the list, and the canvas editor for the selected one.
 *
 * The editor holds one document. The canvas, the inspector and the JSON tab are
 * three renderings of it, which is what makes round-trip fidelity a property of
 * the design rather than something to test for separately: what you see is the
 * document, and the document is what saves.
 */

import { useMemo, useState } from 'react'
import { Canvas } from '../canvas/Canvas'
import { Inspector } from '../panels/Inspector'
import { emptyDocument, serialize, useEditor } from '../state/editor'
import { dataframeNames, type PipelineDocument, type SourceKind } from '../state/pipeline'
import { savePipeline, type PipelineSummary, type SaveOutcome } from '../api/client'
import { CheckIcon, AlertIcon, DownloadIcon } from '../shell/icons'
import './screens.css'

interface PipelinesScreenProps {
  pipelines: PipelineSummary[]
  offline: boolean
}

export const PipelinesScreen = ({ pipelines, offline }: PipelinesScreenProps) => {
  const [drafts, setDrafts] = useState<PipelineSummary[]>([])
  const [selectedPath, setSelectedPath] = useState('')

  const all = useMemo(() => [...pipelines, ...drafts], [pipelines, drafts])
  const active = all.find((pipeline) => pipeline.path === selectedPath) ?? all[0]

  // A draft exists only in the browser until the control-plane API commits it,
  // so it is kept beside the fetched list rather than pretending to be one.
  const startDraft = () => {
    const name = `new_pipeline${drafts.length ? `_${drafts.length + 1}` : ''}`
    const draft: PipelineSummary = {
      path: `draft:${name}`,
      name,
      description: 'Unsaved draft',
      commitSha: 'local',
      document: emptyDocument(name),
    }
    setDrafts((current) => [...current, draft])
    setSelectedPath(draft.path)
  }

  if (!active) {
    return (
      <div className="empty">
        <div className="empty-diamond" />
        <h3>No pipelines</h3>
        <p>
          Pipelines are JSON documents in the runtime repository. The control-plane API lists them;
          until it is running, the two shipped examples are loaded from <code>examples/</code>.
        </p>
        <button className="button primary" onClick={startDraft}>
          New pipeline
        </button>
      </div>
    )
  }

  return (
    <Editor
      key={active.path}
      summary={active}
      pipelines={all}
      offline={offline}
      onPick={setSelectedPath}
      onNew={startDraft}
    />
  )
}

interface EditorProps {
  summary: PipelineSummary
  pipelines: PipelineSummary[]
  offline: boolean
  onPick: (path: string) => void
  onNew: () => void
}

const Editor = ({ summary, pipelines, offline, onPick, onNew }: EditorProps) => {
  const { state, dispatch, problems } = useEditor(summary.document, summary.commitSha)
  const [tab, setTab] = useState<'canvas' | 'json'>('canvas')
  const [sourceKind, setSourceKind] = useState<SourceKind>('jdbc')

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
  const [saveOutcome, setSaveOutcome] = useState<SaveOutcome | null>(null)

  const save = async () => {
    setSaving(true)
    const outcome = await savePipeline(summary.path, state.document, state.baseCommitSha)
    setSaving(false)
    setSaveOutcome(outcome)
    if (outcome.kind === 'saved') {
      // Reload at the new SHA so the next save is not itself stale.
      dispatch({ type: 'load', document: state.document, commitSha: outcome.commitSha })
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
      <div className="editor-bar">
        <div className="editor-bar-left">
          <select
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

          <button className="button" onClick={onNew} title="Start an empty pipeline">
            New
          </button>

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

          <span className="chip gray">{counts.dataframes} dataframes</span>
          <span className="chip gray">{counts.joins} joins</span>
          <span className="chip gray">{counts.targets} targets</span>
          {state.dirty && <span className="chip amber">unsaved</span>}
        </div>

        <div className="editor-bar-right">
          <ValidationPill problems={problems.length} />
          <div className="tabs inline">
            <button
              className={`tab${tab === 'canvas' ? ' active' : ''}`}
              onClick={() => setTab('canvas')}
            >
              Canvas
            </button>
            <button
              className={`tab${tab === 'json' ? ' active' : ''}`}
              onClick={() => setTab('json')}
            >
              JSON
            </button>
          </div>
          <button className="button" onClick={download}>
            <DownloadIcon /> Download
          </button>
          <button
            className="button primary"
            disabled={offline || problems.length > 0 || !state.dirty || saving}
            title={
              offline
                ? 'Saving commits through the control-plane API, which is not running'
                : 'Commit this document to the pipeline repository'
            }
            onClick={save}
          >
            {saving ? 'Saving…' : 'Save'}
          </button>
        </div>
      </div>

      {saveOutcome && <SaveBanner outcome={saveOutcome} onDismiss={() => setSaveOutcome(null)} />}

      <div className="editor-body">
        <div className="editor-main">
          {tab === 'canvas' ? (
            <Canvas
              document={state.document}
              selected={state.selectedNodeName}
              onSelect={(name) => dispatch({ type: 'select', name })}
              onMove={(name, x, y) => dispatch({ type: 'moveNode', name, x, y })}
            />
          ) : (
            <JsonView document={state.document} />
          )}
        </div>
        <Inspector
          document={state.document}
          selected={state.selectedNodeName}
          problems={problems}
          dispatch={dispatch}
        />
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
        {outcome.kind === 'saved' && <>Committed as {outcome.commitSha.slice(0, 10)}.</>}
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
        {outcome.kind === 'unavailable' && <>{outcome.detail}</>}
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
