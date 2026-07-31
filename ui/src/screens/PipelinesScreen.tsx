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
import { serialize, useEditor } from '../state/editor'
import { dataframeNames, type PipelineDocument } from '../state/pipeline'
import type { PipelineSummary } from '../api/client'
import { CheckIcon, AlertIcon, DownloadIcon } from '../shell/icons'
import './screens.css'

interface PipelinesScreenProps {
  pipelines: PipelineSummary[]
  offline: boolean
}

export const PipelinesScreen = ({ pipelines, offline }: PipelinesScreenProps) => {
  const [selectedPath, setSelectedPath] = useState(pipelines[0]?.path ?? '')
  const active = pipelines.find((pipeline) => pipeline.path === selectedPath) ?? pipelines[0]

  if (!active) {
    return (
      <div className="empty">
        <div className="empty-diamond" />
        <h3>No pipelines</h3>
        <p>
          Pipelines are JSON documents in the runtime repository. The control-plane API lists them;
          until it is running, the two shipped examples are loaded from <code>examples/</code>.
        </p>
      </div>
    )
  }

  return (
    <Editor
      key={active.path}
      summary={active}
      pipelines={pipelines}
      offline={offline}
      onPick={setSelectedPath}
    />
  )
}

interface EditorProps {
  summary: PipelineSummary
  pipelines: PipelineSummary[]
  offline: boolean
  onPick: (path: string) => void
}

const Editor = ({ summary, pipelines, offline, onPick }: EditorProps) => {
  const { state, dispatch, problems } = useEditor(summary.document, summary.commitSha)
  const [tab, setTab] = useState<'canvas' | 'json'>('canvas')

  const counts = useMemo(() => {
    const body = state.document.pipeline
    return {
      blocks: body.blocks.length,
      joins: (body.joins ?? []).length,
      targets: body.targets.length,
      dataframes: dataframeNames(state.document).length,
    }
  }, [state.document])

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
            style={{ width: 260 }}
          >
            {pipelines.map((pipeline) => (
              <option value={pipeline.path} key={pipeline.path}>
                {pipeline.name}
              </option>
            ))}
          </select>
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
            disabled={offline || problems.length > 0 || !state.dirty}
            title={
              offline
                ? 'Saving commits through the control-plane API, which is not running'
                : 'Commit this document to the pipeline repository'
            }
          >
            Save
          </button>
        </div>
      </div>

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
