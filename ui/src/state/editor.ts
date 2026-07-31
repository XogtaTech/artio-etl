/**
 * Editor state: one reducer over the pipeline document.
 *
 * Every edit is an action against `document`, so the canvas, the panels and the
 * JSON view are three renderings of one value rather than three states that
 * must be kept in step. `dirty` tracks whether the document has diverged from
 * the commit it was loaded at; a save sends `baseCommitSha` so the API can
 * refuse a stale write (§13) instead of silently overwriting a concurrent edit.
 */

import { useCallback, useMemo, useReducer } from 'react'
import {
  type Column,
  type Design,
  type EditorState,
  type Join,
  type PipelineDocument,
  type Target,
} from './pipeline'
import { validateDocument, type Problem } from './validate'

export type EditorAction =
  | { type: 'load'; document: PipelineDocument; commitSha: string }
  | { type: 'select'; name: string | null }
  | { type: 'moveNode'; name: string; x: number; y: number }
  | { type: 'setViewport'; viewport: { x: number; y: number; zoom: number } }
  | { type: 'setColumn'; block: string; index: number; column: Column }
  | { type: 'setJoin'; name: string; join: Partial<Join> }
  | { type: 'setTarget'; index: number; target: Partial<Target> }
  | { type: 'setDescription'; description: string }

const withDesign = (document: PipelineDocument, design: Design): PipelineDocument => ({
  ...document,
  pipeline: { ...document.pipeline, design: { ...document.pipeline.design, ...design } },
})

export const editorReducer = (state: EditorState, action: EditorAction): EditorState => {
  switch (action.type) {
    case 'load':
      return {
        document: action.document,
        selectedNodeName: null,
        dirty: false,
        baseCommitSha: action.commitSha,
      }

    case 'select':
      // Selection is ephemeral: it never touches the document and never
      // marks it dirty.
      return { ...state, selectedNodeName: action.name }

    case 'moveNode': {
      const nodes = { ...(state.document.pipeline.design?.nodes ?? {}) }
      nodes[action.name] = { x: Math.round(action.x), y: Math.round(action.y) }
      return { ...state, document: withDesign(state.document, { nodes }), dirty: true }
    }

    case 'setViewport':
      return {
        ...state,
        document: withDesign(state.document, { viewport: action.viewport }),
        dirty: true,
      }

    case 'setColumn': {
      const blocks = state.document.pipeline.blocks.map((block) => {
        if (block.name !== action.block) return block
        const columns = [...(block.columns ?? [])]
        columns[action.index] = action.column
        return { ...block, columns }
      })
      return {
        ...state,
        document: { ...state.document, pipeline: { ...state.document.pipeline, blocks } },
        dirty: true,
      }
    }

    case 'setJoin': {
      const joins = (state.document.pipeline.joins ?? []).map((join) =>
        join.name === action.name ? { ...join, ...action.join } : join,
      )
      return {
        ...state,
        document: { ...state.document, pipeline: { ...state.document.pipeline, joins } },
        dirty: true,
      }
    }

    case 'setTarget': {
      const targets = state.document.pipeline.targets.map((target, index) =>
        index === action.index ? { ...target, ...action.target } : target,
      )
      return {
        ...state,
        document: { ...state.document, pipeline: { ...state.document.pipeline, targets } },
        dirty: true,
      }
    }

    case 'setDescription':
      return {
        ...state,
        document: {
          ...state.document,
          pipeline: { ...state.document.pipeline, description: action.description },
        },
        dirty: true,
      }

    default:
      return state
  }
}

export const useEditor = (initial: PipelineDocument, commitSha = 'local') => {
  const [state, dispatch] = useReducer(editorReducer, {
    document: initial,
    selectedNodeName: null,
    dirty: false,
    baseCommitSha: commitSha,
  })

  // Validation is derived, not stored: a stored copy can disagree with the
  // document it describes.
  const problems: Problem[] = useMemo(() => validateDocument(state.document), [state.document])

  const load = useCallback(
    (document: PipelineDocument, sha = 'local') => dispatch({ type: 'load', document, commitSha: sha }),
    [],
  )

  return { state, dispatch, problems, load }
}

/** Serialize for save or download: stable key order, no ephemeral state. */
export const serialize = (document: PipelineDocument): string =>
  `${JSON.stringify(document, null, 2)}\n`
