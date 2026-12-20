/**
 * The lineage screen, rendered.
 *
 * React Flow needs a sized container and jsdom gives every element zero
 * width, so this asserts the parts that carry the meaning — the node list,
 * the counts, the neighbourhood selection and the hand-off to the designer —
 * rather than pixel geometry, which a real browser is the only honest place
 * to check.
 */
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'

// React Flow measures its container, and jsdom implements none of the APIs it
// measures with. These stubs let the component mount; they deliberately report
// a fixed size rather than a real one, which is why this file asserts content
// and never geometry.
class ResizeObserverStub {
  observe() {}
  unobserve() {}
  disconnect() {}
}
globalThis.ResizeObserver = ResizeObserverStub as unknown as typeof ResizeObserver
globalThis.DOMMatrixReadOnly = class {
  m22 = 1
  constructor(_transform?: string) {}
} as unknown as typeof DOMMatrixReadOnly
Object.defineProperty(Element.prototype, 'getBoundingClientRect', {
  value: () => ({ width: 900, height: 600, top: 0, left: 0, right: 900, bottom: 600, x: 0, y: 0 }),
  writable: true,
})
if (!(SVGElement.prototype as unknown as { getBBox?: unknown }).getBBox) {
  ;(SVGElement.prototype as unknown as { getBBox: () => object }).getBBox = () => ({
    x: 0,
    y: 0,
    width: 100,
    height: 40,
  })
}
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { PipelineDocument } from '../state/pipeline'

const pipeline = (name: string, input: string, output: string): PipelineDocument =>
  ({
    version: '1.4',
    pipeline: {
      name,
      blocks: [{ name: 'b0', source: { kind: 'iceberg', catalog: 'lake', table: input }, columns: [] }],
      targets: [
        { block: 'b0', format: 'iceberg', catalog: 'lake', table: output, load: { mode: 'overwrite' } },
      ],
    },
  }) as unknown as PipelineDocument

const chain = [
  { path: 'a.json', name: 'bronze_load', commitSha: 'local', document: pipeline('bronze_load', 'raw.events', 'silver.events') },
  { path: 'b.json', name: 'gold_build', commitSha: 'local', document: pipeline('gold_build', 'silver.events', 'gold.daily') },
]

vi.mock('../api/client', () => ({
  listPipelines: vi.fn(async () => ({ status: 'offline' as const, pipelines: chain })),
}))

import { LineageScreen } from './LineageScreen'

describe('the lineage screen', () => {
  beforeEach(() => vi.clearAllMocks())
  // There is no vitest setup file registering testing-library's automatic
  // cleanup, so without this each test renders into the previous one's DOM and
  // every getByText finds two of everything.
  afterEach(cleanup)

  it('draws every pipeline and dataset in the estate', async () => {
    render(<LineageScreen offline onOpenPipeline={() => {}} />)

    await waitFor(() => expect(screen.getByText('2 pipelines')).toBeTruthy())
    // Three datasets: the raw input, the table between the two pipelines, and
    // the final output — the middle one drawn once, not once per pipeline.
    expect(screen.getByText(/3 datasets/)).toBeTruthy()
  })

  it('reports what enters from outside and what nothing reads', async () => {
    render(<LineageScreen offline onOpenPipeline={() => {}} />)

    await waitFor(() => expect(screen.getByText('Entering from outside')).toBeTruthy())
    const external = screen.getByText('Entering from outside').parentElement
    expect(external?.querySelector('dd')?.textContent).toBe('1')
    const terminal = screen.getByText('Read by nothing here').parentElement
    expect(terminal?.querySelector('dd')?.textContent).toBe('1')
  })

  // Selection is driven through the panel's find list rather than by clicking
  // the canvas: React Flow measures its container before it mounts nodes, and
  // jsdom reports no size, so the canvas is empty here however the graph is
  // built. What the canvas draws is a browser's job to check; what selection
  // means is this file's.
  const pick = async (label: string) => {
    fireEvent.change(await screen.findByLabelText('Find'), { target: { value: label } })
    fireEvent.click(await screen.findByRole('button', { name: new RegExp(label) })) // nosemgrep: javascript.lang.security.audit.detect-non-literal-regexp.detect-non-literal-regexp -- test code
  }

  it('finds a node by name and hands a pipeline to the designer', async () => {
    const onOpenPipeline = vi.fn()
    render(<LineageScreen offline onOpenPipeline={onOpenPipeline} />)

    await waitFor(() => expect(screen.getByText('2 pipelines')).toBeTruthy())
    await pick('gold_build')

    fireEvent.click(await screen.findByRole('button', { name: /open in the designer/i }))
    expect(onOpenPipeline).toHaveBeenCalledWith('gold_build')
  })

  it('shows a selected node its upstream and downstream', async () => {
    render(<LineageScreen offline onOpenPipeline={() => {}} />)

    await waitFor(() => expect(screen.getByText('2 pipelines')).toBeTruthy())
    await pick('gold.daily')

    // gold.daily is fed by both pipelines and the two tables above them, and
    // feeds nothing — the whole point being that this crosses a pipeline
    // boundary no single pipeline's canvas could show.
    await waitFor(() => expect(screen.getByText(/Upstream · 4/)).toBeTruthy())
    expect(screen.getByText(/Downstream · 0/)).toBeTruthy()
  })

  it('filters the find list', async () => {
    render(<LineageScreen offline onOpenPipeline={() => {}} />)

    await waitFor(() => expect(screen.getByText('2 pipelines')).toBeTruthy())
    // Five nodes in total: two pipelines and three datasets.
    expect(screen.getByText(/Matching · 5/)).toBeTruthy()
    fireEvent.change(screen.getByLabelText('Find'), { target: { value: 'silver' } })
    expect(screen.getByText(/Matching · 1/)).toBeTruthy()
  })
})
