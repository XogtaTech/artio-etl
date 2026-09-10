import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import '@testing-library/jest-dom/vitest'
import { document as pipelineDocument } from '../state/factories'
import { listPipelines, savePipeline, type SaveOutcome } from '../api/client'
import { GitRemoteScreen } from '../screens/GitRemoteScreen'
import { App } from './App'

vi.mock('../api/client', () => ({ listPipelines: vi.fn(), savePipeline: vi.fn() }))
vi.mock('../screens/OtherScreens', () => ({ OverviewScreen: () => <div>Overview content</div>, ConnectionsScreen: () => null, RunsScreen: () => null, SettingsScreen: () => null }))
vi.mock('../screens/LineageScreen', () => ({ LineageScreen: ({ onOpenPipeline }: { onOpenPipeline: (name: string) => void }) => <button onClick={() => onOpenPipeline('second')}>Open second pipeline</button> }))
vi.mock('../canvas/Canvas', () => ({ Canvas: ({ document, onSelect }: { document: ReturnType<typeof pipelineDocument>; onSelect: (name: string) => void }) => <div>
  <button onClick={() => onSelect('df_a')}>Select source</button>
  <output data-testid="git-document">{JSON.stringify(document)}</output>
</div> }))

const savedSha = 'saved-document-sha-123'
const initialRemote = () => ({ configured: true, provider: 'github', repo: 'team/etl', branch: 'main', directory: 'pipelines', token_env: 'GIT_TOKEN', token_file: '', username: '', revision: 'reviewed-settings-sha-456' })
let remote: ReturnType<typeof initialRemote>
const fetchMock = vi.fn()
const response = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status })
const summaries = () => ['first', 'second'].map((name) => ({ name, path: `${name}.json`, commitSha: savedSha, document: pipelineDocument({ name }) }))
const onChanged = vi.fn()

beforeEach(() => {
  remote = initialRemote()
  vi.stubGlobal('localStorage', { getItem: vi.fn(() => null), setItem: vi.fn() })
  vi.stubGlobal('fetch', fetchMock)
  fetchMock.mockImplementation(async (_url: string, init?: RequestInit) => {
    if (init?.method === 'DELETE') return new Response(null, { status: 204 })
    if (init?.method === 'PUT') { remote = { ...remote, ...JSON.parse(init.body as string), configured: true, revision: 'updated-settings-sha' }; return response(remote) }
    if (init?.method === 'POST') return response({ path: 'first.json', branch: 'main', mode: JSON.parse(init.body as string).mode, commit: 'https://github.com/team/etl/commit/123', url: 'https://github.com/team/etl/blob/main/pipelines/first.json' })
    return response(remote)
  })
  vi.mocked(listPipelines).mockResolvedValue({ status: 'live', pipelines: summaries() })
  vi.mocked(savePipeline).mockResolvedValue({ kind: 'saved', path: 'first.json', commitSha: 'new-saved-sha' })
  vi.spyOn(window, 'confirm').mockReturnValue(true)
  Object.defineProperty(HTMLDialogElement.prototype, 'showModal', { configurable: true, value: function (this: HTMLDialogElement) { this.setAttribute('open', '') } })
  Object.defineProperty(HTMLDialogElement.prototype, 'close', { configurable: true, value: function (this: HTMLDialogElement) { this.removeAttribute('open') } })
})
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.resetAllMocks(); vi.unstubAllGlobals() })

const calls = (method: string) => fetchMock.mock.calls.filter(([, init]) => (init?.method ?? 'GET') === method)
const nav = (name: string) => within(screen.getByRole('navigation', { name: 'Main navigation' })).getByRole('button', { name })
const edit = (text: string) => fireEvent.change(screen.getByRole('textbox', { name: 'Pipeline description' }), { target: { value: text } })
const input = (name: string, value: string) => fireEvent.change(screen.getByLabelText(name), { target: { value } })
const mount = async () => { render(<App />); await screen.findByRole('combobox', { name: 'Pipeline document' }) }
const openPanel = async () => {
  const details = screen.getByText('Publish to Git', { selector: 'summary' }).closest('details')!
  details.open = true
  fireEvent(details, new Event('toggle'))
  await screen.findByRole('checkbox', { name: 'I reviewed this Git target' })
}
const review = () => fireEvent.click(screen.getByRole('checkbox', { name: 'I reviewed this Git target' }))
const push = () => screen.getByRole('button', { name: 'Commit to branch' })
const settings = async () => { render(<GitRemoteScreen onChanged={onChanged} />); await screen.findByRole('button', { name: 'Save Git settings' }) }

describe('reference-only Git settings', () => {
  it('distinguishes unconfigured and unavailable with retry, including malformed responses', async () => {
    fetchMock.mockRejectedValueOnce(new Error('private error body'))
    render(<GitRemoteScreen onChanged={onChanged} />)
    expect(await screen.findByText('Git settings unavailable')).toBeVisible()
    expect(screen.queryByText('private error body')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Save Git settings' })).not.toBeInTheDocument()
    fetchMock.mockResolvedValueOnce(response({ configured: false }))
    fireEvent.click(screen.getByRole('button', { name: 'Retry Git settings' }))
    expect(await screen.findByText('Remote unconfigured')).toBeVisible()
    expect(screen.getByLabelText('Branch')).toHaveValue('main')
    expect(screen.getByLabelText('Directory')).toHaveValue('pipelines')
    expect(screen.getByRole('button', { name: 'Forget Git settings' })).toBeDisabled()
  })

  it('saves explicit env references with exact strings and does not store config in the browser', async () => {
    await settings()
    input('Repository (owner/repo or workspace/repo)', 'new-team/jobs')
    input('Token environment variable name', 'DEPLOY_GIT_TOKEN')
    fireEvent.click(screen.getByRole('button', { name: 'Save Git settings' }))
    await screen.findByText(/Git settings saved/)
    expect(JSON.parse(calls('PUT')[0][1].body)).toEqual({ provider: 'github', repo: 'new-team/jobs', branch: 'main', directory: 'pipelines', token_env: 'DEPLOY_GIT_TOKEN', token_file: '', username: '' })
    expect(onChanged).toHaveBeenCalledOnce()
    expect(localStorage.getItem).not.toHaveBeenCalled()
    expect(localStorage.setItem).not.toHaveBeenCalled()
    expect(document.querySelector('input[type="password"], input[type="file"]')).toBeNull()
    expect(fetchMock.mock.calls.every(([url]) => url === '/v1/remote')).toBe(true)
  })

  it('switches to file reference, clears env, labels Bitbucket Cloud and accepts optional username', async () => {
    await settings()
    input('Provider', 'bitbucket')
    input('Credential reference type', 'file')
    expect(screen.queryByLabelText('Token environment variable name')).not.toBeInTheDocument()
    input('Server token file path', '/run/secrets/git')
    input('Bitbucket username (optional)', 'robot')
    expect(screen.getByRole('option', { name: 'Bitbucket Cloud (bitbucket.org)' })).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Save Git settings' }))
    await screen.findByText(/Git settings saved/)
    expect(JSON.parse(calls('PUT')[0][1].body)).toMatchObject({ provider: 'bitbucket', token_env: '', token_file: '/run/secrets/git', username: 'robot' })
  })

  it('does not delete when confirmation is cancelled, and 204 forgets only settings', async () => {
    await settings()
    vi.mocked(window.confirm).mockReturnValueOnce(false)
    fireEvent.click(screen.getByRole('button', { name: 'Forget Git settings' }))
    expect(calls('DELETE')).toHaveLength(0)
    fireEvent.click(screen.getByRole('button', { name: 'Forget Git settings' }))
    expect(await screen.findByText('Git settings forgotten. Remote files were not deleted.')).toBeVisible()
    expect(window.confirm).toHaveBeenLastCalledWith(expect.stringContaining('files will NOT be deleted'))
    expect(calls('DELETE')).toHaveLength(1)
    expect(screen.getByText('Remote unconfigured')).toBeVisible()
  })

  it('preserves form values on structured validation errors and shows delete failures honestly', async () => {
    await settings()
    input('Branch', 'feature/review')
    fetchMock.mockResolvedValueOnce(response({ stage: 'remote', errors: [{ code: 'repo', message: 'Invalid repository' }] }, 422))
    fireEvent.click(screen.getByRole('button', { name: 'Save Git settings' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Refused at the remote stage: repo Invalid repository')
    expect(screen.getByLabelText('Branch')).toHaveValue('feature/review')
    fetchMock.mockResolvedValueOnce(response({ detail: 'Settings are read-only' }, 403))
    fireEvent.click(screen.getByRole('button', { name: 'Forget Git settings' }))
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('Settings are read-only'))
    expect(screen.getByText('Remote configured')).toBeVisible()
  })
})

describe('Git navigation', () => {
  it('groups Git in Workspace, routes through the palette and preserves editor drafts', async () => {
    await mount()
    edit('preserved')
    expect(nav('Git remote').closest('.nav-group')).toHaveTextContent('Workspace')
    fireEvent.click(nav('Git remote'))
    await screen.findByRole('region', { name: 'Git remote settings' })
    fireEvent.click(nav('Pipelines'))
    expect(screen.getByLabelText('Pipeline description')).toHaveValue('preserved')
    fireEvent.keyDown(window, { key: 'k', ctrlKey: true })
    input('Search screens', 'git')
    fireEvent.keyDown(screen.getByRole('combobox', { name: 'Search screens' }), { key: 'Enter' })
    expect(nav('Git remote')).toHaveAttribute('aria-current', 'page')
    expect(calls('POST')).toHaveLength(0)
  })

  it('re-fetches settings after editor Configure Git and requires explicit approval of the new target', async () => {
    await mount(); await openPanel(); review()
    fireEvent.click(screen.getByRole('button', { name: 'Configure Git' }))
    await screen.findByRole('button', { name: 'Save Git settings' })
    input('Repository (owner/repo or workspace/repo)', 'new/repo')
    fireEvent.click(screen.getByRole('button', { name: 'Save Git settings' }))
    await screen.findByText(/Git settings saved/)
    fireEvent.click(nav('Pipelines'))
    await screen.findByText('new/repo', { selector: 'dd' })
    expect(screen.getByRole('checkbox')).not.toBeChecked()
    expect(push()).toBeDisabled()
    review(); fireEvent.click(push())
    await waitFor(() => expect(calls('POST')).toHaveLength(1))
    expect(JSON.parse(calls('POST')[0][1].body).expectedRemoteRevision).toBe('updated-settings-sha')
  })
})

describe('saved-revision publication safety', () => {
  it('allows a reviewed repository-root target with an empty directory', async () => {
    remote.directory = ''
    await mount(); await openPanel()
    expect(screen.getByText('Repository root', { selector: 'dd' })).toBeVisible()
    review()
    expect(push()).toBeEnabled()
    fireEvent.click(push())
    await waitFor(() => expect(calls('POST')).toHaveLength(1))
  })

  it('shows an unavailable target separately from unconfigured and allows an explicit retry', async () => {
    await mount()
    fetchMock.mockRejectedValueOnce(new Error('raw private network detail'))
    const details = screen.getByText('Publish to Git', { selector: 'summary' }).closest('details')!
    details.open = true
    fireEvent(details, new Event('toggle'))
    expect(await screen.findByRole('alert')).toHaveTextContent('Git settings unavailable')
    expect(screen.queryByText('raw private network detail')).not.toBeInTheDocument()
    expect(push()).toBeDisabled()
    fetchMock.mockResolvedValueOnce(response({ configured: false }))
    fireEvent.click(screen.getByRole('button', { name: 'Refresh Git target' }))
    expect(await screen.findByText('Remote unconfigured. Configure Git before publishing.')).toBeVisible()
    expect(push()).toBeDisabled()
    fireEvent.click(screen.getByRole('button', { name: 'Refresh Git target' }))
    await screen.findByRole('checkbox')
    review()
    expect(push()).toBeEnabled()
    expect(calls('POST')).toHaveLength(0)
  })

  it('ignores an old remote lookup when navigating away and returning', async () => {
    await mount()
    let finish!: (value: Response) => void
    fetchMock.mockReturnValueOnce(new Promise((resolve) => { finish = resolve }))
    const details = screen.getByText('Publish to Git', { selector: 'summary' }).closest('details')!
    details.open = true
    fireEvent(details, new Event('toggle'))
    await screen.findByText('Loading publishing target…')
    fireEvent.click(nav('Overview'))
    remote = { ...remote, repo: 'review/new', revision: 'new-settings' }
    fireEvent.click(nav('Pipelines'))
    await screen.findByText('review/new', { selector: 'dd' })
    await act(async () => finish(response(initialRemote())))
    expect(screen.queryByText('team/etl', { selector: 'dd' })).not.toBeInTheDocument()
    expect(screen.getByText('review/new', { selector: 'dd' })).toBeVisible()
    expect(push()).toBeDisabled()
  })

  it('does not retry uncertain publish network failures or expose exception content', async () => {
    await mount(); await openPanel(); review()
    fetchMock.mockRejectedValueOnce(new Error('token-secret-in-provider-error'))
    fireEvent.click(push())
    expect(await screen.findByRole('alert')).toHaveTextContent('A write may have completed')
    expect(screen.queryByText(/token-secret-in-provider-error/)).not.toBeInTheDocument()
    expect(calls('POST')).toHaveLength(1)
    expect(push()).toBeDisabled()
    expect(screen.queryByText('Saved revision published.')).not.toBeInTheDocument()
  })

  it('requires a nonblank commit message after reviewing the target', async () => {
    await mount(); await openPanel(); review()
    input('Commit message', '   ')
    expect(push()).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Open pull request' })).toBeDisabled()
    expect(calls('POST')).toHaveLength(0)
  })

  it('does no remote lookup until disclosure opens; local Save and shortcuts never publish', async () => {
    await mount()
    expect(fetchMock).not.toHaveBeenCalled()
    edit('saved locally')
    fireEvent.click(screen.getByRole('button', { name: 'Save' }))
    expect(await screen.findByText(/Saved revision new-saved/)).toHaveTextContent('first.json. Not published to Git.')
    fireEvent.keyDown(window, { key: 's', ctrlKey: true })
    fireEvent.keyDown(window, { key: 'Enter', ctrlKey: true })
    expect(calls('POST')).toHaveLength(0)
  })

  it.each(['push', 'pr'])('confirms repository/branch/mode and sends exact captured hashes for %s', async (mode) => {
    await mount(); await openPanel()
    expect(push()).toBeDisabled()
    review()
    input('Commit message', 'Publish reviewed pipeline')
    fireEvent.click(screen.getByRole('button', { name: mode === 'push' ? 'Commit to branch' : 'Open pull request' }))
    await screen.findByText(/Newer editor changes are not included/)
    expect(calls('POST')).toHaveLength(1)
    expect(calls('POST')[0][0]).toBe('/v1/pipelines/first.json/publish')
    expect(JSON.parse(calls('POST')[0][1].body)).toEqual({ mode, message: 'Publish reviewed pipeline', expectedCommitSha: savedSha, expectedRemoteRevision: 'reviewed-settings-sha-456' })
    expect(window.confirm).toHaveBeenCalledWith(expect.stringContaining('Repository: team/etl'))
    expect(window.confirm).toHaveBeenCalledWith(expect.stringContaining('Branch: main'))
    expect(window.confirm).toHaveBeenCalledWith(expect.stringContaining(mode === 'pr' ? 'Open pull request' : 'direct push'))
    expect(savePipeline).not.toHaveBeenCalled()
  })

  it('cancelling confirmation sends no publish request', async () => {
    await mount(); await openPanel(); review()
    vi.mocked(window.confirm).mockReturnValue(false)
    fireEvent.click(push())
    expect(calls('POST')).toHaveLength(0)
    expect(push()).toBeEnabled()
  })

  it.each(['local', 'draft', 'offline', 'invalid'])('blocks publication of %s documents', async (kind) => {
    const pipelines = summaries()
    if (kind === 'local') pipelines[0].commitSha = 'local'
    if (kind === 'invalid') pipelines[0].document.pipeline.blocks[0].name = ''
    vi.mocked(listPipelines).mockResolvedValue({ status: kind === 'offline' ? 'offline' : 'live', pipelines })
    await mount()
    if (kind === 'draft') fireEvent.click(screen.getByRole('button', { name: 'New' }))
    await openPanel(); review()
    expect(push()).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Open pull request' })).toBeDisabled()
    expect(calls('POST')).toHaveLength(0)
  })

  it('blocks dirty and pending-save documents, and uses the new saved SHA after Save finishes', async () => {
    await mount(); await openPanel(); review()
    edit('snapshot')
    expect(push()).toBeDisabled()
    let done!: (outcome: SaveOutcome) => void
    vi.mocked(savePipeline).mockReturnValueOnce(new Promise((resolve) => { done = resolve }))
    fireEvent.click(screen.getByRole('button', { name: 'Save' }))
    expect(push()).toBeDisabled()
    expect(screen.getByRole('combobox', { name: 'Pipeline document' })).toBeDisabled()
    await act(async () => done({ kind: 'saved', path: 'first.json', commitSha: 'fresh-file-sha' }))
    // The post-save listing refresh also refreshes the target: approve it again.
    await screen.findByRole('checkbox', { name: 'I reviewed this Git target' })
    expect(push()).toBeDisabled()
    review()
    expect(push()).toBeEnabled()
    fireEvent.click(push())
    await waitFor(() => expect(calls('POST')).toHaveLength(1))
    expect(JSON.parse(calls('POST')[0][1].body).expectedCommitSha).toBe('fresh-file-sha')
  })

  it('409 requires manual refresh and review without adopting an unreviewed config or automatic retry', async () => {
    await mount(); await openPanel(); review()
    remote = { ...remote, repo: 'someone/else', revision: 'changed-on-server' }
    fetchMock.mockResolvedValueOnce(response({ detail: 'Settings changed' }, 409))
    fireEvent.click(push())
    await screen.findByRole('alert')
    expect(JSON.parse(calls('POST')[0][1].body).expectedRemoteRevision).toBe('reviewed-settings-sha-456')
    expect(push()).toBeDisabled()
    expect(calls('POST')).toHaveLength(1)
    fireEvent.click(screen.getByRole('button', { name: 'Refresh Git target' }))
    await screen.findByText('someone/else', { selector: 'dd' })
    expect(screen.getByRole('checkbox')).not.toBeChecked()
    expect(push()).toBeDisabled()
    review(); fireEvent.click(push())
    await waitFor(() => expect(calls('POST')).toHaveLength(2))
    expect(JSON.parse(calls('POST')[1][1].body).expectedRemoteRevision).toBe('changed-on-server')
  })

  it('serializes publishing with Save/replacement and preserves edits made while publishing', async () => {
    await mount(); await openPanel(); review()
    let done!: (response: Response) => void
    fetchMock.mockReturnValueOnce(new Promise((resolve) => { done = resolve }))
    fireEvent.click(push())
    edit('newer than published')
    expect(screen.getByRole('button', { name: 'Save' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'New' })).toBeDisabled()
    expect(screen.getByRole('combobox', { name: 'Pipeline document' })).toBeDisabled()
    fireEvent.click(nav('Lineage'))
    fireEvent.click(screen.getByRole('button', { name: 'Open second pipeline' }))
    expect(screen.getByRole('combobox', { name: 'Pipeline document' })).toHaveValue('first.json')
    const event = new Event('beforeunload', { cancelable: true })
    window.dispatchEvent(event)
    expect(event.defaultPrevented).toBe(true)
    await act(async () => done(response({ path: 'first.json', branch: 'main', mode: 'push', commit: '', url: '' })))
    expect(screen.getByLabelText('Pipeline description')).toHaveValue('newer than published')
    expect(screen.getByText('Saved revision published.')).toBeVisible()
    expect(screen.getByText(/Newer editor changes are not included/)).toHaveTextContent(savedSha)
    expect(screen.getByText('unsaved', { exact: true })).toBeVisible()
    expect(screen.getByRole('button', { name: 'Save' })).toBeEnabled()
    expect(calls('POST')).toHaveLength(1)
    expect(savePipeline).not.toHaveBeenCalled()
  })

  it('faithfully reports PR partial success and only creates safe provider links', async () => {
    await mount(); await openPanel(); review()
    fetchMock.mockResolvedValueOnce(response({ path: 'first.json', branch: 'etl/proposal', mode: 'pr', commit: 'https://github.com/team/etl/commit/abc', url: 'javascript:alert(1)', pull_request: '', warning: 'Commit created, but pull request creation failed. Review the branch before retrying.' }))
    fireEvent.click(screen.getByRole('button', { name: 'Open pull request' }))
    expect(await screen.findByText('Publishing completed with a warning.')).toBeVisible()
    expect(screen.getByText(/Commit created, but pull request creation failed/)).toBeVisible()
    expect(screen.getByRole('link', { name: 'View commit' })).toHaveAttribute('href', 'https://github.com/team/etl/commit/abc')
    expect(screen.getByRole('link', { name: 'View commit' })).toHaveAttribute('rel', 'noopener noreferrer')
    expect(screen.queryByRole('link', { name: 'View published file' })).not.toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'View pull request' })).not.toBeInTheDocument()
  })

  it('requires a configuration revision, not just a configured flag', async () => {
    remote.revision = ''
    await mount(); await openPanel()
    expect(screen.getByRole('checkbox')).toBeDisabled()
    expect(push()).toBeDisabled()
  })
})