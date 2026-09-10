import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { deleteGitRemote, getGitRemote, GitError, publishPipeline, putGitRemote, safeGitUrl, type GitConfig } from './git'

const config: GitConfig = { provider: 'github', repo: 'team/etl', branch: 'main', directory: 'pipelines', token_env: 'GIT_TOKEN', token_file: '', username: '' }
const fetchMock = vi.fn()
beforeEach(() => vi.stubGlobal('fetch', fetchMock))
afterEach(() => { vi.unstubAllGlobals(); vi.resetAllMocks() })
const respond = (body: unknown, status = 200) => fetchMock.mockResolvedValueOnce(new Response(JSON.stringify(body), { status }))

describe('Git API contract', () => {
  it('GET distinguishes unconfigured from unavailable and ignores unrecognized fields', async () => {
    respond({ configured: false })
    await expect(getGitRemote()).resolves.toEqual({ configured: false })
    respond({ configured: true, ...config, revision: 'r1', token: 'not-a-client-field' })
    await expect(getGitRemote()).resolves.toEqual({ configured: true, ...config, revision: 'r1' })
    expect(fetchMock).toHaveBeenCalledWith('/v1/remote', expect.objectContaining({ cache: 'no-store' }))
    respond({})
    await expect(getGitRemote()).rejects.toThrow('invalid response')
  })

  it.each(['env', 'file'])('PUT sends all seven required strings using only a %s reference', async (kind) => {
    const input = { ...config, token_env: kind === 'env' ? 'GIT_TOKEN' : '', token_file: kind === 'file' ? '/run/secrets/git' : '' }
    respond({ configured: true, ...input, revision: 'r2' })
    await expect(putGitRemote(input)).resolves.toMatchObject({ revision: 'r2' })
    expect(fetchMock).toHaveBeenCalledWith('/v1/remote', expect.objectContaining({ method: 'PUT', body: JSON.stringify(input) }))
  })

  it.each([{ token_env: '', token_file: '' }, { token_env: 'GIT_TOKEN', token_file: '/secret' }])('rejects invalid reference XOR before HTTP', async (refs) => {
    await expect(putGitRemote({ ...config, ...refs })).rejects.toThrow('exactly one')
    expect(fetchMock).not.toHaveBeenCalled()
  })

  it('DELETE accepts an empty 204 without attempting JSON parsing', async () => {
    const json = vi.fn(() => { throw new Error('must not parse') })
    fetchMock.mockResolvedValueOnce({ ok: true, status: 204, json })
    await expect(deleteGitRemote()).resolves.toBeUndefined()
    expect(json).not.toHaveBeenCalled()
    expect(fetchMock).toHaveBeenCalledWith('/v1/remote', expect.objectContaining({ method: 'DELETE' }))
  })

  it.each(['push', 'pr'] as const)('POST encodes the complete path and sends exact hashes and %s mode', async (mode) => {
    const input = { mode, message: 'Reviewed update', expectedCommitSha: 'saved-sha', expectedRemoteRevision: 'reviewed-config-sha' }
    const result = { mode, path: 'nested/a #%.json', branch: 'main', commit: '', url: 'https://github.com/team/etl', warning: 'Commit saved; PR was not created.' }
    respond(result)
    await expect(publishPipeline(result.path, input)).resolves.toEqual(result)
    expect(fetchMock).toHaveBeenCalledWith('/v1/pipelines/nested%2Fa%20%23%25.json/publish', expect.objectContaining({ method: 'POST', body: JSON.stringify(input) }))
  })

  it('handles detail and structured 422 without object dumps', async () => {
    respond({ detail: 'Invalid repository format' }, 400)
    await expect(getGitRemote()).rejects.toThrow('Invalid repository format')
    respond({ stage: 'schema', errors: [{ code: 'required', path: '/repo', message: 'Repository needed' }] }, 422)
    await expect(getGitRemote()).rejects.toThrow('Refused at the schema stage: required /repo Repository needed')
  })

  it('409 requires review and never retries', async () => {
    respond({ detail: 'provider-specific private response' }, 409)
    await expect(getGitRemote()).rejects.toMatchObject({ status: 409, message: expect.stringContaining('Refresh and review') })
    expect(fetchMock).toHaveBeenCalledTimes(1)
  })

  it('uses generic errors for rejected fetches and raw server/proxy responses', async () => {
    fetchMock.mockRejectedValueOnce(new Error('https://token:private@provider.internal'))
    await expect(getGitRemote()).rejects.toThrow('could not be reached')
    respond({ detail: 'secret exception' }, 500)
    await expect(getGitRemote()).rejects.toThrow('The Git service is unavailable.')
    fetchMock.mockResolvedValueOnce(new Response('<h1>private stack dump</h1>', { status: 502 }))
    await expect(getGitRemote()).rejects.toBeInstanceOf(GitError)
  })

  it('rejects malformed publish success rather than claiming success', async () => {
    respond({ ok: true })
    await expect(publishPipeline('a.json', { mode: 'pr', message: 'm', expectedCommitSha: 'a', expectedRemoteRevision: 'b' })).rejects.toThrow('remote may have changed')
  })
})

describe('provider link allowlist', () => {
  it.each(['https://github.com/a/b/commit/1', 'https://bitbucket.org/a/b/pull-requests/1'])('accepts %s', (url) => expect(safeGitUrl(url)).toBe(url))
  it.each(['http://github.com/a', 'javascript:alert(1)', '//github.com/a', 'https://github.com.evil.test/a', 'https://evil.test/github.com', 'https://token@github.com/a', 'https://github.com:8443/a', 'https://api.github.com/a', 'bad', ''])('rejects %s', (url) => expect(safeGitUrl(url)).toBeNull())
})