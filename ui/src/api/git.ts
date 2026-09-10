/** Git is performed by the control plane. Only credential references travel here. */
export interface GitConfig {
  provider: 'github' | 'bitbucket'
  repo: string
  branch: string
  directory: string
  token_env: string
  token_file: string
  username: string
}

export interface GitRemote extends Partial<GitConfig> {
  configured: boolean
  revision?: string
}

export type PublishMode = 'push' | 'pr'
export interface PublishRequest {
  mode: PublishMode
  message: string
  expectedCommitSha: string
  expectedRemoteRevision: string
}
export interface PublishResult {
  path: string
  branch: string
  mode: PublishMode
  /** Web URL, NOT a SHA. May be empty. */
  commit: string
  url: string
  pull_request?: string
  warning?: string
}

export class GitError extends Error {
  constructor(readonly status: number, message: string) { super(message) }
}

const object = (value: unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null && !Array.isArray(value)

const request = async (path: string, init?: RequestInit): Promise<unknown> => {
  try {
    const response = await fetch(`/v1${path}`, {
      ...init, headers: { 'Content-Type': 'application/json' }, cache: 'no-store', redirect: 'error',
    })
    if (response.status === 204 && response.ok) return undefined
    const body: unknown = await response.json().catch(() => null)
    if (!response.ok) {
      if (response.status === 409) throw new GitError(409,
        'The saved pipeline or Git settings changed. Refresh and review the target and saved document before publishing again. Nothing is retried automatically.')
      let message = 'The Git service is unavailable. Retry to check its state.'
      if (response.status < 500 && object(body)) {
        if (typeof body.detail === 'string') message = body.detail
        else if (response.status === 422 && typeof body.stage === 'string' && Array.isArray(body.errors)) {
          const errors = body.errors.filter(object).map((error) =>
            [error.code, error.path, error.message].filter((part) => typeof part === 'string').join(' '))
          message = `Refused at the ${body.stage} stage: ${errors.join('; ') || 'Review the supplied values.'}`
        }
      }
      throw new GitError(response.status, message)
    }
    return body
  } catch (error) {
    if (error instanceof GitError) throw error
    throw new GitError(0, 'The Git service could not be reached. Check connectivity and retry. A write may have completed; review the remote before repeating it.')
  }
}

const remote = (body: unknown): GitRemote => {
  if (!object(body) || typeof body.configured !== 'boolean') throw new GitError(0, 'Git settings are unavailable: the service returned an invalid response. Retry to check its state.')
  const result: GitRemote = { configured: body.configured }
  if (body.provider === 'github' || body.provider === 'bitbucket') result.provider = body.provider
  for (const key of ['repo', 'branch', 'directory', 'token_env', 'token_file', 'username', 'revision'] as const) {
    if (typeof body[key] === 'string') result[key] = body[key]
  }
  return result
}

export const getGitRemote = async (): Promise<GitRemote> => remote(await request('/remote'))
export const putGitRemote = async (config: GitConfig): Promise<GitRemote> => {
  const { provider, repo, branch, directory, token_env, token_file, username } = config
  if (Boolean(token_env.trim()) === Boolean(token_file.trim())) throw new GitError(422, 'Choose exactly one token environment variable or server token file reference.')
  return remote(await request('/remote', {
    method: 'PUT', body: JSON.stringify({ provider, repo, branch, directory, token_env, token_file, username }),
  }))
}
export const deleteGitRemote = async (): Promise<void> => { await request('/remote', { method: 'DELETE' }) }

export const publishPipeline = async (path: string, input: PublishRequest): Promise<PublishResult> => {
  const { mode, message, expectedCommitSha, expectedRemoteRevision } = input
  const body = await request(`/pipelines/${encodeURIComponent(path)}/publish`, {
    method: 'POST', body: JSON.stringify({ mode, message, expectedCommitSha, expectedRemoteRevision }),
  })
  if (!object(body) || !['path', 'branch', 'commit', 'url'].every((key) => typeof body[key] === 'string')
    || (body.mode !== 'push' && body.mode !== 'pr')
    || (body.warning !== undefined && typeof body.warning !== 'string')
    || (body.pull_request !== undefined && typeof body.pull_request !== 'string')) {
    throw new GitError(0, 'The publish response was invalid. The remote may have changed; inspect it before repeating the request.')
  }
  return body as unknown as PublishResult
}

export const gitErrorMessage = (error: unknown): string => error instanceof GitError
  ? error.message : 'The Git service is unavailable. Check its state before retrying.'

/** Never turn provider-supplied text into an arbitrary navigation destination. */
export const safeGitUrl = (value: string | undefined): string | null => {
  if (!value) return null
  try {
    const url = new URL(value)
    return url.protocol === 'https:' && ['github.com', 'bitbucket.org'].includes(url.hostname)
      && !url.username && !url.password && !url.port ? url.href : null
  } catch { return null }
}