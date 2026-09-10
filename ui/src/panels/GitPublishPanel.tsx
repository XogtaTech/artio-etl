import { useEffect, useState } from 'react'
import { getGitRemote, GitError, gitErrorMessage, publishPipeline, safeGitUrl, type GitRemote, type PublishMode, type PublishResult } from '../api/git'
import '../screens/git.css'

interface Props {
  active: boolean
  refreshKey: number
  path: string
  commitSha: string
  blockedReason: string
  publishing: boolean
  /** Shared synchronous lock with local Save and the document replacement guard. */
  begin: () => boolean
  end: () => void
  onConfigure: () => void
}
interface Receipt {
  result: PublishResult
  path: string
  sha: string
  target: GitRemote
}

export const GitPublishPanel = ({ active, refreshKey, path, commitSha, blockedReason, publishing, begin, end, onConfigure }: Props) => {
  const [open, setOpen] = useState(false)
  const [remote, setRemote] = useState<GitRemote | null>(null)
  const [loading, setLoading] = useState(false)
  const [loadError, setLoadError] = useState('')
  const [error, setError] = useState('')
  const [needsRefresh, setNeedsRefresh] = useState(false)
  const [reviewed, setReviewed] = useState(false)
  const [retry, setRetry] = useState(0)
  const [message, setMessage] = useState('Update pipeline')
  const [receipt, setReceipt] = useState<Receipt | null>(null)

  useEffect(() => {
    let cancelled = false
    setReviewed(false)
    // Keep the reviewed target visible while its captured request is in flight.
    if (publishing) return
    setRemote(null)
    if (!open || !active) return
    setLoading(true); setLoadError('')
    getGitRemote().then((value) => { if (!cancelled) setRemote(value) })
      .catch((failure) => { if (!cancelled) setLoadError(gitErrorMessage(failure)) })
      .finally(() => { if (!cancelled) setLoading(false) })
    return () => { cancelled = true }
  }, [open, active, refreshKey, retry, publishing])

  const targetReady = remote?.configured && remote.provider && remote.repo && remote.branch && typeof remote.directory === 'string' && remote.revision
  const disabled = !active || publishing || loading || Boolean(blockedReason) || !targetReady || !reviewed || !message.trim() || needsRefresh

  const publish = async (mode: PublishMode) => {
    if (disabled || !remote?.revision) return
    // Immutable receipt/request snapshot. A later edit must never be loaded over,
    // acknowledged as saved, or described as published by this response.
    const snapshot = { path, sha: commitSha, target: { ...remote }, message: message.trim() }
    if (!window.confirm(`Publish saved revision ${snapshot.sha} of ${snapshot.path}?\nRepository: ${remote.repo}\nProvider: ${remote.provider === 'github' ? 'GitHub Cloud' : 'Bitbucket Cloud'}\nBranch: ${remote.branch}\nDirectory: ${remote.directory}\nMode: ${mode === 'push' ? 'Commit to branch (direct push)' : 'Open pull request (proposed changes into this branch)'}\nCommit message: ${snapshot.message}\nOnly this saved revision will be published, not newer edits.`)) return
    if (!begin()) return
    setError(''); setReceipt(null); setReviewed(false)
    try {
      const result = await publishPipeline(snapshot.path, {
        mode, message: snapshot.message, expectedCommitSha: snapshot.sha, expectedRemoteRevision: remote.revision,
      })
      setReceipt({ result, path: snapshot.path, sha: snapshot.sha, target: snapshot.target })
    } catch (failure) {
      setError(gitErrorMessage(failure))
      // No automatic write retries, including uncertain network outcomes.
      setNeedsRefresh(true)
      if (failure instanceof GitError && failure.status === 409) setReceipt(null)
    } finally { end() }
  }

  return <details className="git-publish" onToggle={(event) => setOpen(event.currentTarget.open)}>
    <summary>Publish to Git{publishing ? ' — publishing saved revision…' : ''}</summary>
    <section aria-label="Publish saved pipeline" aria-busy={loading || publishing}>
      <p>Save writes the local pipeline file. Publishing is a separate, explicit remote Git operation.</p>
      <div className="git-actions">
        <button className="button" disabled={publishing} onClick={onConfigure}>Configure Git</button>
        <button className="button" disabled={loading || publishing} onClick={() => {
          setReviewed(false); setNeedsRefresh(false); setRetry((value) => value + 1)
        }}>Refresh Git target</button>
      </div>
      {loading && <p role="status">Loading publishing target…</p>}
      {loadError && <p role="alert">Git settings unavailable. {loadError}</p>}
      {!loading && remote && !remote.configured && <p role="status">Remote unconfigured. Configure Git before publishing.</p>}
      {!loading && remote?.configured && <>
        <h3>Review publishing target</h3>
        <dl className="git-target">
          <div><dt>Provider</dt><dd>{remote.provider === 'github' ? 'GitHub Cloud' : remote.provider === 'bitbucket' ? 'Bitbucket Cloud' : 'Unavailable'}</dd></div>
          <div><dt>Repository</dt><dd>{remote.repo ?? 'Unavailable'}</dd></div>
          <div><dt>Branch</dt><dd>{remote.branch ?? 'Unavailable'}</dd></div>
          <div><dt>Directory</dt><dd>{remote.directory === '' ? 'Repository root' : remote.directory ?? 'Unavailable'}</dd></div>
          <div><dt>Settings revision</dt><dd>{remote.revision || 'Unavailable — refresh settings'}</dd></div>
        </dl>
        <label className="git-review"><input type="checkbox" checked={reviewed} disabled={!targetReady || publishing || needsRefresh}
          onChange={(event) => setReviewed(event.target.checked)} />I reviewed this Git target</label>
      </>}
      <p>Saved file: <code>{path}</code> · Saved revision: <code>{commitSha}</code></p>
      {blockedReason && <p role="status">{blockedReason}</p>}
      <label>Commit message<textarea value={message} disabled={publishing} onChange={(event) => setMessage(event.target.value)} /></label>
      <div className="git-actions">
        <button className="button primary" disabled={disabled} onClick={() => publish('push')}>Commit to branch</button>
        <button className="button" disabled={disabled} onClick={() => publish('pr')}>Open pull request</button>
      </div>
      {publishing && <p role="status">Publishing the captured saved revision… Local Save and document replacement are paused; newer edits stay in the editor.</p>}
      {error && <p role="alert">{error} Refresh the Git target and review the remote. If the saved file changed, refresh the pipeline listing and re-open the document to review it before another attempt.</p>}
      {receipt && <div className="git-result" role="status">
        <strong>{receipt.result.warning ? 'Publishing completed with a warning.' : receipt.result.mode === 'pr' && !receipt.result.pull_request ? 'Remote commit reported; pull request not confirmed.' : 'Saved revision published.'}</strong>
        <p>Saved revision <code>{receipt.sha}</code> of <code>{receipt.path}</code> only. Newer editor changes are not included.</p>
        <p>Repository: {receipt.target.repo} · Reviewed target branch: {receipt.target.branch} · Directory: {receipt.target.directory} · Result branch: {receipt.result.branch} · Mode: {receipt.result.mode === 'pr' ? 'Pull request' : 'Direct commit'}</p>
        {receipt.result.warning && <p><strong>Warning:</strong> {receipt.result.warning}</p>}
        <div className="git-actions">
          <GitLink url={receipt.result.commit}>View commit</GitLink>
          <GitLink url={receipt.result.url}>View published file</GitLink>
          <GitLink url={receipt.result.pull_request}>View pull request</GitLink>
        </div>
      </div>}
    </section>
  </details>
}

const GitLink = ({ url, children }: { url: string | undefined; children: string }) => {
  const safe = safeGitUrl(url)
  return safe ? <a href={safe} target="_blank" rel="noopener noreferrer">{children}</a> : null
}