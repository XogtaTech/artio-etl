import { useEffect, useRef, useState, type FormEvent } from 'react'
import { deleteGitRemote, getGitRemote, gitErrorMessage, putGitRemote, type GitConfig, type GitRemote } from '../api/git'
import './git.css'

const defaults = (): GitConfig => ({ provider: 'github', repo: '', branch: 'main', directory: 'pipelines', token_env: '', token_file: '', username: '' })

export const GitRemoteScreen = ({ onChanged, refreshKey = 0 }: { onChanged: () => void; refreshKey?: number }) => {
  const [remote, setRemote] = useState<GitRemote | null>(null)
  const [form, setForm] = useState<GitConfig>(defaults)
  const [reference, setReference] = useState<'env' | 'file'>('env')
  const [loading, setLoading] = useState(true)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [notice, setNotice] = useState('')
  const [retry, setRetry] = useState(0)
  const sequence = useRef(0)
  const pending = useRef(false)
  const edited = useRef(false)

  const adopt = (value: GitRemote) => {
    setRemote(value)
    setForm({ ...defaults(), ...value })
    setReference(value.token_file ? 'file' : 'env')
    edited.current = false
  }
  useEffect(() => {
    // A shell refresh must not silently discard a partially edited form.
    if (pending.current || edited.current) return
    const id = ++sequence.current
    setLoading(true)
    setError('')
    getGitRemote().then((value) => { if (id === sequence.current) adopt(value) })
      .catch((failure) => { if (id === sequence.current) { setRemote(null); setError(gitErrorMessage(failure)) } })
      .finally(() => { if (id === sequence.current) setLoading(false) })
    return () => { sequence.current++ }
  }, [retry, refreshKey])

  useEffect(() => {
    const guard = (event: BeforeUnloadEvent) => {
      if (pending.current || edited.current) { event.preventDefault(); event.returnValue = '' }
    }
    window.addEventListener('beforeunload', guard)
    return () => window.removeEventListener('beforeunload', guard)
  }, [])

  const change = <K extends keyof GitConfig>(key: K, value: GitConfig[K]) => {
    edited.current = true
    setForm((current) => ({ ...current, [key]: value }))
    setNotice('')
  }
  const save = async (event: FormEvent) => {
    event.preventDefault()
    if (pending.current || loading || !remote) return
    pending.current = true
    setBusy(true); setError(''); setNotice('')
    const config: GitConfig = {
      provider: form.provider, repo: form.repo.trim(), branch: form.branch.trim(), directory: form.directory.trim(),
      token_env: reference === 'env' ? form.token_env.trim() : '',
      token_file: reference === 'file' ? form.token_file.trim() : '',
      username: form.provider === 'bitbucket' ? form.username.trim() : '',
    }
    try {
      adopt(await putGitRemote(config))
      setNotice('Git settings saved. Review the target in the editor before publishing. No pipeline was published.')
      onChanged()
    } catch (failure) { setError(gitErrorMessage(failure)) }
    finally { pending.current = false; setBusy(false) }
  }
  const forget = async () => {
    if (pending.current || !window.confirm('Forget Git remote settings? Only these settings will be removed. Remote repositories, branches and files will NOT be deleted.')) return
    pending.current = true
    setBusy(true); setError(''); setNotice('')
    try {
      await deleteGitRemote()
      adopt({ configured: false })
      setNotice('Git settings forgotten. Remote files were not deleted.')
      onChanged()
    } catch (failure) { setError(gitErrorMessage(failure)) }
    finally { pending.current = false; setBusy(false) }
  }

  return <section className="git-settings card" aria-label="Git remote settings" aria-busy={loading || busy}>
    <div><div className="label">Workspace / version control</div><h2>Git remote</h2>
      <p>Publish saved pipeline files to GitHub Cloud or Bitbucket Cloud. Custom enterprise servers and API base URLs are not supported.</p></div>
    {loading ? <p role="status">Loading Git settings…</p> : <p role="status" className="git-state">
      <span className={`chip ${remote === null ? 'amber' : remote.configured ? 'green' : 'gray'}`}>
        {remote === null ? 'Git settings unavailable' : remote.configured ? 'Remote configured' : 'Remote unconfigured'}
      </span>{remote && !remote.configured && ' No publishing target has been saved.'}
    </p>}
    {error && <p role="alert">{error}</p>}
    {notice && <p role="status">{notice}</p>}
    {!loading && <button className="button" disabled={busy} onClick={() => {
      if (edited.current && !window.confirm('Discard unsaved Git settings and reload from the service?')) return
      edited.current = false; setNotice(''); setRetry((value) => value + 1)
    }}>{remote === null || error ? 'Retry Git settings' : 'Reload Git settings'}</button>}
    {!loading && remote && <form onSubmit={save} autoComplete="off">
      <fieldset disabled={busy} className="git-fields">
        <legend>Publishing target and credential reference</legend>
        <label>Provider<select value={form.provider} onChange={(event) => change('provider', event.target.value as GitConfig['provider'])}>
          <option value="github">GitHub Cloud (github.com)</option><option value="bitbucket">Bitbucket Cloud (bitbucket.org)</option>
        </select></label>
        <label>Repository (owner/repo or workspace/repo)<input type="text" required value={form.repo} placeholder="team/etl" onChange={(event) => change('repo', event.target.value)} /></label>
        <label>Branch<input type="text" required value={form.branch} onChange={(event) => change('branch', event.target.value)} /></label>
        <label>Directory<input type="text" value={form.directory} placeholder="Repository root when empty" onChange={(event) => change('directory', event.target.value)} /></label>
        <label>Credential reference type<select value={reference} onChange={(event) => {
          edited.current = true; setReference(event.target.value as 'env' | 'file'); setNotice('')
          setForm((current) => ({ ...current, token_env: '', token_file: '' }))
        }}><option value="env">Server environment variable</option><option value="file">Server token file</option></select></label>
        {reference === 'env'
          ? <label>Token environment variable name<input type="text" required pattern="[A-Z_][A-Z0-9_]{0,127}" value={form.token_env} placeholder="GIT_TOKEN" aria-describedby="git-reference-help" onChange={(event) => change('token_env', event.target.value)} /></label>
          : <label>Server token file path<input type="text" required value={form.token_file} placeholder="/run/secrets/git-token" aria-describedby="git-reference-help" onChange={(event) => change('token_file', event.target.value)} /></label>}
        {form.provider === 'bitbucket' && <label>Bitbucket username (optional)<input type="text" value={form.username} onChange={(event) => change('username', event.target.value)} /></label>}
        <p id="git-reference-help">References only — never paste a token. Choose exactly one environment variable name or file path on the control-plane server, not this computer. Only the server resolves it. No credential lookup or configuration persistence happens in browser storage.</p>
        <div className="git-actions"><button className="button primary" type="submit">{busy ? 'Updating Git settings…' : 'Save Git settings'}</button>
          <button className="button" type="button" disabled={!remote.configured} onClick={forget}>Forget Git settings</button></div>
      </fieldset>
    </form>}
  </section>
}