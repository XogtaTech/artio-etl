/**
 * App chrome: sidebar, header, theme, screen selection.
 *
 * The shell owns nothing semantic. It picks a screen and supplies the theme;
 * the pipeline document lives in the editor, and the API client owns whether
 * the backend answered.
 */

import { useEffect, useMemo, useState } from 'react'
import './theme.css'
import {
  ConnectionIcon,
  LineageIcon,
  OverviewIcon,
  PipelineIcon,
  RefreshIcon,
  RunsIcon,
  SettingsIcon,
} from './icons'
import { listPipelines, type ApiStatus, type PipelineSummary } from '../api/client'
import { PipelinesScreen } from '../screens/PipelinesScreen'
import { LineageScreen } from '../screens/LineageScreen'
import {
  ConnectionsScreen,
  OverviewScreen,
  RunsScreen,
  SettingsScreen,
} from '../screens/OtherScreens'

import { BrandMark } from '../brand/BrandMark'
import { CommandPalette } from './CommandPalette'
import { useSystemTheme } from './useSystemTheme'
import { GitRemoteScreen } from '../screens/GitRemoteScreen'
import './workbench.css'

/** The ingestion tool's address, overridable for a deployment that splits
 *  the two across hosts. */
const INGESTION_URL =
  (import.meta.env.VITE_INGESTION_URL as string | undefined) ?? 'http://localhost:5199'

type ScreenName = 'overview' | 'pipelines' | 'lineage' | 'connections' | 'runs' | 'git' | 'settings'

const SCREENS: Array<{ id: ScreenName; label: string; icon: JSX.Element; eyebrow: string }> = [
  { id: 'overview', label: 'Overview', icon: <OverviewIcon />, eyebrow: 'xogtatech · data platform' },
  { id: 'pipelines', label: 'Pipelines', icon: <PipelineIcon />, eyebrow: 'pipeline designer' },
  { id: 'lineage', label: 'Lineage', icon: <LineageIcon />, eyebrow: 'across every pipeline' },
  { id: 'connections', label: 'Connections', icon: <ConnectionIcon />, eyebrow: 'registry' },
  { id: 'runs', label: 'Runs', icon: <RunsIcon />, eyebrow: 'execution history' },
  { id: 'git', label: 'Git remote', icon: <LineageIcon />, eyebrow: 'GitHub Cloud / Bitbucket Cloud publishing' },
  { id: 'settings', label: 'Settings', icon: <SettingsIcon />, eyebrow: 'workspace' },
]

export const App = () => {
  const [screen, setScreen] = useState<ScreenName>('pipelines')
  const theme = useSystemTheme()
  const [paletteOpen, setPaletteOpen] = useState(false)
  const [pipelines, setPipelines] = useState<PipelineSummary[]>([])
  const [status, setStatus] = useState<ApiStatus>('offline')
  const [reloads, setReloads] = useState(0)
  const [gitChanges, setGitChanges] = useState(0)
  // Set when the lineage graph sends the reader to a pipeline; the designer
  // reads it and opens that document.
  const [openPipeline, setOpenPipeline] = useState<string | null>(null)

  useEffect(() => {
    document.documentElement.dataset.theme = theme
  }, [theme])

  useEffect(() => {
    const shortcut = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && !event.altKey && !event.isComposing && event.key.toLowerCase() === 'k') {
        event.preventDefault()
        setPaletteOpen((open) => !open)
      }
    }
    window.addEventListener('keydown', shortcut)
    return () => window.removeEventListener('keydown', shortcut)
  }, [])

  useEffect(() => {
    let cancelled = false
    listPipelines().then((listing) => {
      if (cancelled) return
      setPipelines(listing.pipelines)
      setStatus(listing.status)
    })
    return () => {
      cancelled = true
    }
  }, [reloads])

  const current = useMemo(() => SCREENS.find((entry) => entry.id === screen)!, [screen])
  const offline = status === 'offline'

  // Where the authoring tool is. Same machine by default; VITE_INGESTION_URL
  // moves it without a rebuild of anything but this app.

  return (
    <div className="shell">
      <a className="skip-link" href="#main-content">Skip to main content</a>
      <nav className="sidebar" aria-label="Main navigation">
        <div className="brand">
          <span className="brand-mark"><BrandMark height={40} /></span>
          <div>
            <div className="brand-name">Snook ETL</div>
            <div className="brand-by">BY XOGTATECH</div>
          </div>
        </div>

        {/* The two tools are one product and one estate: a contract authored
            next door is what these pipelines read. A person who needs the
            other one should not have to be told its port. */}
        <a className="tool-switch" href={INGESTION_URL}>
          Ingestion &amp; contracts →
        </a>

        <div className="nav">
          {[
            { label: 'Develop', ids: ['overview', 'pipelines', 'lineage'] },
            { label: 'Operate', ids: ['connections', 'runs'] },
            { label: 'Workspace', ids: ['git', 'settings'] },
          ].map((group) => <div className="nav-group" key={group.label}>
            <div className="label nav-label">{group.label}</div>
            {SCREENS.filter((entry) => group.ids.includes(entry.id)).map((entry) => (
            <button
              key={entry.id}
              className={`nav-item${screen === entry.id ? ' active' : ''}`}
              aria-current={screen === entry.id ? 'page' : undefined}
              onClick={() => setScreen(entry.id)}
            >
              {entry.icon}
              {entry.label}
            </button>
            ))}
          </div>)}
        </div>

        <div className="sidebar-foot">
          <div className="label">Control plane</div>
          <span className={`chip ${offline ? 'amber' : 'green'}`}>{status}</span>
        </div>
      </nav>

      <main className="main" id="main-content" tabIndex={-1}>
        <header className="header">
          <div>
            <div className="breadcrumb">Workspace <span aria-hidden="true">/</span> <span>Snook ETL</span></div>
            <h1>{current.label}</h1>
            <p className="header-description">{current.eyebrow}</p>
          </div>
          <div className="header-actions">
            <button className="button command-trigger" onClick={() => setPaletteOpen(true)} aria-haspopup="dialog">
              Search screens <kbd>⌘ / Ctrl K</kbd>
            </button>
            <button
              className="icon-button"
              onClick={() => setReloads((count) => count + 1)}
              title="Reload from the API"
              aria-label="Refresh"
            >
              <RefreshIcon />
            </button>
            <span className="chip gray">System theme: {theme}</span>
          </div>
        </header>

        <div className={`content${screen === 'pipelines' || screen === 'lineage' ? ' flush' : ''}`}>
          {screen === 'overview' && <OverviewScreen pipelines={pipelines} offline={offline} />}
          <div className="pipeline-screen" hidden={screen !== 'pipelines'}>
            <PipelinesScreen
              active={screen === 'pipelines' && !paletteOpen}
              gitRefreshKey={gitChanges + reloads}
              onConfigureGit={() => setScreen('git')}
              pipelines={pipelines}
              offline={offline}
              onReload={() => setReloads((count) => count + 1)}
              openName={openPipeline}
              onOpenHandled={() => setOpenPipeline(null)}
            />
          </div>
          {screen === 'connections' && <ConnectionsScreen offline={offline} />}
          {screen === 'lineage' && (
            <LineageScreen
              offline={offline}
              onOpenPipeline={(name) => {
                setOpenPipeline(name)
                setScreen('pipelines')
              }}
            />
          )}
          {screen === 'runs' && <RunsScreen offline={offline} />}
          {screen === 'git' && <GitRemoteScreen refreshKey={reloads} onChanged={() => setGitChanges((value) => value + 1)} />}
          {screen === 'settings' && (
            <SettingsScreen
              theme={theme}
              apiStatus={status}
            />
          )}
        </div>
      </main>
      {paletteOpen && <CommandPalette destinations={SCREENS} onClose={() => setPaletteOpen(false)}
        onNavigate={(id) => {
          const destination = SCREENS.find((entry) => entry.id === id)
          if (destination) setScreen(destination.id)
          setPaletteOpen(false)
        }} />}
    </div>
  )
}
