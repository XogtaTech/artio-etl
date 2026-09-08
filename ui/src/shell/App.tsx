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
  MoonIcon,
  OverviewIcon,
  PipelineIcon,
  RefreshIcon,
  RunsIcon,
  SettingsIcon,
  SunIcon,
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

/** The ingestion tool's address, overridable for a deployment that splits
 *  the two across hosts. */
const INGESTION_URL =
  (import.meta.env.VITE_INGESTION_URL as string | undefined) ?? 'http://localhost:5199'

type ScreenName = 'overview' | 'pipelines' | 'lineage' | 'connections' | 'runs' | 'settings'

const SCREENS: Array<{ id: ScreenName; label: string; icon: JSX.Element; eyebrow: string }> = [
  { id: 'overview', label: 'Overview', icon: <OverviewIcon />, eyebrow: 'xogtatech · data platform' },
  { id: 'pipelines', label: 'Pipelines', icon: <PipelineIcon />, eyebrow: 'pipeline designer' },
  { id: 'lineage', label: 'Lineage', icon: <LineageIcon />, eyebrow: 'across every pipeline' },
  { id: 'connections', label: 'Connections', icon: <ConnectionIcon />, eyebrow: 'registry' },
  { id: 'runs', label: 'Runs', icon: <RunsIcon />, eyebrow: 'execution history' },
  { id: 'settings', label: 'Settings', icon: <SettingsIcon />, eyebrow: 'workspace' },
]

// Deliberately unrenamed: this is a localStorage key, and changing it would
// silently reset the saved theme for everyone who has already chosen one.
const THEME_KEY = 'etl-engine-theme'

export const App = () => {
  const [screen, setScreen] = useState<ScreenName>('pipelines')
  const [theme, setTheme] = useState<'light' | 'dark'>(
    () => (localStorage.getItem(THEME_KEY) as 'light' | 'dark') ?? 'light',
  )
  const [pipelines, setPipelines] = useState<PipelineSummary[]>([])
  const [status, setStatus] = useState<ApiStatus>('offline')
  const [reloads, setReloads] = useState(0)
  // Set when the lineage graph sends the reader to a pipeline; the designer
  // reads it and opens that document.
  const [openPipeline, setOpenPipeline] = useState<string | null>(null)

  useEffect(() => {
    document.documentElement.dataset.theme = theme
    localStorage.setItem(THEME_KEY, theme)
  }, [theme])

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
      <nav className="sidebar">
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
          {SCREENS.map((entry) => (
            <button
              key={entry.id}
              className={`nav-item${screen === entry.id ? ' active' : ''}`}
              onClick={() => setScreen(entry.id)}
            >
              {entry.icon}
              {entry.label}
            </button>
          ))}
        </div>

        <div className="sidebar-foot">
          <div className="label">Control plane</div>
          <span className={`chip ${offline ? 'amber' : 'green'}`}>{status}</span>
        </div>
      </nav>

      <main className="main">
        <header className="header">
          <div>
            <div className="label">{current.eyebrow}</div>
            <h1>{current.label}</h1>
          </div>
          <div className="header-actions">
            <button
              className="icon-button"
              onClick={() => setReloads((count) => count + 1)}
              title="Reload from the API"
              aria-label="Refresh"
            >
              <RefreshIcon />
            </button>
            <button
              className="icon-button"
              onClick={() => setTheme(theme === 'dark' ? 'light' : 'dark')}
              title="Toggle theme"
              aria-label="Toggle theme"
            >
              {theme === 'dark' ? <SunIcon /> : <MoonIcon />}
            </button>
          </div>
        </header>

        <div className={`content${screen === 'pipelines' || screen === 'lineage' ? ' flush' : ''}`}>
          {screen === 'overview' && <OverviewScreen pipelines={pipelines} offline={offline} />}
          {screen === 'pipelines' && (
            <PipelinesScreen
              pipelines={pipelines}
              offline={offline}
              onReload={() => setReloads((count) => count + 1)}
              openName={openPipeline}
            />
          )}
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
          {screen === 'settings' && (
            <SettingsScreen
              theme={theme}
              onToggleTheme={() => setTheme(theme === 'dark' ? 'light' : 'dark')}
              apiStatus={status}
            />
          )}
        </div>
      </main>
    </div>
  )
}
