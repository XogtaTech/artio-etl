# ui · screens/

One module per screen, assembled by `shell/`:

- **PipelinesScreen** — the list plus the canvas editor. Holds one editor state; the canvas, the inspector and the JSON tab are three renderings of that one document, which is what makes round-trip fidelity structural rather than something to test for separately.
- **OverviewScreen** — counts and per-pipeline validation status, computed from the loaded documents.
- **ConnectionsScreen**, **RunsScreen** — served by the control-plane API (blueprint row 26). Until it runs they show the standard empty state and say why; inventing plausible rows would produce a screen that looks finished and reports nothing real.
- **SettingsScreen** — theme, API status, and which contract files the editor validates against.

Screens own layout and composition only. Semantic state lives in `state/`, the graph in `canvas/`, detail editing in `panels/`.
