# ui/

**React + Vite** web app — the design surface. Follows the xogtatech house design system used by Palate and Raaga (sidebar shell with active-pill nav, "BY XOGTATECH" brand block, eyebrow+title headers, small-caps labels, white rounded cards, blue primary buttons, dark-mode toggle).

The UI produces and consumes **pipeline JSON** exclusively — it never talks to Spark directly. Saving commits the JSON to Bitbucket via the API service; loading re-renders any valid JSON back onto the canvas (round-trip fidelity is a hard requirement).

Layout:

- `src/shell/` — app chrome: sidebar, header, theming
- `src/canvas/` — the block canvas: dataframe blocks, join nodes, edges
- `src/panels/` — block expansion panels: column grid (keep/drop/transform), source config, join config, target settings
- `src/api/` — client for the control-plane API (connections, discovery, pipelines, runs)
- `src/state/` — canvas/pipeline state and JSON (de)serialization against `schemas/pipeline.schema.json`

Screens (v1): Overview, Pipelines (list + canvas editor), Connections, Runs, Settings.
