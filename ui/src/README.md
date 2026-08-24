# ui/src/

Source root of the React + Vite app. Areas:

- **shell/** — app chrome: sidebar, header, theme tokens (xogtatech house style)
- **canvas/** — the block canvas: dataframe blocks, join nodes, edges
- **panels/** — detail panels: columns (keep/drop/transform), source, join, target
- **api/** — typed client for the control-plane API
- **state/** — pipeline/canvas state + JSON (de)serialization against the schema

Rule of thumb: canvas/ and panels/ render the pipeline; state/ owns its truth; api/ talks to the world; shell/ wraps it all.
