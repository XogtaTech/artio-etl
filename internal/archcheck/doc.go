// Package archcheck holds no code. Its test enforces the dependency rule in
// docs/ARCHITECTURE.md: the engine's layers import downwards only, and the
// operator libraries do not import the layers that drive them.
package archcheck
