package kafka

import "github.com/xogtatech/snook-etl/internal/frame"

// frameStream is frame.Stream, named here so the connector's Snapshot reads
// as the interface's does.
type frameStream = frame.Stream
