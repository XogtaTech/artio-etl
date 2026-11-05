package frame

// Ownership of column storage.
//
// A column's backing slices (fixed []int64, text []string, null bitmap,
// list offsets) belong to the column once it is built; AdoptFixed, AdoptText
// and AdoptList take them over and the producer must not touch them again.
// Nothing in the engine tracks who else holds them, and nothing may assume
// that a frame being finished with means its storage is unreferenced:
//
//   - View, Slice and the projection stage (renames and drops) alias a
//     column's slices rather than copying them.
//   - Gather and a filter copy the 8-byte cells but a text cell is a string
//     header, and the headers of a reader's strings point into the batch's
//     shared text buffer (sources/pqstrings.go). Anything that keeps a text
//     cell (a group key, min/max of a string, a list_agg, a window or join
//     build side, a first-load frame) keeps that whole buffer reachable,
//     and no stage clones.
//   - A streamed aggregate's recorder (runner/agg_stream.go) holds every
//     batch it pulls, up to retainBytes, for the frame-path fallback.
//
// So the only rule that is safe today is the one the garbage collector
// enforces: a batch's buffers are dead when nothing references them, and no
// producer may recycle them. In particular a reader must not return a
// batch's []int64, []string, text buffer or bitmap to a pool after emitting
// the frame, however finished the consumer looks, because a Slice, a
// projection, a group key or the recorder may still read it and a recycled
// buffer would change their values silently.
//
// Recycling becomes possible only with an explicit, counted release: storage
// that carries a reference count shared by every column aliasing it (View,
// Slice, projection, Gather of text), released by the sink when a batch is
// fully consumed, with the recorder and the stages that retain frames
// either taking a reference or cloning the text cells they keep. That is a
// change across frame, aggregate, predicate, transforms and runner, not a
// local one.
