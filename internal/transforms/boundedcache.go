package transforms

import "sync"

// boundedCache is a concurrency-safe map with a size cap. Patterns usually
// come from documents and are few, but a pattern argument can also be a
// column, and then every distinct row value is a distinct key: an unbounded
// cache would grow with the data. When the cap is reached, one arbitrary
// entry is evicted (Go's map iteration order is the randomness), which keeps
// lookups on a read lock — these caches are read once per row — and costs a
// recompile only for a workload whose working set exceeds the cap anyway.
type boundedCache[V any] struct {
	mu  sync.RWMutex
	m   map[string]V
	max int
}

func newBoundedCache[V any](max int) *boundedCache[V] {
	return &boundedCache[V]{m: make(map[string]V), max: max}
}

func (c *boundedCache[V]) get(k string) (V, bool) {
	c.mu.RLock()
	v, ok := c.m[k]
	c.mu.RUnlock()
	return v, ok
}

func (c *boundedCache[V]) put(k string, v V) {
	c.mu.Lock()
	if _, ok := c.m[k]; !ok && len(c.m) >= c.max {
		for old := range c.m {
			delete(c.m, old)
			break
		}
	}
	c.m[k] = v
	c.mu.Unlock()
}

func (c *boundedCache[V]) len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.m)
}
