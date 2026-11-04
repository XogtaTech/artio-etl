package kafka

import (
	"context"
	"sync"
	"time"

	kg "github.com/segmentio/kafka-go"
)

// groupCommitter reports the committed vector to a consumer group so the usual
// Kafka tooling can show the stream's lag. It is for people to look at: the
// connector never reads the group's offsets, assigns partitions manually, and
// a failed commit is only logged. Commits are at most one every few seconds.
type groupCommitter struct {
	c     *conn
	group string

	mu     sync.Mutex
	latest Vec
	dirty  bool
	wake   chan struct{}
	quit   chan struct{}
	done   chan struct{}
	warned bool
}

func newGroupCommitter(c *conn, group string) *groupCommitter {
	g := &groupCommitter{c: c, group: group, wake: make(chan struct{}, 1), quit: make(chan struct{}), done: make(chan struct{})}
	go g.run()
	return g
}

func (g *groupCommitter) offer(v Vec) {
	g.mu.Lock()
	g.latest, g.dirty = v, true
	g.mu.Unlock()
	select {
	case g.wake <- struct{}{}:
	default:
	}
}

func (g *groupCommitter) stop() {
	close(g.quit)
	<-g.done
}

func (g *groupCommitter) run() {
	defer close(g.done)
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-g.quit:
			g.flush()
			return
		case <-t.C:
			g.flush()
		case <-g.wake:
		}
	}
}

func (g *groupCommitter) flush() {
	g.mu.Lock()
	v, dirty := g.latest, g.dirty
	g.dirty = false
	g.mu.Unlock()
	if !dirty {
		return
	}
	var commits []kg.OffsetCommit
	for i, p := range v.parts {
		commits = append(commits, kg.OffsetCommit{Partition: int(p), Offset: v.next[i]})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := g.c.client.OffsetCommit(ctx, &kg.OffsetCommitRequest{
		GroupID: g.group, GenerationID: -1,
		Topics: map[string][]kg.OffsetCommit{g.c.opt.Topic: commits},
	})
	if err == nil {
		for _, ps := range resp.Topics {
			for _, p := range ps {
				if p.Error != nil {
					err = p.Error
				}
			}
		}
	}
	if err != nil && !g.warned {
		g.warned = true
		g.c.log.Warn("could not report progress to the consumer group (observability only; the stream is unaffected)", "group", g.group, "error", err.Error())
	}
}
