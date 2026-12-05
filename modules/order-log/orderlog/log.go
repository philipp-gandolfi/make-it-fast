package orderlog

import (
	"fmt"
	"os"
	"sync"
)

// File is the part of *os.File the logs need. Tests replace it with a fake.
type File interface {
	Write(p []byte) (int, error)
	Sync() error
	Close() error
}

// Stats counts what a log did. For the group-commit design, read it only
// after Close.
type Stats struct {
	Records  int64 // acknowledged orders
	Syncs    int64 // fsync calls
	Bytes    int64 // bytes written
	MaxBatch int   // largest number of orders that shared one fsync
}

// Log is a durable, append-only order log.
type Log interface {
	// Append returns nil only after o has been written and synced to disk.
	// After the first write or fsync error, the log fails closed and every
	// subsequent Append returns that error until the log is reopened.
	Append(o Order) error
	// Close closes the file. Call it only after every Append has returned.
	Close() error
	// Stats reports counters. See Stats for when it may be read.
	Stats() Stats
}

// Design selects the commit strategy.
type Design int

const (
	// SyncEach writes and syncs every order on its own. This is the baseline.
	SyncEach Design = iota
	// GroupCommit lets all orders that are already waiting share one write
	// and one fsync. This is the remodel.
	GroupCommit
)

func (d Design) String() string {
	switch d {
	case SyncEach:
		return "sync-each"
	case GroupCommit:
		return "group-commit"
	default:
		return fmt.Sprintf("design(%d)", int(d))
	}
}

// DefaultMaxBatch caps how many orders may share one fsync.
const DefaultMaxBatch = 1024

// Open creates or truncates the log file at path and returns a log with the
// given design and record format.
func Open(path string, d Design, f Format) (Log, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return New(file, d, f), nil
}

// New wraps an open file.
func New(file File, d Design, f Format) Log {
	if d == GroupCommit {
		return newGroupLog(file, f, DefaultMaxBatch)
	}
	return &syncEachLog{file: file, format: f}
}

// syncEachLog is the baseline: one order, one write, one fsync, under a lock.
type syncEachLog struct {
	mu     sync.Mutex
	file   File
	format Format
	buf    []byte
	stats  Stats
	err    error
}

func (l *syncEachLog) Append(o Order) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return l.err
	}
	var err error
	if l.buf, err = Encode(l.buf[:0], o, l.format); err != nil {
		return err
	}
	if _, err := l.file.Write(l.buf); err != nil {
		l.err = err
		return err
	}
	if err := l.file.Sync(); err != nil {
		l.err = err
		return err
	}
	l.stats.Records++
	l.stats.Syncs++
	l.stats.Bytes += int64(len(l.buf))
	l.stats.MaxBatch = 1
	return nil
}

func (l *syncEachLog) Close() error { return l.file.Close() }

func (l *syncEachLog) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stats
}

// request is one waiting Append call.
type request struct {
	order Order
	done  chan error
}

// groupLog is the remodel. One writer goroutine owns the file. It waits for
// one order, takes every other order that is already waiting, writes them
// with one write call, syncs once and then acknowledges all of them. It never
// waits for more orders to arrive, so a lone order is synced at once.
type groupLog struct {
	file     File
	format   Format
	maxBatch int
	queue    chan *request
	stopped  chan struct{}
	stats    Stats // owned by the writer until stopped is closed
	pool     sync.Pool
}

func newGroupLog(file File, f Format, maxBatch int) *groupLog {
	g := &groupLog{
		file:     file,
		format:   f,
		maxBatch: maxBatch,
		queue:    make(chan *request, maxBatch),
		stopped:  make(chan struct{}),
	}
	g.pool.New = func() any { return &request{done: make(chan error, 1)} }
	go g.writer()
	return g
}

func (g *groupLog) Append(o Order) error {
	r := g.pool.Get().(*request)
	r.order = o
	g.queue <- r
	err := <-r.done
	g.pool.Put(r)
	return err
}

func (g *groupLog) writer() {
	defer close(g.stopped)
	batch := make([]*request, 0, g.maxBatch)
	var buf []byte
	var stickyErr error
	for first := range g.queue {
		batch = append(batch[:0], first)
	collect:
		for len(batch) < g.maxBatch {
			select {
			case r, ok := <-g.queue:
				if !ok {
					break collect
				}
				batch = append(batch, r)
			default:
				break collect
			}
		}
		if stickyErr != nil {
			for _, r := range batch {
				r.done <- stickyErr
			}
			continue
		}
		buf = buf[:0]
		var err error
		for _, r := range batch {
			if buf, err = Encode(buf, r.order, g.format); err != nil {
				break
			}
		}
		if err == nil {
			if _, err = g.file.Write(buf); err != nil {
				stickyErr = err
			}
		}
		if err == nil {
			if err = g.file.Sync(); err != nil {
				stickyErr = err
			}
		}
		if err == nil {
			g.stats.Records += int64(len(batch))
			g.stats.Syncs++
			g.stats.Bytes += int64(len(buf))
			if len(batch) > g.stats.MaxBatch {
				g.stats.MaxBatch = len(batch)
			}
		}
		for _, r := range batch {
			r.done <- err
		}
	}
}

func (g *groupLog) Close() error {
	close(g.queue)
	<-g.stopped
	return g.file.Close()
}

func (g *groupLog) Stats() Stats { return g.stats }
