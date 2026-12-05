package reserve

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lib/pq"
)

// ---- Step 2: batched ----
//
// Writers share one queue, and each writer owns one connection. A writer
// blocks until the first order arrives, then takes every order that is
// already waiting (up to maxBatch), reserves them in arrival order with one
// call to reserve_batch, and only after that transaction has committed
// answers each of them. It never waits for more orders, so a lone order is
// reserved at once.
//
// When the call fails, what the writer may do depends on why:
//
//   - The server refused the call (an error response, such as an order ID
//     that is already stored). That rolled the call back, so nothing of the
//     batch was written. The writer reserves the orders one by one, and the
//     bad order fails alone.
//   - The connection broke, or the answer makes no sense. The batch may or
//     may not have been committed, and sending it again could reserve the
//     same orders twice. The writer opens a new connection, ends the old
//     server session and waits until its process is gone, so the batch is
//     now either committed or rolled back for good. Then it calls
//     reserve_order in resume mode for each order: an order that is already
//     stored is answered as accepted without writing anything; the others
//     are decided now.

type request struct {
	order Order
	done  chan result
}

type result struct {
	accepted bool
	err      error
}

type batched struct {
	db       *sql.DB
	requests chan request
	writers  []*writer
	running  sync.WaitGroup
	stopped  chan struct{}
	maxBatch int
	largest  atomic.Int64
	c        counters
}

// session identifies one server process, so that a later connection can
// end it. The start time guards against a reused process ID.
type session struct {
	pid     int
	started time.Time
}

type writer struct {
	b             *batched
	index         int
	conn          *sql.Conn
	self          session
	batch, single *sql.Stmt
	// old holds earlier sessions of this writer whose connection broke and
	// which have not been ended yet. Nothing is sent before they are.
	old []session
	// hook, if set by a test, wraps each batch call; tests use it to break
	// the connection before or after the server has committed.
	hook func(send func() ([]bool, error)) ([]bool, error)
}

var errClosed = errors.New("reserve: reserver is closed")

func newBatched(ctx context.Context, db *sql.DB, writers, maxBatch int) (*batched, error) {
	b := &batched{
		db:       db,
		requests: make(chan request, 4*maxBatch),
		stopped:  make(chan struct{}),
		maxBatch: maxBatch,
	}
	for i := 0; i < writers; i++ {
		w := &writer{b: b, index: i}
		if err := w.connect(ctx); err != nil {
			b.closeWriters()
			return nil, err
		}
		b.writers = append(b.writers, w)
		if err := w.warm(ctx); err != nil {
			b.closeWriters()
			return nil, err
		}
	}
	for _, w := range b.writers {
		b.running.Add(1)
		go w.run()
	}
	go func() {
		b.running.Wait()
		close(b.stopped)
	}()
	return b, nil
}

func (b *batched) Reserve(ctx context.Context, o Order) (bool, error) {
	if err := validate(o); err != nil {
		return false, err
	}
	done := make(chan result, 1)
	select {
	case b.requests <- request{order: o, done: done}:
	case <-b.stopped:
		return false, errClosed
	case <-ctx.Done():
		return false, ctx.Err()
	}
	// Once queued, the order is decided by a writer; wait for that answer
	// even if ctx ends, so the caller never misses a committed reservation.
	r := <-done
	return r.accepted, r.err
}

func (b *batched) Close() error {
	close(b.requests)
	<-b.stopped
	return b.closeWriters()
}

func (b *batched) closeWriters() error {
	var first error
	for _, w := range b.writers {
		if w.conn == nil {
			continue
		}
		w.batch.Close()
		w.single.Close()
		if err := w.conn.Close(); err != nil && first == nil {
			first = err
		}
		w.conn = nil
	}
	return first
}

func (b *batched) Stats() Stats { return b.c.stats(int(b.largest.Load())) }

// connect gives the writer a new connection with its statements prepared.
func (w *writer) connect(ctx context.Context) error {
	conn, err := w.b.db.Conn(ctx)
	if err != nil {
		return err
	}
	var self session
	if err := conn.QueryRowContext(ctx,
		`SELECT pid, backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()`).Scan(&self.pid, &self.started); err != nil {
		conn.Close()
		return err
	}
	batch, err := conn.PrepareContext(ctx, `SELECT reserve_batch($1::bigint[], $2::int[], $3::int[], $4::int[])`)
	if err != nil {
		conn.Close()
		return err
	}
	single, err := conn.PrepareContext(ctx, `SELECT reserve_order($1, $2::int[], $3::int[], $4)`)
	if err != nil {
		batch.Close()
		conn.Close()
		return err
	}
	w.conn, w.self, w.batch, w.single = conn, self, batch, single
	return nil
}

// warm runs both statements warmRounds times in a transaction on the
// writer's connection and rolls it back (see Open). Each writer uses its own
// SKUs, so the warm-ups cannot block each other.
func (w *writer) warm(ctx context.Context) error {
	tx, err := w.conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("warm-up: %w", err)
	}
	defer tx.Rollback()
	for k := 0; k < warmRounds; k++ {
		o := warmOrder(w.index, k)
		skus, qtys := split(o.Lines)
		owner := make([]int32, len(skus))
		for i := range owner {
			owner[i] = 1
		}
		var flags []bool
		if err := tx.StmtContext(ctx, w.batch).QueryRowContext(ctx,
			pq.Array([]int64{int64(o.ID)}), pq.Array(owner), pq.Array(skus), pq.Array(qtys)).Scan(pq.Array(&flags)); err != nil {
			return fmt.Errorf("warm-up: %w", err)
		}
		var ok bool
		if err := tx.StmtContext(ctx, w.single).QueryRowContext(ctx,
			int64(o.ID)+1<<40, pq.Array(skus), pq.Array(qtys), false).Scan(&ok); err != nil {
			return fmt.Errorf("warm-up: %w", err)
		}
	}
	return nil
}

func (w *writer) run() {
	defer w.b.running.Done()
	pending := make([]request, 0, w.b.maxBatch)
	for first := range w.b.requests {
		pending = append(pending[:0], first)
	collect:
		for len(pending) < w.b.maxBatch {
			select {
			case r, ok := <-w.b.requests:
				if !ok {
					break collect
				}
				pending = append(pending, r)
			default:
				break collect
			}
		}
		w.process(pending)
	}
}

// process reserves one batch in one transaction and answers every order.
func (w *writer) process(pending []request) {
	for {
		largest := w.b.largest.Load()
		if int64(len(pending)) <= largest || w.b.largest.CompareAndSwap(largest, int64(len(pending))) {
			break
		}
	}
	if err := w.ready(); err != nil {
		// Nothing of this batch was sent, so nothing of it was written.
		w.answer(pending, result{err: err})
		return
	}

	ids := make([]int64, len(pending))
	var owner, skus, qtys []int32
	for i, r := range pending {
		ids[i] = int64(r.order.ID)
		for _, l := range r.order.Lines {
			owner = append(owner, int32(i+1))
			skus = append(skus, l.SKU)
			qtys = append(qtys, l.Qty)
		}
	}
	send := func() ([]bool, error) {
		var flags []bool
		err := w.batch.QueryRowContext(context.Background(),
			pq.Array(ids), pq.Array(owner), pq.Array(skus), pq.Array(qtys)).Scan(pq.Array(&flags))
		return flags, err
	}

	w.b.c.roundTrips.Add(1)
	w.b.c.transactions.Add(1)
	var flags []bool
	var err error
	if w.hook != nil {
		flags, err = w.hook(send)
	} else {
		flags, err = send()
	}
	switch {
	case err == nil && len(flags) == len(pending):
		for i, r := range pending {
			w.b.c.decided(flags[i])
			r.done <- result{accepted: flags[i]}
		}
	case err != nil && refused(err):
		w.each(pending, false)
	default:
		if err == nil {
			err = fmt.Errorf("reserve_batch returned %d results for %d orders", len(flags), len(pending))
		}
		if rerr := w.reconnect(); rerr != nil {
			w.answer(pending, result{err: fmt.Errorf("%w: %v; reaching the server again failed: %v", ErrOutcomeUnknown, err, rerr)})
			return
		}
		w.each(pending, true)
	}
}

// each decides the orders one at a time, in arrival order. With resume, an
// order that is already stored is answered as accepted (see reserve_order).
// If the connection breaks on the way, the writer reconnects once and goes
// on in resume mode, starting with the order that was in flight.
func (w *writer) each(pending []request, resume bool) {
	reconnected := false
	for i := 0; i < len(pending); i++ {
		res := w.one(pending[i].order, resume)
		if res.err != nil && !refused(res.err) {
			if reconnected {
				w.answer(pending[i:], result{err: fmt.Errorf("%w: %v", ErrOutcomeUnknown, res.err)})
				return
			}
			reconnected = true
			if err := w.reconnect(); err != nil {
				w.answer(pending[i:], result{err: fmt.Errorf("%w: %v; reaching the server again failed: %v", ErrOutcomeUnknown, res.err, err)})
				return
			}
			resume = true
			i--
			continue
		}
		pending[i].done <- res
	}
}

func (w *writer) one(o Order, resume bool) result {
	skus, qtys := split(o.Lines)
	var ok bool
	w.b.c.roundTrips.Add(1)
	w.b.c.transactions.Add(1)
	if err := w.single.QueryRowContext(context.Background(), int64(o.ID), pq.Array(skus), pq.Array(qtys), resume).Scan(&ok); err != nil {
		return result{err: err}
	}
	w.b.c.decided(ok)
	return result{accepted: ok}
}

func (w *writer) answer(pending []request, res result) {
	for _, r := range pending {
		r.done <- res
	}
}

// reconnect drops a connection that may be broken and gets a new one. The
// old server session joins the sessions to end before anything is sent.
func (w *writer) reconnect() error {
	if w.conn != nil {
		w.old = append(w.old, w.self)
		w.batch.Close()
		w.single.Close()
		// Hand the connection back as bad, so the pool closes it instead of
		// reusing it.
		w.conn.Raw(func(any) error { return driver.ErrBadConn })
		w.conn = nil
	}
	return w.ready()
}

// ready makes sure the writer has a connection and that no earlier session
// of it can still commit anything.
func (w *writer) ready() error {
	ctx := context.Background()
	if w.conn == nil {
		if err := w.connect(ctx); err != nil {
			return err
		}
	}
	for len(w.old) > 0 {
		if err := endSession(ctx, w.conn, w.old[0]); err != nil {
			return err
		}
		w.old = w.old[1:]
	}
	return nil
}

// endSession ends a server session and waits until its process has exited
// (pg_terminate_backend with a timeout, PostgreSQL 14 or later). A session
// that is already gone counts as ended.
func endSession(ctx context.Context, conn *sql.Conn, s session) error {
	for attempt := 0; attempt < 3; attempt++ {
		var ended bool
		err := conn.QueryRowContext(ctx,
			`SELECT pg_terminate_backend(pid, 10000) FROM pg_stat_activity WHERE pid = $1 AND backend_start = $2`,
			s.pid, s.started).Scan(&ended)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && ended) {
			return nil
		}
		if err != nil {
			return err
		}
	}
	return fmt.Errorf("server session %d did not end", s.pid)
}

// refused reports whether the server answered a statement with an error.
// An error ends the statement's transaction with a rollback, so nothing of
// it was committed. A lost connection, or a session the server shut down
// (severity FATAL or PANIC, SQLSTATE class 08 or 57P), leaves the outcome
// open.
func refused(err error) bool {
	var pe *pq.Error
	if !errors.As(err, &pe) {
		return false
	}
	code := string(pe.Code)
	return pe.Severity != "FATAL" && pe.Severity != "PANIC" &&
		!strings.HasPrefix(code, "08") && !strings.HasPrefix(code, "57P")
}
