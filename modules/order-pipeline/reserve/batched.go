package reserve

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/lib/pq"
)

// ---- Step 2: batched ----
//
// One writer owns one connection. It blocks until the first order arrives,
// then takes every order that is already waiting (up to maxBatch), reserves
// them in arrival order with one call to reserve_batch, and only after that
// transaction has committed answers each of them. It never waits for more
// orders, so a lone order is reserved at once.

type request struct {
	order Order
	done  chan result
}

type result struct {
	accepted bool
	err      error
}

type batched struct {
	conn     *sql.Conn
	batch    *sql.Stmt
	single   *sql.Stmt
	requests chan request
	stopped  chan struct{}
	maxBatch int
	largest  int
	c        counters
}

var errClosed = errors.New("reserve: reserver is closed")

func newBatched(ctx context.Context, db *sql.DB, maxBatch int) (*batched, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	b := &batched{
		conn:     conn,
		requests: make(chan request, 4*maxBatch),
		stopped:  make(chan struct{}),
		maxBatch: maxBatch,
	}
	if b.batch, err = conn.PrepareContext(ctx,
		`SELECT reserve_batch($1::bigint[], $2::int[], $3::int[], $4::int[])`); err != nil {
		conn.Close()
		return nil, err
	}
	if b.single, err = conn.PrepareContext(ctx,
		`SELECT reserve_order($1, $2::int[], $3::int[])`); err != nil {
		conn.Close()
		return nil, err
	}
	if err := b.warm(ctx); err != nil {
		b.batch.Close()
		b.single.Close()
		conn.Close()
		return nil, err
	}
	go b.run()
	return b, nil
}

// warm runs both statements once in a transaction on the writer's
// connection and rolls it back (see New).
func (b *batched) warm(ctx context.Context) error {
	tx, err := b.conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("warm-up: %w", err)
	}
	defer tx.Rollback()
	o := warmOrder(0)
	skus, qtys := split(o.Lines)
	owner := []int32{1, 1, 1}
	var flags []bool
	if err := tx.StmtContext(ctx, b.batch).QueryRowContext(ctx,
		pq.Array([]int64{int64(o.ID)}), pq.Array(owner), pq.Array(skus), pq.Array(qtys)).Scan(pq.Array(&flags)); err != nil {
		return fmt.Errorf("warm-up: %w", err)
	}
	var ok bool
	if err := tx.StmtContext(ctx, b.single).QueryRowContext(ctx,
		int64(o.ID)+1, pq.Array(skus), pq.Array(qtys)).Scan(&ok); err != nil {
		return fmt.Errorf("warm-up: %w", err)
	}
	return nil
}

func (b *batched) Reserve(ctx context.Context, o Order) (bool, error) {
	done := make(chan result, 1)
	select {
	case b.requests <- request{order: o, done: done}:
	case <-b.stopped:
		return false, errClosed
	case <-ctx.Done():
		return false, ctx.Err()
	}
	// Once queued, the order is decided by the writer; wait for that answer
	// even if ctx ends, so the caller never misses a committed reservation.
	r := <-done
	return r.accepted, r.err
}

func (b *batched) run() {
	defer close(b.stopped)
	pending := make([]request, 0, b.maxBatch)
	for first := range b.requests {
		pending = append(pending[:0], first)
	collect:
		for len(pending) < b.maxBatch {
			select {
			case r, ok := <-b.requests:
				if !ok {
					break collect
				}
				pending = append(pending, r)
			default:
				break collect
			}
		}
		b.process(pending)
	}
}

// process reserves one batch in one transaction. If the batch call fails, no
// order of it was committed; the writer then reserves the orders one by one,
// so a single malformed order fails alone and the others still go through.
func (b *batched) process(pending []request) {
	if len(pending) > b.largest {
		b.largest = len(pending)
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

	var flags []bool
	b.c.roundTrips.Add(1)
	b.c.transactions.Add(1)
	err := b.batch.QueryRowContext(context.Background(),
		pq.Array(ids), pq.Array(owner), pq.Array(skus), pq.Array(qtys)).Scan(pq.Array(&flags))
	if err == nil && len(flags) != len(pending) {
		err = errors.New("reserve_batch returned a different number of results")
	}
	if err != nil {
		for _, r := range pending {
			r.done <- b.one(r.order)
		}
		return
	}
	for i, r := range pending {
		b.c.decided(flags[i])
		r.done <- result{accepted: flags[i]}
	}
}

func (b *batched) one(o Order) result {
	skus, qtys := split(o.Lines)
	var ok bool
	b.c.roundTrips.Add(1)
	b.c.transactions.Add(1)
	if err := b.single.QueryRowContext(context.Background(), int64(o.ID), pq.Array(skus), pq.Array(qtys)).Scan(&ok); err != nil {
		return result{err: err}
	}
	b.c.decided(ok)
	return result{accepted: ok}
}

func (b *batched) Close() error {
	close(b.requests)
	<-b.stopped
	b.batch.Close()
	b.single.Close()
	return b.conn.Close()
}

func (b *batched) Stats() Stats { return b.c.stats(b.largest) }
