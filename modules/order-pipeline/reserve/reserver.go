// Package reserve holds three ways to reserve stock for orders in
// PostgreSQL. All three keep the same contract:
//
//   - An order is accepted only if every line can be reserved. Then the
//     stock is reduced, one reservation row per line and one order row are
//     written, and the transaction is committed before Reserve returns true.
//   - Otherwise the order is rejected: Reserve returns false and nothing
//     changes.
//   - Stock never goes below zero.
//   - An order with no lines, a SKU twice or a quantity below one is
//     malformed, and so is an order ID that is already stored. Reserve
//     returns an error and writes nothing.
//
// They differ in how much work each order costs: round trips to the server
// and commits.
package reserve

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync/atomic"

	"github.com/lib/pq"
)

// Design selects how orders reach the database.
type Design int

const (
	// RowByRow runs one transaction per order with one UPDATE and one
	// INSERT per line. This is the baseline: the loop most code starts with.
	RowByRow Design = iota
	// OneCall sends each order as one call to reserve_order: one round
	// trip and one commit per order.
	OneCall
	// Batched lets a writer take every order that is already waiting and
	// reserve them in arrival order with one call to reserve_batch: one
	// round trip and one commit per batch.
	Batched
)

func (d Design) String() string {
	switch d {
	case RowByRow:
		return "row-by-row"
	case OneCall:
		return "one-call"
	case Batched:
		return "batched"
	default:
		return fmt.Sprintf("design(%d)", int(d))
	}
}

// DefaultMaxBatch caps how many orders share one transaction.
const DefaultMaxBatch = 256

// warmRounds is how many orders each connection runs during warm-up. With
// plan_cache_mode = auto, PostgreSQL plans a prepared statement afresh for
// its first five executions before it may switch to a generic plan, so
// warm-up goes past that.
const warmRounds = 8

// ErrMalformed marks an order that no design takes: no lines, a SKU twice,
// a quantity below one, or an ID beyond the range of a bigint. Nothing is
// written.
var ErrMalformed = errors.New("reserve: malformed order")

// ErrOutcomeUnknown marks an order whose fate the batched writer could not
// settle: the connection broke while the order's batch was on its way, and
// the writer could not reach the server again to look. The order may or may
// not be stored; look it up by its ID.
var ErrOutcomeUnknown = errors.New("reserve: outcome unknown")

// Stats counts what a reserver did, measured at the client. Read it only
// after Close.
type Stats struct {
	Orders       int64 // orders decided (accepted or rejected)
	Accepted     int64
	RoundTrips   int64 // statements sent, counting BEGIN, COMMIT and ROLLBACK
	Transactions int64 // transactions that ended, with a commit or a rollback
	MaxBatch     int   // most orders in one transaction
}

// Reserver reserves stock for orders.
type Reserver interface {
	// Reserve returns true once the order's reservations are committed and
	// false if the order was rejected without changing anything. An error
	// means neither. If the server refused the order (ErrMalformed, or an
	// ID that is already stored), nothing was written. If the connection
	// broke, the order may or may not have been committed: that is true of
	// any client that talks to a database over a connection, and only a
	// lookup by order ID tells. The batched writer does that lookup itself
	// before it answers (see batched.go); it returns ErrOutcomeUnknown only
	// if it cannot reach the server any more.
	Reserve(ctx context.Context, o Order) (bool, error)
	// Close stops the reserver. Call it only after every Reserve has returned.
	Close() error
	// Stats reports the counters. See Stats for when it may be read.
	Stats() Stats
}

// Config selects a design and its settings.
type Config struct {
	Design Design
	// Writers is the number of batched writers, each with its own
	// connection, all taking orders from one queue. Batched only; default 1.
	Writers int
	// MaxBatch caps the orders in one transaction. Batched only; default
	// DefaultMaxBatch.
	MaxBatch int
}

// New returns a reserver of the given design with default settings.
func New(ctx context.Context, db *sql.DB, d Design) (Reserver, error) {
	return Open(ctx, db, Config{Design: d})
}

// Open returns a reserver on db. RowByRow and OneCall use db's connection
// pool, one connection per concurrent order; Batched uses one connection per
// writer.
//
// Before it returns, Open warms up every connection it will use: it runs
// the design's statements warmRounds times inside a transaction and rolls
// it back. The server then has the functions compiled and the statements
// planned, so the first measured orders do not pay for that. Warm-up is not
// counted in Stats.
func Open(ctx context.Context, db *sql.DB, cfg Config) (Reserver, error) {
	switch cfg.Design {
	case RowByRow:
		r, err := newRowByRow(ctx, db)
		if err != nil {
			return nil, err
		}
		return r, warmPool(ctx, db, r.warm)
	case OneCall:
		r, err := newOneCall(ctx, db)
		if err != nil {
			return nil, err
		}
		return r, warmPool(ctx, db, r.warm)
	case Batched:
		if cfg.Writers <= 0 {
			cfg.Writers = 1
		}
		if cfg.MaxBatch <= 0 {
			cfg.MaxBatch = DefaultMaxBatch
		}
		return newBatched(ctx, db, cfg.Writers, cfg.MaxBatch)
	default:
		return nil, fmt.Errorf("unknown design %v", cfg.Design)
	}
}

// validate refuses what no design takes as input.
func validate(o Order) error {
	if o.ID > math.MaxInt64 {
		return fmt.Errorf("%w: order ID %d does not fit a bigint", ErrMalformed, o.ID)
	}
	if len(o.Lines) == 0 {
		return fmt.Errorf("%w: order %d has no lines", ErrMalformed, o.ID)
	}
	for i, l := range o.Lines {
		if l.Qty < 1 {
			return fmt.Errorf("%w: order %d asks for %d units of SKU %d", ErrMalformed, o.ID, l.Qty, l.SKU)
		}
		for _, m := range o.Lines[:i] {
			if m.SKU == l.SKU {
				return fmt.Errorf("%w: order %d lists SKU %d twice", ErrMalformed, o.ID, l.SKU)
			}
		}
	}
	return nil
}

// warmPool opens every connection the pool may hold at the same time and
// runs warm in a transaction on each, then rolls them all back. Connection i
// touches its own SKUs, so the warm-ups cannot block each other.
func warmPool(ctx context.Context, db *sql.DB, warm func(ctx context.Context, tx *sql.Tx, o Order) error) error {
	n := db.Stats().MaxOpenConnections
	if n <= 0 {
		n = 1
	}
	txs := make([]*sql.Tx, 0, n)
	defer func() {
		for _, tx := range txs {
			tx.Rollback()
		}
	}()
	for i := 0; i < n; i++ {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("warm-up: %w", err)
		}
		txs = append(txs, tx)
		for k := 0; k < warmRounds; k++ {
			if err := warm(ctx, tx, warmOrder(i, k)); err != nil {
				return fmt.Errorf("warm-up: %w", err)
			}
		}
	}
	return nil
}

// warmOrder is round k of connection i: a small order on three SKUs that no
// other connection uses during warm-up.
func warmOrder(i, k int) Order {
	base := int32(3*i + 1)
	return Order{ID: uint64(1<<62 + warmRounds*i + k), Lines: []Line{{SKU: base, Qty: 1}, {SKU: base + 1, Qty: 1}, {SKU: base + 2, Qty: 1}}}
}

type counters struct {
	orders, accepted, roundTrips, transactions atomic.Int64
}

func (c *counters) stats(maxBatch int) Stats {
	return Stats{
		Orders:       c.orders.Load(),
		Accepted:     c.accepted.Load(),
		RoundTrips:   c.roundTrips.Load(),
		Transactions: c.transactions.Load(),
		MaxBatch:     maxBatch,
	}
}

func (c *counters) decided(accepted bool) {
	c.orders.Add(1)
	if accepted {
		c.accepted.Add(1)
	}
}

// ---- Baseline: row by row ----

type rowByRow struct {
	db                          *sql.DB
	take, reserveLine, addOrder *sql.Stmt
	c                           counters
}

func newRowByRow(ctx context.Context, db *sql.DB) (*rowByRow, error) {
	r := &rowByRow{db: db}
	var err error
	if r.take, err = db.PrepareContext(ctx,
		`UPDATE stock SET available = available - $2 WHERE sku = $1 AND available >= $2`); err != nil {
		return nil, err
	}
	if r.reserveLine, err = db.PrepareContext(ctx,
		`INSERT INTO reservation (order_id, sku, qty) VALUES ($1, $2, $3)`); err != nil {
		return nil, err
	}
	if r.addOrder, err = db.PrepareContext(ctx,
		`INSERT INTO orders (order_id, lines) VALUES ($1, $2)`); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *rowByRow) Reserve(ctx context.Context, o Order) (bool, error) {
	if err := validate(o); err != nil {
		return false, err
	}
	// Lines in SKU order: two orders that share SKUs then lock them in the
	// same order and cannot deadlock. A fair baseline does this.
	lines := append([]Line(nil), o.Lines...)
	sort.Slice(lines, func(i, j int) bool { return lines[i].SKU < lines[j].SKU })

	r.c.roundTrips.Add(1)
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	rollback := func() {
		r.c.roundTrips.Add(1)
		r.c.transactions.Add(1)
		_ = tx.Rollback()
	}
	take, reserveLine, addOrder := tx.StmtContext(ctx, r.take), tx.StmtContext(ctx, r.reserveLine), tx.StmtContext(ctx, r.addOrder)
	for _, l := range lines {
		r.c.roundTrips.Add(1)
		res, err := take.ExecContext(ctx, l.SKU, l.Qty)
		if err != nil {
			rollback()
			return false, err
		}
		if n, err := res.RowsAffected(); err != nil || n != 1 {
			rollback()
			if err != nil {
				return false, err
			}
			r.c.decided(false)
			return false, nil
		}
		r.c.roundTrips.Add(1)
		if _, err := reserveLine.ExecContext(ctx, int64(o.ID), l.SKU, l.Qty); err != nil {
			rollback()
			return false, err
		}
	}
	r.c.roundTrips.Add(1)
	if _, err := addOrder.ExecContext(ctx, int64(o.ID), len(lines)); err != nil {
		rollback()
		return false, err
	}
	r.c.roundTrips.Add(1)
	r.c.transactions.Add(1)
	if err := tx.Commit(); err != nil {
		return false, err
	}
	r.c.decided(true)
	return true, nil
}

func (r *rowByRow) warm(ctx context.Context, tx *sql.Tx, o Order) error {
	for _, l := range o.Lines {
		if _, err := tx.StmtContext(ctx, r.take).ExecContext(ctx, l.SKU, l.Qty); err != nil {
			return err
		}
		if _, err := tx.StmtContext(ctx, r.reserveLine).ExecContext(ctx, int64(o.ID), l.SKU, l.Qty); err != nil {
			return err
		}
	}
	_, err := tx.StmtContext(ctx, r.addOrder).ExecContext(ctx, int64(o.ID), len(o.Lines))
	return err
}

func (r *rowByRow) Close() error {
	for _, s := range []*sql.Stmt{r.take, r.reserveLine, r.addOrder} {
		s.Close()
	}
	return nil
}

func (r *rowByRow) Stats() Stats { return r.c.stats(1) }

// ---- Step 1: one call per order ----

type oneCall struct {
	call *sql.Stmt
	c    counters
}

func newOneCall(ctx context.Context, db *sql.DB) (*oneCall, error) {
	call, err := db.PrepareContext(ctx, `SELECT reserve_order($1, $2::int[], $3::int[])`)
	if err != nil {
		return nil, err
	}
	return &oneCall{call: call}, nil
}

func (r *oneCall) Reserve(ctx context.Context, o Order) (bool, error) {
	if err := validate(o); err != nil {
		return false, err
	}
	skus, qtys := split(o.Lines)
	var ok bool
	r.c.roundTrips.Add(1)
	err := r.call.QueryRowContext(ctx, int64(o.ID), pq.Array(skus), pq.Array(qtys)).Scan(&ok)
	// In autocommit mode each call is its own transaction; it ends with a
	// commit when the call returns, or a rollback when it fails.
	r.c.transactions.Add(1)
	if err != nil {
		return false, err
	}
	r.c.decided(ok)
	return ok, nil
}

func (r *oneCall) warm(ctx context.Context, tx *sql.Tx, o Order) error {
	skus, qtys := split(o.Lines)
	var ok bool
	return tx.StmtContext(ctx, r.call).QueryRowContext(ctx, int64(o.ID), pq.Array(skus), pq.Array(qtys)).Scan(&ok)
}

func (r *oneCall) Close() error { return r.call.Close() }

func (r *oneCall) Stats() Stats { return r.c.stats(1) }

func split(lines []Line) (skus, qtys []int32) {
	skus = make([]int32, len(lines))
	qtys = make([]int32, len(lines))
	for i, l := range lines {
		skus[i], qtys[i] = l.SKU, l.Qty
	}
	return skus, qtys
}
