package reserve

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/lib/pq"
)

// The tests need a PostgreSQL server. They read its URL from PGURL and skip
// when none is reachable, unless REQUIRE_DB=1 (as in CI).
const defaultURL = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"

// configs are the setups every contract test runs against.
var configs = []struct {
	name string
	cfg  Config
}{
	{"row-by-row", Config{Design: RowByRow}},
	{"one-call", Config{Design: OneCall}},
	{"batched", Config{Design: Batched}},
	{"batched-4-writers", Config{Design: Batched, Writers: 4}},
}

// testDB returns a connection pool on a fresh schema that is dropped after
// the test.
func testDB(t *testing.T) *sql.DB {
	t.Helper()
	base := os.Getenv("PGURL")
	if base == "" {
		base = defaultURL
	}
	admin, err := sql.Open("postgres", base)
	if err == nil {
		err = admin.Ping()
	}
	if err != nil {
		if os.Getenv("REQUIRE_DB") == "1" {
			t.Fatalf("PostgreSQL not reachable at PGURL: %v", err)
		}
		t.Skipf("PostgreSQL not reachable (set PGURL): %v", err)
	}
	schema := fmt.Sprintf("op_test_%d", time.Now().UnixNano())
	if _, err := admin.Exec(`CREATE SCHEMA ` + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		admin.Exec(`DROP SCHEMA ` + schema + ` CASCADE`)
		admin.Close()
	})

	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	db, err := sql.Open("postgres", u.String())
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(64)
	db.SetMaxIdleConns(64)
	t.Cleanup(func() { db.Close() })

	ctx := context.Background()
	if err := Install(ctx, db); err != nil {
		t.Fatal(err)
	}
	if err := Reset(ctx, db); err != nil {
		t.Fatal(err)
	}
	return db
}

func available(t *testing.T, db *sql.DB, sku int32) int32 {
	t.Helper()
	var n int32
	if err := db.QueryRow(`SELECT available FROM stock WHERE sku = $1`, sku).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func count(t *testing.T, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var n int
	if err := db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func forEachDesign(t *testing.T, f func(t *testing.T, db *sql.DB, r Reserver)) {
	for _, c := range configs {
		t.Run(c.name, func(t *testing.T) {
			db := testDB(t)
			r, err := Open(context.Background(), db, c.cfg)
			if err != nil {
				t.Fatal(err)
			}
			f(t, db, r)
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// oneWriter returns a batched reserver whose single writer the test can
// drive directly with process.
func oneWriter(t *testing.T, db *sql.DB) (*batched, *writer) {
	t.Helper()
	b, err := newBatched(context.Background(), db, 1, DefaultMaxBatch)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b, b.writers[0]
}

func requests(orders []Order) []request {
	reqs := make([]request, len(orders))
	for i, o := range orders {
		reqs[i] = request{order: o, done: make(chan result, 1)}
	}
	return reqs
}

func TestAcceptedOrderWritesEverything(t *testing.T) {
	forEachDesign(t, func(t *testing.T, db *sql.DB, r Reserver) {
		o := Order{ID: 1, Lines: []Line{{SKU: 30, Qty: 2}, {SKU: 10, Qty: 1}, {SKU: 20, Qty: 3}}}
		ok, err := r.Reserve(context.Background(), o)
		if err != nil || !ok {
			t.Fatalf("Reserve = %v, %v; want accepted", ok, err)
		}
		for _, l := range o.Lines {
			if got := available(t, db, l.SKU); got != StockPerSKU-l.Qty {
				t.Errorf("SKU %d: available %d, want %d", l.SKU, got, StockPerSKU-l.Qty)
			}
		}
		if err := Verify(context.Background(), db, []Order{o}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRejectedOrderLeavesNoTrace(t *testing.T) {
	// The out-of-stock SKU sorts last, so the row-by-row baseline has already
	// reduced the other SKUs when it finds the gap and must roll them back.
	oos := int32(CatalogSize)
	forEachDesign(t, func(t *testing.T, db *sql.DB, r Reserver) {
		o := Order{ID: 7, Lines: []Line{{SKU: 5, Qty: 1}, {SKU: oos, Qty: 1}, {SKU: 6, Qty: 2}}}
		ok, err := r.Reserve(context.Background(), o)
		if err != nil || ok {
			t.Fatalf("Reserve = %v, %v; want rejected", ok, err)
		}
		if available(t, db, 5) != StockPerSKU || available(t, db, 6) != StockPerSKU {
			t.Fatal("a rejected order changed stock")
		}
		if n := count(t, db, `SELECT count(*) FROM reservation`) + count(t, db, `SELECT count(*) FROM orders`); n != 0 {
			t.Fatalf("a rejected order left %d rows", n)
		}
		if err := Verify(context.Background(), db, nil); err != nil {
			t.Fatal(err)
		}
	})
}

func TestUnknownSKUIsRejected(t *testing.T) {
	forEachDesign(t, func(t *testing.T, db *sql.DB, r Reserver) {
		ok, err := r.Reserve(context.Background(), Order{ID: 3, Lines: []Line{{SKU: 1, Qty: 1}, {SKU: CatalogSize + 1, Qty: 1}}})
		if err != nil || ok {
			t.Fatalf("Reserve = %v, %v; want rejected", ok, err)
		}
		if err := Verify(context.Background(), db, nil); err != nil {
			t.Fatal(err)
		}
	})
}

func TestMalformedOrdersAreRefusedEverywhere(t *testing.T) {
	// Every design refuses the same inputs with the same error, before it
	// writes anything.
	bad := []Order{
		{ID: 1},
		{ID: 2, Lines: []Line{}},
		{ID: 3, Lines: []Line{{SKU: 1, Qty: 0}}},
		{ID: 4, Lines: []Line{{SKU: 1, Qty: 1}, {SKU: 2, Qty: -2}}},
		{ID: 5, Lines: []Line{{SKU: 4, Qty: 1}, {SKU: 4, Qty: 1}}},
		{ID: 1 << 63, Lines: []Line{{SKU: 1, Qty: 1}}},
	}
	forEachDesign(t, func(t *testing.T, db *sql.DB, r Reserver) {
		for _, o := range bad {
			ok, err := r.Reserve(context.Background(), o)
			if ok || !errors.Is(err, ErrMalformed) {
				t.Errorf("order %+v: Reserve = %v, %v; want ErrMalformed", o, ok, err)
			}
		}
		if err := Verify(context.Background(), db, nil); err != nil {
			t.Fatal(err)
		}
	})
}

func TestFunctionsRefuseMalformedInput(t *testing.T) {
	// The SQL functions check their input as well, for callers that bypass
	// the Go code; a NULL anywhere is refused, not skipped.
	db := testDB(t)
	for _, q := range []string{
		`SELECT reserve_order(1, '{}'::int[], '{}'::int[])`,
		`SELECT reserve_order(1, NULL::int[], NULL::int[])`,
		`SELECT reserve_order(1, '{1,2}'::int[], '{1}'::int[])`,
		`SELECT reserve_order(1, '{1,2}'::int[], '{1,NULL}'::int[])`,
		`SELECT reserve_order(1, '{1,NULL}'::int[], '{1,1}'::int[])`,
		`SELECT reserve_order(NULL, '{1}'::int[], '{1}'::int[])`,
		`SELECT reserve_order(1, '{1,1}'::int[], '{1,1}'::int[])`,
		`SELECT reserve_order(1, '{1}'::int[], '{0}'::int[])`,
		`SELECT reserve_batch('{}'::bigint[], '{}'::int[], '{}'::int[], '{}'::int[])`,
		`SELECT reserve_batch('{1,2}'::bigint[], '{1,2}'::int[], '{1,2}'::int[], '{1,NULL}'::int[])`,
		`SELECT reserve_batch('{1,2}'::bigint[], '{1,2}'::int[], '{1,NULL}'::int[], '{1,1}'::int[])`,
		`SELECT reserve_batch('{1,2}'::bigint[], '{1,NULL}'::int[], '{1,2}'::int[], '{1,1}'::int[])`,
		`SELECT reserve_batch('{1,NULL}'::bigint[], '{1,2}'::int[], '{1,2}'::int[], '{1,1}'::int[])`,
		`SELECT reserve_batch('{1,2}'::bigint[], '{1,1}'::int[], '{1,2}'::int[], '{1,1}'::int[])`,       // order 2 has no lines
		`SELECT reserve_batch('{1,2}'::bigint[], '{1,3}'::int[], '{1,2}'::int[], '{1,1}'::int[])`,       // line of no order
		`SELECT reserve_batch('{1,1}'::bigint[], '{1,2}'::int[], '{1,2}'::int[], '{1,1}'::int[])`,       // an ID twice
		`SELECT reserve_batch('{1,2}'::bigint[], '{1,1,2}'::int[], '{3,3,4}'::int[], '{1,1,1}'::int[])`, // a SKU twice in one order
		`SELECT reserve_batch('{1,2}'::bigint[], '{1,2}'::int[], '{1,2}'::int[], '{1,0}'::int[])`,
		`SELECT reserve_batch('{1}'::bigint[], '{1,1}'::int[], '{1,2}'::int[], '{1}'::int[])`,
	} {
		var out string
		if err := db.QueryRow(q).Scan(&out); err == nil {
			t.Errorf("%s returned %s; want an error", q, out)
		}
	}
	if err := Verify(context.Background(), db, nil); err != nil {
		t.Fatal(err)
	}
}

func TestDuplicateIDIsRefused(t *testing.T) {
	forEachDesign(t, func(t *testing.T, db *sql.DB, r Reserver) {
		ctx := context.Background()
		o := MakeOrder(11)
		if ok, err := r.Reserve(ctx, o); err != nil || !ok {
			t.Fatalf("first Reserve = %v, %v", ok, err)
		}
		if ok, err := r.Reserve(ctx, o); err == nil || ok {
			t.Fatalf("second Reserve = %v, %v; want an error", ok, err)
		}
		other := Order{ID: o.ID, Lines: []Line{{SKU: 77, Qty: 1}}}
		if ok, err := r.Reserve(ctx, other); err == nil || ok {
			t.Fatalf("Reserve of another order with the same ID = %v, %v; want an error", ok, err)
		}
		if err := Verify(ctx, db, []Order{o}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestMalformedOrderFailsAlone(t *testing.T) {
	forEachDesign(t, func(t *testing.T, db *sql.DB, r Reserver) {
		ctx := context.Background()
		good := []Order{MakeOrder(100), MakeOrder(101), MakeOrder(102)}
		bad := Order{ID: 99, Lines: []Line{{SKU: 4, Qty: 1}, {SKU: 4, Qty: 1}}} // same SKU twice
		var wg sync.WaitGroup
		errs := make([]error, len(good))
		var badErr error
		wg.Add(len(good) + 1)
		go func() { defer wg.Done(); _, badErr = r.Reserve(ctx, bad) }()
		for i, o := range good {
			go func(i int, o Order) { defer wg.Done(); _, errs[i] = r.Reserve(ctx, o) }(i, o)
		}
		wg.Wait()
		if badErr == nil {
			t.Fatal("an order with a repeated SKU was not refused")
		}
		var accepted []Order
		for i, err := range errs {
			if err != nil {
				t.Fatalf("good order %d failed: %v", good[i].ID, err)
			}
			if ExpectAccepted(good[i]) {
				accepted = append(accepted, good[i])
			}
		}
		if err := Verify(ctx, db, accepted); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRefusedBatchFallsBackOrderByOrder(t *testing.T) {
	// One batch, driven directly, holds a malformed order and one whose ID is
	// already stored. The server refuses the whole call; the writer then
	// decides each order alone, and only the two bad ones fail.
	db := testDB(t)
	_, w := oneWriter(t, db)
	stored := MakeOrder(2)
	w.process(requests([]Order{stored}))
	orders := []Order{
		MakeOrder(1),
		{ID: 3, Lines: []Line{{SKU: 8, Qty: 1}, {SKU: 8, Qty: 2}}}, // same SKU twice
		stored, // ID already stored
		MakeOrder(4),
	}
	reqs := requests(orders)
	w.process(reqs)
	accepted := []Order{stored}
	for i, q := range reqs {
		res := <-q.done
		switch {
		case (i == 1 || i == 2) && res.err == nil:
			t.Fatalf("bad order %d did not fail", orders[i].ID)
		case i != 1 && i != 2 && res.err != nil:
			t.Fatalf("order %d failed with the bad ones: %v", orders[i].ID, res.err)
		case i != 1 && i != 2 && res.accepted:
			accepted = append(accepted, orders[i])
		}
	}
	if err := Verify(context.Background(), db, accepted); err != nil {
		t.Fatal(err)
	}
}

func TestLostConnectionIsResolvedWithoutReservingTwice(t *testing.T) {
	// The connection breaks while a batch is on its way: after the server
	// committed it, or before the server saw it. Either way every order
	// gets one answer that matches the database, nothing is reserved twice,
	// and the old server session is gone.
	for _, committed := range []bool{true, false} {
		t.Run(fmt.Sprintf("committed=%v", committed), func(t *testing.T) {
			db := testDB(t)
			_, w := oneWriter(t, db)
			oldPID := w.self.pid
			calls := 0
			w.hook = func(send func() ([]bool, error)) ([]bool, error) {
				calls++
				if calls == 1 {
					if committed {
						if _, err := send(); err != nil {
							return nil, err
						}
					}
					return nil, io.ErrUnexpectedEOF
				}
				return send()
			}
			orders := []Order{
				MakeOrder(1), MakeOrder(2),
				{ID: 3, Lines: []Line{{SKU: 9, Qty: 1}, {SKU: CatalogSize, Qty: 1}}}, // out of stock
				MakeOrder(4),
			}
			reqs := requests(orders)
			w.process(reqs)
			var accepted []Order
			for i, q := range reqs {
				res := <-q.done
				if res.err != nil {
					t.Fatalf("order %d: %v", orders[i].ID, res.err)
				}
				if res.accepted != ExpectAccepted(orders[i]) {
					t.Fatalf("order %d: accepted=%v, want %v", orders[i].ID, res.accepted, ExpectAccepted(orders[i]))
				}
				if res.accepted {
					accepted = append(accepted, orders[i])
				}
			}
			if err := Verify(context.Background(), db, accepted); err != nil {
				t.Fatal(err)
			}
			if n := count(t, db, `SELECT count(*) FROM pg_stat_activity WHERE pid = $1`, oldPID); n != 0 {
				t.Fatalf("the old server session %d is still there", oldPID)
			}
			// The writer goes on with its new connection.
			next := requests([]Order{MakeOrder(5)})
			w.process(next)
			if res := <-next[0].done; res.err != nil || !res.accepted {
				t.Fatalf("next batch: %+v", res)
			}
		})
	}
}

func TestResumeWaitsForAnAttemptStillInFlight(t *testing.T) {
	// A first attempt holds the order's rows in an open transaction. The
	// retry in resume mode must wait for it, then answer from its outcome:
	// accepted without writing again if it committed, reserved anew if it
	// rolled back.
	db := testDB(t)
	ctx := context.Background()
	var accepted []Order
	for i, commit := range []bool{true, false} {
		o := Order{ID: uint64(20 + i), Lines: []Line{{SKU: int32(40 + 2*i), Qty: 2}, {SKU: int32(41 + 2*i), Qty: 1}}}
		skus, qtys := split(o.Lines)
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		var ok bool
		if err := tx.QueryRow(`SELECT reserve_order($1, $2::int[], $3::int[])`, int64(o.ID), pq.Array(skus), pq.Array(qtys)).Scan(&ok); err != nil || !ok {
			t.Fatalf("first attempt: %v, %v", ok, err)
		}
		done := make(chan result, 1)
		go func() {
			var ok bool
			err := db.QueryRow(`SELECT reserve_order($1, $2::int[], $3::int[], true)`, int64(o.ID), pq.Array(skus), pq.Array(qtys)).Scan(&ok)
			done <- result{ok, err}
		}()
		select {
		case res := <-done:
			t.Fatalf("the retry did not wait: %+v", res)
		case <-time.After(300 * time.Millisecond):
		}
		if commit {
			err = tx.Commit()
		} else {
			err = tx.Rollback()
		}
		if err != nil {
			t.Fatal(err)
		}
		if res := <-done; res.err != nil || !res.accepted {
			t.Fatalf("commit=%v: retry = %+v; want accepted", commit, res)
		}
		accepted = append(accepted, o)
	}
	if err := Verify(ctx, db, accepted); err != nil {
		t.Fatal(err)
	}
}

func TestResumeRefusesAnotherOrderWithTheSameID(t *testing.T) {
	db := testDB(t)
	stored := Order{ID: 5, Lines: []Line{{SKU: 1, Qty: 1}}}
	var ok bool
	if err := db.QueryRow(`SELECT reserve_order(5, '{1}'::int[], '{1}'::int[])`).Scan(&ok); err != nil || !ok {
		t.Fatalf("store: %v, %v", ok, err)
	}
	for _, q := range []string{
		`SELECT reserve_order(5, '{2}'::int[], '{1}'::int[], true)`,
		`SELECT reserve_order(5, '{1}'::int[], '{2}'::int[], true)`,
		`SELECT reserve_order(5, '{1,2}'::int[], '{1,1}'::int[], true)`,
	} {
		if err := db.QueryRow(q).Scan(&ok); err == nil {
			t.Errorf("%s = %v; want an error", q, ok)
		}
	}
	if err := db.QueryRow(`SELECT reserve_order(5, '{1}'::int[], '{1}'::int[], true)`).Scan(&ok); err != nil || !ok {
		t.Fatalf("resume of the stored order = %v, %v; want accepted", ok, err)
	}
	if err := Verify(context.Background(), db, []Order{stored}); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyNoticesMissingStockRows(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	if _, err := db.Exec(`DELETE FROM stock WHERE sku = 5`); err != nil {
		t.Fatal(err)
	}
	if err := Verify(ctx, db, nil); err == nil {
		t.Fatal("Verify missed a deleted stock row")
	}
	db = testDB(t)
	if _, err := db.Exec(`INSERT INTO orders VALUES (1, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO reservation VALUES (1, $1, 1)`, CatalogSize+7); err != nil {
		t.Fatal(err)
	}
	if err := Verify(ctx, db, []Order{{ID: 1, Lines: []Line{{SKU: CatalogSize + 7, Qty: 1}}}}); err == nil {
		t.Fatal("Verify missed a reservation for a SKU without a stock row")
	}
}

func TestBatchKeepsArrivalOrder(t *testing.T) {
	// Five units, then orders for 3, 3 and 2: the first and the third fit,
	// the second does not.
	db := testDB(t)
	ctx := context.Background()
	if err := SetStock(ctx, db, map[int32]int32{42: 5}); err != nil {
		t.Fatal(err)
	}
	var flags []bool
	err := db.QueryRow(`SELECT reserve_batch($1::bigint[], $2::int[], $3::int[], $4::int[])`,
		pq.Array([]int64{1, 2, 3}), pq.Array([]int32{1, 2, 3}),
		pq.Array([]int32{42, 42, 42}), pq.Array([]int32{3, 3, 2})).Scan(pq.Array(&flags))
	if err != nil {
		t.Fatal(err)
	}
	if want := []bool{true, false, true}; fmt.Sprint(flags) != fmt.Sprint(want) {
		t.Fatalf("reserve_batch = %v, want %v", flags, want)
	}
	if got := available(t, db, 42); got != 0 {
		t.Fatalf("available %d, want 0", got)
	}
}

func TestNoOversellUnderConcurrency(t *testing.T) {
	// 64 clients race for SKUs with little stock. Orders share SKUs in
	// different combinations, so the designs must lock in a safe order.
	scarce := map[int32]int32{1: 40, 2: 25, 3: 60, 4: 10, 5: 35}
	forEachDesign(t, func(t *testing.T, db *sql.DB, r Reserver) {
		ctx := context.Background()
		if err := SetStock(ctx, db, scarce); err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		var accepted []Order
		var wg sync.WaitGroup
		for c := 0; c < 64; c++ {
			wg.Add(1)
			go func(c int) {
				defer wg.Done()
				for k := 0; k < 8; k++ {
					id := uint64(c*8 + k + 1)
					o := Order{ID: id, Lines: []Line{
						{SKU: int32(id%5) + 1, Qty: int32(id%3) + 1},
						{SKU: int32((id+2)%5) + 1, Qty: 1},
					}}
					ok, err := r.Reserve(ctx, o)
					if err != nil {
						t.Errorf("order %d: %v", id, err)
						return
					}
					if ok {
						mu.Lock()
						accepted = append(accepted, o)
						mu.Unlock()
					}
				}
			}(c)
		}
		wg.Wait()
		if len(accepted) == 0 || len(accepted) == 512 {
			t.Fatalf("%d of 512 orders accepted; the test needs some of each", len(accepted))
		}
		for sku := range scarce {
			if got := available(t, db, sku); got < 0 {
				t.Fatalf("SKU %d oversold: available %d", sku, got)
			}
		}
		if err := Verify(ctx, db, accepted); err != nil {
			t.Fatal(err)
		}
	})
}

func TestAcceptedMeansCommitted(t *testing.T) {
	// Once Reserve says yes, another connection must see the order.
	forEachDesign(t, func(t *testing.T, db *sql.DB, r Reserver) {
		other, err := db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer other.Close()
		for id := uint64(1); id <= 20; id++ {
			o := MakeOrder(id)
			ok, err := r.Reserve(context.Background(), o)
			if err != nil {
				t.Fatal(err)
			}
			var n int
			if err := other.QueryRowContext(context.Background(), `SELECT count(*) FROM orders WHERE order_id = $1`, int64(id)).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if ok != (n == 1) {
				t.Fatalf("order %d: Reserve said %v, other connection sees %d rows", id, ok, n)
			}
		}
	})
}

func TestRoundTripsAndTransactions(t *testing.T) {
	ctx := context.Background()
	o := Order{ID: 1, Lines: []Line{{SKU: 1, Qty: 1}, {SKU: 2, Qty: 1}, {SKU: 3, Qty: 1}}}
	for _, tc := range []struct {
		d          Design
		roundTrips int64
	}{
		{RowByRow, 2*3 + 3}, // BEGIN, 3 × (UPDATE, INSERT), INSERT order, COMMIT
		{OneCall, 1},
		{Batched, 1},
	} {
		t.Run(tc.d.String(), func(t *testing.T) {
			db := testDB(t)
			r, err := New(ctx, db, tc.d)
			if err != nil {
				t.Fatal(err)
			}
			if ok, err := r.Reserve(ctx, o); err != nil || !ok {
				t.Fatalf("Reserve = %v, %v", ok, err)
			}
			r.Close()
			st := r.Stats()
			if st.RoundTrips != tc.roundTrips || st.Transactions != 1 || st.Orders != 1 || st.Accepted != 1 {
				t.Fatalf("stats %+v, want %d round trips and 1 transaction", st, tc.roundTrips)
			}
		})
	}
}

func TestBatchedSharesTransactions(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	r, err := New(ctx, db, Batched)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var accepted []Order
	for c := 0; c < 32; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for k := 0; k < 50; k++ {
				o := MakeOrder(uint64(c*50 + k + 1))
				ok, err := r.Reserve(ctx, o)
				if err != nil {
					t.Error(err)
					return
				}
				if ok != ExpectAccepted(o) {
					t.Errorf("order %d: accepted=%v, expected %v", o.ID, ok, ExpectAccepted(o))
				}
				if ok {
					mu.Lock()
					accepted = append(accepted, o)
					mu.Unlock()
				}
			}
		}(c)
	}
	wg.Wait()
	r.Close()
	st := r.Stats()
	if st.Orders != 1600 {
		t.Fatalf("%d orders decided, want 1600", st.Orders)
	}
	if st.Transactions >= st.Orders {
		t.Fatalf("%d transactions for %d orders: no batching happened", st.Transactions, st.Orders)
	}
	if err := Verify(ctx, db, accepted); err != nil {
		t.Fatal(err)
	}
}

func TestWorkloadIsDeterministicAndValid(t *testing.T) {
	rejected := 0
	for id := uint64(1); id <= 100_000; id++ {
		o := MakeOrder(id)
		if len(o.Lines) < 1 || len(o.Lines) > MaxLines {
			t.Fatalf("order %d has %d lines", id, len(o.Lines))
		}
		if err := validate(o); err != nil {
			t.Fatal(err)
		}
		for _, l := range o.Lines {
			if l.SKU < 1 || l.SKU > CatalogSize || l.Qty > 3 {
				t.Fatalf("order %d has a bad line %+v", id, l)
			}
		}
		if fmt.Sprint(o) != fmt.Sprint(MakeOrder(id)) {
			t.Fatalf("order %d is not deterministic", id)
		}
		if !ExpectAccepted(o) {
			rejected++
		}
	}
	share := float64(rejected) / 100_000
	if share < 0.002 || share > 0.008 {
		t.Fatalf("%.2f%% of orders touch an out-of-stock SKU, want about 0.5%%", share*100)
	}
}

func TestBatchMatchesOrderByOrder(t *testing.T) {
	// reserve_batch must decide every batch exactly as reserve_order would,
	// called once per order in the same order: with plenty of stock (the
	// set-based path) and with scarce stock (the fallback). Every flag, the
	// whole stock table and every order and reservation row, column by
	// column, must match.
	db := testDB(t)
	ctx := context.Background()
	rng := uint64(12345)
	next := func(n uint64) uint64 {
		rng ^= rng << 13
		rng ^= rng >> 7
		rng ^= rng << 17
		return rng % n
	}
	type outcome struct {
		flags, stock, orders, reservations string
	}
	run := func(batch bool, orders []Order, stock map[int32]int32) outcome {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		for sku, q := range stock {
			if _, err := tx.Exec(`UPDATE stock SET available = $2 WHERE sku = $1`, sku, q); err != nil {
				t.Fatal(err)
			}
		}
		var flags []bool
		if batch {
			var ids []int64
			var owner, skus, qtys []int32
			for i, o := range orders {
				ids = append(ids, int64(o.ID))
				for _, l := range o.Lines {
					owner = append(owner, int32(i+1))
					skus = append(skus, l.SKU)
					qtys = append(qtys, l.Qty)
				}
			}
			if err := tx.QueryRow(`SELECT reserve_batch($1::bigint[], $2::int[], $3::int[], $4::int[])`,
				pq.Array(ids), pq.Array(owner), pq.Array(skus), pq.Array(qtys)).Scan(pq.Array(&flags)); err != nil {
				t.Fatal(err)
			}
		} else {
			for _, o := range orders {
				skus, qtys := split(o.Lines)
				var ok bool
				if err := tx.QueryRow(`SELECT reserve_order($1, $2::int[], $3::int[])`,
					int64(o.ID), pq.Array(skus), pq.Array(qtys)).Scan(&ok); err != nil {
					t.Fatal(err)
				}
				flags = append(flags, ok)
			}
		}
		out := outcome{flags: fmt.Sprint(flags)}
		if err := tx.QueryRow(`SELECT md5(string_agg(sku || ':' || available, ',' ORDER BY sku)) FROM stock`).Scan(&out.stock); err != nil {
			t.Fatal(err)
		}
		if err := tx.QueryRow(`SELECT coalesce(string_agg(order_id || ':' || lines, ',' ORDER BY order_id), '') FROM orders`).Scan(&out.orders); err != nil {
			t.Fatal(err)
		}
		if err := tx.QueryRow(`SELECT coalesce(string_agg(order_id || '/' || sku || ':' || qty, ',' ORDER BY order_id, sku), '') FROM reservation`).Scan(&out.reservations); err != nil {
			t.Fatal(err)
		}
		return out
	}
	for c := 0; c < 300; c++ {
		scarce := c%2 == 0
		stock := map[int32]int32{}
		for sku := int32(1); sku <= 12; sku++ {
			if scarce {
				stock[sku] = int32(next(8))
			} else {
				stock[sku] = 1000
			}
		}
		var orders []Order
		for i := 0; i < int(next(20))+1; i++ {
			seen := map[int32]bool{}
			var lines []Line
			for k := 0; k < int(next(4))+1; k++ {
				sku := int32(next(12)) + 1
				switch next(25) {
				case 0:
					sku = CatalogSize // out of stock
				case 1:
					sku = CatalogSize + 5 // unknown
				}
				if seen[sku] {
					continue
				}
				seen[sku] = true
				lines = append(lines, Line{SKU: sku, Qty: int32(next(3)) + 1})
			}
			orders = append(orders, Order{ID: uint64(c*100 + i + 1), Lines: lines})
		}
		a, b := run(true, orders, stock), run(false, orders, stock)
		if a != b {
			t.Fatalf("case %d (scarce=%v):\nbatch:          %+v\norder by order: %+v", c, scarce, a, b)
		}
	}
}
