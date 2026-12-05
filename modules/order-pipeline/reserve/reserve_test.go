package reserve

import (
	"context"
	"database/sql"
	"fmt"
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

var designs = []Design{RowByRow, OneCall, Batched}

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
	for _, d := range designs {
		t.Run(d.String(), func(t *testing.T) {
			db := testDB(t)
			r, err := New(context.Background(), db, d)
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

func TestBatchFallbackIsolatesTheBadOrder(t *testing.T) {
	// Drive one batch directly, so the bad order is certainly in it.
	db := testDB(t)
	r, err := newBatched(context.Background(), db, DefaultMaxBatch)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	orders := []Order{
		MakeOrder(1),
		{ID: 2, Lines: []Line{{SKU: 8, Qty: 1}, {SKU: 8, Qty: 2}}},
		MakeOrder(3),
	}
	reqs := make([]request, len(orders))
	for i, o := range orders {
		reqs[i] = request{order: o, done: make(chan result, 1)}
	}
	r.process(reqs)
	var accepted []Order
	for i, q := range reqs {
		res := <-q.done
		switch {
		case i == 1 && res.err == nil:
			t.Fatal("the bad order did not fail")
		case i != 1 && res.err != nil:
			t.Fatalf("order %d failed with the bad one: %v", orders[i].ID, res.err)
		case i != 1 && res.accepted:
			accepted = append(accepted, orders[i])
		}
	}
	if err := Verify(context.Background(), db, accepted); err != nil {
		t.Fatal(err)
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
		seen := map[int32]bool{}
		for _, l := range o.Lines {
			if l.SKU < 1 || l.SKU > CatalogSize || l.Qty < 1 || l.Qty > 3 || seen[l.SKU] {
				t.Fatalf("order %d has a bad line %+v", id, l)
			}
			seen[l.SKU] = true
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
	// set-based path) and with scarce stock (the fallback).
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
		flags string
		stock string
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
		var snapshot string
		if err := tx.QueryRow(`SELECT string_agg(sku || ':' || available, ',' ORDER BY sku) FROM stock WHERE sku <= 12 OR sku > $1`,
			CatalogSize-OutOfStock).Scan(&snapshot); err != nil {
			t.Fatal(err)
		}
		var rows int
		if err := tx.QueryRow(`SELECT (SELECT count(*) FROM reservation) * 1000 + (SELECT count(*) FROM orders)`).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		return outcome{fmt.Sprint(flags), fmt.Sprintf("%s rows=%d", snapshot, rows)}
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
