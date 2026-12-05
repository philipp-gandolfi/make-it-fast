package reserve

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
	"sort"
)

//go:embed schema.sql
var schemaSQL string

// Install creates the tables and functions in the connection's current
// schema. It expects an empty schema.
func Install(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, schemaSQL)
	return err
}

// Reset empties the order tables and loads the starting stock of the whole
// catalog, so every run starts from the same state.
func Reset(ctx context.Context, db *sql.DB) error {
	stmts := []string{
		`TRUNCATE reservation, orders, stock, stock_initial`,
		fmt.Sprintf(`INSERT INTO stock (sku, available)
		 SELECT g, CASE WHEN g > %d THEN 0 ELSE %d END FROM generate_series(1, %d) AS g`,
			CatalogSize-OutOfStock, StockPerSKU, CatalogSize),
		`INSERT INTO stock_initial (sku, qty) SELECT sku, available FROM stock`,
		`VACUUM (ANALYZE) stock`,
		`VACUUM (ANALYZE) stock_initial`,
		`VACUUM (ANALYZE) orders`,
		`VACUUM (ANALYZE) reservation`,
	}
	for _, s := range stmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("reset: %w", err)
		}
	}
	return nil
}

// SetStock overwrites the stock of the given SKUs, for tests that need
// scarce stock. It also updates the starting stock used by Verify.
func SetStock(ctx context.Context, db *sql.DB, stock map[int32]int32) error {
	for sku, qty := range stock {
		if _, err := db.ExecContext(ctx, `UPDATE stock SET available = $2 WHERE sku = $1`, sku, qty); err != nil {
			return err
		}
		if _, err := db.ExecContext(ctx, `UPDATE stock_initial SET qty = $2 WHERE sku = $1`, sku, qty); err != nil {
			return err
		}
	}
	return nil
}

// Verify checks the database after a run against what the clients were told:
//
//   - every SKU of the starting stock still has a stock row and every stock
//     row a starting stock; no stock is negative; for every SKU the starting
//     stock equals the available stock plus the reserved quantity; and no
//     reservation names a SKU without a stock row;
//   - the order table holds exactly the accepted orders;
//   - every accepted order has exactly its own lines as reservation rows, and
//     no other reservation rows exist.
func Verify(ctx context.Context, db *sql.DB, accepted []Order) error {
	var bad int
	if err := db.QueryRowContext(ctx, `
		WITH r AS (SELECT sku, sum(qty) AS q FROM reservation GROUP BY sku)
		SELECT count(*)
		FROM stock_initial i
		FULL JOIN stock s ON s.sku = i.sku
		FULL JOIN r ON r.sku = coalesce(i.sku, s.sku)
		WHERE i.sku IS NULL OR s.sku IS NULL
		   OR s.available < 0 OR i.qty <> s.available + coalesce(r.q, 0)`).Scan(&bad); err != nil {
		return err
	}
	if bad > 0 {
		return fmt.Errorf("%d SKUs do not add up: a stock row is missing, or starting stock ≠ available + reserved", bad)
	}

	want := make(map[uint64]Order, len(accepted))
	for _, o := range accepted {
		if _, dup := want[o.ID]; dup {
			return fmt.Errorf("order %d was accepted twice", o.ID)
		}
		want[o.ID] = o
	}

	var orders int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM orders`).Scan(&orders); err != nil {
		return err
	}
	if orders != len(want) {
		return fmt.Errorf("order table holds %d orders, %d were accepted", orders, len(want))
	}

	rows, err := db.QueryContext(ctx, `
		SELECT o.order_id, o.lines, r.sku, r.qty
		FROM orders o
		LEFT JOIN reservation r USING (order_id)
		ORDER BY o.order_id, r.sku`)
	if err != nil {
		return err
	}
	defer rows.Close()
	got := make(map[uint64][]Line, len(want))
	lineCount := make(map[uint64]int, len(want))
	for rows.Next() {
		var id int64
		var n int
		var sku, qty sql.NullInt32
		if err := rows.Scan(&id, &n, &sku, &qty); err != nil {
			return err
		}
		lineCount[uint64(id)] = n
		if sku.Valid {
			got[uint64(id)] = append(got[uint64(id)], Line{SKU: sku.Int32, Qty: qty.Int32})
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for id, o := range want {
		n, ok := lineCount[id]
		if !ok {
			return fmt.Errorf("accepted order %d is not in the order table", id)
		}
		exp := append([]Line(nil), o.Lines...)
		sort.Slice(exp, func(i, j int) bool { return exp[i].SKU < exp[j].SKU })
		g := got[id]
		if n != len(exp) || len(g) != len(exp) {
			return fmt.Errorf("order %d: %d lines expected, order row says %d, %d reservation rows found", id, len(exp), n, len(g))
		}
		for i := range exp {
			if g[i] != exp[i] {
				return fmt.Errorf("order %d: reservation %+v, expected %+v", id, g[i], exp[i])
			}
		}
	}

	var stray int
	if err := db.QueryRowContext(ctx, `
		SELECT count(*) FROM reservation r
		WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.order_id = r.order_id)`).Scan(&stray); err != nil {
		return err
	}
	if stray > 0 {
		return fmt.Errorf("%d reservation rows belong to no accepted order", stray)
	}
	return nil
}
