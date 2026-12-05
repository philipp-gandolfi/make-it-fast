package reserve

// The catalog and the orders are fixed functions of their IDs, so every run
// is deterministic and can be checked against what it should have written.

const (
	// CatalogSize is the number of SKUs, numbered 1 to CatalogSize.
	CatalogSize = 10_000
	// OutOfStock is the number of SKUs at the end of the catalog that start
	// with zero stock. An order that contains one of them must be rejected.
	OutOfStock = 10
	// StockPerSKU is the starting stock of every other SKU. It is far more
	// than any benchmark run can reserve, so only out-of-stock SKUs reject.
	StockPerSKU = 1_000_000
	// MaxLines is the largest number of lines in one order.
	MaxLines = 8
)

// Line asks for Qty units of one SKU.
type Line struct {
	SKU int32
	Qty int32
}

// Order is a set of lines with distinct SKUs. It is reserved completely or
// not at all.
type Order struct {
	ID    uint64
	Lines []Line
}

// InitialStock is the starting stock of a SKU.
func InitialStock(sku int32) int32 {
	if sku > CatalogSize-OutOfStock {
		return 0
	}
	return StockPerSKU
}

// strides are primes that do not divide CatalogSize, so the SKUs of one
// order never repeat.
var strides = [...]uint64{7, 11, 13, 17, 19, 23, 29, 31, 37, 41, 43, 47, 53, 59, 61, 67}

// MakeOrder derives an order from its ID: 1 to 8 lines, distinct SKUs spread
// over the whole catalog, 1 to 3 units each. About 0.5% of orders touch an
// out-of-stock SKU.
func MakeOrder(id uint64) Order {
	x := id * 0x9E3779B97F4A7C15
	x ^= x >> 29
	n := int(x%MaxLines) + 1
	start := (x >> 8) % CatalogSize
	stride := strides[(x>>24)%uint64(len(strides))]
	lines := make([]Line, n)
	for k := range lines {
		sku := (start+uint64(k)*stride)%CatalogSize + 1
		lines[k] = Line{SKU: int32(sku), Qty: int32((x>>(32+3*uint(k)))%3) + 1}
	}
	return Order{ID: id, Lines: lines}
}

// ExpectAccepted reports whether the workload's order must be accepted: with
// the stock above, only an out-of-stock SKU can reject an order.
func ExpectAccepted(o Order) bool {
	for _, l := range o.Lines {
		if InitialStock(l.SKU) < l.Qty {
			return false
		}
	}
	return true
}
