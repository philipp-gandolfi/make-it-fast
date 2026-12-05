-- Order Pipeline schema. Every design writes the same tables.

CREATE TABLE stock (
    sku       int PRIMARY KEY,
    available int NOT NULL CHECK (available >= 0)
);

-- A copy of the starting stock, so a run can be checked afterwards.
CREATE TABLE stock_initial (
    sku int PRIMARY KEY,
    qty int NOT NULL
);

CREATE TABLE orders (
    order_id bigint PRIMARY KEY,
    lines    int    NOT NULL
);

CREATE TABLE reservation (
    order_id bigint NOT NULL,
    sku      int    NOT NULL,
    qty      int    NOT NULL CHECK (qty > 0),
    PRIMARY KEY (order_id, sku)
);

-- reserve_order reserves every line of one order, or nothing.
--
-- It locks the order's stock rows in SKU order, so two orders that share
-- SKUs cannot deadlock, and reads the current stock under those locks.
-- If any line cannot be served (no such SKU, or not enough stock), it
-- returns false and writes nothing. Otherwise it reduces the stock, writes
-- one reservation row per line and the order row, and returns true.
CREATE FUNCTION reserve_order(p_order bigint, p_skus int[], p_qtys int[])
RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
    n      int := coalesce(cardinality(p_skus), 0);
    served int;
BEGIN
    IF n = 0 OR n <> coalesce(cardinality(p_qtys), 0) THEN
        RAISE EXCEPTION 'order %: needs at least one line and one quantity per SKU', p_order;
    END IF;
    IF (SELECT count(DISTINCT s) FROM unnest(p_skus) AS s) <> n THEN
        RAISE EXCEPTION 'order %: a SKU appears twice', p_order;
    END IF;

    SELECT count(*) INTO served
    FROM (
        SELECT s.available, r.qty
        FROM stock s
        JOIN unnest(p_skus, p_qtys) AS r(sku, qty) ON s.sku = r.sku
        ORDER BY s.sku
        FOR UPDATE OF s
    ) AS locked
    WHERE locked.available >= locked.qty;

    IF served < n THEN
        RETURN false;
    END IF;

    UPDATE stock s
    SET available = s.available - r.qty
    FROM unnest(p_skus, p_qtys) AS r(sku, qty)
    WHERE s.sku = r.sku;

    INSERT INTO reservation (order_id, sku, qty)
    SELECT p_order, r.sku, r.qty
    FROM unnest(p_skus, p_qtys) AS r(sku, qty);

    INSERT INTO orders (order_id, lines) VALUES (p_order, n);
    RETURN true;
END
$$;

-- reserve_batch reserves several orders inside the caller's transaction,
-- each one all or nothing, with the same outcome as calling reserve_order
-- for each of them in the given order. Lines arrive flattened:
-- p_line_order[k] is the position (1-based) in p_orders of the order that
-- line k belongs to. The result holds one accept flag per order.
--
-- 1. It locks every SKU of the batch in SKU order, so concurrent batches
--    cannot deadlock and the stock it reads cannot change before it commits.
-- 2. It rejects the orders that cannot be served even on their own.
-- 3. If the other orders fit together on every SKU, it accepts all of them
--    with three set-based statements. If stock is too scarce for that, it
--    decides order by order in the given order, like reserve_order.
CREATE FUNCTION reserve_batch(p_orders bigint[], p_line_order int[], p_skus int[], p_qtys int[])
RETURNS boolean[]
LANGUAGE plpgsql AS $$
DECLARE
    n      int := coalesce(cardinality(p_orders), 0);
    lines  int := coalesce(cardinality(p_skus), 0);
    result boolean[];
BEGIN
    IF lines <> coalesce(cardinality(p_line_order), 0) OR lines <> coalesce(cardinality(p_qtys), 0) THEN
        RAISE EXCEPTION 'reserve_batch: % SKUs, % quantities, % line owners', lines, cardinality(p_qtys), cardinality(p_line_order);
    END IF;
    IF EXISTS (SELECT 1 FROM unnest(p_line_order) AS i WHERE i < 1 OR i > n) THEN
        RAISE EXCEPTION 'reserve_batch: a line belongs to no order';
    END IF;
    IF (SELECT count(DISTINCT i) FROM unnest(p_line_order) AS i) <> n THEN
        RAISE EXCEPTION 'reserve_batch: an order has no lines';
    END IF;
    IF (SELECT count(*) FROM (SELECT DISTINCT i, s FROM unnest(p_line_order, p_skus) AS t(i, s)) AS d) <> lines THEN
        RAISE EXCEPTION 'reserve_batch: a SKU appears twice in one order';
    END IF;

    PERFORM 1 FROM stock WHERE sku = ANY (p_skus) ORDER BY sku FOR UPDATE;

    SELECT array_agg(ok ORDER BY ord) INTO result
    FROM (
        SELECT l.ord, bool_and(s.sku IS NOT NULL AND s.available >= l.qty) AS ok
        FROM unnest(p_line_order, p_skus, p_qtys) AS l(ord, sku, qty)
        LEFT JOIN stock s ON s.sku = l.sku
        GROUP BY l.ord
    ) AS alone;

    IF EXISTS (
        SELECT 1
        FROM unnest(p_line_order, p_skus, p_qtys) AS l(ord, sku, qty)
        JOIN stock s ON s.sku = l.sku
        WHERE result[l.ord]
        GROUP BY s.sku, s.available
        HAVING sum(l.qty) > s.available
    ) THEN
        -- Scarce stock: decide order by order, in the given order.
        result := '{}';
        FOR i IN 1 .. n LOOP
            result := result || reserve_order(
                p_orders[i],
                ARRAY(SELECT l.sku FROM unnest(p_line_order, p_skus) WITH ORDINALITY AS l(ord, sku, k) WHERE l.ord = i ORDER BY l.k),
                ARRAY(SELECT l.qty FROM unnest(p_line_order, p_qtys) WITH ORDINALITY AS l(ord, qty, k) WHERE l.ord = i ORDER BY l.k));
        END LOOP;
        RETURN result;
    END IF;

    UPDATE stock s
    SET available = s.available - d.qty
    FROM (
        SELECT l.sku, sum(l.qty) AS qty
        FROM unnest(p_line_order, p_skus, p_qtys) AS l(ord, sku, qty)
        WHERE result[l.ord]
        GROUP BY l.sku
    ) AS d
    WHERE s.sku = d.sku;

    INSERT INTO reservation (order_id, sku, qty)
    SELECT p_orders[l.ord], l.sku, l.qty
    FROM unnest(p_line_order, p_skus, p_qtys) AS l(ord, sku, qty)
    WHERE result[l.ord];

    INSERT INTO orders (order_id, lines)
    SELECT p_orders[l.ord], count(*)
    FROM unnest(p_line_order) AS l(ord)
    WHERE result[l.ord]
    GROUP BY l.ord;

    RETURN result;
END
$$;
