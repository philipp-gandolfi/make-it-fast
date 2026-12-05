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
-- An order needs an ID and at least one line; every line needs its own SKU
-- and a positive quantity. Anything else is an error, and so is an order ID
-- that is already stored.
--
-- It locks the order's stock rows in SKU order, so two orders that share
-- SKUs cannot deadlock, and decides from the rows it has locked. If any
-- line cannot be served (no such SKU, or not enough stock), it returns
-- false and writes nothing. Otherwise it reduces the stock, writes one
-- reservation row per line and the order row, and returns true.
--
-- p_resume is for a retry after a lost connection, when the first attempt
-- may have been committed. If the order is already stored with the same
-- lines, it returns true and writes nothing. It looks only after it holds
-- the order's locks, so an attempt that is still committing finishes first.
CREATE FUNCTION reserve_order(p_order bigint, p_skus int[], p_qtys int[], p_resume boolean DEFAULT false)
RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
    n       int;
    valid   boolean;
    served  int;
    changed int;
BEGIN
    SELECT count(*),
           p_order IS NOT NULL AND count(*) > 0
           AND count(r.sku) = count(*) AND count(r.qty) = count(*)
           AND count(DISTINCT r.sku) = count(*)
           AND coalesce(bool_and(r.qty > 0), false)
    INTO n, valid
    FROM unnest(p_skus, p_qtys) AS r(sku, qty);
    IF NOT valid THEN
        RAISE EXCEPTION 'order %: needs an ID and at least one line, each with its own SKU and a positive quantity', p_order
            USING ERRCODE = 'invalid_parameter_value';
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

    IF p_resume AND EXISTS (SELECT 1 FROM orders WHERE order_id = p_order) THEN
        IF (SELECT o.lines FROM orders o WHERE o.order_id = p_order) = n
           AND (SELECT count(*)
                FROM reservation v
                JOIN unnest(p_skus, p_qtys) AS r(sku, qty) ON v.sku = r.sku AND v.qty = r.qty
                WHERE v.order_id = p_order) = n THEN
            RETURN true;
        END IF;
        RAISE EXCEPTION 'order %: the ID is already stored for a different order', p_order
            USING ERRCODE = 'unique_violation';
    END IF;

    IF served < n THEN
        RETURN false;
    END IF;

    UPDATE stock s
    SET available = s.available - r.qty
    FROM unnest(p_skus, p_qtys) AS r(sku, qty)
    WHERE s.sku = r.sku;
    GET DIAGNOSTICS changed = ROW_COUNT;
    IF changed <> n THEN
        -- Cannot happen while the rows are locked; checked all the same.
        RAISE EXCEPTION 'order %: % of % stock rows changed', p_order, changed, n;
    END IF;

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
-- line k belongs to. The result holds one accept flag per order. Input that
-- reserve_order would refuse for any order, or an order ID that appears
-- twice, is an error for the whole call.
--
-- 1. It locks every SKU of the batch in SKU order, so concurrent batches
--    cannot deadlock, and keeps the stock that the locked rows hold.
-- 2. From those rows, it rejects the orders that cannot be served even on
--    their own.
-- 3. If the other orders fit together on every SKU, it accepts all of them
--    with three set-based statements. If stock is too scarce for that, it
--    decides order by order in the given order, like reserve_order.
CREATE FUNCTION reserve_batch(p_orders bigint[], p_line_order int[], p_skus int[], p_qtys int[])
RETURNS boolean[]
LANGUAGE plpgsql AS $$
DECLARE
    n        int := coalesce(cardinality(p_orders), 0);
    valid    boolean;
    lk_sku   int[];
    lk_avail int[];
    d_sku    int[];
    d_qty    bigint[];
    result   boolean[];
    changed  int;
BEGIN
    SELECT n > 0
           AND array_position(p_orders, NULL) IS NULL
           AND (SELECT count(DISTINCT o) FROM unnest(p_orders) AS o) = n
           AND count(*) > 0
           AND count(l.ord) = count(*) AND count(l.sku) = count(*) AND count(l.qty) = count(*)
           AND coalesce(bool_and(l.ord BETWEEN 1 AND n AND l.qty > 0), false)
           AND count(DISTINCT l.ord) = n
           AND count(DISTINCT (l.ord, l.sku)) = count(*)
    INTO valid
    FROM unnest(p_line_order, p_skus, p_qtys) AS l(ord, sku, qty);
    IF NOT valid THEN
        RAISE EXCEPTION 'reserve_batch: every order needs its own ID and at least one line, each with its own SKU and a positive quantity'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    -- 1. Lock, and keep what the locked rows hold.
    SELECT coalesce(array_agg(k.sku), '{}'), coalesce(array_agg(k.available), '{}')
    INTO lk_sku, lk_avail
    FROM (SELECT sku, available FROM stock WHERE sku = ANY (p_skus) ORDER BY sku FOR UPDATE) AS k;

    -- 2. Orders that cannot be served on their own.
    SELECT array_agg(ok ORDER BY ord) INTO result
    FROM (
        SELECT l.ord, bool_and(k.sku IS NOT NULL AND k.avail >= l.qty) AS ok
        FROM unnest(p_line_order, p_skus, p_qtys) AS l(ord, sku, qty)
        LEFT JOIN unnest(lk_sku, lk_avail) AS k(sku, avail) ON k.sku = l.sku
        GROUP BY l.ord
    ) AS alone;

    -- 3. What the others need together, per SKU.
    SELECT coalesce(array_agg(d.sku), '{}'), coalesce(array_agg(d.qty), '{}')
    INTO d_sku, d_qty
    FROM (
        SELECT l.sku, sum(l.qty) AS qty
        FROM unnest(p_line_order, p_skus, p_qtys) AS l(ord, sku, qty)
        WHERE result[l.ord]
        GROUP BY l.sku
    ) AS d;

    IF EXISTS (
        SELECT 1
        FROM unnest(d_sku, d_qty) AS d(sku, qty)
        JOIN unnest(lk_sku, lk_avail) AS k(sku, avail) ON k.sku = d.sku
        WHERE d.qty > k.avail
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
    FROM unnest(d_sku, d_qty) AS d(sku, qty)
    WHERE s.sku = d.sku;
    GET DIAGNOSTICS changed = ROW_COUNT;
    IF changed <> cardinality(d_sku) THEN
        -- Cannot happen while the rows are locked; checked all the same.
        RAISE EXCEPTION 'reserve_batch: % of % stock rows changed', changed, cardinality(d_sku);
    END IF;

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
