-- Generated names of fields of lambda variables, of a struct column in coalesce, and of a DATE plus a column

-- @setup
CREATE TEMPORARY VIEW nv AS SELECT 1 AS a, named_struct('k', 1, 'n', named_struct('z', 2)) AS b, array(named_struct('n', named_struct('z', 3), 'k', 4)) AS sa, map('x', named_struct('k', 1)) AS m, array(1, 2) AS ai;

SELECT transform(sa, v -> v.n.z) FROM nv;

SELECT transform(sa, v -> v.k), transform(sa, v -> v.k + 1), transform(sa, v -> v.n) FROM nv;

SELECT zip_with(sa, sa, (x, y) -> x.k + y.k) FROM nv;

SELECT zip_with(sa, sa, (x, y) -> x.n.z) FROM nv;

SELECT map_filter(m, (k, v) -> v.k > 0) FROM nv;

SELECT transform_values(m, (k, v) -> v.k), transform_keys(m, (k, v) -> v.k) FROM nv;

SELECT filter(sa, v -> v.k > 1), exists(sa, v -> v.n.z = 3), forall(sa, v -> v.k = 4) FROM nv;

SELECT aggregate(sa, 0, (acc, v) -> acc + v.k), aggregate(sa, 0, (acc, v) -> acc + v.n.z, r -> r + 1) FROM nv;

SELECT transform(sa, (v, i) -> v.k + i), transform(sa, (v, i) -> v.n.z + i) FROM nv;

SELECT array_sort(sa, (l, r) -> l.k - r.k) FROM nv;

SELECT map_zip_with(m, m, (k, v1, v2) -> v1.k + v2.k) FROM nv;

SELECT b.k, b.k + 1, upper(b.k), abs(b.n.z), b.n.z, (b.k), -b.k, b.k = 1, b.k IS NULL FROM nv;

SELECT coalesce(b.k, 1), concat(b.k, 'x'), CAST(b.k AS STRING), if(b.k = 1, b.k, 2), CASE WHEN b.k = 1 THEN b.n.z END, array(b.k), struct(b.k, a), map(b.k, a), b.k IN (1, 2), b.k BETWEEN 1 AND 2 FROM nv;

SELECT nv.b.k + 1, sum(b.k), max(b.n.z) FROM nv GROUP BY nv.b.k;

SELECT (SELECT max(transform(sa, v -> v.k)[0]) FROM nv);

SELECT (SELECT transform(sa, v -> v.n.z) FROM nv);

SELECT (SELECT transform(array(1), v -> v + 1));

SELECT rpad(DATE'2020-01-01' + 1, 12, 'x'), rpad(DATE'2020-01-01' + a, 12, 'x'), lpad(DATE'2020-01-01' + a, 12, 'x'), upper(DATE'2020-01-01' + a), concat(DATE'2020-01-01' + a, 'x') FROM nv;

SELECT transform(ai, x -> x + b.k), transform(ai, x -> b.n.z), filter(ai, x -> x > b.k) FROM nv;

SELECT transform(sa, v -> struct(v.k)), transform(sa, v -> named_struct('q', v.k)), transform(sa, v -> upper(v.n.z)), transform(sa, v -> transform(ai, w -> w + v.k)) FROM nv;

SELECT b.*, sa[0].k, sa[0].n.z, sa.k, sa[0].k + 1, m['x'].k, m.x.k, m['x'].k + 1 FROM nv;

SELECT explode(transform(sa, v -> v.k)) FROM nv;

SELECT sum(b.k) OVER (ORDER BY a), row_number() OVER (ORDER BY b.k) FROM nv;
