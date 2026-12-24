-- struct(...) with a repeated field name (live Spark 3.5.10): Spark keeps both fields (CreateStruct does not require
-- unique names); a reference to the repeated name is AMBIGUOUS_REFERENCE_TO_FIELDS. DuckDB's STRUCT names are unique,
-- so the dialect names a repeated field by its placeholder, as for named_struct('a', 1, 'a', 2); to_json, typeof,
-- inline and field access show Spark's names, a struct-typed result column's type does not (xfail
-- duckdb-struct-duplicate-field-names, an engine limit), so the cases read the struct through those.

-- @setup
CREATE TABLE srf (i INT, s STRING) USING parquet;

-- @setup
INSERT INTO srf VALUES (7, 'x');

SELECT map_from_entries(transform(array(1, 2), x -> struct(x, x)));

SELECT to_json(transform(array(1, 2), x -> struct(x, x))), typeof(transform(array(1, 2), x -> struct(x, x)));

SELECT to_json(struct(i, i)), typeof(struct(i, i)) FROM srf;

SELECT struct(i, i).i FROM srf;

SELECT to_json(struct(i, i)), to_json(struct(i, s, i)) FROM srf;

SELECT to_json(struct(1 AS a, 2 AS a)), to_json(struct(1 AS a, 2 AS A)), typeof(struct(1 AS a, 2 AS A));

SELECT struct(i, i) = struct(i, i) FROM srf;

SELECT map_from_entries(array(struct(i, i))) FROM srf;

SELECT inline(array(struct(i, i))) FROM srf;

SELECT typeof(struct(i, i)), typeof(struct(i, s, i)) FROM srf;

SELECT to_json(struct(1 AS ``, 2 AS ``)), to_json(struct(1 AS ``));

-- ===== a name repeated across an expanded star (struct(t.*, i)): both fields, as Spark's CreateStruct keeps them
-- (aliased: a struct with a star argument is not yet named as Spark names it) =====
-- @setup
CREATE TABLE srf_star (i INT, s STRING) USING parquet;

-- @setup
INSERT INTO srf_star VALUES (1, 'x');

SELECT to_json(struct(t.*, i)) AS j FROM srf_star t;

SELECT to_json(struct(*, i)) AS j FROM srf_star;

SELECT to_json(struct(t.*, t.*)) AS j, typeof(struct(t.*, i)) AS ty FROM srf_star t;

SELECT to_json(struct(t.*, 1 AS I)) AS j, to_json(struct(i, t.*, 2)) AS k FROM srf_star t;

SELECT to_json(struct(t.*)) AS j, to_json(struct(t.*, 1 AS z)) AS k FROM srf_star t;
