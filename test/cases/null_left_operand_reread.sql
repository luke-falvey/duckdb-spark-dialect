-- A NULL left operand: Spark computes nothing of the right one, an argument that would raise included. overlay,
-- regexp_replace from a position and reverse read an argument again in the dialect, which is no repeated subexpression;
-- array_repeat and slice hold calls DuckDB must not fold, which does not keep them from being the NULL operand.

-- @setup
CREATE TABLE null_left USING parquet AS SELECT * FROM VALUES (1, CAST(NULL AS STRING), CAST(NULL AS INT), 0, 'a,b', array(1, 2), CAST(NULL AS ARRAY<INT>)), (2, 'a', 1, 1, 'b,a', array(2, 1), array(1)) AS v(id, ns, ni, z, s, ar, na);

-- @setup
CREATE TABLE no_failure USING parquet AS SELECT * FROM null_left WHERE z > 0;

SELECT id, ns || overlay(split_part(s, ',', z) PLACING 'x' FROM 1) AS x FROM null_left;

SELECT id, ns || overlay(split_part(s, ',', z) PLACING 'x' FROM 1 FOR 1) AS x FROM null_left;

SELECT id, ns || overlay('qwe' PLACING split_part(s, ',', z) FROM 1) AS x FROM null_left;

SELECT id, ns || overlay('qwe' PLACING 'x' FROM length(split_part(s, ',', z))) AS x FROM null_left;

SELECT id, ns || overlay('qwe' PLACING 'x' FROM 1 FOR length(split_part(s, ',', z))) AS x FROM null_left;

SELECT id, concat(ns, overlay(encode(split_part(s, ',', z), 'UTF-8') PLACING encode('x', 'UTF-8') FROM 1)) AS x FROM null_left;

SELECT id, ns || regexp_replace(split_part(s, ',', z), 'a', 'b', 1) AS x FROM null_left;

SELECT id, ns || regexp_replace('abc', 'a', 'b', length(split_part(s, ',', z))) AS x FROM null_left;

SELECT id, ns || regexp_replace('abc', split_part(s, ',', z), 'b', 1) AS x FROM null_left;

SELECT id, na = reverse(slice(ar, z, 1)) AS x FROM null_left;

SELECT id, ns || reverse(split_part(s, ',', z)) AS x FROM null_left;

SELECT id, size(na) + size(reverse(slice(ar, z, 1))) AS x FROM null_left;

SELECT id, array_repeat(1, ni) = slice(ar, z, 1) AS x FROM null_left;

SELECT id, array_repeat(s, ni) = split(split_part(s, ',', z), ',') AS x FROM null_left;

SELECT id, slice(ar, 1, ni) = slice(ar, z, 1) AS x FROM null_left;

SELECT id, concat(array_repeat(1, ni), slice(ar, z, 1)) AS x FROM null_left;

SELECT id, slice(ar, 1, ni) = reverse(slice(ar, z, 1)) AS x FROM null_left;

SELECT id, size(array_repeat(1, ni)) + size(slice(ar, z, 1)) AS x FROM null_left;

SELECT id, array_repeat(1, ni) = array_distinct(slice(ar, z, 1)) AS x FROM null_left;

SELECT id, array_repeat(1, ni) = array_union(slice(ar, z, 1), ar) AS x FROM null_left;

SELECT id, array_repeat(1, ni) = array_union(ar, slice(ar, z, 1)) AS x FROM null_left;

SELECT id, array_repeat(1, ni) = array_intersect(slice(ar, z, 1), ar) AS x FROM null_left;

SELECT id, array_repeat(1, ni) = array_except(ar, slice(ar, z, 1)) AS x FROM null_left;

SELECT id, array_repeat(1, ni) = slice(ar, z, 1) AND split_part(s, ',', z) = 'a' AS x FROM null_left;

SELECT id, ns || overlay(split_part(s, ',', z) PLACING split_part(s, ',', z) FROM 1) AS x FROM null_left;

SELECT id, ns || overlay(split_part(s, ',', z) PLACING 'x' FROM 1) || split_part(s, ',', z) AS x FROM null_left;

SELECT id, na = concat(reverse(slice(ar, z, 1)), slice(ar, z, 1)) AS x FROM null_left;

SELECT id, array_repeat(1, ni) = concat(slice(ar, z, 1), slice(ar, z, 1)) AS x FROM null_left;

SELECT id, s || overlay(split_part(s, ',', z) PLACING 'x' FROM 1) AS x FROM null_left;

SELECT id, ar = reverse(slice(ar, z, 1)) AS x FROM null_left;

SELECT id, array_repeat(1, 1) = slice(ar, z, 1) AS x FROM null_left;

SELECT id, array_repeat(split_part(s, ',', z), ni) = array('a') AS x FROM null_left;

SELECT id, ns || overlay(upper(s) PLACING lower(s) FROM length(s) - 1) AS x FROM null_left;

SELECT id, reverse(array_repeat(s, ni)) AS x FROM null_left;

SELECT id, overlay(s PLACING concat(s, ns) FROM ni) AS x FROM null_left;

SELECT id FROM null_left WHERE (ns || overlay(split_part(s, ',', z) PLACING 'x' FROM 1)) IS NOT NULL;

SELECT max(ns || overlay(split_part(s, ',', z) PLACING 'x' FROM 1)) AS x FROM null_left;

SELECT id FROM null_left WHERE (ns || overlay('qwe' PLACING 'x' FROM length(split_part(s, ',', z)))) IS NOT NULL;

SELECT max(ns || overlay('qwe' PLACING 'x' FROM length(split_part(s, ',', z)))) AS x FROM null_left;

SELECT id FROM null_left WHERE (ns || regexp_replace(split_part(s, ',', z), 'a', 'b', 1)) IS NOT NULL;

SELECT max(ns || regexp_replace(split_part(s, ',', z), 'a', 'b', 1)) AS x FROM null_left;

SELECT id FROM null_left WHERE (na = reverse(slice(ar, z, 1))) IS NOT NULL;

SELECT max(na = reverse(slice(ar, z, 1))) AS x FROM null_left;

SELECT id FROM null_left WHERE (array_repeat(1, ni) = slice(ar, z, 1)) IS NOT NULL;

SELECT max(array_repeat(1, ni) = slice(ar, z, 1)) AS x FROM null_left;

SELECT id FROM null_left WHERE (concat(array_repeat(1, ni), slice(ar, z, 1))) IS NOT NULL;

SELECT max(concat(array_repeat(1, ni), slice(ar, z, 1))) AS x FROM null_left;

SELECT ns || overlay(split_part(s, ',', z) PLACING 'x' FROM 1) AS x FROM no_failure;

SELECT ns || overlay(split_part(s, ',', z) PLACING 'x' FROM 1 FOR 1) AS x FROM no_failure;

SELECT ns || overlay('qwe' PLACING split_part(s, ',', z) FROM 1) AS x FROM no_failure;

SELECT ns || overlay('qwe' PLACING 'x' FROM length(split_part(s, ',', z))) AS x FROM no_failure;

SELECT ns || overlay('qwe' PLACING 'x' FROM 1 FOR length(split_part(s, ',', z))) AS x FROM no_failure;

SELECT concat(ns, overlay(encode(split_part(s, ',', z), 'UTF-8') PLACING encode('x', 'UTF-8') FROM 1)) AS x FROM no_failure;

SELECT ns || regexp_replace(split_part(s, ',', z), 'a', 'b', 1) AS x FROM no_failure;

SELECT ns || regexp_replace('abc', 'a', 'b', length(split_part(s, ',', z))) AS x FROM no_failure;

SELECT ns || regexp_replace('abc', split_part(s, ',', z), 'b', 1) AS x FROM no_failure;

SELECT na = reverse(slice(ar, z, 1)) AS x FROM no_failure;

SELECT ns || reverse(split_part(s, ',', z)) AS x FROM no_failure;

SELECT size(na) + size(reverse(slice(ar, z, 1))) AS x FROM no_failure;

SELECT array_repeat(1, ni) = slice(ar, z, 1) AS x FROM no_failure;

SELECT array_repeat(s, ni) = split(split_part(s, ',', z), ',') AS x FROM no_failure;

SELECT slice(ar, 1, ni) = slice(ar, z, 1) AS x FROM no_failure;

SELECT concat(array_repeat(1, ni), slice(ar, z, 1)) AS x FROM no_failure;

SELECT slice(ar, 1, ni) = reverse(slice(ar, z, 1)) AS x FROM no_failure;

SELECT size(array_repeat(1, ni)) + size(slice(ar, z, 1)) AS x FROM no_failure;

SELECT array_repeat(1, ni) = array_distinct(slice(ar, z, 1)) AS x FROM no_failure;

SELECT array_repeat(1, ni) = array_union(slice(ar, z, 1), ar) AS x FROM no_failure;

SELECT array_repeat(1, ni) = array_union(ar, slice(ar, z, 1)) AS x FROM no_failure;

SELECT array_repeat(1, ni) = array_intersect(slice(ar, z, 1), ar) AS x FROM no_failure;

SELECT array_repeat(1, ni) = array_except(ar, slice(ar, z, 1)) AS x FROM no_failure;

SELECT array_repeat(1, ni) = slice(ar, z, 1) AND split_part(s, ',', z) = 'a' AS x FROM no_failure;

SELECT ns || overlay(split_part(s, ',', z) PLACING split_part(s, ',', z) FROM 1) AS x FROM no_failure;

SELECT ns || overlay(split_part(s, ',', z) PLACING 'x' FROM 1) || split_part(s, ',', z) AS x FROM no_failure;

SELECT na = concat(reverse(slice(ar, z, 1)), slice(ar, z, 1)) AS x FROM no_failure;

SELECT array_repeat(1, ni) = concat(slice(ar, z, 1), slice(ar, z, 1)) AS x FROM no_failure;

SELECT s || overlay(split_part(s, ',', z) PLACING 'x' FROM 1) AS x FROM no_failure;

SELECT ar = reverse(slice(ar, z, 1)) AS x FROM no_failure;

SELECT array_repeat(1, 1) = slice(ar, z, 1) AS x FROM no_failure;

SELECT array_repeat(split_part(s, ',', z), ni) = array('a') AS x FROM no_failure;

SELECT ns || overlay(upper(s) PLACING lower(s) FROM length(s) - 1) AS x FROM no_failure;

SELECT reverse(array_repeat(s, ni)) AS x FROM no_failure;

SELECT overlay(s PLACING concat(s, ns) FROM ni) AS x FROM no_failure;
