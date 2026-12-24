-- A struct field that is not there (live Spark 3.5.10): FIELD_NOT_FOUND, "No such struct field `x` in `a`, `b`.", for a
-- field of an expression (struct(i, s).col1, named_struct('a', 1).b, (st).x), a column path (st.x, st.b.d) and a
-- subscript (st['x']); a field in another case resolves (case-insensitive analysis).

-- @setup
CREATE TABLE fnf (i INT, s STRING, st STRUCT<a: INT, b: STRUCT<c: INT>>) USING parquet;

-- @setup
INSERT INTO fnf VALUES (1, 'x', named_struct('a', 2, 'b', named_struct('c', 3)));

SELECT struct(i, s).col1 FROM fnf;

SELECT named_struct('a', 1).b;

SELECT named_struct('a', 1, 'B', 2).c;

SELECT struct(i, i).j FROM fnf;

SELECT (st).x FROM fnf;

SELECT st.x FROM fnf;

SELECT st.b.d FROM fnf;

SELECT fnf.st.x FROM fnf;

SELECT st['x'] FROM fnf;

SELECT st.A, st.B.C, struct(i, s).S FROM fnf;

SELECT transform(array(st), x -> x.missing) FROM fnf;

SELECT transform(array(st), x -> x['missing']) FROM fnf;

SELECT transform(array(1), x -> st.missing) FROM fnf;
