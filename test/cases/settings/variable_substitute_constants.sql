-- ${var} in string literals where a constant is required (PIVOT values, from_json schema, named_struct names), the
-- column name of a substituted literal and a view that keeps the text of its creation (Spark substitutes at parse time).

SET x.a=5;

SELECT '${x.a}';

SELECT '${x.a}' AS c;

SELECT * FROM (SELECT '5' k, 1 v) PIVOT (sum(v) FOR k IN ('${x.a}'));

SELECT from_json('{"5":1}', 'a INT, `${x.a}` INT');

SELECT named_struct('${x.a}', 1);

SELECT named_struct('${x.a}', 1).`5`;

CREATE TEMPORARY VIEW v AS SELECT '${x.a}' c;

SET x.a=7;

SELECT * FROM v;

SELECT '${x.a}' FROM v;
