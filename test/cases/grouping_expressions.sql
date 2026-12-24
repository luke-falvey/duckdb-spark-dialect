-- GROUP BY as Spark's analyzer matches grouping expressions: commutative operands (Canonicalize), ordinals and
-- repeated expressions in GROUPING SETS, a column next to GROUPING SETS, empty input with the empty set

select b + a, sum(a + b) from values (1, 1), (2, 2), (2, 2) as t(a, b) group by b + a order by 1;

select a + b, count(*) from values (1, 1), (2, 2) as t(a, b) group by b + a order by 1;

select a * b, a = b, count(*) from values (1, 1), (2, 3) as t(a, b) group by b * a, b = a order by 1;

select a, b, count(*) from values (1, 5), (2, 6) as t(a, b) group by grouping sets ((1), (a, 2)) order by 1, 2, 3;

select a, b, count(*) from values (1, 5), (2, 6) as t(a, b) group by a, grouping sets ((b), ()) order by 1, 2, 3;

select a, count(*) from values (1, 5) as t(a, b) where false group by rollup(a);

select count(*) from values (1, 5) as t(a, b) where false group by grouping sets (());

select count(*) from values (1, 5) as t(a, b) where false;
