-- @matrix spark.sql.ansi.enabled=false,true
select json_tuple('{"a":{"b":7}}', 'a"."b');

select json_tuple(r'{"a\".\"b":8,"a":{"b":7}}', 'a"."b', 'missing', 'a"."b');

select json_tuple(r'{"q\"":1,"a\\":2,"/":3,"~1":4,"":5}', 'q"', concat('a', chr(92)), '/', '~1', '');

select json_tuple('{"a/b":1,"a":{"b":2},"*":3,"a.b":4}', 'a/b', '*', 'a.b');

select json_tuple('["first"]', '0', '', '/0', '[0]');

select json_tuple('{"0":"first","01":"second"}', '01', '0', '-1');

select json_tuple('{"a":1.2300,"b":{"c":2}}', 'b', 'a', 'a', 'absent');

select json_tuple('{"a":"same","a":"same"}', 'a', 'a');

select json_tuple('invalid', 'a', 'missing');

select json_tuple(cast(null as string), 'a');

select json_tuple('{"a":"value"}', cast(null as string));

select
    seq,
    matched
from
    values
    (1, r'{"a\".\"b":1,"a":{"b":2}}', 'a"."b'),
    (2, '{"a":{"b":2}}', 'a"."b'),
    (3, '{"":"top"}', ''),
    (4, '{"a/b":4}', 'a/b'),
    (5, '[]', ''),
    (6, '7', '0'),
    (7, null, 'a'),
    (8, '{"a":1}', null)
        as t (seq, doc, field_name)
    lateral view json_tuple(doc, field_name) j as matched
order by seq;

select json_tuple((select r'{"q\"":4}'), (select 'q"'));
