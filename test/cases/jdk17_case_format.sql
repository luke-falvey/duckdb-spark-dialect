-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- Java 17 (Unicode 13, en_US) case mapping and number formatting as Spark's upper / lower / initcap /
-- format_number / format_string use them

select upper('straße ﬀ ŉ ǰ ΐ ΰ ᾀ ᾳ') as v;

select lower('İSTANBUL') as v, length(lower('İ')) as n;

select lower('ΟΔΟΣ ΣΑΣ Σ ΑΣ. ΑΣ́ ΑΣ́Β Α.Σ') as v;

select lower('ΣΑΣ1 ΑΣ1 ΑΣ-Β ΑΣ''Β ΑΣ_ Σ') as v;

select initcap('ΟΔΟΣ ǆx ŉx ᾳa ß') as v;

select initcap('hello\tworld x-y o''neil  two') as v;

select initcap(concat('a', char(160), 'b c')) as v;

select upper('ⰰ ⱟ ꟀꟁꟐꟑ') as u, lower('Ⱟ Ꟁ Ꟑ') as l;

select upper('𐐨𐐩') as u, lower('𐐀𐐁') as l, initcap('𐐨x 𐐨𐐩') as t;

select ucase('ǆ ǈ ǋ'), lcase('ǅ ǈ ǋ'), initcap('ǆ ǉ ǌ ǳ');

select upper(v), lower(v), initcap(v) from values ('Àéîõü'), ('ÆØÅ'), ('ΆΈΉ'), ('Ꙁꙁ'), (''), (null) as t (v);

select format_number(-0.0D, 1) as a, format_number(-0.001D, 1) as b, format_number(double('NaN'), 1) as c;

select format_number(double('Infinity'), 1) as a, format_number(double('-Infinity'), 2) as b;

select format_number(0.125D, 2) as a, format_number(2.675D, 2) as b, format_number(0.135D, 2) as c, format_number(2.5D, 0) as d;

select format_number(cast(0.1 as float), 10) as a, format_number(-5, 0) as b, format_number(12345.678, 2) as c;

select format_number(1234.5678D, 'abc') as a, format_number(1234.5678D, '#.##') as b, format_number(-0.5D, 'x#.#y') as c;

select format_number(1234.5678D, '0.0%') as a, format_number(1234567.891D, '#,##0.0#') as b, format_number(1234567.891D, '#,####') as c;

select format_number(-0.5D, '0.00') as a, format_number(cast(-0.001 as decimal(5, 3)), 1) as b, format_number(1234.5678D, '') as c;

select format_string('%S', 'straße') as a, format_string('%S|%s', 'ǆ', 'x') as b;

select format_string('%.2f', 2.675D) as a, format_string('%.1f', 0.25D) as b, format_string('%.0f', 0.5D) as c, format_string('%s', 1.0E10D) as d;

select format_number(12332.123456D, '2024-01-01') as a, format_number(5.25D, '#a0b') as b, format_number(5.25D, '0x0.0y#') as c, format_number(7D, '#x''0''y') as d;
