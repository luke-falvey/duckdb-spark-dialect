-- lpad / rpad build the result in one JVM byte array: a result past the JVM's largest array fails at once with
-- OutOfMemoryError "Requested array size exceeds VM limit" (string and binary forms); smaller results are built
select length(rpad(unhex('1e3'), 2147483647)) as n;

select length(rpad('ab', 2147483647)) as n;

select length(lpad('ab', 2147483647, 'x')) as n;

select length(rpad(unhex('1e3'), 2147483647, unhex('00'))) as n;

select length(rpad(s, n)) as n from values ('ab', 3), ('ab', 2147483647) as t(s, n);

select length(rpad('ab', 1000000)) as a, length(lpad(unhex('01'), 1000000)) as b, rpad('ab', 5, 'xy') as c;
