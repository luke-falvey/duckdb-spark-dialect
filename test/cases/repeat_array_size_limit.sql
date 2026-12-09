-- repeat(s, n) / space(n) build the result in one JVM byte[]: UTF8String.repeat sizes it with Math.multiplyExact, so a
-- result past Integer.MAX_VALUE bytes is ArithmeticException "integer overflow", and one past the JVM's largest array
-- (Integer.MAX_VALUE - 2 bytes) OutOfMemoryError "Requested array size exceeds VM limit" (live 3.5.10 on JDK 17; both
-- before anything is allocated). The dialect raises them instead of building gigabytes (args sweep seed 9147: the
-- statement timed out). The sizes count bytes: 'é' is two.

SELECT concat(space(2147483647), '\t\n');

SELECT length(space(2147483646));

SELECT length(repeat('a', 2147483646));

SELECT length(repeat('ab', 1073741823));

SELECT length(repeat('é', 1073741823));

SELECT length(repeat('ab', 1073741824));

SELECT length(repeat('abc', 1000000000));

SELECT length(repeat('abcde', 1000000000));

SELECT repeat('', 2147483647), repeat('x', -2147483648), space(-1), length(repeat(CAST(NULL AS STRING), 2147483647));

SELECT repeat('ab', 3), repeat('é', 2), repeat('x', 0), repeat(5, 2), repeat('a', 2.7), space(3), length(space(2.9)),
       repeat(s, n) FROM VALUES ('xy', 2), ('', 9), (NULL, 1), ('z', NULL) AS t(s, n);
