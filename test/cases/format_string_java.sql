-- format_string / printf as java.util.Formatter on JDK 17 (live Spark 3.5.10): the checks FormatSpecifier makes while
-- the format is parsed (raised as Java's exceptions, no error class), %a / %A (the double's hex form, a FLOAT widened)
-- and %h / %H (Integer.toHexString of the hashCode of the Java object Spark hands over: a string's UTF8String hash).

SELECT format_string('%F', 1.5D);

SELECT format_string('%D', 1);

SELECT format_string('%O', 8);

SELECT format_string('%,e', 1.0D);

SELECT format_string('%,e', CAST(NULL AS DOUBLE));

SELECT format_string('%#g', 1.0D);

SELECT format_string('%-f', 1.0D);

SELECT format_string('%+ f', 1.0D);

SELECT format_string('%05s', 'a');

SELECT format_string('%-08d', 1);

SELECT format_string('% +d', 1);

SELECT format_string('%0-5d', 1);

SELECT format_string('%-%');

SELECT format_string('%.2%');

SELECT format_string('%#d', 1);

SELECT format_string('%,x', 255);

SELECT format_string('%.2c', 65);

SELECT format_string('%(a', 1.0D);

SELECT format_string('%,a', 1.0D);

SELECT format_string('%a', 1.5BD);

SELECT format_string('%a', 1);

SELECT format_string('%a|%a|%A|%.3a|%.1a|%a', 1.0F, 0.1F, 1.0D, 1.0D, 0.1D, CAST(NULL AS DOUBLE));

SELECT format_string('%a|%a|%a|%a|%a', -2.5D, 1e-320D, CAST('NaN' AS DOUBLE), CAST('-Infinity' AS DOUBLE), 0.0D);

SELECT format_string('%12a|%-12a|%012a|%+a|% a|%.0a', 1.5D, 1.5D, 1.5D, 1.5D, 1.5D, 1.5D);

SELECT format_string('%.2a|%.12a|%.13a|%.1a', 1.99999D, 3.14159D, 3.14159D, 1.96875D);

SELECT format_string('%h|%H|%h|%h|%h|%h|%.3h|%h', 'a', 'a', 1, 123456789012L, true, 1.5D, 'hello', CAST(NULL AS STRING));

SELECT format_string('%h|%h|%h', 1.5F, DATE '2024-01-01', CAST(7 AS TINYINT));

SELECT format_string('%#x|%-5d|%,d|%#o|%5%|%%|%n', 255, 3, 1234567, 8);

SELECT format_string('%d %F', 1);

SELECT format_string('%F %d');

SELECT format_string('%.2n');

SELECT format_string('%+ E', 1.0D);

SELECT format_string('%-08X', 1);

SELECT format_string('%012a|%+012a|% 012a|%#a|%a|%.1a', -1.5D, 1.5D, 1.5D, 1.5D, -0.0D, 1e-320D);

SELECT format_string('%d %s', 'abc');

SELECT format_string('%d %s', CAST(NULL AS STRING));

SELECT format_string('%<s');

SELECT format_string('%s %s', 'a');

SELECT format_string('%5.2');

SELECT format_string('%-!');

SELECT format_string('abc%');

SELECT format_string('%.3H|%H', 'hello', CAST(NULL AS STRING));

SELECT format_string('%+999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999E', 1.0D);

SELECT format_string('%.999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999f', 1.0D);

SELECT format_string('%999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999$d', 1);

SELECT format_string('%2147483648d', 1);

SELECT format_string('%.2147483648f', 1.0D);

SELECT format_string('%2147483648$d', 1);

SELECT format_string('%2147483647$d', 1);

SELECT format_string('%-2147483648s', 'a');

SELECT format_string('%.2147483648s', 'a');

SELECT format_string('%.2147483647s', 'abc');

SELECT format_string('%2147483648%');

SELECT format_string('%2147483648n');

SELECT printf('%2147483648d', 1);

SELECT length(format_string('%100000000d', 1)), length(format_string('%.10000000f', 1.0D));

SELECT format_string('%2147483647d', 1);

SELECT length(format_string('%.100000000a', 1.0D));

SELECT format_string('%.1000000000a', 1.0D);

SELECT format_string('%01000000000a', 1.0D);

SELECT format_string('%d %-999999999%', 'x');

SELECT format_string('%s %-999999999%', 'x');

SELECT format_string('%00005d', 1);

SELECT format_string('%--5s|', 'a');

SELECT format_string('%-0-5d', 1);

SELECT format_string('%++d', 1);

SELECT format_string('%,,d', 1000);

SELECT format_string('%<<s', 'a');

SELECT format_string('%1$<s', 'a');

SELECT format_string('%s %1$<s', 'a', 'b');

SELECT format_string('%s %2$<s', 'a', 'b');

SELECT format_string('%<s', 'a');

SELECT format_string('%s %<-5s|', 'a');

SELECT format_string('%5s|', 'é'), format_string('%5s|', '😀'), format_string('%-5s|', '日本');

SELECT format_string('%.1s|', '😀b'), format_string('%.2s|', '😀b'), format_string('%.1s|', 'é');

SELECT format_string('%5S|', 'é'), format_string('%-6S|', 'straße'), format_string('%5b|', true)
