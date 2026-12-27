# Third-party notices

Parts of the spark_dialect extension are derived from third-party code so that results match Apache Spark 3.5 on
Java 17 bit for bit. Each file keeps its origin's notice.

| file | derived from | licence |
|---|---|---|
| `src/include/jdk_floating_decimal.hpp` | OpenJDK 17 `jdk/internal/math/FloatingDecimal.java` (`BinaryToASCIIBuffer.dtoa`) and `FDBigInteger.java`, translated to C++ (Double.toString / Float.toString digits, JDK-4511638 behaviour) | GNU GPL version 2 with the Classpath exception; the original copyright headers are kept in the file, the licence text is `third_party/openjdk/LICENSE` |
| `src/include/jdk_timsort.hpp` | OpenJDK 17 `java/util/TimSort.java`, translated to C++ (`array_sort` with a comparator) | GNU GPL version 2 with the Classpath exception; the original copyright header is kept in the file, the licence text is `third_party/openjdk/LICENSE` |
| `src/include/spark_fdlibm_atan.hpp`, `src/include/spark_fdlibm_math.hpp` | fdlibm 5.3 (Sun Microsystems): `s_atan.c`, `e_atan2.c`, `e_asin.c`, `e_acos.c`, `e_sinh.c`, `e_cosh.c`, `s_tanh.c`, `s_expm1.c`, `s_log1p.c`, `e_hypot.c`, `e_exp.c`, `e_log.c`, `e_log10.c`, `e_pow.c` (what `java.lang.StrictMath` computes) | fdlibm's notice: "Permission to use, copy, modify, and distribute this software is freely granted, provided that this notice is preserved." (kept in the files) |
| `FdlibmCbrt` in `src/spark_functions.cpp` | fdlibm 5.3 `s_cbrt.c` | fdlibm's notice, as above |

The test data in `test/fdlibm/fdlibm_reference.txt` is output of Java 17's `java.lang.Math` / `StrictMath`
(`test/fdlibm/GenFdlibmReference.java`).

`src/include/spark_java_regex_tables.inc` is output of Java 17's `java.lang.Character` (`scripts/GenJavaRegexTables.java`).
The regular expression matcher `src/spark_java_regex.cpp` is written for this extension from the documented behaviour of
`java.util.regex`; it is not derived from OpenJDK's source.
