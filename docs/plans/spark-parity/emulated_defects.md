## Emulated Spark defects

Spark 3.5.10 behaviour that is a defect but deterministic, which both dialects reproduce on purpose (coordinator decision; the cases pass, so no xfail id). Kept by hand in `emulated_defects.md`; `scripts/xfail_summary.py` appends it here.

| behaviour | ruling | cases |
|---|---|---|
| `range(start, end[, step[, numSlices]])` with 2^63 elements or more (ceil((end - start) / step) as a BigInt) is empty | Spark expert (3.5.10 source): RangeExec's whole-stage codegen passes `numElements.toLong` (sql/core/.../basicPhysicalOperators.scala:498), which wraps negative, so every partition gets no row, whatever the partitioning; the interpreted path (`spark.sql.codegen.wholeStage=false`) is correct. Just under 2^63 elements the range runs. Only this partition-independent condition is emulated: below it, codegen also drops 1000-row batches whose `batch * step` overflows (an empty or partial result depending on numSlices); the dialect gives the correct rows there. The emulation is in the `spark_range_N` macros (src/spark_extras.cpp). | `test/cases/range_bounds.sql` |
