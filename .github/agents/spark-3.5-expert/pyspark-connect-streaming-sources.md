# Spark 3.5.10 — PySpark, Spark Connect, pandas API on Spark, Structured Streaming, MLlib, Data Sources

Verified against the `v3.5.10` tag (shallow clone). Paths are relative to the repo root.
Notation: `conf = default (since-version)`. "SQLConf" = `sql/catalyst/src/main/scala/org/apache/spark/sql/internal/SQLConf.scala`.

## 0. Platform / bundled dependency versions (pom.xml, docs/index.md)
- Runtimes (docs/index.md): Java 8/11/17, Scala 2.12/2.13, Python 3.8+, R 3.5+. "Java 8 prior to 8u371 support is deprecated as of Spark 3.5.0". No Java 21 in 3.5.
- Java 11 + Arrow: needs `-Dio.netty.tryReflectionSetAccessible=true` (docs/index.md).
- pom.xml: scala 2.12.18 (2.13 profile: 2.13.8), hadoop 3.3.4, hive 2.3.9 (built-in), parquet 1.13.1, orc 1.9.8, avro 1.11.5, arrow (Java) 12.0.1,
  kafka client 3.4.1, protobuf-java 3.23.4, io.grpc 1.56.0, netty 4.1.96.Final, derby 10.14.2.0.

## 1. PySpark packaging & minimum versions
- `python/setup.py`: `python_requires=">=3.8"`; classifiers list 3.8, 3.9, 3.10, 3.11 (CPython + PyPy). 3.12 NOT listed for 3.5.
- `install_requires=["py4j>=0.10.9.7,<0.10.9.10"]` (py4j is the only hard dep).
- Extras in setup.py:
  - `ml`, `mllib`: `numpy>=1.15,<2`
  - `sql`, `pandas_on_spark`: `pandas>=1.0.5`, `pyarrow>=4.0.0`, `numpy>=1.15,<2`
  - `connect`: pandas, pyarrow, `grpcio>=1.56.0`, `grpcio-status>=1.56.0`, `googleapis-common-protos>=1.56.4`, numpy.
  - setup.py constants: `_minimum_pandas_version="1.0.5"`, `_minimum_pyarrow_version="4.0.0"`, `_minimum_grpc_version="1.56.0"`,
    `_minimum_googleapis_common_protos_version="1.56.4"`; comment says keep in sync with `python/pyspark/sql/pandas/utils.py`.
- Runtime checks `python/pyspark/sql/pandas/utils.py`: `require_minimum_pandas_version()` (1.0.5), `require_minimum_pyarrow_version()` (4.0.0);
  also raises RuntimeError if env `ARROW_PRE_0_15_IPC_FORMAT=1` (legacy IPC unsupported). Uses `distutils.LooseVersion`.
- `python/pyspark/sql/connect/utils.py`: `require_minimum_grpc_version()` checks grpc >= **1.48.1** (inconsistent with setup.py 1.56.0 — known drift).
- Docs table `python/docs/source/getting_started/install.rst` (Dependencies): py4j `>=0.10.9.7,<0.10.9.10`; pandas `>=1.0.5` (required for pandas API on Spark & Connect, optional for SQL);
  pyarrow `>=4.0.0,<13.0.0`; numpy `>=1.15,<2`; grpcio/grpcio-status `>=1.48,<1.57`; googleapis-common-protos `==1.56.4`. Java 8 (except prior to 8u371), 11, 17.
- CI/dev pins (`dev/requirements.txt`, `dev/infra/Dockerfile`): `pyarrow>=4.0.0,<13.0.0`, `pandas>=1.0.5,<3`; CI uses `pandas<=2.0.3`, `pyarrow==12.0.1`, `numpy==1.25.1`,
  `protobuf==3.20.3`, `grpcio>=1.48,<1.57`. => Practical support: pandas 1.x–2.0.x, pyarrow ≤12, numpy <2. NumPy 2 is NOT supported by 3.5.
- `pip install pyspark[sql]`, `pyspark[pandas_on_spark] plotly`, `pyspark[connect]`. No separate `pyspark-connect` package in 3.5 (that is 4.0); Connect client ships inside `pyspark` (`python/pyspark/sql/connect/`).
- pandas API on Spark sets `PYARROW_IGNORE_TIMEZONE=1` if not set (with a warning) — `python/pyspark/pandas/__init__.py`.

## 2. Arrow in PySpark (`python/docs/source/user_guide/sql/arrow_pandas.rst`, SQLConf)
- `spark.sql.execution.arrow.pyspark.enabled` = fallback to `spark.sql.execution.arrow.enabled` (= false) (3.0.0). Used by `DataFrame.toPandas()` and `SparkSession.createDataFrame(pandas_df)`.
- `spark.sql.execution.arrow.pyspark.fallback.enabled` = fallback to `spark.sql.execution.arrow.fallback.enabled` (= true) (3.0.0): falls back to non-Arrow
  path if error occurs *before* actual computation. toPandas logic in `python/pyspark/sql/pandas/conversion.py` (`PandasConversionMixin.toPandas`);
  once Spark jobs ran, no fallback (error raised).
- `spark.sql.execution.arrow.maxRecordsPerBatch` = 10000 (2.3.0). NOT applied to groups in applyInPandas / cogroup (whole group in memory).
- `spark.sql.execution.arrow.pyspark.selfDestruct.enabled` = false (3.2.0): PyArrow self_destruct to save memory in toPandas; experimental; may cause
  `ValueError: buffer source array is read-only`.
- `spark.sql.execution.arrow.localRelationThreshold` = 48MB (3.4.0): createDataFrame from Arrow batches smaller than this → local relation on driver; else sent to executors.
- `spark.sql.execution.arrow.useLargeVarTypes` = false (3.5.0): large string/binary Arrow vectors (avoid 2GiB per-batch column limit); only works for `DataFrame.mapInArrow`.
- `spark.sql.execution.pandas.structHandlingMode` = "legacy" (3.5.0): struct→pandas conversion. legacy: non-Arrow→Row, Arrow→dict (error on duplicate nested names);
  "row": always Row; "dict": dict with suffixed keys (a_0, a_1) for duplicates.
- `spark.sql.execution.pandas.convertToArrowArraySafely` = false (3.0.0): safe Arrow casting (overflow errors) when true.
- `spark.sql.execution.pandas.udf.buffer.size` = fallback `spark.buffer.size` (3.0.0).
- `spark.sql.legacy.execution.pandas.groupedMap.assignColumnsByName` = true (2.4.1): grouped-map output columns by name if string labels, else by position.
- Supported types: all Spark SQL types except `ArrayType` of `TimestampType`; Map/Array of nested Struct need PyArrow ≥2.0.0.
- Timestamps: Spark→pandas converts to session tz (`spark.sql.session.timeZone`) then localizes (tz removed), `datetime64[ns]`; pandas→Spark → UTC microseconds, nanos truncated.
- Docs: "minimum supported versions of Pandas is 1.0.5 and PyArrow is 4.0.0. Higher versions may be used, however, compatibility and data correctness can not be guaranteed".
- toPandas with Arrow still collects everything to the driver; docstring says Arrow usage is "experimental".

## 3. Python UDF / function-API families (eval types in `python/pyspark/rdd.py` `PythonEvalType`)
- 100 `SQL_BATCHED_UDF` — regular pickled row-at-a-time `@udf` (batched pickling via cloudpickle).
- 101 `SQL_ARROW_BATCHED_UDF` — Arrow-optimized Python UDF (3.4+).
- 200 `SQL_SCALAR_PANDAS_UDF` — `@pandas_udf` Series→Series (also DataFrame for struct in/out).
- 201 `SQL_GROUPED_MAP_PANDAS_UDF` — `groupBy().applyInPandas()` (legacy `PandasUDFType.GROUPED_MAP` + `groupby().apply()`).
- 202 `SQL_GROUPED_AGG_PANDAS_UDF` — Series→scalar pandas UDF used in `agg` and Window (no partial aggregation; whole group/window in memory; see §15 on frames).
- 203 `SQL_WINDOW_AGG_PANDAS_UDF`; 204 `SQL_SCALAR_PANDAS_ITER_UDF` — Iterator[Series]→Iterator[Series] (and Iterator[Tuple[Series,...]]) for expensive init.
- 205 `SQL_MAP_PANDAS_ITER_UDF` — `DataFrame.mapInPandas(func, schema, barrier=False)`; 207 `SQL_MAP_ARROW_ITER_UDF` — `DataFrame.mapInArrow` (3.3.0; Iterator[pyarrow.RecordBatch]).
  `barrier` param added to both in 3.5.0 (`python/pyspark/sql/pandas/map_ops.py` `PandasMapOpsMixin`).
- 206 `SQL_COGROUPED_MAP_PANDAS_UDF` — `df1.groupBy(k).cogroup(df2.groupBy(k)).applyInPandas(f, schema)` (`PandasCogroupedOps`, `python/pyspark/sql/pandas/group_ops.py`).
- 208 `SQL_GROUPED_MAP_PANDAS_UDF_WITH_STATE` — `groupBy().applyInPandasWithState(func, outputStructType, stateStructType, outputMode, timeoutConf)`
  (3.4.0; Spark Connect support 3.5.0). func(key_tuple, Iterator[pd.DataFrame], state: `GroupState`) → Iterator[pd.DataFrame].
  timeoutConf from `pyspark.sql.streaming.state.GroupStateTimeout` (NoTimeout / ProcessingTimeTimeout / EventTimeTimeout). State is a tuple matching stateStructType.
- 300 `SQL_TABLE_UDF`, 301 `SQL_ARROW_TABLE_UDF` — Python UDTFs (3.5).
- Type hints preferred over `PandasUDFType` (to be deprecated). Struct columns use `pd.DataFrame` hint.
- applyInPandas / cogroup column mapping: if returned DataFrame labels are strings → match by name; else by position.

### Arrow-optimized Python UDFs (3.4 conf, 3.5 docs)
- `udf(f, returnType, useArrow=None)`; `useArrow=None` ⇒ uses `spark.sql.execution.pythonUDF.arrow.enabled` = false (3.4.0).
- Implementation `python/pyspark/sql/udf.py::_create_py_udf`: only if function takes ≥1 argument; zero-arg functions → `UserWarning("Arrow optimization for Python UDFs cannot be enabled.")` and stays pickled.
  Requires pandas+pyarrow minimums. Big comment table documents type-coercion differences pickle vs Arrow (reason it's off by default).
- Arrow UDFs give more consistent type coercion (pickled UDFs return None on mismatch; date/tuple→string ambiguous).

### Python UDTFs (new in 3.5.0) — `python/pyspark/sql/udtf.py`, `python/pyspark/sql/functions.py::udtf`, `python/docs/source/user_guide/sql/python_udtf.rst`
- `@udtf(returnType="c1: int, c2: string", useArrow=None)` on a class with `eval(self, *args)` (required, yields tuples), optional `__init__(self)` (no args) and `terminate(self)`.
- `returnType` is REQUIRED (keyword-only) in 3.5 — StructType or DDL string. There is NO `analyze` static method (dynamic schema) in 3.5 (that is 4.0). No keyword args at call site.
- Class `UserDefinedTableFunction` (3.5.0); `.asDeterministic()`; register with `spark.udtf.register("name", f)` (`SparkSession.udtf` property 3.5.0), then `SELECT * FROM name(...)`.
- TABLE arguments: `SELECT * FROM my_udtf(TABLE(t))` → each row passed as `Row`. Only one TABLE arg unless `spark.sql.tvf.allowMultipleTableArguments.enabled` = false (3.5.0) set true (cartesian product).
- Arrow: `spark.sql.execution.pythonUDTF.arrow.enabled` = false (3.5.0) or `useArrow=True`.
- UDTFs are opaque to optimizer (filters/limits after UDTF apply to its output; table inputs fully scanned). Cannot reference SparkSession inside.
- Errors: `INVALID_UDTF_HANDLER_TYPE`, `INVALID_UDTF_NO_EVAL`, `INVALID_UDTF_EVAL_TYPE`.

## 4. Python workers, memory, profilers (core/src/main/scala/org/apache/spark/internal/config/Python.scala, docs/configuration.md)
- `spark.python.worker.reuse` = true (1.2.0) — workers forked from daemon (`spark.python.use.daemon` = true) and reused across tasks; broadcast vars loaded once per worker.
- `spark.python.worker.memory` = 512m — memory per Python worker during aggregation before spilling (RDD API), NOT a hard limit.
- `spark.executor.pyspark.memory` (unset) (2.4.0) — hard cap; worker sets `resource.RLIMIT_AS` from env `PYSPARK_EXECUTOR_MEMORY_MB` (`python/pyspark/worker.py`); added to container request on YARN/K8s.
- `spark.python.task.killTimeout` = 2s; `spark.python.worker.faulthandler.enabled` = false (3.2.0) shows Python stack on crash;
  `spark.executor.python.worker.log.details` = false (3.5.0).
- `spark.sql.execution.pyspark.python` (3.5.0, optional): Python exec for executors running Python/pandas UDFs; falls back to `spark.pyspark.python`.
- `spark.sql.execution.pyspark.udf.simplifiedTraceback.enabled` = !isTesting (3.1.0) hides worker-internal frames; `spark.sql.pyspark.jvmStacktrace.enabled` = isTesting (3.0.0).
- Driver/worker minor-version mismatch → `PYTHON_VERSION_MISMATCH` error (`python/pyspark/worker_util.py::check_python_version`); check `PYSPARK_PYTHON`/`PYSPARK_DRIVER_PYTHON`.
- Profilers (`python/pyspark/profiler.py`, `python/docs/source/development/debugging.rst`): `spark.python.profile=true` → cProfile on executors (RDD & UDFs), view with
  `sc.show_profiles()`, dump with `spark.python.profile.dump`; `spark.python.profile.memory=true` → `MemoryProfiler` (line-level, needs `memory_profiler` pkg) for Python/pandas UDFs.
  SparkContext-based ⇒ not available on Spark Connect. (Session-level `spark.profile` / `spark.sql.pyspark.udf.profiler` are 4.0, not 3.5.)
- Pinned thread mode default since 3.2 (`PYSPARK_PIN_THREAD`); use `pyspark.InheritableThread` / `inheritable_thread_target` to propagate local properties (job groups).
- 3.4: namedtuple monkey-patch removed, cloudpickle default; restore with env `PYSPARK_ENABLE_NAMEDTUPLE_PATCH=1`.
- 3.4: array schema inferred by merging all elements; legacy `spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled` = false.
  `spark.sql.pyspark.inferNestedDictAsStruct.enabled` = false (3.3.0) — dicts infer as MapType unless enabled.

## 5. pyspark.testing (3.5.0) — `python/pyspark/testing/utils.py`, `python/pyspark/testing/pandasutils.py`
- `assertDataFrameEqual(actual, expected, checkRowOrder=False, rtol=1e-5, atol=1e-8)` — accepts Spark DataFrame, pandas DataFrame, pandas-on-Spark DataFrame or list[Row].
- `assertSchemaEqual(actual: StructType, expected: StructType)`.
- `assertPandasOnSparkEqual(actual, expected, checkExact=True, almost=False, rtol=1e-5, atol=1e-8, checkRowOrder=True)`.
- Failures raise `PySparkAssertionError` with error classes (e.g. DIFFERENT_ROWS, DIFFERENT_SCHEMA) and a diff.
- (3.5 signature has no ignoreColumnOrder/ignoreNullable etc. — those are later.)

## 6. PySpark error framework — `python/pyspark/errors/`
- `error_classes.py` (JSON-in-Python, ~167 top-level classes in 3.5) + `exceptions/base.py`, `exceptions/captured.py`, `exceptions/connect.py`.
- Base `PySparkException(Exception)` with `getErrorClass()`, `getMessageParameters()`, `getSqlState()` (returns None for pure-Python errors).
- Exported: `PySparkException, AnalysisException, TempTableAlreadyExistsException, ParseException, IllegalArgumentException, ArithmeticException,
  UnsupportedOperationException, ArrayIndexOutOfBoundsException, DateTimeException, NumberFormatException, StreamingQueryException,
  QueryExecutionException, PythonException, UnknownException, SparkRuntimeException, SparkUpgradeException, PySparkTypeError, PySparkValueError,
  PySparkAttributeError, PySparkRuntimeError, PySparkAssertionError, PySparkNotImplementedError`.
- JVM exceptions are converted (captured.py) so `except AnalysisException` works in both classic and Connect.
- 3.2+: sql/ml/pandas modules raise `TypeError` (not ValueError) for wrong param types.

## 7. DataFrame/Session API additions in 3.5.0 (grep `versionadded:: 3.5.0`)
- `DataFrame.dropDuplicatesWithinWatermark(subset=None)` (streaming only; needs watermark).
- `SparkSession.active()` (classmethod), `SparkSession.builder.create()` (Connect only; raises RuntimeError otherwise; `local` URL rejected),
  `addArtifacts/addArtifact(*path, pyfile=False, archive=False, file=False)` (Connect only), `copyFromLocalToFs(local, dest)` (Connect only; dest must have no scheme),
  `interruptAll()`, `interruptTag(tag)`, `interruptOperation(op_id)`, `addTag/removeTag/getTags/clearTags` (Connect), `SparkSession.udtf` registration.
- `mapInPandas`/`mapInArrow` `barrier` param; `QueryIdleEvent` + `StreamingQueryListener.onQueryIdle` (3.5.0, not abstract for back-compat);
  `QueryTerminatedEvent.errorClassOnException` (3.5.0).
- `pyspark.sql.functions`: ~157 functions gained `versionadded:: 3.5.0` — mostly Python wrappers of existing SQL functions, e.g. `any_value, approx_percentile, array_agg,
  array_prepend, array_size, bitmap_*, bit_*, bool_and/or, btrim, call_function, count_if, count_min_sketch, current_user/catalog/database/schema, date_diff, dateadd,
  equal_null, extract, first_value/last_value, histogram_numeric, hll_sketch_agg, hll_sketch_estimate, hll_union, hll_union_agg, ifnull, ilike, json_array_length,
  json_object_keys, like, make_dt_interval, make_interval, make_timestamp(_ltz/_ntz), make_ym_interval, mask, named_struct, nullif, nvl, nvl2, parse_url, percentile,
  printf, reflect/java_method, regexp_*, regr_*, sha, split_part, startswith/endswith/contains, str_to_map, to_binary, to_char, to_number, to_varchar,
  timestamp_micros/millis, try_add/divide/multiply/subtract/sum/avg/element_at/to_binary/to_number/to_timestamp/aes_decrypt, unix_*, url_decode/url_encode,
  user, version, width_bucket, xpath_*, udtf`.
- 3.4: `SparkSession.sql(query, args=...)` parameterized SQL (named; 3.5 also supports positional list/`?` markers in Scala/Python).

## 8. Common PySpark pitfalls (from docs/source behaviour)
- `collect()`/`toPandas()` pull all rows to driver (Arrow does not change that); cap with `limit`, raise `spark.driver.maxResultSize` carefully; selfDestruct for memory.
- Grouped-map/cogroup/grouped-agg pandas functions materialize a whole group in the Python worker → skew = OOM; maxRecordsPerBatch not applied.
- Python worker memory is outside JVM heap: size `spark.executor.memoryOverhead` / `spark.executor.pyspark.memory`.
- Row-at-a-time `@udf` pays pickle (de)serialization per row; prefer built-ins → pandas_udf → Arrow UDF.
- Non-deterministic UDFs: mark `.asNondeterministic()` or optimizer may re-evaluate/reorder.
- Closures capturing large objects get pickled with each task; use broadcast. SparkSession/SparkContext cannot be used inside UDFs (or UDTFs).
- Driver and worker Python minor versions must match.
- `spark.sql.execution.arrow.pyspark.enabled` only affects toPandas/createDataFrame(pandas), not pandas UDFs (which always use Arrow).

## 9. Spark Connect (3.4 GA for Python/Scala; 3.5 big expansion)
### Architecture (docs/spark-connect-overview.md, connector/connect/**)
- Thin client builds **unresolved logical plans** encoded as protobuf, sent over **gRPC (HTTP/2)**; server (`SparkConnectPlanner`) converts to Catalyst plans;
  results streamed back as **Arrow record batches**. Client has no JVM / no SparkContext.
- Modules: `connector/connect/common` (protos + shared Scala), `connector/connect/server`, `connector/connect/client/jvm` (Scala client), `connector/connect/bin`
  (`spark-connect-shell`, `spark-connect-scala-client`), docs `connector/connect/docs/client-connection-string.md`.
- Protos: `connector/connect/common/src/main/protobuf/spark/connect/{base,relations,expressions,commands,types,catalog,common,example_plugins}.proto`.
  Python generated stubs: `python/pyspark/sql/connect/proto/`.
- `SparkConnectService` RPCs (base.proto): `ExecutePlan` (server stream), `AnalyzePlan`, `Config`, `AddArtifacts` (client stream), `ArtifactStatus`,
  `Interrupt`, `ReattachExecute` (3.5, server stream), `ReleaseExecute` (3.5).
- InterruptRequest types: `INTERRUPT_TYPE_ALL`, `INTERRUPT_TYPE_TAG`, `INTERRUPT_TYPE_OPERATION_ID`.
- Server: started via `sbin/start-connect-server.sh --packages org.apache.spark:spark-connect_2.12:3.5.x` (jar not on default classpath) — loads
  `org.apache.spark.sql.connect.SparkConnectPlugin` (a `SparkPlugin`, `connector/connect/server/.../SparkConnectPlugin.scala`); `SparkConnectServer` main class.
  Server packages: `service/` (SparkConnectService, SessionHolder, ExecuteHolder, SparkConnectExecutionManager, *Handler classes), `planner/` (SparkConnectPlanner,
  StreamingForeachBatchHelper, StreamingQueryListenerHelper), `execution/` (ExecuteThreadRunner, ExecuteGrpcResponseSender, ExecuteResponseObserver),
  `artifact/SparkConnectArtifactManager`, `plugin/` (Relation/Expression/CommandPlugin extensions), `ui/` (Connect UI tab).
- Sessions: server cache keyed by (userId, sessionId) → `SessionHolder` with isolated `SparkSession.active.newSession()`; Guava cache size 100, `expireAfterAccess` 3600 s
  (`SparkConnectService.scala` CACHE_SIZE / CACHE_TIMEOUT_SECONDS).
- No built-in authentication — rely on authenticating proxy / gRPC interceptors (`spark.connect.grpc.interceptor.classes`).

### Server configs (`connector/connect/server/src/main/scala/org/apache/spark/sql/connect/config/Connect.scala`)
- `spark.connect.grpc.binding.port` = 15002 (3.4.0); `spark.connect.grpc.maxInboundMessageSize` = 128MiB (3.4.0); `spark.connect.grpc.arrow.maxBatchSize` = 4MiB (3.4.0);
  `spark.connect.grpc.interceptor.classes` (3.4.0); `spark.connect.grpc.marshallerRecursionLimit` = 1024 (3.5.0).
- Reattachable execution (3.5.0): `spark.connect.execute.reattachable.enabled` = true; `...senderMaxStreamDuration` = 2m; `...senderMaxStreamSize` = 1g;
  `...observerRetryBufferSize` = 10m. Execution manager: `spark.connect.execute.manager.detachedTimeout` = 5m, `...maintenanceInterval` = 30s,
  `...abandonedTombstonesSize` = 10000.
- Extensions: `spark.connect.extensions.{relation,expression,command}.classes` (3.4.0).
- `spark.connect.jvmStacktrace.maxSize` = 2048 (3.5.0); `spark.connect.copyFromLocalToFs.allowDestLocal` = false (3.5.0);
  `spark.sql.connect.ui.retainedSessions` = 200, `...retainedStatements` = 200 (3.5.0).

### Connection string (`connector/connect/docs/client-connection-string.md`, Python `ChannelBuilder` in `python/pyspark/sql/connect/client/core.py`)
- `sc://host:port/;param=value;...` — path must be empty; params case-sensitive. Default port 15002.
- Params: `token` (bearer auth; **setting it enables SSL**), `use_ssl` (default false), `user_id`, `user_agent` (Python default `_SPARK_CONNECT_PYTHON`,
  env `SPARK_CONNECT_USER_AGENT`), `session_id` (UUID; share sessions).
- Python client gRPC max receive message length 128MiB. Default retry policy: `max_retries=15, backoff_multiplier=4.0, initial_backoff=50 (ms), max_backoff=60000`.
- Reattach: `ExecutePlanResponseReattachableIterator` (`python/pyspark/sql/connect/client/reattach.py`) transparently `ReattachExecute`s after stream breaks and
  `ReleaseExecute`s consumed responses; on `INVALID_HANDLE.OPERATION_NOT_FOUND` retries ExecutePlan.
- How to connect (Python): `SparkSession.builder.remote("sc://host:15002").getOrCreate()`, env `SPARK_REMOTE`, or `pyspark --remote "sc://..."`.
  `remote("local")`/`--remote local` starts a local Connect server in-process (needs connect jars/--packages). `spark.remote` and `spark.master` are mutually exclusive.
  Remote mode sets env `SPARK_CONNECT_MODE_ENABLED=1`; `pyspark.sql.utils.is_remote()` checks it and dispatches functions to `pyspark.sql.connect.*`.
- Scala: deps `spark-sql-api` + `spark-connect-client-jvm`; `SparkSession.builder().remote("sc://localhost").build()`; REPL `spark-connect-repl`
  (`--host --port --token`). UDFs/lambdas need class files uploaded: `spark.registerClassFinder(new REPLClassDirMonitor(dir))`, jars via `spark.addArtifact(path)`.

### What's (not) supported in 3.5
- Python: most DataFrame/Column/functions/Catalog/Reader/Writer/Streaming APIs; "Supports Spark Connect" label in API docs (`versionchanged:: 3.4.0/3.5.0`).
- **Not supported**: RDD API and SparkContext. `python/pyspark/sql/connect/dataframe.py::__getattr__` raises `PySparkNotImplementedError(NOT_IMPLEMENTED)` for
  `rdd, toJSON, foreach, foreachPartition, checkpoint, localCheckpoint`; JVM handles `_jseq,_jdf,_jmap,_jcols` raise `JVM_ATTRIBUTE_NOT_SUPPORTED`.
  `connect/session.py`: `newSession`, `sparkContext` → NOT_IMPLEMENTED; `_jsc,_jconf,_jvm,_jsparkSession` → JVM_ATTRIBUTE_NOT_SUPPORTED; `builder.enableHiveSupport` → NOT_IMPLEMENTED.
  Consequently no `sc.show_profiles`, no accumulators/broadcast via sc, no `spark.sparkContext.setJobGroup` (use tags + interrupt).
- 3.5 additions on Connect: Structured Streaming in Python (DataStreamReader/Writer, StreamingQuery, StreamingQueryManager) incl. `foreachBatch` and
  `StreamingQueryListener` (both run as Python processes **on the server/driver side**: `python/pyspark/sql/connect/streaming/worker/foreach_batch_worker.py`,
  `listener_worker.py`; foreachBatch worker creates a nested Connect session via `SPARK_CONNECT_LOCAL_URL`), `applyInPandasWithState`, UDTFs, Arrow UDFs,
  protobuf/avro functions, ML (`pyspark.ml.connect`), TorchDistributor, pandas API on Spark (Connect code paths in `pyspark/pandas/utils.py`, `internal.py`;
  tests `python/pyspark/pandas/tests/connect/`), artifacts, interrupt/tags, reattach.
- Scala client (3.5): "supports most Scala APIs including Dataset, functions, Column, Catalog, KeyValueGroupedDataset", UDFs, majority of streaming API (incl. listeners).
- Artifacts: `spark.addArtifacts(*paths, pyfile=..., archive=..., file=...)` (jars default; pyfile = .py/.egg/.zip added to Python path; archive unpacked on executors);
  local files only; server `SparkConnectArtifactManager` isolates per session. Local-relation caching for big `createDataFrame` uploads uses artifact cache.
- Interrupt: `spark.interruptAll()`, `interruptTag(tag)` (tags set via `spark.addTag`), `interruptOperation(opId)`; return list of interrupted op ids.

## 10. pandas API on Spark (`python/pyspark/pandas/`, docs `python/docs/source/user_guide/pandas_on_spark/`)
- Import `import pyspark.pandas as ps`. Requires pandas, pyarrow, numpy (<2). Tested with pandas ≤2.0.3 in 3.5 CI; 3.4 aligned API with pandas 2.0
  (removed/deprecated APIs; migration guide). Many deprecated APIs warn "will be removed in 4.0.0" (`iteritems`, `mad`, `col_space`, `na_sentinel`, `Index.asi8`, ...).
- Options (`python/pyspark/pandas/config.py`; `ps.set_option/get_option/option_context/reset_option`):
  - `display.max_rows` = 1000; `compute.max_rows` = 1000 (limit for "shortcut" to local pandas when computing, None = no limit);
  - `compute.shortcut_limit` = 1000 (rows taken to infer schema / small-data shortcut);
  - `compute.ops_on_diff_frames` = False (ops between different DataFrames need a join — enable explicitly);
  - `compute.default_index_type` = "distributed-sequence"; `compute.default_index_cache` = "MEMORY_AND_DISK_SER" (storage level for distributed-sequence index cache);
  - `compute.ordered_head` = False (head without natural order); `compute.eager_check` = True; `compute.isin_limit` = 80;
  - `plotting.max_rows` = 1000; `plotting.sample_ratio` = None; `plotting.backend` = "plotly".
- Default index types (options.rst):
  - `sequence`: Window without partition → all data in one partition; avoid for large data.
  - `distributed-sequence` (default): global sequential via group-by/group-map in distributed manner (cached per default_index_cache).
  - `distributed`: `monotonically_increasing_id`, non-deterministic & non-consecutive, cheapest; don't combine with ops_on_diff_frames.
- Best practices (best_practices.rst): set an explicit index / use distributed index; check `DataFrame.spark.explain()`; `DataFrame.spark.checkpoint()` /
  `local_checkpoint()` to cut long lineage; avoid shuffles (`sort_values`); avoid single-partition ops (e.g. `DataFrame.rank` uses unpartitioned Window);
  avoid reserved column names `__x__`; no duplicate column names; case-sensitive column names disallowed by default; use type hints in `apply`/`transform_batch` to skip schema inference.
- Differences from pandas: lazy & distributed; row order not guaranteed without explicit sort; `to_pandas()` collects to driver; schema inference samples
  `compute.shortcut_limit` rows (3.4: if shortcut_limit=0 for groupby.apply, samples 2 rows); `transform` (same length) vs `apply`; `pandas_on_spark.transform_batch`
  (same length, same DataFrame → no shuffle for cross ops) vs `apply_batch`.
- No official Structured Streaming support (FAQ) — workaround: use pandas-on-Spark inside `foreachBatch`.
- Conversions: `psdf.to_spark(index_col=...)`, `sdf.pandas_api(index_col=...)`, `ps.from_pandas`, `psdf.to_pandas()`; `ps.sql("SELECT ... {psdf}", psdf=psdf)`
  (string formatter since 3.3; legacy `PYSPARK_PANDAS_SQL_LEGACY=1`).

## 11. Structured Streaming (docs/structured-streaming-programming-guide.md, docs/ss-migration-guide.md)
### Engines & triggers
- Micro-batch engine (`MicroBatchExecution`) default; Continuous processing (`ContinuousExecution`) experimental since 2.3: ~ms latency, at-least-once,
  only map-like ops (select/map/flatMap/mapPartitions/where/filter), all SQL functions except aggregates and `current_timestamp()/current_date()`;
  sources Kafka (all options) & rate (only `numPartitions`, `rowsPerSecond`); sinks Kafka, memory, console. Needs as many cores as source partitions;
  no automatic task retries — failure stops query, restart from checkpoint.
- Triggers (Python `DataStreamWriter.trigger(processingTime=|once=|continuous=|availableNow=)`; Scala `Trigger.ProcessingTime/Once/AvailableNow/Continuous`):
  - unspecified = micro-batch ASAP (== `processingTime='0 seconds'`).
  - ProcessingTime: missed interval → next batch starts immediately; no data → no batch (except no-data batches for stateful cleanup).
  - **Once: deprecated since 3.4** (SPARK-39805) → use **AvailableNow** (3.3+): processes all data available at start in possibly multiple batches respecting
    rate limits (maxFilesPerTrigger/maxOffsetsPerTrigger), processes uncommitted batches first, advances watermark per batch and runs a final no-data batch.
    Python `trigger(once=True)` emits no deprecation warning in 3.5 code.
  - Continuous(interval) = checkpoint interval.
- `spark.sql.streaming.noDataMicroBatches.enabled` = true (2.4.1): runs batches without data to advance watermark/evict state & emit outer-join/append results.

### Sources
- File (text, csv, json, orc, parquet; also via format): options `maxFilesPerTrigger` (no max), `latestFirst` (false), `fileNameOnly` (false), `maxFileAge`
  (ignored if latestFirst+maxFilesPerTrigger), `cleanSource` = off|archive|delete (+ `sourceArchiveDir`; `spark.sql.streaming.fileSource.cleaner.numThreads` = 1);
  glob paths OK but not multiple comma-separated paths. Schema required unless `spark.sql.streaming.schemaInference` = false (2.0.0) is set true.
  Since 3.0 file stream source schema forced nullable (`spark.sql.streaming.fileSource.schema.forceNullable` = true). `modifiedBefore/After` NOT supported in streaming.
  File source log: `spark.sql.streaming.fileSource.log.compactInterval` = 10, `.cleanupDelay` = 10 min, `.deletion` = true.
- Kafka (0.10.0+ brokers; new AdminClient offset fetching needs 0.11.0+), Socket (testing; not fault tolerant), Rate (`rowsPerSecond` 1, `rampUpTime` 0s,
  `numPartitions`), Rate per micro-batch `rate-micro-batch` (`rowsPerBatch`, `numPartitions`, `startTimestamp` 0, `advanceMillisPerBatch` 1000), Table (`spark.readStream.table`).

### Sinks & output modes
- Output modes: Append (default; only rows never changing), Complete (aggregations only; whole result each trigger), Update (2.1.1+; changed rows).
- Sink matrix: File (Append only; exactly-once via `_spark_metadata` manifest log; `retention` option for TTL of log entries; partitionBy supported);
  Kafka (Append/Update/Complete; at-least-once); Foreach (all modes; at-least-once); ForeachBatch (all modes; depends on impl);
  Console (`numRows` 20, `truncate` true; not FT); Memory (Append/Complete; table name = queryName; not FT); `toTable` (3.1+).
- File sink log: `spark.sql.streaming.fileSink.log.compactInterval` = 10, `.cleanupDelay` = 10 min, `.deletion` = true;
  `spark.sql.streaming.fileStreamSink.ignoreMetadata` = false (3.2.0).
- `foreachBatch(func(df, epoch_id))` (2.4+; Python too): reuse batch writers, write to multiple sinks (cache df), dedupe with batchId for idempotency; default at-least-once.
  `foreach(writer)` with `open(partition_id, epoch_id)/process(row)/close(error)`.

### Watermarks, windows, joins
- `withWatermark(col, delay)`: guarantees data less late than delay is NOT dropped; later data may or may not be dropped.
  State cleanup conditions for aggregation: Append/Update mode, aggregation on event-time column or `window` of it, watermark on the same column, defined before agg.
- Windows: tumbling `window(col, "10 min")`, sliding `window(col, "10 min", "5 min")`, session `session_window(col, gap)` (3.2; dynamic gap expression allowed;
  `spark.sql.streaming.sessionWindow.merge.sessions.in.local.partition` = false, `sessionWindow.stateFormatVersion` = 1). `window_time(window)` (3.4) gives
  event time of a window for chained window aggregations (or pass window column to `window()`).
- Multiple watermarks: global watermark = min of inputs by default; `spark.sql.streaming.multipleWatermarkPolicy` = "min" | "max" (2.4.0); must not change across restarts.
- Join support (stream-static): inner, left-outer (stream on left), left-semi supported, not stateful; right/full outer not supported with stream on left.
  Stream-stream: inner (watermarks+time constraints optional, for cleanup); left/right outer (watermark on the other side + time-range condition required);
  **full outer** and **left semi** conditionally supported: full outer needs watermark on one side + time constraints; left semi needs watermark on right + time constraints. Joins only in Append mode;
  no mapGroupsWithState/flatMapGroupsWithState before/after joins. Outer NULL results delayed until watermark passes; with no new data they may be delayed further.
  `spark.sql.streaming.join.stateFormatVersion` = 2 (3.0.0; Spark 3.0 changed outer-join state schema — 2.x checkpoints with outer joins fail).
  `spark.sql.streaming.stateStore.skipNullsForStreamStreamJoins.enabled` = false (3.3.0).

### Multiple stateful operators (3.4+ semantics)
- `spark.sql.streaming.statefulOperator.allowMultiple` = true (3.4.0, internal): allows chained stateful operators in **Append** mode
  (e.g. window agg → window agg, stream-stream join → agg, agg → join). Behaviour change (conf doc): late records are detected/filtered against the
  watermark of the **previous** micro-batch instead of the current one; per-operator watermarks propagated by
  `sql/core/.../execution/streaming/WatermarkPropagator.scala`. Set false → legacy late-record filtering and only ONE stateful operator allowed.
- Checker `UnsupportedOperationChecker` (`sql/catalyst/.../analysis/UnsupportedOperationChecker.scala`): an operator cannot be followed by another stateful op if it is
  (a) flatMapGroupsWithState / applyInPandasWithState with **EventTimeTimeout**, or (b) a streaming Aggregate/Distinct in non-Append mode.
  Stateful ops counted: streaming Aggregate, Distinct, stream-stream Join, (FlatMap)GroupsWithState, FlatMapGroupsInPandasWithState, Deduplicate with event-time key,
  DeduplicateWithinWatermark. Guide still says chaining unsupported in Update/Complete; workaround split into multiple queries.
- `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` = true (3.1.0): throws AnalysisException for possible late-row correctness issues (pre-3.1 only warned).
- `spark.sql.streaming.statefulOperator.useStrictDistribution` = true (3.3.0): since 3.3 all stateful ops require hash partitioning on exact grouping keys (SPARK-38204);
  old checkpoints keep old behaviour.

### Deduplication
- `dropDuplicates(cols)`: without watermark keeps all keys forever; with event-time column in keys + watermark → state evicted.
- **`dropDuplicatesWithinWatermark(subset)` (3.5.0)**: requires watermark; dedups events whose event times are within the watermark delay even if event time
  differs between duplicates (event time NOT part of key); state kept until (event time + delay) passes watermark. Batch DataFrames → error
  "dropDuplicatesWithinWatermark is not supported with batch DataFrames/DataSets". Set delay > max timestamp difference between duplicates. Logical node `DeduplicateWithinWatermark`.

### Arbitrary stateful processing
- Scala/Java `mapGroupsWithState` / `flatMapGroupsWithState(outputMode, timeout)` with `GroupState` (timeouts `NoTimeout`, `ProcessingTimeTimeout`, `EventTimeTimeout`);
  `spark.sql.streaming.flatMapGroupsWithState.stateFormatVersion` = 2 (2.4.0). Initial state support (3.2+).
- Python `applyInPandasWithState` (3.4) — see §3. Output mode must be consistent with function semantics (Spark can't enforce).
- (`transformWithState` is 4.0 — not in 3.5.)

### State store (`sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/state/`)
- Provider `spark.sql.streaming.stateStore.providerClass` = `org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider` (2.3.0).
  Alternative: `org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider` (3.2+). Provider must not change across restarts.
- HDFS-backed: in-JVM-memory versioned maps + delta/snapshot files in checkpoint; GC pressure with millions of keys. Metrics `loadedMapCacheHitCount/MissCount`.
  `spark.sql.streaming.maxBatchesToRetainInMemory` = 2; `spark.sql.streaming.stateStore.minDeltasForSnapshot` = 10.
- Common: `spark.sql.streaming.minBatchesToRetain` = 100; `spark.sql.streaming.stateStore.maintenanceInterval` = 60 s;
  `spark.sql.streaming.stateStore.compression.codec` = lz4 (3.1.0; lz4/lzf/snappy/zstd); `stateStore.stateSchemaCheck` = true (3.1.0);
  `stateStore.formatValidation.enabled` = true; `aggregation.stateFormatVersion` = 2.
- RocksDB confs (prefix `spark.sql.streaming.stateStore.rocksdb.`; source `RocksDBConf` in `RocksDB.scala`): `compactOnCommit` false; **`changelogCheckpointing.enabled` false**;
  `blockSizeKB` 4; `blockCacheSizeMB` 8; `lockAcquireTimeoutMs` **120000 in source** (docs table says 60000 — doc is stale); `maxOpenFiles` -1; `resetStatsOnLoad` true;
  `trackTotalNumberOfRows` true (extra lookups on writes — disable for perf, then numTotalStateRows=0); `formatVersion` 5 (stored in checkpoint);
  `writeBufferSizeMB` -1; `maxWriteBufferNumber` -1; `boundedMemoryUsage` false; `maxMemoryUsageMB` 500 (per executor/node, all instances);
  `writeBufferCacheRatio` 0.5; `highPriorityPoolRatio` 0.1. RocksDB JNI (`rocksdbjni`).
- **Changelog checkpointing (3.5)**: instead of uploading SST snapshots each commit, uploads state change logs (`StateStoreChangelog.scala`); snapshots made
  periodically in background (maintenance) for recovery/trimming. Backward compatible both directions — can toggle on restart of an existing query.
- State store locality: providers prefer the same executor (RDD preferred locations); raising `spark.locality.wait` reduces state reloads.
- `spark.sql.shuffle.partitions` is fixed by the checkpoint for stateful queries (state partitioned by key hash); use `coalesce` to reduce tasks.

### Checkpointing, recovery & compatibility
- Checkpoint dir: offsets/, commits/, metadata, sources/, state/ (+ `_spark_metadata` for file sink). `spark.sql.streaming.checkpointLocation` default root (optional);
  temp checkpoints deleted only if `spark.sql.streaming.forceDeleteTempCheckpointLocation` = false set true. `spark.sql.streaming.asyncLogPurge.enabled` = true (3.4.0).
  `spark.sql.streaming.checkpointFileManagerClass` customizable (e.g. for S3 rename semantics).
- `spark.sql.streaming.stopActiveRunOnRestart` = true (3.0.0); `spark.sql.streaming.stopTimeout` = 0 (wait forever for stream thread).
- Allowed changes between restarts (guide "Recovery Semantics after Changes"): add/remove rate limits OK; changing subscribed topics/files not allowed;
  file sink → Kafka OK, Kafka → file not; changing file sink path not allowed; Kafka topic change OK; filters/projections mostly OK;
  **any change to stateful operations' schema/keys/aggregates/join type/state schema/timeout type is NOT allowed** (encode state as bytes e.g. Avro to evolve).
- Async progress tracking (3.4+): writer options `asyncProgressTrackingEnabled` = false, `asyncProgressTrackingCheckpointIntervalMs` = 1000; only stateless queries with
  Kafka sink; not exactly-once; to switch off re-enable with interval 0 and run a batch first (else "batch x doesn't exist").

### Monitoring
- `query.lastProgress`, `recentProgress` (`spark.sql.streaming.numRecentProgressUpdates` = 100), `status`, `explain()`, `exception()`, `awaitTermination`,
  `spark.streams.active/awaitAnyTermination/resetTerminated`.
- `StreamingQueryListener` (Scala; Python since **3.4.0** `python/pyspark/sql/streaming/listener.py`): `onQueryStarted`, `onQueryProgress`, **`onQueryIdle` (3.5.0, `QueryIdleEvent`)**,
  `onQueryTerminated` (`errorClassOnException` 3.5.0). Register `spark.streams.addListener(l)`. Python listener in classic mode is bridged via Py4J (`JStreamingQueryListener`);
  on Connect the listener is pickled and runs server-side (`listener_worker.py`).
  Progress classes: `StreamingQueryProgress`, `StateOperatorProgress`, `SourceProgress`, `SinkProgress` (Python 3.4.0).
- Dropwizard metrics: `spark.sql.streaming.metricsEnabled` = false. Idle progress events every `spark.sql.streaming.noDataProgressEventInterval` = 10000 ms.
- `observe(name, *exprs)` / `Observation` for custom metrics in progress.

### Kafka integration (docs/structured-streaming-kafka-integration.md; `connector/kafka-0-10-sql`)
- Artifact `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.x` (not bundled; `--packages`). Kafka client 3.4.1. Headers need client ≥0.11.
- Source schema: key binary, value binary, topic, partition int, offset long, timestamp, timestampType int, headers (with `includeHeaders`=false).
- Exactly one of `assign` (JSON), `subscribe` (comma list), `subscribePattern` (regex); `kafka.bootstrap.servers` required.
- Offsets: `startingOffsets` latest(stream)/earliest(batch) or JSON (-2 earliest, -1 latest); `endingOffsets` (batch) latest; timestamp variants
  `startingTimestamp` > `startingOffsetsByTimestamp` > `startingOffsets` precedence; `endingTimestamp`, `endingOffsetsByTimestamp`;
  `startingOffsetsByTimestampStrategy` = error|latest. startingOffsets only apply to a new query (restarts resume from checkpoint).
- Rate: `maxOffsetsPerTrigger` (none), `minOffsetsPerTrigger` (none) with `maxTriggerDelay` 15m; `minPartitions` splits large Kafka partitions.
- Reliability: `failOnDataLoss` = true; `kafkaConsumer.pollTimeoutMs` 120000; `fetchOffset.numRetries` 3; `fetchOffset.retryIntervalMs` 10.
- Group id: auto-generated unique per query with `groupIdPrefix` = spark-kafka-source; `kafka.group.id` forces one (use with care).
- Not settable: `group.id`, `auto.offset.reset`, key/value (de)serializers (always ByteArray), `enable.auto.commit` (Spark never commits offsets to Kafka), `interceptor.classes`.
- Offset fetching: `spark.sql.streaming.kafka.useDeprecatedOffsetFetching` = **false since 3.4** → AdminClient on driver (needs only Topic Describe ACL; group-based auth no longer applies on driver).
- Consumer pool (Apache Commons Pool): `spark.kafka.consumer.cache.capacity` 64, `.timeout` 5m, `.evictorThreadRunInterval` 1m, `.jmx.enable` false;
  `spark.kafka.consumer.fetchedData.cache.timeout` 5m; producer `spark.kafka.producer.cache.timeout` 10m.
- Sink: value required (string/binary), key optional, topic column or `topic` option, optional partition & headers; at-least-once (duplicates possible on retry).
- Security: delegation tokens `spark.kafka.clusters.${cluster}.auth.bootstrap.servers`, `.target.bootstrap.servers.regex` (.*), `.security.protocol` (SASL_SSL),
  `.sasl.token.mechanism` (SCRAM-SHA-512), ssl truststore/keystore settings; or JAAS.

### DStreams
- `docs/streaming-programming-guide.md`: "Spark Streaming is the previous generation ... no longer updates ... legacy project". PySpark `StreamingContext`
  (`python/pyspark/streaming/context.py`) marked `.. deprecated:: Spark 3.4.0` and warns "DStream is deprecated as of Spark 3.4.0. Migrate to Structured Streaming."
  Kafka 0.10 DStream & Kinesis connectors still shipped in 3.5.

## 12. Data sources (docs/sql-data-sources-*.md, SQLConf)
### General
- Default format `spark.sql.sources.default` = parquet. `spark.sql.sources.useV1SourceList` = "avro,csv,json,kafka,orc,parquet,text" (these use DSv1 file sources by default).
- `spark.sql.sources.partitionOverwriteMode` = STATIC (DYNAMIC overwrites only touched partitions; option `partitionOverwriteMode`).
- `spark.sql.files.maxPartitionBytes` = 128MB; `spark.sql.files.openCostInBytes` 4MB; `spark.sql.files.minPartitionNum` (3.1, opt); **`spark.sql.files.maxPartitionNum` (3.5.0, opt)**;
  `spark.sql.files.maxRecordsPerFile` = 0 (unlimited); `spark.sql.maxConcurrentOutputFileWriters` = 0 (3.2.0).
- Generic file options (parquet, orc, avro, json, csv, text; docs/sql-data-sources-generic-options.md):
  - `ignoreCorruptFiles` / `spark.sql.files.ignoreCorruptFiles` = false; `ignoreMissingFiles` / `spark.sql.files.ignoreMissingFiles` = false (files deleted after DataFrame built).
  - `pathGlobFilter` (Hadoop `GlobFilter` on file names; keeps partition discovery).
  - `recursiveFileLookup` = false (disables partition inference; error if partitionSpec given).
  - `modifiedBefore` / `modifiedAfter` = `YYYY-MM-DDTHH:mm:ss`, interpreted in `spark.sql.session.timeZone` unless `timeZone` option; batch only (not streaming).
- Metadata columns: `_metadata` struct (file_path, file_name, file_size, file_block_start, file_block_length, file_modification_time) on file sources (3.3+).
- Corrupt records (CSV/JSON): `mode` = PERMISSIVE (default; malformed string into `columnNameOfCorruptRecord`, needs a string field in user schema to keep it,
  other fields null) | DROPMALFORMED (unsupported in from_csv/from_json functions) | FAILFAST. `spark.sql.columnNameOfCorruptRecord` = `_corrupt_record`.
  Since 2.3, queries referencing only the corrupt-record column on raw JSON/CSV are disallowed → cache or save first.
  CSV column pruning (`spark.sql.csv.parser.columnPruning.enabled` = true) means corrupt detection depends on selected columns.
  `spark.sql.json.enablePartialResults` = true (3.4.0) keeps parsed fields on partial failures.

### Parquet (docs/sql-data-sources-parquet.md)
- Options: `mergeSchema` (default `spark.sql.parquet.mergeSchema` = false — off since 1.5, expensive), `datetimeRebaseMode`, `int96RebaseMode`, `compression` (snappy;
  none, uncompressed, snappy, gzip, lzo, brotli, lz4, zstd; precedence `compression` > `parquet.compression` > `spark.sql.parquet.compression.codec`).
- Confs: `binaryAsString` false; `int96AsTimestamp` true; `int96TimestampConversion` false (Impala-written INT96 adjust); `outputTimestampType` = INT96
  (alternatives TIMESTAMP_MICROS, TIMESTAMP_MILLIS); `filterPushdown` true (+ date/timestamp/decimal/stringPredicate (3.4)); `pushdown.inFilterThreshold` 10;
  `aggregatePushdown` false (3.3; MIN/MAX/COUNT); `writeLegacyFormat` false (true → Hive/Impala-compatible decimals as FLBA); `enableVectorizedReader` true;
  `enableNestedColumnVectorizedReader` true (3.3); `recordLevelFilter.enabled` false; `columnarReaderBatchSize` 4096; `fieldId.write.enabled` true,
  `fieldId.read.enabled` false, `fieldId.read.ignoreMissing` false (3.3); `inferTimestampNTZ.enabled` true (3.4: isAdjustedToUTC=false → TIMESTAMP_NTZ);
  `respectSummaryFiles` false; `spark.sql.legacy.parquet.nanosAsLong` false (3.2.4).
- Calendar rebase (Julian hybrid ↔ Proleptic Gregorian): `spark.sql.parquet.datetimeRebaseModeInRead/InWrite` (DATE, TIMESTAMP_MILLIS/MICROS) and
  `spark.sql.parquet.int96RebaseModeInRead/InWrite` — all default **EXCEPTION**; values EXCEPTION | CORRECTED | LEGACY. Read confs only apply if writer info
  (Spark/Hive version metadata) is unknown. Old names `spark.sql.legacy.parquet.*RebaseMode*` accepted via `withAlternative`. Avro: `spark.sql.avro.datetimeRebaseModeInRead/InWrite` = EXCEPTION.
- Hive metastore Parquet tables: `spark.sql.hive.convertMetastoreParquet` = true → native reader; schema reconciliation (case-insensitive, Parquet nullability);
  metadata cached → `REFRESH TABLE` / `spark.catalog.refreshTable` after external changes. `spark.sql.hive.convertMetastoreParquet.mergeSchema` = false.
- Columnar encryption (Parquet modular encryption, envelope DEK/MEK, KMS client class e.g. mock `InMemoryKMS`) supported via Hadoop properties.

### ORC (docs/sql-data-sources-orc.md)
- `spark.sql.orc.impl` = native (vs hive); `enableVectorizedReader` true; `columnarReaderBatchSize` 4096; `columnarWriterBatchSize` 1024 (3.4); nested vectorized true (3.2);
  `filterPushdown` true; `aggregatePushdown` false (3.3); `mergeSchema` false (3.0); `spark.sql.orc.compression.codec` = snappy (none, snappy, zlib, lzo, zstd, lz4);
  `spark.sql.hive.convertMetastoreOrc` = true. ORC supports bloom filters (`orc.bloom.filter.columns`), dictionary options, columnar encryption (`orc.key.provider` etc.). ORC 1.9.x bundled.

### CSV (docs/sql-data-sources-csv.md) — key options (read/write)
- `sep` "," (multi-char allowed), `encoding` UTF-8, `quote` `"`, `escape` `\`, `charToEscapeQuoteEscaping`, `quoteAll` false, `escapeQuotes` true, `comment` (off),
  `header` false, `inferSchema` false (extra pass), `preferDate` true, `enforceSchema` true (false → validate header vs schema), `samplingRatio` 1.0,
  `ignoreLeading/TrailingWhiteSpace` (false read / true write), `nullValue` "", `emptyValue`, `nanValue` NaN, `positiveInf` Inf, `negativeInf` -Inf,
  `dateFormat` yyyy-MM-dd, `timestampFormat` `yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]`, `timestampNTZFormat`, `enableDateTimeParsingFallback`, `maxColumns` 20480,
  `maxCharsPerColumn` -1, `mode`, `columnNameOfCorruptRecord`, `multiLine` false, `locale` en-US, `lineSep` (max 1 char), `unescapedQuoteHandling` STOP_AT_DELIMITER,
  `compression` (none, bzip2, gzip, lz4, snappy, deflate). `spark.sql.csv.filterPushdown.enabled` = true.

### JSON (docs/sql-data-sources-json.md)
- Default JSON Lines; `multiLine` false for whole-file JSON. Options: `primitivesAsString` false, `prefersDecimal` false, `allowComments` false,
  `allowUnquotedFieldNames` false, `allowSingleQuotes` true, `allowNumericLeadingZeros` false, `allowBackslashEscapingAnyCharacter` false,
  `allowUnquotedControlChars` false, `allowNonNumericNumbers` true, `mode`, `columnNameOfCorruptRecord`, `dateFormat`, `timestampFormat`, `timestampNTZFormat`,
  `encoding` (auto-detect with multiLine), `lineSep`, `samplingRatio` 1.0, `dropFieldIfAllNull` false, `locale`, `compression`,
  `ignoreNullFields` (= `spark.sql.jsonGenerator.ignoreNullFields` = true). `spark.sql.json.filterPushdown.enabled` = true.

### Text / binaryFile
- Text: single `value` string column; `wholetext` false, `lineSep`, `compression`.
- binaryFile (3.0+): columns `path`, `modificationTime`, `length`, `content` (+ partition cols); read-only (no write); use `pathGlobFilter` e.g. `*.png`;
  `spark.sql.sources.binaryFile.maxLength` (3.0.0) caps file size read.

### Avro (docs/sql-data-sources-avro.md; external module `connector/avro`, `org.apache.spark:spark-avro_2.12`)
- Not bundled: `--packages org.apache.spark:spark-avro_2.12:3.5.x`. `format("avro")`; `com.databricks.spark.avro` mapped to built-in when
  `spark.sql.legacy.replaceDatabricksSparkAvro.enabled` = true.
- Functions `from_avro(col, jsonFormatSchema, options)` / `to_avro(col[, jsonFormatSchema])` (`pyspark.sql.avro.functions`, Python since 3.0; Connect 3.5).
- Options: `avroSchema`, `recordName` topLevelRecord, `recordNamespace` "", `ignoreExtension` true (deprecated in favour of pathGlobFilter), `compression` snappy
  (uncompressed, snappy, deflate, bzip2, xz, zstandard), `mode` FAILFAST|PERMISSIVE (from_avro), `datetimeRebaseMode`, `positionalFieldMatching` false (3.2),
  **`enableStableIdentifiersForUnionType` false (3.5.0)**. Confs `spark.sql.avro.compression.codec` snappy, `spark.sql.avro.deflate.level` -1, `spark.sql.avro.filterPushdown.enabled` true.
- 3.5 migration: reading Interval as Date/Timestamp or Decimal with lower precision → AnalysisException; legacy `spark.sql.legacy.avro.allowIncompatibleSchema` = false (added 3.5.1).
- Type mapping: union of null+T → nullable T; other unions → struct member0..N (or stable names with the 3.5 option); logical date/timestamp-millis/micros/decimal supported.

### Protobuf (3.4+; docs/sql-data-sources-protobuf.md, `connector/protobuf`, `org.apache.spark:spark-protobuf_2.12`)
- External module (`--packages`). Functions only (no file format): `from_protobuf(col, messageName, descFilePath=None, options=None, binaryDescriptorSet=None)`,
  `to_protobuf(...)` (`python/pyspark/sql/protobuf/functions.py`; 3.4.0; **3.5.0 added `binaryDescriptorSet` + Connect support**).
- Schema from descriptor file (`protoc --descriptor_set_out`) or Java class name (protobuf classes must be **shaded** `com.google.protobuf.*`).
- `recursive.fields.max.depth`: default -1 (recursive fields not permitted → error); 0 drops recursive fields; 1..10 recursion levels; >10 not allowed.
- Typical use: decode Kafka `value` column.

### JDBC (docs/sql-data-sources-jdbc.md; `sql/core/.../execution/datasources/jdbc/JDBCOptions.scala`)
- Options: `url`, `dbtable` (anything valid in FROM) XOR `query` (parenthesized subquery; cannot combine with `partitionColumn`), `prepareQuery` (prefix, e.g. CTE/temp table for MSSQL),
  `driver`, `partitionColumn` + `lowerBound` + `upperBound` + `numPartitions` (all-or-none; numeric/date/timestamp column; bounds only set stride, NOT filter),
  `numPartitions` (also max concurrent connections for write → coalesce), `queryTimeout` 0, `fetchsize` 0 (driver default; Oracle default 10!), `batchsize` 1000,
  `isolationLevel` READ_UNCOMMITTED, `sessionInitStatement`, `truncate` false (overwrite truncates instead of drop/recreate), `cascadeTruncate`,
  `createTableOptions`, `createTableColumnTypes`, `customSchema`, `pushDownPredicate` true, `pushDownAggregate` true, `pushDownLimit` true, `pushDownOffset` true,
  `pushDownTableSample` true, `keytab`, `principal`, `refreshKrb5Config` false, `connectionProvider`, `preferTimestampNTZ` false.
- **3.5 change**: DS V2 JDBC pushdowns (`pushDownAggregate`, `pushDownLimit`, `pushDownOffset`, `pushDownTableSample`) default **true** (were false);
  restore via e.g. `spark.sql.catalog.<name>.pushDownAggregate=false`. These apply to the V2 path — `JDBCTableCatalog`
  (`sql/core/.../datasources/v2/jdbc/JDBCTableCatalog.scala`, `spark.sql.catalog.pg=org.apache.spark.sql.execution.datasources.v2.jdbc.JDBCTableCatalog`);
  `format("jdbc")` uses V1 `JdbcRelationProvider` (predicate pushdown + column pruning).
- Built-in dialects `sql/core/src/main/scala/org/apache/spark/sql/jdbc/`: DB2, Derby, H2, MsSqlServer, MySQL, Oracle, Postgres, Teradata (+ `AggregatedDialect`);
  custom via `JdbcDialects.registerDialect`. Kerberos connection providers for db2, mariadb, mssql, oracle, postgres via `JdbcConnectionProvider`.

### Hive tables (docs/sql-data-sources-hive-tables.md, `sql/hive/.../HiveUtils.scala`, `client/IsolatedClientLoader.scala`, `client/package.scala`)
- Built-in Hive execution 2.3.9. `spark.sql.hive.metastore.version` default **2.3.9** (= builtin); supported **0.12.0 → 2.3.9 and 3.0.0 → 3.1.3**
  (HiveVersion objects v12, v13, v14, v1_0, v1_1, v1_2, v2_0, v2_1, v2_2, v2_3 (2.3.9), v3_0 (3.0.0), v3_1 (3.1.3)).
- `spark.sql.hive.metastore.jars` = builtin | maven | path (+ `spark.sql.hive.metastore.jars.path`, 3.1.0) | classpath; builtin requires version 2.3.9.
  `spark.sql.hive.metastore.sharedPrefixes` default JDBC drivers (com.mysql.jdbc, org.postgresql, com.microsoft.sqlserver, oracle.jdbc); `barrierPrefixes`.
- `enableHiveSupport()` (classic only). Conversions to native data source default true: `convertMetastoreParquet`, `convertMetastoreOrc`,
  `convertInsertingPartitionedTable`, `convertMetastoreCtas`, `convertMetastoreInsertDir`. `spark.sql.hive.metastorePartitionPruning` true;
  `spark.sql.hive.manageFilesourcePartitions` true; `spark.sql.hive.caseSensitiveInferenceMode` NEVER_INFER; `spark.sql.hive.convertCTAS` false.
- Storage format in DDL: `CREATE TABLE t(...) USING hive OPTIONS(fileFormat 'parquet')` / `STORED AS`; options fileFormat, inputFormat/outputFormat, serde,
  fieldDelim, escapeDelim, collectionDelim, mapkeyDelim, lineDelim.

### Table formats (external projects, not in Spark repo — well-known compatibility)
- Delta Lake 3.x (delta-spark 3.0–3.2) targets Spark 3.5; Apache Iceberg ships `iceberg-spark-runtime-3.5_2.12/2.13`. Both plug in via
  `spark.sql.extensions` + `spark.sql.catalog.*` (DSv2 catalog APIs). Match Scala binary version and Spark minor version.

## 13. MLlib (docs/ml-guide.md, mllib/, python/pyspark/ml/)
- DataFrame-based `spark.ml` (`org.apache.spark.ml`, `pyspark.ml`) is the primary API. RDD-based `spark.mllib` in **maintenance mode since 2.0**
  (bug fixes only, no new features; not deprecated/removed in 3.5). "Spark ML" is an informal name for the DataFrame API.
- Linear algebra: Breeze + `dev.ludovic.netlib` (BLAS/LAPACK/ARPACK); native MKL/OpenBLAS optional (docs/ml-linalg-guide.md); warning
  "Failed to load implementation from:dev.ludovic.netlib.blas.JNIBLAS" → pure-JVM fallback. Python needs NumPy (setup extra `numpy>=1.15,<2`).
- Pipelines: `Transformer.transform`, `Estimator.fit` → `Model`, `Pipeline(stages=[...])` → `PipelineModel`; Params, `ParamGridBuilder`, `CrossValidator`,
  `TrainValidationSplit`; ML persistence `save/load` (MLWritable/MLReadable) cross-language.
- Algorithms (mllib/src/main/scala/org/apache/spark/ml/):
  - classification: LogisticRegression (binomial/multinomial), DecisionTreeClassifier, RandomForestClassifier, GBTClassifier, LinearSVC,
    MultilayerPerceptronClassifier, NaiveBayes (multinomial/bernoulli/gaussian/complement), FMClassifier, OneVsRest.
  - regression: LinearRegression, GeneralizedLinearRegression, DecisionTreeRegressor, RandomForestRegressor, GBTRegressor, AFTSurvivalRegression,
    IsotonicRegression, FMRegressor.
  - clustering: KMeans, BisectingKMeans, GaussianMixture, LDA, PowerIterationClustering. recommendation: ALS. fpm: FPGrowth, PrefixSpan.
  - feature: Binarizer, Bucketizer, QuantileDiscretizer, ChiSqSelector, UnivariateFeatureSelector, VarianceThresholdSelector, CountVectorizer, HashingTF,
    FeatureHasher, IDF, Word2Vec, Tokenizer/RegexTokenizer, StopWordsRemover, NGram, StringIndexer, IndexToString, OneHotEncoder, VectorAssembler,
    VectorIndexer, VectorSizeHint, VectorSlicer, Imputer, Interaction, PCA, PolynomialExpansion, DCT, ElementwiseProduct, Normalizer, StandardScaler,
    MinMaxScaler, MaxAbsScaler, RobustScaler, RFormula, SQLTransformer, BucketedRandomProjectionLSH, MinHashLSH.
  - stat: Correlation, ChiSquareTest, ANOVATest, FValueTest, KolmogorovSmirnovTest, Summarizer.
- `pyspark.ml.functions`: `vector_to_array` (3.0), `array_to_vector` (3.1), `predict_batch_udf` (3.4; batch inference with DL models, tensor columns).
- **TorchDistributor** (`python/pyspark/ml/torch/distributor.py`, 3.4.0; Connect support 3.5.0): `TorchDistributor(num_processes=1, local_mode=True, use_gpu=True).run(train_fn_or_script_path, *args)`;
  uses barrier execution + torchrun on executors (local_mode=False) or driver; GPU expects `spark.task.resource.gpu.amount`=1 per task; SSL check conf
  `pytorch.spark.distributor.ignoreSsl`. Supports PyTorch and PyTorch Lightning.
- **DeepspeedTorchDistributor** (3.5, `python/pyspark/ml/deepspeed/deepspeed_distributor.py`): `(numGpus=1, nnodes=1, localMode=True, useGpu=True, deepspeedConfig=None)`.
- **`pyspark.ml.connect` (3.5.0, experimental)**: Spark-Connect-compatible ML built on pandas/torch, independent of the JVM `spark.ml`: `Estimator`, `Transformer`, `Model`,
  `Evaluator` (`base.py`), `Pipeline/PipelineModel`, `classification.LogisticRegression` (torch-based distributed training via TorchDistributor),
  `feature.MaxAbsScaler/StandardScaler`, `evaluation.RegressionEvaluator/BinaryClassificationEvaluator/MulticlassClassificationEvaluator` (torcheval metrics),
  `tuning.CrossValidator`, `summarizer`. Classic `pyspark.ml` (JVM-backed) does NOT work over Connect in 3.5 (Connect ML for `pyspark.ml` is 4.0).
- MLlib migration guide (docs/ml-migration-guide.md) has no 3.x→3.5 breaking entries after 2.4→3.0.

## 14. Quick "3.5-new" checklist (Python/Streaming/Sources)
- Python UDTFs (`@udtf`, Arrow option, TABLE args); Arrow Python UDF docs; `pyspark.testing.assertDataFrameEqual/assertSchemaEqual`; ~150 new Python function wrappers;
  `spark.sql.execution.pyspark.python`; `structHandlingMode`; `useLargeVarTypes`; mapInPandas/mapInArrow `barrier`.
- Connect: Python streaming + foreachBatch + listeners, reattachable execution (ReattachExecute/ReleaseExecute), interrupt by tag/op, artifacts (addArtifacts,
  copyFromLocalToFs), Scala client broad API, `pyspark.ml.connect`, TorchDistributor on Connect, Connect UI tab.
- Streaming: `dropDuplicatesWithinWatermark`, `onQueryIdle`, RocksDB changelog checkpointing, `errorClassOnException`; (3.4: multiple stateful operators, Trigger.Once deprecated,
  Python listener, applyInPandasWithState, async progress tracking, Kafka AdminClient default).
- Sources: JDBC V2 pushdowns on by default; Avro `enableStableIdentifiersForUnionType`; Protobuf `binaryDescriptorSet`; `spark.sql.files.maxPartitionNum`.
- NOT in 3.5 (4.0 features — avoid claiming): Python Data Source API, UDTF `analyze`, `transformWithState`, `pyspark-connect` pip package, NumPy 2, Python 3.12,
  `spark.sql.pyspark.udf.profiler`, Java 21, ANSI-on-by-default, VARIANT type.

## 15. Extra detail / addenda
### Python dependency shipping (`python/docs/source/user_guide/python_packaging.rst`)
- Native: `--py-files` / `spark.submit.pyFiles` / `SparkContext.addPyFile` (.py, .zip, .egg) — no wheels, no native-code deps.
- Conda: `conda pack -f -o env.tar.gz`; `--archives env.tar.gz#environment` or `spark.archives` (YARN: `spark.yarn.dist.archives`); `PYSPARK_PYTHON=./environment/bin/python`.
- Virtualenv: `venv-pack -o venv.tar.gz` (interpreter packed as symlink → same Python must exist on nodes). PEX: `pex ... -o app.pex`, `PYSPARK_PYTHON=./app.pex` with `--files`.
- Connect equivalent: `spark.addArtifacts(path, pyfile=True | archive=True | file=True)`.

### Koalas → pandas API on Spark (`python/docs/source/migration_guide/koalas_to_pyspark.rst`)
- `import databricks.koalas as ks` → `import pyspark.pandas as ps` (merged in 3.2). `DataFrame.koalas` → `DataFrame.pandas_on_spark` (koalas accessor deprecated 3.2);
  `sdf.to_koalas()` / `sdf.to_pandas_on_spark()` (deprecated 3.3) → `sdf.pandas_api()`; `databricks.koalas.__version__` removed → `pyspark.__version__`.

### Spark Connect Python exceptions (`python/pyspark/errors/exceptions/connect.py`)
- `SparkConnectException(PySparkException)` → `SparkConnectGrpcException` → subclasses that ALSO inherit the base classes so user code is portable:
  `AnalysisException`, `ParseException`, `IllegalArgumentException`, `StreamingQueryException`, `QueryExecutionException`, `PythonException`, `ArithmeticException`,
  `UnsupportedOperationException`, `ArrayIndexOutOfBoundsException`, `DateTimeException`, `NumberFormatException`, `SparkRuntimeException`, `SparkUpgradeException`.
- Server JVM stacktrace size capped by `spark.connect.jvmStacktrace.maxSize` = 2048; shown when `spark.sql.pyspark.jvmStacktrace.enabled` is true.

### Streaming Python API surface (`python/pyspark/sql/streaming/`)
- `readwriter.py`: `DataStreamReader` (`format, schema, option(s), load, json, orc, parquet, text, csv, table`), `DataStreamWriter` (`outputMode, format, option(s),
  partitionBy, queryName, trigger, foreach, foreachBatch, start, toTable`(3.1.0)); most methods `versionchanged:: 3.5.0 Supports Spark Connect`.
- `query.py`: `StreamingQuery` (`id, runId, name, isActive, awaitTermination, processAllAvailable, status, recentProgress, lastProgress, stop, explain, exception`)
  and `StreamingQueryManager` (`active, get, awaitAnyTermination, resetTerminated, addListener, removeListener`).
- `state.py`: `GroupState` (`exists, get, getOption, update, remove, hasTimedOut, oldTimeoutTimestamp, setTimeoutDuration, setTimeoutTimestamp,
  getCurrentWatermarkMs, getCurrentProcessingTimeMs, json`), `GroupStateTimeout`.
- Static confs (`StaticSQLConf.scala`): `spark.sql.streaming.streamingQueryListeners` (2.4.0; class names auto-registered), `spark.sql.streaming.ui.enabled` = true,
  `spark.sql.streaming.ui.retainedProgressUpdates` = 100, `spark.sql.streaming.ui.retainedQueries` = 100, `spark.sql.streaming.ui.enabledCustomMetricList` (3.1.0).
- Other: `spark.sql.streaming.pollingDelay` = 10 ms; `spark.sql.streaming.unsupportedOperationCheck` = true; `spark.sql.streaming.commitProtocolClass` =
  `ManifestFileCommitProtocol`; `spark.sql.streaming.disabledV2Writers` = "", `disabledV2MicroBatchReaders` = "";
  continuous: `spark.sql.streaming.continuous.epochBacklogQueueSize` 10000, `executorQueueSize` 1024, `executorPollIntervalMs` 100.

### Additional verified pitfalls & semantics
- Kafka: data loss when offsets age out (retention) is only detected if `failOnDataLoss=true`; batches can shrink to zero rows when consumer lags beyond retention.
- File sink exactly-once relies on `_spark_metadata`; readers of the sink directory honour it (unless `spark.sql.streaming.fileStreamSink.ignoreMetadata`); writing two
  queries to same path or deleting `_spark_metadata` breaks semantics. Don't point `cleanSource` sources at a file-sink output.
- AQE (`spark.sql.adaptive.enabled` = true) is never applied to streaming plans (`InsertAdaptiveSparkPlan.supportAdaptive` excludes `isStreaming`).
- Confs persisted in the offset log and restored on restart (`OffsetSeqMetadata.relevantSQLConfs`, `.../streaming/OffsetSeq.scala`): `spark.sql.shuffle.partitions`,
  stateStore.providerClass, multipleWatermarkPolicy, flatMapGroupsWithState/aggregation/join stateFormatVersion, stateStore.compression.codec,
  stateStore.rocksdb.formatVersion, statefulOperator.useStrictDistribution, pruneFiltersCanPruneStreamingSubplan → changing them later has no effect.
- Python `foreachBatch` on classic runs in the driver Python process via the Py4J callback server (`ensure_callback_server_started`); on Connect it runs in a server-side Python worker
  (state/globals of the client are NOT shared; function is cloudpickled).
- `toPandas()` on Connect always uses Arrow (results are Arrow batches) — Arrow fallback confs are irrelevant there.
- pandas UDF timestamp results: tz-naive datetimes are treated as session-local time; nanoseconds truncated.
- Series→scalar pandas UDF over Window: arrow_pandas.rst still says "only unbounded window is supported", but the `pandas_udf` docstring
  (`python/pyspark/sql/pandas/functions.py`) demonstrates `Window.partitionBy('id').orderBy('v').rowsBetween(-1, 0)` — bounded frames work (doc is stale).

### Version-history cheat sheet (PySpark migration guide `python/docs/source/migration_guide/pyspark_upgrade.rst`)
- 3.2→3.3: min pandas 0.23.2 → 1.0.5; pandas-on-Spark `drop` defaults to index rows; DataType `repr` eval-able; `ps.sql` uses Python string formatter.
- 3.3→3.4: array type inference merges elements; namedtuple patch removed (cloudpickle); `SparkSession.sql(args=...)`; pandas-on-Spark follows pandas 2.0 (APIs removed/deprecated);
  `groupby.apply` shortcut_limit=0 samples 2 rows.
- 3.4→3.5: no PySpark-specific section in the doc (`docs/pyspark-migration-guide.md` just links to the Python migration guide). SQL-side changes listed in §12 (JDBC pushdowns, Avro schema checks).
- 3.1→3.2: TypeError instead of ValueError; simplified tracebacks; pinned thread mode default.

### MLlib data sources (docs/ml-datasource.md)
- `spark.read.format("image").option("dropInvalid", True).load(dir)` → single struct column `image`: `origin` string, `height` int, `width` int, `nChannels` int,
  `mode` int (OpenCV type), `data` binary (row-wise BGR). Decoding via Java `ImageIO`. Python helper module `pyspark.ml.image` (`ImageSchema`).
- `spark.read.format("libsvm").option("numFeatures", "780").load(path)` → `label` double, `features` vector.

### pyspark.ml module map (`python/pyspark/ml/`)
- `base, pipeline, param, util, wrapper` (JavaWrapper → JVM), `classification, regression, clustering, recommendation, fpm, feature, stat, evaluation, tuning, tree, linalg, image,
  functions, common`; DL: `torch/` (TorchDistributor), `deepspeed/`, `dl_util.py`, `model_cache.py` (predict_batch_udf model cache); `connect/` (3.5 pure-Python Connect ML).

### pandas-on-Spark extras (`python/pyspark/pandas/`)
- `psdf.spark` accessor (`spark/accessors.py`): `schema, print_schema, frame, cache, persist, unpersist, storage_level, hint, to_table, to_spark_io, explain, apply,
  transform, checkpoint, local_checkpoint, coalesce, repartition, column, data_type, nullable, analyzed`.
- `ps.read_*` (`namespace.py`): csv, json, parquet, orc, delta (needs Delta package), table, spark_io, sql/sql_table/sql_query (JDBC), excel/html/clipboard (via pandas); `ps.sql` in `sql_processor.py`; `pyspark.pandas.mlflow.load_model(...)` → `PythonModelWrapper.predict`.
- Unsupported pandas APIs live in `pyspark/pandas/missing/` (raise `PandasNotImplementedError`); `supported_api_gen.py` builds the supported-API doc page.
- Plotting default backend plotly (`plotting.backend`); matplotlib also supported (`plot/matplotlib.py`).

## 16. Key source file index (3.5.10)
- PySpark core SQL: `python/pyspark/sql/{session,dataframe,column,functions,readwriter,udf,udtf,group,window,catalog,types,observation}.py`
- Arrow/pandas glue: `python/pyspark/sql/pandas/{conversion,functions,group_ops,map_ops,serializers,typehints,types,utils}.py`; worker loop `python/pyspark/worker.py`,
  `python/pyspark/daemon.py`, `python/pyspark/worker_util.py`; eval types `python/pyspark/rdd.py::PythonEvalType`.
- JVM side Python exec: `sql/core/src/main/scala/org/apache/spark/sql/execution/python/` (e.g. `ArrowEvalPythonExec`, `BatchEvalPythonExec`, `FlatMapGroupsInPandasExec`,
  `FlatMapCoGroupsInPandasExec`, `MapInBatchExec`/`MapInPandasExec`/`PythonMapInArrowExec`, `FlatMapGroupsInPandasWithStateExec`, `BatchEvalPythonUDTFExec`, `ArrowEvalPythonUDTFExec`),
  `core/src/main/scala/org/apache/spark/api/python/PythonRunner.scala`, `PythonWorkerFactory.scala`.
- Errors: `python/pyspark/errors/{error_classes.py,exceptions/base.py,exceptions/captured.py,exceptions/connect.py}`; JVM error classes `common/utils/src/main/resources/error/error-classes.json`.
- Testing: `python/pyspark/testing/{utils,pandasutils,sqlutils,connectutils}.py`.
- Connect Python client: `python/pyspark/sql/connect/{session,dataframe,plan,expressions,functions,column,readwriter,udf,udtf,catalog,conversion}.py`,
  `client/{core,reattach,artifact}.py`, `streaming/{query,readwriter}.py`, `streaming/worker/{foreach_batch_worker,listener_worker}.py`, protos `proto/*_pb2.py`.
- Connect server/common/client: `connector/connect/{server,common,client/jvm}/`; protos `connector/connect/common/src/main/protobuf/spark/connect/*.proto`.
- Streaming engine: `sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/` (`MicroBatchExecution`, `StreamExecution`, `continuous/ContinuousExecution`,
  `OffsetSeq`, `CommitLog`, `WatermarkTracker`, `WatermarkPropagator`, `statefulOperators.scala`, `StreamingSymmetricHashJoinExec`, `FlatMapGroupsWithStateExec`,
  `state/{StateStore,HDFSBackedStateStoreProvider,RocksDBStateStoreProvider,RocksDB,RocksDBFileManager,StateStoreChangelog}.scala`);
  checker `sql/catalyst/.../analysis/UnsupportedOperationChecker.scala`.
- Kafka: `connector/kafka-0-10-sql/` (`KafkaSourceProvider`, `KafkaMicroBatchStream`, `KafkaOffsetReaderAdmin`/`KafkaOffsetReaderConsumer`, consumer pool `consumer/`).
- Sources: `sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/{parquet,orc,csv,json,text,binaryfile,jdbc,v2}/`; Avro `connector/avro/`;
  Protobuf `connector/protobuf/`; Hive `sql/hive/`.
- ML: `mllib/src/main/scala/org/apache/spark/ml/` (DataFrame API), `mllib/src/main/scala/org/apache/spark/mllib/` (RDD API, maintenance), `python/pyspark/ml/`, `python/pyspark/mllib/`.
- pandas API on Spark: `python/pyspark/pandas/` (`frame.py`, `series.py`, `groupby.py`, `internal.py` = InternalFrame index/column mapping, `config.py`, `namespace.py`).

## 17. Recipes (APIs verified in 3.5 source)
- Arrow toPandas: `spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true"); pdf = df.limit(n).toPandas()`.
- Arrow UDF: `@udf(returnType="int", useArrow=True) def f(x): ...` (or session conf `spark.sql.execution.pythonUDF.arrow.enabled=true`).
- UDTF: `@udtf(returnType="word: string, n: int") class Split: def eval(self, s): for w in s.split(): yield w, len(w)`;
  `spark.udtf.register("split_words", Split)`; `spark.sql("SELECT * FROM split_words('a bb')")`; `Split(lit("a bb")).show()`.
- Stateful Python streaming: `df.groupBy("k").applyInPandasWithState(fn, "k string, cnt long", "cnt long", "update", GroupStateTimeout.NoTimeout)`.
- Dedup within watermark: `sdf.withWatermark("ts", "10 hours").dropDuplicatesWithinWatermark(["guid"])`.
- Available-now backfill: `sdf.writeStream.trigger(availableNow=True).option("checkpointLocation", cp).toTable("t")`.
- RocksDB + changelog: `spark.sql.streaming.stateStore.providerClass=org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider`,
  `spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled=true` (set before (re)start; provider fixed per checkpoint).
- Connect: `spark = SparkSession.builder.remote("sc://host:15002/;token=XYZ").getOrCreate()`; `spark.addTag("etl"); ...; spark.interruptTag("etl")`;
  `spark.addArtifacts("deps.zip", pyfile=True)`.
- Testing: `from pyspark.testing import assertDataFrameEqual, assertSchemaEqual; assertDataFrameEqual(actual_df, expected_rows, checkRowOrder=False)`.
- Torch: `from pyspark.ml.torch.distributor import TorchDistributor; TorchDistributor(num_processes=4, local_mode=False, use_gpu=True).run(train_fn, lr)`.
- Protobuf from Kafka: `from pyspark.sql.protobuf.functions import from_protobuf; df.select(from_protobuf("value", "AppEvent", descFilePath="/x.desc").alias("e"))`.
- JDBC parallel read: `.option("partitionColumn","id").option("lowerBound",1).option("upperBound",1_000_000).option("numPartitions",16).option("fetchsize",10000)`.
