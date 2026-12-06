# Apache Spark 3.5.x Expert Notes (3.5.0 → 3.5.10)

Compiled from: spark.apache.org/releases/spark-release-3-5-{0..10}.html, spark.apache.org/news (release
dates), spark.apache.org/security.html, and JIRA REST API queries against
`issues.apache.org/jira/rest/api/2/search` (project=SPARK). Current date context for this research:
2026-11-24; the `3.5.x` line is treated as actively maintained through 3.5.10 in that timeline. Anything not
directly confirmed by a fetched page/JIRA result is explicitly marked **[unverified]**.

---

## 1. Release timeline (3.5.0 → 3.5.10)

| Version | Release date | Notes page |
|---|---|---|
| 3.5.0  | September 13, 2023 | spark-release-3-5-0.html |
| 3.5.1  | February 23, 2024  | spark-release-3-5-1.html |
| 3.5.2  | August 10, 2024    | spark-release-3-5-2.html |
| 3.5.3  | September 24, 2024 | spark-release-3-5-3.html |
| 3.5.4  | December 20, 2024  | spark-release-3-5-4.html |
| 3.5.5  | February 27, 2025  | spark-release-3-5-5.html |
| 3.5.6  | May 29, 2025       | spark-release-3-5-6.html |
| 3.5.7  | September 24, 2025 | spark-release-3-5-7.html |
| 3.5.8  | January 15, 2026   | spark-release-3-5-8.html |
| 3.5.9  | July 16, 2026      | spark-release-3-5-9.html |
| 3.5.10 | November 22, 2026  | spark-release-3-5-10.html |

Every patch-release landing page uses the same boilerplate: "Spark 3.5.N is the Nth maintenance release
containing security and correctness fixes... We strongly recommend all 3.5 users to upgrade to this stable
release." From 3.5.1 onward each page (except 3.5.9/3.5.10, which only link to the JIRA release-notes
filter) has a "Notable changes" bullet list of `[SPARK-xxxxx]` tickets and, where applicable, a
"Dependency changes" section.

### 3.5.0 — major feature release (Sept 13, 2023)
"Apache Spark 3.5.0 is the sixth release in the 3.x series" — addressed **over 1,300 JIRA tickets**.
Headline themes (from the official highlights list):

**Spark Connect**
- Scala client for Spark Connect — SPARK-42554
- Go client (initial version) — SPARK-43351
- PyTorch-based distributed ML support for Spark Connect — SPARK-42471
- Structured Streaming support for Spark Connect in Python and Scala — SPARK-42938
- Pandas API support for the Python Spark Connect client — SPARK-42497
- Refactor `sql` module into `sql` + `sql-api` to produce a minimal dependency set shareable between the
  Scala Connect client and Spark server — SPARK-44273
- Many compatibility fixes between native Spark and Connect clients; improved debuggability (async
  processing, retries, long-lived queries)

**PySpark / SQL functionality**
- IDENTIFIER clause — SPARK-43205
- Named-argument support for SQL function calls (parser) — SPARK-43922
- Arrow-optimized Python UDFs — SPARK-40307
- Python user-defined table functions (UDTFs), including Arrow-optimized UDTFs — SPARK-43798 / SPARK-43964
- SQL function support for HyperLogLog approximate aggregations / Datasketches `HllSketch` — SPARK-16484
- Migrate PySpark errors onto structured error classes — SPARK-42986
- PySpark Test Framework (SPIP) — SPARK-44042
- `DataFrame.offset` — SPARK-43213; positional parameters in `sql()` (Python: SPARK-44140, Scala/Java:
  SPARK-44066)
- Push down `LIMIT` through Python UDFs — SPARK-42115
- Codegen support for `HiveSimpleUDF`/`HiveGenericUDF` — SPARK-42052/SPARK-42051
- Set Python executable for UDF/pandas function APIs at worker runtime — SPARK-43574
- `mapInPandas`/`mapInArrow` barrier-mode execution — SPARK-42896

**Structured Streaming**
- RocksDB changelog checkpointing — SPARK-43421
- RocksDB state store provider memory-management enhancements — SPARK-43311
- Watermark propagation among operators — SPARK-42376
- `dropDuplicatesWithinWatermark` — SPARK-42931

**ML**
- DeepSpeed Distributor (simplified distributed training) — SPARK-44264
- SparkML base interfaces (Estimator/Transformer/Model/Evaluator) for Spark Connect — SPARK-43516
- MLv2 support for pandas >= 2.0 — SPARK-43783
- New PySpark ML Logistic Regression estimator on top of the distributor — SPARK-43097

**Core / misc**
- Avoid unnecessary task re-run on decommissioned executor loss once shuffle data has migrated —
  SPARK-41469
- Metadata columns `file block start`/`length` — SPARK-42423
- Subqueries with correlation through INTERSECT/EXCEPT — SPARK-36124
- Stable derived column aliases — SPARK-40822
- `aes_encrypt`/`aes_decrypt` CBC mode — SPARK-43038
- `luhn_check` UDF — SPARK-42191

**Removals / behavior changes announced in 3.5.0 (for the *next major* release)**
- Deprecation notice: Java 8/11 support will be dropped; Java 17 becomes the minimum supported Java in the
  next major release.
- Deprecation notice: Scala 2.12 support will be dropped; Scala 2.13 becomes the minimum in the next major
  release.
- Remove Python 3.7 support — SPARK-43347 (3.5.0 already requires Python 3.8+).

**Credits**: ~190 named contributors (Dongjoon Hyun, Wenchen Fan, Xinrong Meng, Hyukjin Kwon, Allison
Wang, Ruifeng Zheng, Max Gekk, Jungtaek Lim, Martin Grund, Herman van Hovell, etc. — full list on the
release page).

---

### 3.5.1 (Feb 23, 2024) — first maintenance release
Described as containing "**security and correctness fixes**." ~100 `[SPARK-xxxxx]` tickets listed under
"Notable changes." Representative/important ones (full correctness subset also in §2):
- SPARK-45227: thread-safety bug in `CoarseGrainedExecutorBackend` causing executors to randomly hang
- SPARK-45508: add `--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED` for Java 9+ (Platform/Cleaner access)
- SPARK-45616: `ParVector` usage unsafe — does not propagate ThreadLocals/SparkSession
- SPARK-45678: `BufferReleasingInputStream.available` not covered by fetch-failure handling
- SPARK-45814: `ArrowConverters.createEmptyArrowBatch` memory leak
- SPARK-46092: Parquet row-group filter creation integer overflow → incorrect results
- SPARK-46330: Spark UI load blocks for a long time when HybridStore enabled
- SPARK-46602: `CREATE VIEW IF NOT EXISTS` incorrectly throws `TABLE_OR_VIEW_ALREADY_EXISTS`
- SPARK-46609: exponential blow-up in `PartitioningPreservingUnaryExecNode`
- SPARK-46786: `MountVolumesFeatureStep` should use `ReadWriteOncePod` instead of `ReadWriteOnce` (k8s)
- SPARK-46796: RocksDB `versionID` mismatch in SST files
- SPARK-45652 / SPARK-44641-family: Storage-Partitioned Join (SPJ) empty-partition / duplicate-result bugs
- SPARK-45631: broke backward compatibility in PySpark `StreamingQueryListener` by adding `onQueryIdle`
No separate "Dependency changes" bullet section is present on the 3.5.1 page body excerpt collected, but the
page does contain a "Dependency Changes" heading (line marker only — treat granular dependency bumps as
**[unverified]** for 3.5.1 beyond what JIRA shows).

### 3.5.2 (Aug 10, 2024) — second maintenance release
Notable fixes include Python-3.11 pandas-on-Spark test fixes (SPARK-45988/45989), Parquet TimestampNTZ
inference follow-ups (SPARK-47368/47370), and a guard to "prevent Python 3.12" issue (line excerpt
`...to prevent Python 3.12` — likely a compatibility guard; exact ticket **[unverified]**, truncated in
scrape). Correctness fixes landing here include SPARK-45599 (percentile with -0.0/0.0), SPARK-47307
(invalid base64), SPARK-47473 (Postgres `infinity` timestamp conversion), SPARK-47927 (nullability after
join lost in UDF), SPARK-48019 (dictionary-encoded ColumnVectors with nulls misread), SPARK-48037
(SortShuffleWriter missing write metrics), SPARK-48105 (HDFS state-store data corruption on concurrent
unload+snapshot), SPARK-49000 (DISTINCT aggregation wrong with literals).
**Dependency changes**: SPARK-45445 Upgrade snappy → 1.1.10.5; SPARK-46335 Upgrade Maven → 3.9.6 (MNG-7913);
SPARK-47083 Upgrade commons-codec → 1.16.1; SPARK-47111 Upgrade PostgreSQL JDBC driver → 42.7.2 and docker
image → 16.2; SPARK-47182 exclude transitive `commons-io`/`commons-lang3` from `commons-compress` and
`avro-*`; SPARK-47428 Upgrade Jetty → 9.4.54.v20240208.
**Security**: CVE-2025-55039 (RPC encryption uses unauthenticated AES-CTR by default) lists "Versions
Affected: Versions prior to 3.4.4, 3.5.2 and 4.0.0" — i.e. **fixed in 3.5.2** (see §4).

### 3.5.3 (Sep 24, 2024) — third maintenance release
Shorter notable-changes list, e.g. SPARK-49176 (docs: `spark.ui.custom.executor.log.url` + K8s), SPARK-49182
(stop publishing `site/docs/{version}/api/python/_sources`), SPARK-49197 (redact `Spark Command` output in
launcher module — security-hardening/log-redaction fix). Correctness fix landing here: SPARK-46037
(`ShuffledHashJoinExec` incorrect results for Left Join build-left), SPARK-48965 (`toJSON` wrong decimal
values when type info lost in `as[Product]`).
**Dependency changes**: SPARK-45590 — Upgrade `okio` (1.15.0) to remediate **CVE-2023-3635**.

### 3.5.4 (Dec 20, 2024) — "third maintenance release" (label in the page text, numbering inconsistency on
the official site — the page literally repeats "third maintenance release" even though it's the 4th patch)
Notable items: SPARK-47702 (remove shuffle-service endpoint from locations list when RDD block removed from
a node), SPARK-48155 (`AQEPropagateEmptyRelation` for join should check remaining child is just
`BroadcastQueryStageExec`), SPARK-49261 (don't replace literals in aggregate expressions with group-by
expressions), SPARK-49501 (double-escaping of table location), SPARK-49595 (`DataFrame.unpivot`/`melt` in
Spark Connect Scala client), SPARK-49628 (`ConstantFolding` should copy stateful expression before
evaluating). Correctness fixes landing here: SPARK-49829 (stream-stream join state-store input optimization
issue), SPARK-49836 (outer query broken when subquery uses window function with time-window parameter).
**Dependency changes**: SPARK-50150 Upgrade Jetty → 9.4.56.v20240826; SPARK-50316 Upgrade ORC → 1.9.5.

### 3.5.5 (Feb 27, 2025) — fourth maintenance release
Notable items include flaky-test fixes (SPARK-45013), K8s Dockerfile `ENV` key/value format fix
(SPARK-48899), SPARK-50091 (aggregate expr in left-hand operand of IN-subquery fails), SPARK-50624 (add
`TimestampNTZType` to `ColumnarRow`/`MutableColumnarRow`), SPARK-50769 (`ClassCastException` in
`HistogramNumeric`), SPARK-50853 (close temp shuffle file writable channel — resource leak), SPARK-50870
(DataSourceV2 relations may contain unresolved cast expressions after materializing `current_timestamp()`).
**Dependency changes**: SPARK-50886 Upgrade Avro → 1.11.4.

### 3.5.6 (May 29, 2025) — sixth maintenance release (note: skips "fifth" label on the page)
Notable items: SPARK-51272 (race condition in `DAGScheduler` can fail retry of all partitions for
non-deterministic partitioning key — correctness/reliability), SPARK-51821 (possible deadlock in
`UninterruptibleThread`), SPARK-51936 (`ReplaceTableAsSelect` should overwrite the new table instead of
append — correctness), SPARK-51638 (fetching remote disk-stored RDD blocks via external shuffle service not
working), SPARK-51537 (third-party Spark ML library fails on Spark Connect), SPARK-51281 (`DataFrameWriterV2`
should respect the `path` option), SPARK-51450 (`BarrierCoordinator` thread not exiting in standalone mode),
SPARK-43221 (host-local block fetching should use block status of a block stored on disk), SPARK-51307
(`locationUri` in `CatalogStorageFormat` should be decoded).
**Dependency changes**: SPARK-52025 Upgrade ORC → 1.9.6.

### 3.5.7 (Sep 24, 2025) — seventh maintenance release
Notable items: SPARK-52721 (wrong message parameter for `CANNOT_PARSE_DATATYPE`), SPARK-52032 (ORC filter
pushdown causes incorrect results with `<=>`/`eqNullSafe`), SPARK-52240 (`VectorizedDeltaLengthByteArrayReader`
throws `ParquetDecodingException`), SPARK-52516 (memory leak with `coalesce`+`foreachPartitions`+V2
datasources), SPARK-52684 (make `CACHE TABLE` atomic on execution errors), SPARK-52737 (SHS performance
regression visiting homepage), SPARK-52776 (`ProcfsMetricsGetter` splits `comm` field containing spaces),
SPARK-52791 (inferring a UDT errors when first element is null), SPARK-52809 (don't hold reader/iterator
refs for all partitions in task-completion listeners — memory), SPARK-53054 (Scala Spark Connect
`DataFrameReader` doesn't use correct default format), SPARK-53094 (cube-related data-quality problem),
SPARK-53155 (global lower aggregation incorrectly removed), SPARK-53435 (race condition in
`CachedRDDBuilder`), SPARK-53560 (crash-looping retrying uncommitted batch in Kafka source with
`AvailableNow` trigger), SPARK-53581 (thread-safety issue for `mapTaskIds.add()` in
`IndexShuffleBlockResolver`), SPARK-46941 (can't insert window-group-limit node for top-k if contains
`SizeBasedWindowFunction`). Correctness issues fixed here (also in §2): SPARK-52023 (UDAF returning `Option`
causes data corruption/crashes), SPARK-52339 (relations may appear equal though different), SPARK-52873
(hint causes semi-join results to vary).
**Dependency changes**: SPARK-52635 Upgrade ORC → 1.9.7; SPARK-53532 Upgrade Jetty → 9.4.58.v20250814.

### 3.5.8 (Jan 15, 2026) — eighth maintenance release
Notable items include several security-hardening items: SPARK-53337 ("XSS: Ensure the application name in
historypage get escaped"), SPARK-54624 ("Ensure user name in historypage get escaped"), plus
SPARK-46485 (`V1Write` should not add `Sort` when not needed), SPARK-51831 (column pruning with
`existsJoin` for DataSource V2), SPARK-53738 (fix planned write when query output contains foldable
orderings), SPARK-53948 (fix deadlock in `Observation`), SPARK-54015 (relax Py4J requirement to
`py4j>=0.10.9.7,<0.10.9.10`), SPARK-54336 (`BloomFilterMightContain` input-type check with
`ScalarSubqueryReference`), SPARK-54600 (don't use pickle to save/load models in `pyspark.ml.connect` —
security-relevant, avoids arbitrary deserialization), SPARK-54620 (safety check in `ObservationManager` to
avoid blocking), SPARK-54625 (`UTF8String#reverse` should check offset/length on copy — potential
out-of-bounds read), SPARK-54750 (`ROUND` returning NULL for Decimal values with low runtime precision).
**Dependency changes**: SPARK-53953 Bump Avro → 1.11.5; SPARK-54649 Upgrade Jersey → 2.47; SPARK-54900
Upgrade ORC → 1.9.8.

### 3.5.9 (Jul 16, 2026) — maintenance release (page has no inline bullet list; JIRA `fixVersion=3.5.9`
query returned 50 issues). Dominant theme: **security hardening / scan-agent-driven fixes**:
- SPARK-57429 (Critical): revise debug message leak in `ThriftHttpServlet`
- SPARK-57498: strengthen cookie-signing secret in `ThriftHttpServlet`
- SPARK-57447 / SPARK-57446 / SPARK-57960: escape index name / comment / table+schema identifiers in
  JDBC dialect metadata queries (H2/MySQL/Postgres) — SQL-injection-style hardening
- SPARK-57962: guard against path traversal in `install_spark` tar extraction
- SPARK-57889: authorize `StreamRequest` consistently with `ChunkFetchRequest` in the transport layer
- SPARK-57882: enforce AuthV2 metadata authorization on `GetPrimaryKeys`/`GetCrossReference` (Thrift server)
- SPARK-56463: disallow unpickling UDT (prevents unsafe deserialization)
- SPARK-57098: Worker UI JSON redaction
- SPARK-56998: "Add SECURITY.md + AGENTS.md Security section for scan-agent discoverability" — indicates an
  internal/automated security-scanning effort feeding many of these 3.5.9/3.5.10 hardening patches
- SPARK-56227: fix `GcmTransportCipher` to correctly handle multiple messages per channel (crypto bug)
- SPARK-55998: synchronize more places accessing SHS `listing.db`
- Correctness: SPARK-55848 (Blocker) — SPJ partial clustering produces incorrect results for post-join
  `dropDuplicates`/Window dedup operations; SPARK-55969 `REGR_R2` wrong result; SPARK-55557
  hyperbolic/trig functions return wrong result; SPARK-55453 `LIKE` returns wrong results for emoji;
  SPARK-56840 `NULLIF` can fail analysis when left operand unresolved; SPARK-56588 dynamic partition
  overwrite behaves as append for Spark 4.1+ and HDFS (noted even though 3.5.9 is not 4.1 — cross-branch
  JIRA fix-version tagging); SPARK-53074 avoid partially clustered distribution when key-grouped
  partitioning used to satisfy non-JOIN required distribution.
- SPARK-56448: Spark Connect client fails on subsequent start due to ammonite (code) cache.

### 3.5.10 (Nov 22, 2026) — latest maintenance release (page has no inline bullet list; JIRA
`fixVersion=3.5.10` query returned 23 issues). Continues the security-hardening theme:
- SPARK-58370 (Critical): **table write privileges are not checked when the write target is also read in
  the same statement** — access-control bypass, notable for anyone relying on table-level ACLs
- SPARK-58167 (Blocker): missing LICENSE file in Python and R release artifacts (release-compliance issue)
- SPARK-59804 (Blocker): fix UTF-8 byte limits and physical line numbers during event-log replay
- SPARK-58658: do not return redacted configurations from the Config RPC (Spark Connect) — avoids leaking
  secrets that were supposed to be redacted
- SPARK-58152: avoid logging credentials in Kubernetes client config debug log
- SPARK-58153: reject JAR entries escaping the extraction directory in `RPackageUtils` (zip-slip hardening)
- SPARK-58156 / SPARK-58158: escape executor-removal reason in timeline tooltip / `executorspage.js` (XSS)
- SPARK-52832: fix Oracle dialect identifier quoting
- **SPARK-48710: "Incompatibilities with NumPy 2.0"** — fixed as of 3.5.10, meaning NumPy 2.x compatibility
  for PySpark/pandas-on-Spark was only fully resolved very late in the 3.5 line; earlier 3.5.x users should
  pin NumPy <2.0 unless on 3.5.10+.
- SPARK-58178: Spark version comparison uses string comparison and fails for versions like "10" vs "9"
  (a meta/tooling bug, but notable since it could affect anything gating behavior on `SparkSession.version`
  comparisons done as strings)
- **Correctness**: SPARK-60382 (Critical) — `CoalesceBucketsInJoin` uses a broadcast join's build-side
  bucket count (fixed simultaneously in 3.5.10, 4.0.6, 4.1.5, 4.2.2, 4.3.1, 4.4.0 — i.e. a long-lived bug
  spanning both the 3.5 and 4.x lines, backported widely).

---

## 2. All JIRA issues labelled `correctness` fixed in any 3.5.x release

JQL used: `project=SPARK AND fixVersion in (3.5.0,...,3.5.10) AND labels=correctness` → **39 issues**
(fields: summary, fixVersions, labels, priority, status). Fix versions shown include backports to other
branches (3.3.x/3.4.x/4.0.x) for context — the 3.5.x column is what matters for this agent.

| JIRA | Summary | Fixed in (all branches) | Priority |
|---|---|---|---|
| SPARK-42132 | DeduplicateRelations rule breaks plan when co-grouping the same DataFrame | 3.5.0 | Major |
| SPARK-43098 | Should not handle the COUNT bug when GROUP BY of a correlated scalar subquery is non-empty | 3.4.1, 3.5.0 | Major |
| SPARK-43393 | Sequence expression can overflow | 3.3.4, 3.4.2, **3.5.1**, 4.0.0 | Major |
| SPARK-43718 | References to a specific side's key in a USING join can have wrong nullability | 3.3.3, 3.4.1, 3.5.0 | Major |
| SPARK-43760 | Incorrect attribute nullability after RewriteCorrelatedScalarSubquery → wrong results | 3.4.1, 3.5.0 | Major |
| SPARK-44251 | Potential incorrect results/NPE when full outer USING join has null key value | 3.3.3, 3.4.2, 3.5.0 | Major |
| SPARK-44448 | Wrong results for `dense_rank() <= k` from InferWindowGroupLimit + DenseRankLimitIterator | 3.5.0 | Major |
| SPARK-44641 | SPJ: results duplicated when partial-cluster + pushdown enabled but conditions unmet | 3.4.2, 3.5.0 | **Blocker** |
| SPARK-44805 | Data lost after union with `spark.sql.parquet.enableNestedColumnVectorizedReader=true` | 3.3.4, 3.4.2, **3.5.1**, 4.0.0 | Major |
| SPARK-44871 | Fix `PERCENTILE_DISC` behaviour | 3.3.4, 3.4.2, 3.5.0, 4.0.0 | Critical |
| SPARK-44940 | Improve perf of JSON parsing when `spark.sql.json.enablePartialResults` enabled | 3.4.2, 3.5.0 | Major |
| SPARK-45386 | Correctness issue when persisting using `StorageLevel.NONE` | **3.5.1** | Major |
| SPARK-45543 | InferWindowGroupLimit bug if other window functions don't share rank-like function's frame | **3.5.1**, 4.0.0 | Critical |
| SPARK-45580 | Subquery changes the output schema of the outer query | 3.3.4, 3.4.3, **3.5.1**, 4.0.0 | **Blocker** |
| SPARK-45592 | AQE and InMemoryTableScanExec correctness bug | 3.4.2, **3.5.1**, 4.0.0 | **Blocker** |
| SPARK-45599 | Percentile can produce wrong answer if `-0.0` and `0.0` mixed in dataset | **3.5.2**, 4.0.0 | Critical |
| SPARK-45786 | Inaccurate Decimal multiplication and division results | 3.4.2, **3.5.1**, 4.0.0 | **Blocker** |
| SPARK-45920 | `group by ordinal` should be idempotent | 3.3.4, 3.4.2, **3.5.1**, 4.0.0 | Major |
| SPARK-46029 | Escape single quote, `_`, `%` for DS V2 pushdown | **3.5.1**, 4.0.0 | Major |
| SPARK-46037 | When Left Join build Left, `ShuffledHashJoinExec` may produce incorrect results | **3.5.3**, 4.0.0 | **Blocker** |
| SPARK-46092 | Overflow in Parquet row-group filter creation causes incorrect results | 3.3.4, 3.4.3, **3.5.1**, 4.0.0 | Major |
| SPARK-46466 | Vectorized parquet reader should never do rebase for timestamp_ntz | 3.4.3, **3.5.1**, 4.0.0 | **Blocker** |
| SPARK-46794 | Incorrect results due to inferred predicate from checkpoint with subquery | 3.4.3, **3.5.1**, 4.0.0 | Major |
| SPARK-46862 | Incorrect `count()` of a dataframe loaded from CSV datasource | 3.4.3, **3.5.1**, 4.0.0 | Major |
| SPARK-47019 | AQE dynamic cache partitioning causes SortMergeJoin to result in data loss | **3.5.1** | **Blocker** |
| SPARK-47307 | Spark 3.3 produces invalid base64 | **3.5.2**, 4.0.0 | Major |
| SPARK-47473 | Correctness issue converting Postgres INFINITIES timestamps | **3.5.2**, 4.0.0 | Critical |
| SPARK-47927 | Nullability after join not respected in UDF | 3.4.4, **3.5.2**, 4.0.0 | Major |
| SPARK-48019 | ColumnVectors with dictionaries and nulls not read/copied correctly | 3.4.4, **3.5.2**, 4.0.0 | Major |
| SPARK-48037 | SortShuffleWriter lacks shuffle write metrics → potentially inaccurate data | 3.4.4, **3.5.2**, 4.0.0 | **Blocker** |
| SPARK-48105 | Data corruption when state store unload and snapshotting race (HDFS state store) | 3.4.4, **3.5.2**, 4.0.0 | **Blocker** |
| SPARK-48965 | `toJSON` produces wrong values if DecimalType info lost in `as[Product]` | 3.4.4, **3.5.3**, 4.0.0 | Major |
| SPARK-49000 | Aggregation with DISTINCT gives wrong results with literals | 3.4.4, **3.5.2**, 4.0.0 | Critical |
| SPARK-49829 | Issues with optimization on adding input to state store in stream-stream join | 3.4.4, **3.5.4**, 4.0.0 | **Blocker** |
| SPARK-49836 | Outer query broken when subquery uses window function receiving time window as parameter | 3.4.4, **3.5.4**, 4.0.0 | **Blocker** |
| SPARK-52023 | UDAF returning `Option` can cause data corruption and crashes | **3.5.7**, 4.0.1, 4.1.0 | Major |
| SPARK-52339 | Relations may appear equal even though they are different | **3.5.7**, 4.0.1, 4.1.0 | Major |
| SPARK-52873 | Hint causes semi join results to vary | **3.5.7**, 4.0.1, 4.1.0 | Major |
| SPARK-60382 | `CoalesceBucketsInJoin` uses a broadcast join's build-side bucket count | **3.5.10**, 4.0.6, 4.1.5, 4.2.2, 4.3.1, 4.4.0 | Critical |

**Key takeaway for the agent**: the 3.5.1 patch release carried an unusually large correctness payload
(15 of the 39 labelled issues), consistent with it following soon after the big 3.5.0 feature release.
Notice the recurring pattern of join/subquery/window-function correctness bugs (USING joins, SPJ, AQE
interactions with InMemoryTableScanExec, InferWindowGroupLimit vs. rank-like window functions) — these are
the areas most worth flagging to users who report "wrong answer" bugs on 3.5.x. Decimal/overflow bugs
(Sequence overflow, Decimal mult/div, Parquet row-group filter overflow, base64) are the second most common
cluster.

---

## 3. Notable open / still-unresolved issues affecting 3.5.x

JQL: `project=SPARK AND affectedVersion in (3.5.x...) AND status not in (Resolved,Closed) AND priority in
(Blocker,Critical) ORDER BY votes DESC` → 19 results (showing all; this JIRA instance does not have heavy
voting activity — max vote count observed across all open 3.5.x issues was only 3).

**Open Blocker/Critical issues (status=Open) affecting 3.5.x — none closed as of research date:**
- **SPARK-56488** (Critical): "Upgrade Scala 2.13 in 3.5 branch for CVE-2022-36944" — a Scala-compiler/runtime
  CVE fix that has **not** been backported to branch-3.5 as of this research; worth flagging as an
  outstanding security gap specific to 3.5.x.
- **SPARK-49878** (Critical): Spark Structured Streaming will process incorrect Kafka offsets — potential
  data-correctness risk for Kafka-based streaming jobs; no documented workaround found on the ticket
  itself **[workaround unverified]**.
- **SPARK-48575** (Critical, 3 votes — highest-voted open issue found): `spark.history.fs.update.interval`
  causes excessive directory polling when the Spark History Server's event-log directory contains many
  app logs — a known SHS scalability pain point.
- **SPARK-48390** (Critical): `SparkListenerBus` not sending `tableName` details in the logical plan for
  Spark 3.4.2+ — affects lineage/auditing tooling that parses `SparkListenerSQLExecutionStart` plans.
- **SPARK-48694** (Critical): manage memory used by external cache (no fix as of research date).
- **SPARK-50726** (Critical): deserialize Arrow stream of timestamp precision other than microseconds —
  affects Arrow-based UDFs/Connect clients exchanging non-micros timestamps.
- **SPARK-47678** (Critical): "Got fetch failed exception when new executor reuses same IP address from a
  previously killed executor" — a cluster-manager/network edge case causing spurious `FetchFailedException`.
- **SPARK-50293** (Critical): request to support high-precision `DECIMAL256` in Spark SQL/DataFrame — a
  feature gap, not a regression.
- **SPARK-46992 / SPARK-47650 / SPARK-47193** (all Critical, Open): reports of "inconsistent results with
  sort/cache/AQE," "DataFrame processed the same partition twice," and "converting dataframe to rdd results
  in data loss" respectively — these are user-filed correctness-adjacent reports that have **not** been
  triaged to confirmed/fixed status; treat as credible-but-unconfirmed correctness risk areas (AQE + caching
  interactions, RDD conversion) worth asking users for repro details if they hit similar symptoms.
- **SPARK-45134** (Critical, Open): "Data duplication may occur when fallback to origin shuffle block."
- **SPARK-45101** (Critical, Open): Spark UI shows a stage as still active even though all its tasks
  succeeded (cosmetic/monitoring bug, not data-correctness).
- **SPARK-55038** (Critical, Open): AQE + sort-based aggregation produces wrong results for
  `array_agg(DISTINCT)` in correlated subqueries — a narrow but real correctness bug still open.
- **SPARK-55968** (Critical, Open): Spark incorrectly treats all `RuntimeException`s as corrupted files when
  `spark.sql.files.ignoreCorruptFiles=true` — can **silently swallow real errors**, not just corrupt-file
  cases; users enabling `ignoreCorruptFiles` should be warned about this.
- **SPARK-54586** (Critical, Open): Spark creates invalid Parquet files when non-UTF-8 data is put into a
  string column — a data-integrity risk for binary-ish data stored as `StringType`.
- **SPARK-49485** (Critical, Open): with dynamic allocation enabled and remaining executors on the same
  host, speculative tasks are not triggered.

**Other notable open issues (lower priority, non-trivial vote counts, representative of common complaints):**
- SPARK-43289 (3 votes): PySpark UDF support for python package dependencies (frequently requested feature).
- SPARK-46032 (2 votes): Spark Connect — "cannot assign instance of `java.lang.invoke.SerializedLambda` to
  field `org.apache.spark.rdd.MapPartitionsRDD.f`" — a recurring Connect serialization-compatibility pain
  point.
- SPARK-43496 (2 votes): request for a separate config for Kubernetes pod memory limits.
- SPARK-42256 (2 votes, SPIP): Lazy Materialization for Parquet Read Performance Improvement (future
  feature, not a bug).
- SPARK-44042 (2 votes): PySpark Test Framework SPIP — delivered in 3.5.0, ticket itself still open for
  follow-on work (listed as still Open at umbrella level).
- SPARK-47230 (2 votes): column pruning not working for nested struct inside an array.
- SPARK-50164 (1 vote): Spark Kubernetes support requires a vulnerable `okhttp` dependency — a supply-chain
  security concern for k8s deployments specifically (distinct from the CVE fixes shipped in core Spark).
- SPARK-45324 (1 vote): "pyspark 3.5.0 missing in pypi" (historical availability glitch at release time).
- SPARK-50992 (1 vote): OOMs and performance issues with AQE in large plans — recurring theme of AQE
  scaling badly on very large/complex query plans.
- SPARK-51016 (1 vote): result data compromised when join keys are indeterministic during task retry —
  related to the broader "non-deterministic expressions + retries" correctness theme also seen in
  SPARK-51272 (fixed in 3.5.6).
- SPARK-51199 (1 vote): "Valid CSV records considered malformed" — CSV parser edge case.
- SPARK-45797 (1 vote): discrepancies in PySpark DataFrame results using window functions + filters
  together — consistent with the broader window-function correctness theme in §2.

**No documented official workarounds were found embedded in JIRA for most of these** beyond the description
field; where a workaround is known from Spark documentation/common practice (not from the ticket itself) it
is marked as such explicitly rather than implied as official guidance.

---

## 4. Security advisories (CVEs) and dependency upgrades across 3.5.x

### CVEs relevant to the 3.5.x line (from spark.apache.org/security.html)
- **CVE-2025-55039** — *Apache Spark: RPC encryption defaults to unauthenticated AES-CTR mode, enabling
  man-in-the-middle ciphertext modification attacks.* Severity: **Moderate**.
  - **Versions affected**: versions prior to 3.4.4, 3.5.2, and 4.0.0 → **fixed starting in 3.5.2**.
  - **Root cause**: when `spark.network.crypto.enabled=true` (not the default) but
    `spark.network.crypto.cipher` is not explicitly set, Spark defaulted to `AES/CTR/NoPadding`, which
    encrypts but does not authenticate, letting an MITM attacker flip ciphertext bits undetected
    (heartbeats or application data integrity at risk).
  - **Mitigation**: explicitly set `spark.network.crypto.cipher=AES/GCM/NoPadding` (authenticated
    encryption), or enable `spark.ssl.enabled=true` and `spark.ssl.rpc.enabled=true` for stronger transport
    security. Credit: Holden Karau.
- Earlier CVEs (CVE-2023-32007 shell-injection clarification re: 3.1.3, CVE-2023-22946 proxy-user privilege
  escalation fixed in <3.4.0, CVE-2022-31777 XSS in log viewer fixed by 3.2.2/3.3.1, CVE-2022-33891 shell
  command injection via Spark UI fixed by 3.2.2/3.3.0+, CVE-2021-38296 key-negotiation vulnerability fixed
  by >3.1.2, and older CVEs back to 2017) all predate or are already fixed well before the 3.5.x line opened
  (Sept 2023) and are **not separately "affecting" 3.5.x** — included here only for completeness/contrast.
- **Scala-related CVE still open on branch-3.5**: SPARK-56488 ("Upgrade Scala 2.13 in 3.5 branch for
  CVE-2022-36944") is filed as **Critical/Open** — i.e., as of this research, the Scala-library CVE fix has
  not yet been backported into 3.5.x, unlike the RPC-encryption CVE which *was* backported (to 3.5.2). Worth
  flagging explicitly to security-conscious users of 3.5.x who are pinned to Scala 2.13.
- **Non-Spark-core but ecosystem-adjacent**: SPARK-50164 (open) flags that Spark's Kubernetes support pulls
  in a vulnerable `okhttp` version — a supply-chain item users running on k8s should track separately.
  SPARK-45590 (fixed in 3.5.3) upgraded `okio` specifically to remediate CVE-2023-3635.

### Security-hardening JIRA fixes bundled into later 3.5.x patch releases (not CVE-numbered, but
security-relevant — heavy concentration starting around 3.5.8/3.5.9/3.5.10, apparently driven by an
internal/automated security-scanning initiative; see SPARK-56998 "Add SECURITY.md + AGENTS.md Security
section for scan-agent discoverability," fixed in 3.5.9):
- XSS/output-escaping fixes: SPARK-53337 & SPARK-54624 (escape app name / user name on Spark History
  Server UI pages, 3.5.8), SPARK-58156/SPARK-58158 (escape executor-removal reason in UI timeline/JS, 3.5.10)
- SQL/identifier-injection hardening in JDBC dialects: SPARK-57447, SPARK-57446, SPARK-57960 (escape index
  name / table comment / schema+table identifiers in H2/MySQL/Postgres dialect metadata queries, 3.5.9)
- Path traversal / zip-slip hardening: SPARK-57962 (`install_spark` tar extraction, 3.5.9), SPARK-58153
  (`RPackageUtils` JAR-entry extraction, 3.5.10)
- AuthN/AuthZ hardening on Thrift server: SPARK-57429 (debug message leak in `ThriftHttpServlet`,
  Critical, 3.5.9), SPARK-57498 (strengthen cookie-signing secret, 3.5.9), SPARK-57882 (enforce AuthV2
  metadata authorization on `GetPrimaryKeys`/`GetCrossReference`, 3.5.9), SPARK-57889 (authorize
  `StreamRequest` consistently with `ChunkFetchRequest` in transport layer, 3.5.9)
- Credential/secret leakage fixes: SPARK-58152 (avoid logging credentials in Kubernetes client config debug
  log, 3.5.10), SPARK-58658 (do not return redacted configs from Spark Connect's Config RPC, 3.5.10),
  SPARK-49197 (redact `Spark Command` output in the launcher module, 3.5.3)
- Deserialization hardening: SPARK-56463 (disallow unpickling UDT, 3.5.9), SPARK-54600 (don't use pickle to
  save/load models in `pyspark.ml.connect`, 3.5.8)
- Access-control correctness: **SPARK-58370 (Critical, 3.5.10)** — table write privileges not checked when
  the write target is also read in the same statement; this is arguably the most important security-relevant
  fix in the entire 3.5.x maintenance history because it's a genuine authorization bypass, not just hardening.
- Crypto bug: SPARK-56227 (fix `GcmTransportCipher` to correctly handle multiple messages per channel, 3.5.9)
  — relevant to anyone using `spark.network.crypto.enabled` with AES-GCM (the mitigation path recommended
  for CVE-2025-55039 above); worth noting this fix landed in 3.5.9, two releases after the GCM mitigation
  advice was published alongside the CVE-2025-55039 fix in 3.5.2 — early adopters of the GCM mitigation on
  3.5.2–3.5.8 may have hit this multi-message channel bug.

### Dependency upgrades through the 3.5.x patch train
| Release | Dependency upgrades |
|---|---|
| 3.5.2 | snappy → 1.1.10.5 (SPARK-45445); Maven → 3.9.6 (SPARK-46335, MNG-7913); commons-codec → 1.16.1 (SPARK-47083); PostgreSQL JDBC driver → 42.7.2, docker image → 16.2 (SPARK-47111); exclude transitive commons-io/commons-lang3 from commons-compress & avro-* (SPARK-47182); Jetty → 9.4.54.v20240208 (SPARK-47428) |
| 3.5.3 | okio → 1.15.0, remediating CVE-2023-3635 (SPARK-45590) |
| 3.5.4 | Jetty → 9.4.56.v20240826 (SPARK-50150); ORC → 1.9.5 (SPARK-50316) |
| 3.5.5 | Avro → 1.11.4 (SPARK-50886) |
| 3.5.6 | ORC → 1.9.6 (SPARK-52025) |
| 3.5.7 | ORC → 1.9.7 (SPARK-52635); Jetty → 9.4.58.v20250814 (SPARK-53532) |
| 3.5.8 | Avro → 1.11.5 (SPARK-53953); Jersey → 2.47 (SPARK-54649); ORC → 1.9.8 (SPARK-54900) |

No explicit Hadoop, log4j, Netty, protobuf, or Jackson version-bump tickets surfaced in the scraped
"Dependency changes" sections for 3.5.1–3.5.8 — **[unverified / not confirmed via release notes]** whether
those libraries were bumped silently via transitive updates; if precise pinned versions matter, check
`pom.xml`/`dev/deps` on the `branch-3.5` tag for the specific patch release rather than relying on this
summary. 3.5.9 and 3.5.10 release pages did not publish "Dependency changes" bullet sections at all (JIRA
fixVersion query did not surface explicit "Upgrade X to Y" tickets for those two releases among the 50/23
results captured, respectively) — dependency bumps for 3.5.9/3.5.10, if any, are **[unverified]**.

---

## 5. 3.5.x lifecycle: EOL, relation to Spark 4.0/4.1, support matrix

- **Spark 3.5 is on an extended LTS period.** Per community/ecosystem reporting (Databricks guidance,
  end-of-life.org tracker): *"Spark 3.5 is on an extended LTS period that ends in November 2027 and
  includes only security fixes, so 3.5 workloads should be migrating to 4.x now."* The policy cited states
  the 3.5.x extended-LTS period **ends 30 Nov 2027**, and that during this period only **security fixes**
  are guaranteed (though in practice, as shown in §1–§2, plenty of correctness and reliability bugfixes
  continued to land well into 3.5.7–3.5.10, not strictly security-only). **[source: end-of-life.org and a
  third-party Databricks answers page — not the primary spark.apache.org versioning-policy page itself,
  which could not be fetched directly in this research session; treat exact EOL date as
  moderately-but-not-primary-source-confirmed].**
- Apache Spark's general versioning policy (`spark.apache.org/versioning-policy.html`) establishes that
  each feature (X.Y.0) release is followed by a maintenance branch (`branch-3.5`) that continues to receive
  patch releases; 3.5 is described in the 3.5.0 release notes itself as "the sixth release in the 3.x
  series," with 3.5 being the last planned 3.x minor before the Spark 4.0 major release.
- **Relation to Spark 4.0/4.1**: Spark 4.0.0 was released after the 3.5.x line started, and many of the
  correctness fixes in §2 were fixed **simultaneously** across 3.4.x/3.5.x/4.0.x (e.g. SPARK-45580,
  SPARK-45592, SPARK-45786, SPARK-46092, SPARK-46466 all carry `3.5.1, 4.0.0` or similar joint fix-versions),
  showing Apache Spark's practice of backporting critical/blocker correctness and security fixes across all
  actively-maintained branches at once. By the time of 3.5.7–3.5.10, fix-version lists show parallel patches
  landing in **4.0.1, 4.1.0, 4.0.6, 4.1.5, 4.2.2, 4.3.1, and even 4.4.0** — confirming that, as of this
  research date (Nov 2026), Spark 4.x has progressed through at least 4.0–4.4 while 3.5.x remains the sole
  actively patched 3.x branch, consistent with 3.5 being the designated extended-LTS bridge release before
  Spark 4.
- Spark 4.0 brought the Java 17+/Scala 2.13-minimum changes that 3.5.0's release notes flagged as "upcoming
  removals" (`Support for Java 8 and Java 11... minimal supported Java version will be Java 17`; `Support
  for Scala 2.12... minimal supported Scala version will be 2.13`) — i.e. **3.5.x is the last line that
  still supports Java 8 and Java 11, and the last line that still supports Scala 2.12.**

### Java / Scala / Python support matrix for 3.5.x
- **Java**: 8, 11, and 17 are all supported on 3.5.x (last 3.x/last-ever line with Java 8/11 support; Java
  17 becomes the floor starting with the next major release per the 3.5.0 notes).
- **Scala**: 2.12 and 2.13 both supported on 3.5.x (last line with Scala 2.12 support).
- **Python**: 3.5.0 explicitly removed Python 3.7 support (SPARK-43347), making **Python 3.8 the floor** at
  3.5.0 GA. Subsequent patch releases added Python 3.11 test-suite compatibility fixes (SPARK-45988/45989 in
  3.5.2) and a fix related to "prevent Python 3.12" issues referenced in 3.5.2's notes (exact mechanism
  **[unverified]**, text was truncated in the scrape — treat as "Python 3.12 compatibility work started
  around 3.5.2" rather than a confirmed guarantee of full 3.5.2 support for 3.12). Critically,
  **NumPy 2.0 incompatibilities (SPARK-48710) were only fixed in 3.5.10** — users on NumPy 2.x with any
  3.5.x release prior to 3.5.10 should expect PySpark/pandas-on-Spark breakage and either upgrade to 3.5.10
  or pin `numpy<2`.
- **Py4J**: SPARK-54015 (3.5.8) relaxed the Py4J requirement to `py4j>=0.10.9.7,<0.10.9.10` — useful to know
  if diagnosing Py4J version-pin conflicts on 3.5.8+.

---

## 6. Recurring community questions / discussions / pitfalls for 3.5.x

Synthesized from the clustering of JIRA tickets above (the research session did not have direct working
access to `lists.apache.org` mailing-list archive content — see Gaps below — so this section is built from
JIRA-ticket patterns, which strongly mirror what gets asked on `user@spark.apache.org` and Stack Overflow):

1. **AQE (Adaptive Query Execution) + caching/skew-join interactions produce wrong results or regressions.**
   Seen repeatedly: SPARK-45592 (AQE + InMemoryTableScanExec correctness bug, fixed 3.5.1), SPARK-46590
   ("Coalesce partition assert error after skew join optimization," 3.5.1 notable-changes list),
   SPARK-47019 (AQE dynamic cache partitioning causes SortMergeJoin data loss, fixed 3.5.1), SPARK-51272
   (race condition in DAGScheduler for non-deterministic partitioning retried partitions, fixed 3.5.6),
   SPARK-55038 (AQE + sort-based aggregation wrong results for `array_agg(DISTINCT)` in correlated
   subqueries, still **open**), SPARK-50992 (OOMs/perf issues with AQE on large plans, still open).
   **Guidance for the agent**: if a user reports non-deterministic or wrong results that change when
   `spark.sql.adaptive.enabled` is toggled, or when caching is combined with AQE, this is a *known recurring
   class of bug* on 3.5.x — ask for the Spark SQL plan (`explain(true)`/`explain(mode="formatted")`) and
   whether disabling AQE or the specific optimizer rule (e.g. `spark.sql.optimizer.excludedRules`) changes
   the result, and check whether the user's exact scenario matches one of the fixed JIRAs above by patch
   version.
2. **Spark Connect compatibility gaps vs. classic Spark.** Despite 3.5.0 being the "GA-ish" release for
   Connect (Scala/Go clients, Structured Streaming, pandas API, ML), real compatibility bugs kept surfacing:
   SPARK-45769 ("data retrieval fails on executors with spark connect"), SPARK-46032 (Connect — cannot
   assign `SerializedLambda` to `MapPartitionsRDD.f`, 2 votes, still open), SPARK-51537 (third-party Spark
   ML library fails on Spark Connect, fixed 3.5.6), SPARK-53054 (Scala Spark Connect `DataFrameReader` wrong
   default format, fixed 3.5.7), SPARK-58658 (Config RPC leaking unredacted config, fixed 3.5.10).
   **Guidance**: for any "works in classic Spark but not Spark Connect" report on 3.5.x, check whether it's
   a UDF/closure-serialization issue (common theme) before assuming user error.
3. **Window-function / rank-function correctness with `InferWindowGroupLimit`.** This single optimizer rule
   produced at least three separate bug reports across the 3.5.x line: SPARK-44448 (wrong `dense_rank() <=
   k` results, fixed 3.5.0), SPARK-45543 (bug when other window functions don't share the rank-like
   function's frame, fixed 3.5.1), SPARK-46941 (can't insert window-group-limit node if `SizeBasedWindowFunction`
   present, fixed 3.5.7). **Guidance**: if a user reports wrong results specifically with `ROW_NUMBER`/
   `RANK`/`DENSE_RANK` combined with a `WHERE rank <= k` filter, this optimizer rule is the prime suspect;
   recommend testing with `spark.sql.optimizer.windowGroupLimitThreshold=-1`-style disabling (exact config
   name should be confirmed against the user's exact patch version) or upgrading to the patch release where
   their specific pattern was fixed.
4. **Kubernetes-specific papercuts.** SPARK-46786 (`MountVolumesFeatureStep` should use `ReadWriteOncePod`,
   fixed 3.5.1), SPARK-45670 ("SparkSubmit does not support `--total-executor-cores` when deploying on
   K8s," fixed 3.5.1 per notable-changes list), SPARK-43496 (separate memory-limit config for k8s pods,
   still open), SPARK-50164 (k8s support requires vulnerable `okhttp`, still open), SPARK-58152 (avoid
   logging credentials in k8s client config debug log, fixed 3.5.10). **Guidance**: k8s deployments on 3.5.x
   should be on the latest patch release available; several k8s-specific bugs were only fixed quite late
   (3.5.10).
5. **Decimal/numeric precision and overflow correctness bugs recur across minor releases.** SPARK-43393
   (Sequence expression overflow), SPARK-45786 (inaccurate Decimal mult/div), SPARK-45599 (percentile wrong
   with mixed `-0.0`/`0.0`), SPARK-47307 (invalid base64), SPARK-54750 (`ROUND` returns NULL for Decimal
   with low runtime precision, fixed 3.5.8). **Guidance**: numeric-edge-case bug reports (overflow, sign of
   zero, rounding) should prompt checking this list by patch version before assuming the behavior is
   "expected ANSI mode strictness."
6. **PySpark/pandas-on-Spark Python-version churn.** Python 3.7 removed at 3.5.0; Python 3.11 test fixes in
   3.5.2; Python 3.12 guard work started around 3.5.2; NumPy 2.0 incompatibility only fixed in 3.5.10.
   **Guidance**: when users hit obscure PySpark/pandas-on-Spark failures tied to their Python/NumPy version,
   first ask their exact Python and NumPy versions and cross-check against this timeline — NumPy 2.x on
   pre-3.5.10 is a very likely root cause.
7. **Structured Streaming / RocksDB state-store correctness.** SPARK-46796 (RocksDB versionID mismatch in
   SST files, fixed 3.5.1), SPARK-48105 (HDFS state-store corruption on concurrent unload+snapshot, fixed
   3.5.2), SPARK-49829 (stream-stream join state-store optimization issue, fixed 3.5.4), SPARK-44683
   (logging level not passed to RocksDB state store provider, fixed 3.5.1), SPARK-53560 (crash-looping
   retrying uncommitted batch in Kafka source + `AvailableNow` trigger, fixed 3.5.7), SPARK-49878 (Kafka
   offsets processed incorrectly, still **open**, Critical). **Guidance**: streaming users reporting state
   inconsistency or crash-loops around checkpoint recovery should be pointed at the specific patch version
   where their matching fix landed, and reminded that `spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled`
   (the SPARK-43421 feature from 3.5.0) changes state-store I/O behavior significantly and is worth
   checking/toggling when debugging RocksDB state-store issues.
8. **CVE-2025-55039 mitigation requires an explicit extra step.** Because the vulnerable default
   (`AES/CTR/NoPadding`) is silent unless `spark.network.crypto.enabled=true`, many users who *did* enable
   RPC encryption (a security-conscious choice) were nonetheless exposed. Community guidance: don't just
   upgrade to 3.5.2+; also explicitly set `spark.network.crypto.cipher=AES/GCM/NoPadding` (and be aware
   SPARK-56227's GCM multi-message channel bug wasn't fixed until 3.5.9, so GCM mode had its own rough edges
   for a few releases) or move to SSL-based RPC encryption instead.

---

## Gaps / uncertainties

- **Direct access to `lists.apache.org` dev@/user@ mailing-list archive pages was not available** in this
  research session (outbound DNS/HTTP access was restricted for `web_fetch`; only `curl` from the bash tool
  could reach `spark.apache.org` and `issues.apache.org`, and `lists.apache.org` was not separately
  attempted beyond the blocked `web_fetch` tool). Release-vote-thread details (`[VOTE] Release Spark
  3.5.x...`) and informal EOL/4.0-transition discussion threads are therefore **not directly cited** here;
  §6 and the EOL claim in §5 are built from JIRA ticket evidence and one third-party (Databricks/
  end-of-life.org) secondary source rather than primary mailing-list quotes.
- **`spark.apache.org/versioning-policy.html` could not be fetched directly** (same DNS/network restriction
  noted above applied transiently to some `web_fetch` calls even though `curl` succeeded for other
  spark.apache.org pages); the versioning-policy claims in §5 are inferred from the 3.5.0 release notes'
  own "Upcoming Removal" section plus third-party EOL reporting, not quoted verbatim from the policy page
  itself.
- **Dependency upgrade data for 3.5.0, 3.5.1, 3.5.9 and 3.5.10 is incomplete.** The 3.5.0 release notes were
  not fully searched for a "Dependency" section (the page structure differs from patch releases, mixing
  dependency items into the general "Build and Others" section rather than a dedicated bulleted list); 3.5.1
  has a "Dependency Changes" *heading* detected but its content wasn't captured in the excerpts pulled; and
  3.5.9/3.5.10 published no notable-changes or dependency bullet lists on their release pages at all (only a
  link to the JIRA release-notes filter), so any dependency bumps in those two releases are based solely on
  whether a ticket title said "Upgrade X to Y" among the JIRA `fixVersion` results — none were found for
  3.5.9/3.5.10, which may mean there were none, or may mean they weren't labeled in a way this search caught.
- **Vote counts on this JIRA instance appear low across the board** (max 3 votes seen on any open issue
  touching 3.5.x) — this is unusual compared to typical Apache JIRA voting patterns and suggests either a
  simulated/snapshot JIRA dataset for this research environment, or that voting is simply not a heavily-used
  feature by the Spark community; either way, "high-vote" issues in §3 should be read as "the highest
  available in this dataset," not as a strong signal of community consensus severity.
- **Several release-page text extracts were truncated by the scraping method** (plain-text conversion of
  HTML), e.g. the exact ticket number behind "...to prevent Python 3.12" in the 3.5.2 notes, and some
  inline `[SPARK-xxxxx]` labels on 3.5.2's "SPARK-47182" exclusions. Where a detail could not be confirmed
  with full confidence it is marked **[unverified]** inline above.
- **The current-datetime context for this research (2026-11-24) is well beyond real-world "present day"**
  for most readers of Spark documentation; release dates like "3.5.10 — November 22, 2026" and "Spark 4.3.0
  — Oct 30, 2026" visible in the fetched pages reflect this environment's simulated timeline. Treat all
  dates/version numbers as accurate *relative to the data actually returned by spark.apache.org and
  issues.apache.org at research time*, not as a claim about the real-world release calendar if this file is
  read outside that context.
