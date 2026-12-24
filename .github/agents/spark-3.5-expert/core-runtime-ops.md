# Apache Spark 3.5.10 — Core Runtime, Deployment & Operations (expert notes)

Source: tag v3.5.10 (commit date 2026-11-13). Paths relative to repo root. `o.a.s` = `org.apache.spark`.
`core:` = `core/src/main/scala/org/apache/spark/`. Defaults below were read from `ConfigBuilder` entries in
`core/src/main/scala/org/apache/spark/internal/config/*.scala` (package.scala, Network.scala, Kryo.scala, UI.scala,
History.scala, Deploy.scala, Worker.scala, Python.scala, Status.scala), YARN `resource-managers/yarn/src/main/scala/o/a/s/deploy/yarn/config.scala`,
K8s `resource-managers/kubernetes/core/src/main/scala/o/a/s/deploy/k8s/Config.scala`, and `common/network-common/.../TransportConf.java`.

## 0. Versions & platform (pom.xml, docs/index.md, python/setup.py)
- Java 8/11/17; Java 8 < 8u371 deprecated since 3.5.0. Java 11+ with Arrow needs `-Dio.netty.tryReflectionSetAccessible=true`.
  `<java.version>1.8</java.version>` (bytecode target). Java 21 NOT supported in 3.5 (4.0 feature).
- Scala: default 2.12.18 (`scala.binary.version` 2.12); profile `scala-2.13` → 2.13.8. App and Spark Scala binary must match.
- Python 3.8+; R 3.5+. PySpark pins `py4j>=0.10.9.7,<0.10.9.10`; core bundles py4j 0.10.9.7.
- Hadoop `hadoop.version` 3.3.4 (shaded hadoop-client-api/runtime); `yarn.version`=hadoop.version. Hive built-in 2.3.9 (`hive.storage.version` 2.8.1).
- Parquet 1.13.1, ORC 1.9.8, Avro 1.11.5, Jackson 2.15.2, Arrow 12.0.1, Netty 4.1.96.Final, log4j2 2.20.0 (slf4j 2.0.7),
  Protobuf 3.23.4, ZooKeeper 3.6.3, Curator 2.13.0, Kafka 3.4.1, Jetty 9.4.58.v20250814, Jersey 2.47, Dropwizard metrics 4.2.19,
  Guava 14.0.1 (shaded where needed), Janino 3.1.9, ANTLR 4.9.3, Snappy 1.1.10.5, zstd-jni 1.5.5-4, lz4-java 1.8.0, RocksDB JNI 8.3.2,
  chill 0.10.0 (Kryo 4 shaded), kubernetes-client (fabric8) 6.7.2, commons-crypto 1.1.0, ivy 2.5.3, bouncycastle 1.77, AWS SDK v1 1.11.655 (kinesis), gcs-connector hadoop3-2.2.14.
- Build: Maven 3.9.6 (`maven.version`), `export MAVEN_OPTS="-Xss64m -Xmx2g -XX:ReservedCodeCacheSize=1g"`, `./build/mvn -Pyarn -Pkubernetes -Phive -Phive-thriftserver -Phadoop-cloud -DskipTests clean package`.
  `-Dhadoop.version=...` to change Hadoop; `-Pscala-2.13`; `-Pconnect`; `-Pmesos`; `./dev/make-distribution.sh --name x --pip --r --tgz -Psparkr -Phive ...`.
  `-Phadoop-provided` → `spark.yarn.populateHadoopClasspath` default = isHadoopProvided(). Ganglia sink needs `-Pspark-ganglia-lgpl`.
- Mesos deprecated since 3.2 (still in `resource-managers/mesos`); log4j 1→2 since 3.3 (`conf/log4j2.properties.template`).
- `conf/` templates: spark-defaults.conf, spark-env.sh, log4j2.properties, metrics.properties, fairscheduler.xml, workers.

## 1. Architecture overview
- Driver JVM hosts `SparkContext` (core:SparkContext.scala): creates `SparkEnv` (RpcEnv/Netty, serializer, BlockManager, MapOutputTrackerMaster,
  ShuffleManager, MemoryManager, BroadcastManager, OutputCommitCoordinator, MetricsSystem), `LiveListenerBus`, `AppStatusStore` (UI),
  `HeartbeatReceiver`, `DAGScheduler`, `TaskSchedulerImpl` + `SchedulerBackend` (chosen by master URL via `ExternalClusterManager` ServiceLoader:
  YARN `YarnClusterManager`, K8s `KubernetesClusterManager`), `ExecutorAllocationManager` (if dyn alloc), `ContextCleaner`, plugins, event log.
- Only one active SparkContext per JVM; since 3.1 creating SparkContext in executors throws unless `spark.executor.allowSparkContext=true` (default false).
- Job flow: action → `SparkContext.runJob` → `DAGScheduler.submitJob` (event loop `DAGSchedulerEventProcessLoop`) → builds stages split at
  `ShuffleDependency` boundaries → submits missing parents first → `TaskSet` per stage attempt → `TaskSchedulerImpl.submitTasks` → `TaskSetManager`
  → `SchedulerBackend.reviveOffers` → resource offers → `LaunchTask` RPC → `CoarseGrainedExecutorBackend` → `Executor.launchTask` (thread pool `TaskRunner`).
- Executor process: `core:executor/CoarseGrainedExecutorBackend.scala` (main for YARN `YarnCoarseGrainedExecutorBackend`, K8s, standalone);
  registers with driver (`RegisterExecutor`), `Executor` runs tasks, heartbeats (`spark.executor.heartbeatInterval` 10s) carry accumulator updates
  and executor metrics. Driver `HeartbeatReceiver` expires executor after `spark.storage.blockManagerHeartbeatTimeoutMs` (falls back to
  `spark.network.timeout`=120s), checked every `spark.network.timeoutInterval` (default = `spark.storage.blockManagerTimeoutIntervalMs` 60s).
  `spark.executor.heartbeat.maxFailures` 60 → executor self-exits if it can't heartbeat.
- Task results: serialized result > `spark.task.maxDirectResultSize` (1 MiB, also capped by `spark.rpc.message.maxSize` 128 MiB) is stored in
  BlockManager and sent as `IndirectTaskResult` (fetched by `TaskResultGetter`). Sum of results per stage > `spark.driver.maxResultSize` (1g; 0=unlimited)
  → job aborted (check in `TaskSetManager.canFetchMoreResults`). Exceeding rpc max message size errors on large closures/task binaries.

### DAGScheduler (core:scheduler/DAGScheduler.scala)
- Stages: `ShuffleMapStage` (writes shuffle output, `MapOutputTracker` registers `MapStatus` per map task) and `ResultStage` (runs action func).
  Stage reuse across jobs keyed by shuffleId (skipped stages in UI = output already available).
- MapStatus: `CompressedMapStatus` (log-encoded sizes per reduce partition) unless #partitions > `spark.shuffle.minNumPartitionsToHighlyCompress` (2000)
  → `HighlyCompressedMapStatus` (avg size + exact sizes only for blocks ≥ `spark.shuffle.accurateBlockThreshold` 100 MiB; skew-aware via
  `spark.shuffle.accurateBlockSkewedFactor` -1 = off, `spark.shuffle.maxAccurateSkewedBlockNumber` 100). Map statuses ≥ `spark.shuffle.mapOutput.minSizeForBroadcast`
  (512k) are broadcast to executors; `spark.shuffle.mapStatus.compression.codec` zstd.
- Preferred locations: cached partitions > RDD preferredLocations > narrow parents. Reduce-side locality (`spark.shuffle.reduceLocality.enabled` true):
  locations holding ≥ 20% (REDUCER_PREF_LOCS_FRACTION 0.2) of a reducer's input when map & reduce tasks < 1000 each (MapOutputTracker.scala).
- Failure handling: task failures retried by TaskSetManager up to `spark.task.maxFailures` (4) per task → stage/job abort.
  `FetchFailed` → stage attempt failed, map output for that executor unregistered (whole host if external shuffle service and
  `spark.files.fetchFailure.unRegisterOutputOnHost`=true, default false), failed map + reduce stages resubmitted after `RESUBMIT_TIMEOUT` 200 ms.
  Abort after `spark.stage.maxConsecutiveAttempts` (DEFAULT_MAX_CONSECUTIVE_STAGE_ATTEMPTS = 4) consecutive fetch-failure attempts;
  `spark.stage.maxAttempts` (Int.MaxValue) total cap = max(both). `spark.stage.ignoreDecommissionFetchFailure` (false): don't count fetch failures caused by decommission.
- Indeterminate stages (output order nondeterministic, e.g. repartition / round-robin): on retry of an indeterminate shuffle map stage all its
  output is rolled back and downstream stages fully re-run; if a ResultStage already committed some partitions the job aborts (SPARK-23207/25341).
- Barrier execution mode (`rdd.barrier().mapPartitions`, `BarrierTaskContext.barrier()/allGather()`): all tasks gang-scheduled; any failure
  retries the whole stage; needs enough free slots (check retried every `spark.scheduler.barrier.maxConcurrentTasksCheck.interval` 15s up to
  `...maxFailures` 40); `spark.barrier.sync.timeout` 365d; not compatible with dynamic allocation (fails fast), no speculation for barrier stages.
- `OutputCommitCoordinator`: only one task attempt per partition may commit (driver-arbitrated) → avoids duplicate output with speculation.
- `spark.scheduler.listenerbus.eventqueue.capacity` 10000 per queue (shared, appStatus, executorManagement, eventLog, streams);
  dropped events logged as "Dropping event from queue" → UI/history inaccuracies; raise capacity or remove slow listeners.
  Per-queue override `spark.scheduler.listenerbus.eventqueue.<queue>.capacity`.

### TaskSchedulerImpl / TaskSetManager (core:scheduler/)
- Scheduling mode `spark.scheduler.mode` FIFO (default) or FAIR (`Pool`, `FairSchedulableBuilder`, `conf/fairscheduler.xml.template`,
  `spark.scheduler.allocation.file` — since 3.2 read via Hadoop FS; pool per thread via `sc.setLocalProperty("spark.scheduler.pool","p")`;
  pool props `schedulingMode` FIFO/FAIR, `weight` (1), `minShare` (0)).
- Resource offers shuffled (`Random.shuffle`) for load balancing; slots = executor cores / `spark.task.cpus` (1) and custom resources.
- Delay scheduling / locality levels: PROCESS_LOCAL → NODE_LOCAL → NO_PREF → RACK_LOCAL → ANY. Waits `spark.locality.wait` 3s, per level
  `spark.locality.wait.process|node|rack` (fallback to locality.wait). 3.1+ timer resets only when no task was rejected due to delay scheduling in
  an offer round (`spark.locality.wait.legacyResetOnTaskLaunch` false restores old reset-on-every-launch). Set 0 when data is non-local (cloud storage)
  to avoid idle cores. Rack awareness needs topology (YARN gives it; `spark.storage.replication.topologyMapper`).
- Speculation (`spark.speculation` false): checked every `spark.speculation.interval` 100ms; after `spark.speculation.quantile` 0.75 of tasks
  finished (minFinishedForSpeculation = max(floor(q*numTasks),1)), tasks running > max(`spark.speculation.multiplier` 1.5 × median,
  `spark.speculation.minTaskRuntime` 100ms) become candidates. `spark.speculation.task.duration.threshold` (unset) speculates stages with
  #tasks ≤ slots per executor. 3.4+ efficiency (`spark.speculation.efficiency.enabled` true): only speculate tasks whose data process rate
  < `processRateMultiplier` 0.75 × avg rate, or duration > `longRunTaskFactor` 2.0 × threshold. Single-task stages never speculated unless threshold set.
  Speculative copies never run on same host as original. Pitfall: non-idempotent side effects (external writes) duplicate.
- Exclude-on-failure (formerly blacklist; `HealthTracker`, `TaskSetExcludeList`): `spark.excludeOnFailure.enabled` unset ⇒ off (legacy
  `spark.blacklist.*` keys still mapped as alternatives). Defaults: `task.maxTaskAttemptsPerExecutor` 1, `task.maxTaskAttemptsPerNode` 2,
  `stage.maxFailedTasksPerExecutor` 2, `stage.maxFailedExecutorsPerNode` 2, `application.maxFailedTasksPerExecutor` 2,
  `application.maxFailedExecutorsPerNode` 2, `timeout` default 1h (HealthTracker.DEFAULT_TIMEOUT), `killExcludedExecutors` false
  (`.decommission` false), `application.fetchFailure.enabled` false. Validated: maxTaskAttemptsPerNode < spark.task.maxFailures.
  If all executors excluded for a taskset → wait `spark.scheduler.excludeOnFailure.unschedulableTaskSetTimeout` 120s then abort (dyn-alloc
  may request a new executor). YARN-level: `spark.yarn.executor.launch.excludeOnFailure.enabled` false; `spark.yarn.exclude.nodes`.
- Task reaper (`spark.task.reaper.enabled` false; `killTimeout` -1, `pollingInterval` 10s, `threadDump` true) monitors killed tasks; with
  killTimeout>0 kills the executor JVM if a cancelled task won't die.
- Zombie task sets: after stage resubmission, old attempt's TaskSetManager becomes zombie; its running tasks may still finish & register output.

### SchedulerBackend
- `CoarseGrainedSchedulerBackend` (DriverEndpoint): tracks executors, cores, resources; `defaultParallelism` = `spark.default.parallelism` or
  max(total cores, 2) (local mode: total cores). Waits for `spark.scheduler.minRegisteredResourcesRatio` (YARN/K8s 0.8, standalone 0) or
  `spark.scheduler.maxRegisteredResourcesWaitingTime` 30s before first scheduling. `spark.scheduler.revive.interval` (1s fallback).
- Subclasses: `StandaloneSchedulerBackend`, `YarnClientSchedulerBackend`/`YarnClusterSchedulerBackend`, `KubernetesClusterSchedulerBackend`,
  Mesos coarse/fine (deprecated). `LocalSchedulerBackend` for `local[N]`, `local[*]`, `local[N,maxFailures]`, `local-cluster[n,c,m]` (tests).

### BlockManager & storage (core:storage/)
- Each driver/executor runs `BlockManager`; driver `BlockManagerMasterEndpoint` keeps block locations. Stores: `MemoryStore` (deserialized
  values or serialized bytes, LRU eviction across RDDs not belonging to same RDD), `DiskStore` (files under `spark.local.dir` subdirs,
  `spark.diskStore.subDirectories` 64). Remote fetch via `NettyBlockTransferService`.
- Block ids: rdd_<rdd>_<part>, shuffle_<shuffle>_<map>_<reduce>, broadcast_<id>_piece<n>, taskresult_<tid>, input-* (streaming).
- `spark.local.dir` default `java.io.tmpdir` (/tmp); overridden by SPARK_LOCAL_DIRS (standalone), LOCAL_DIRS (YARN NM dirs), K8s emptyDir/`spark-local-dir-*` volumes.
- Unroll memory `spark.storage.unrollMemoryThreshold` 1 MiB; memory-mapped reads ≥ `spark.storage.memoryMapThreshold` 2m.
- Replication: `_2` storage levels, `spark.storage.replication.policy` RandomBlockReplicationPolicy; `spark.storage.replication.proactive`
  true (since 3.2) re-replicates on executor loss; `spark.storage.maxReplicationFailures` 1.
- Cached blocks on lost executors are recomputed from lineage. `spark.shuffle.service.fetch.rdd.enabled` (false) lets ESS serve disk-persisted RDD
  blocks so dyn-alloc can release executors holding them.
- `spark.storage.cleanupFilesAfterExecutorExit` true (standalone, non-shuffle files). `spark.block.failures.beforeLocationRefresh` 5.

### Broadcast (core:broadcast/TorrentBroadcast.scala)
- Only `TorrentBroadcast` (HttpBroadcast removed in 2.0). Driver serializes value, splits into `spark.broadcast.blockSize` (4m) pieces stored
  in driver BlockManager; executors fetch pieces from driver or peers (BitTorrent-like, random order), cache locally `MEMORY_AND_DISK`.
  `spark.broadcast.compress` true (codec `spark.io.compression.codec`), `spark.broadcast.checksum` true. Value read lazily once per executor.
- `bc.unpersist()` removes executor copies; `bc.destroy()` removes all incl. driver. ContextCleaner removes on GC of the Broadcast object.
- SQL broadcast joins collect to driver first → driver memory pressure (`spark.sql.autoBroadcastJoinThreshold` 10MB in SQLConf).

### Accumulators (core:util/AccumulatorV2.scala)
- `LongAccumulator`, `DoubleAccumulator`, `CollectionAccumulator`, custom `AccumulatorV2` (reset/add/merge/value/copy/isZero). Registered via
  `sc.longAccumulator("name")` (named ones shown in UI). Updates sent with task completion & heartbeats (`spark.executor.heartbeat.dropZeroAccumulatorUpdates` true).
- Exactly-once only for updates inside actions (foreach); inside transformations, retries/speculation/recomputation may double count.
- Internal accumulators back TaskMetrics.

### ContextCleaner (core:ContextCleaner.scala)
- Weak-reference cleanup of RDD/shuffle/broadcast/accumulator/checkpoint state; forces `System.gc()` every `spark.cleaner.periodicGC.interval` 30min
  (important for long-running drivers with large heaps where GC rarely happens → shuffle files accumulate). `spark.cleaner.referenceTracking` true,
  `.blocking` true, `.blocking.shuffle` false, `.cleanCheckpoints` false.

## 2. Memory management
### JVM heap layout (core:memory/UnifiedMemoryManager.scala, default since 1.6; legacy StaticMemoryManager removed in 3.0)
- Reserved = 300 MiB (`RESERVED_SYSTEM_MEMORY_BYTES`). Heap must be ≥ 1.5×reserved = 450 MiB else `INVALID_DRIVER_MEMORY`/`INVALID_EXECUTOR_MEMORY`.
- Unified region M = (heap − 300MiB) × `spark.memory.fraction` (0.6). Storage region R = M × `spark.memory.storageFraction` (0.5) is the
  part of storage immune to eviction by execution. Remaining 40% of usable heap = "user memory" (user data structures, UDF objects, Spark metadata).
  Example 1g heap → (1024−300)×0.6 ≈ 434 MiB unified. Note "heap" = `Runtime.maxMemory` (slightly < -Xmx).
- Borrowing: execution can evict cached blocks down to R; storage can use free execution memory but cannot evict execution. Execution memory
  never spills because of storage.
- Per-task fairness (ExecutionMemoryPool): with N active tasks each task gets between 1/(2N) and 1/N of the execution pool; a task blocks until
  it can get ≥1/(2N), otherwise spills.
- `TaskMemoryManager` (Java) allocates pages for Tungsten consumers (`MemoryConsumer`: UnsafeExternalSorter, BytesToBytesMap, ShuffleExternalSorter);
  page size `spark.buffer.pageSize` default computed: nextPowerOf2(maxTungstenMemory / cores / 16) clamped 1–64 MiB (MemoryManager.scala).
  Memory leaks reported at task end ("Managed memory leak detected"); `spark.unsafe.exceptionOnMemoryLeak` false.
- Off-heap: `spark.memory.offHeap.enabled` false, `spark.memory.offHeap.size` 0 (must be > 0 if enabled). Used by Tungsten execution
  (`MemoryMode.OFF_HEAP`) and `OFF_HEAP` storage level. Off-heap is NOT inside -Xmx and since 3.0 is added to container request on YARN/K8s
  (ResourceProfile totalMem = executorMemory + overhead + offHeap + pysparkMemory).
- Netty direct buffers (shuffle/RPC), thread stacks, metaspace, code cache, native libs (zstd, snappy), Python workers (unless `spark.executor.pyspark.memory`),
  R, Arrow → all come from **memoryOverhead**.

### Container sizing (core:resource/ResourceProfile.scala, YARN Client/YarnAllocator, K8s BasicDriver/ExecutorFeatureStep)
- `spark.executor.memory` 1g, `spark.driver.memory` 1g (client mode: must be set before JVM starts — use `--driver-memory` or spark-defaults, not SparkConf in code).
- Overhead = `spark.{driver,executor}.memoryOverhead` if set, else max(`memoryOverheadFactor` × memory, 384 MiB) (`MEMORY_OVERHEAD_MIN_MIB` 384).
  `spark.executor.memoryOverheadFactor` 0.1, `spark.driver.memoryOverheadFactor` 0.1 (3.3+).
- K8s: `spark.kubernetes.memoryOverheadFactor` 0.1 (deprecated but honoured); for non-JVM apps (PySpark/R) default factor = 0.4
  (`NON_JVM_MEMORY_OVERHEAD_FACTOR`) unless explicitly set. Pod memory request = limit = memory + overhead (+offheap, +pyspark mem).
- YARN container = executorMemory + overhead + offHeap + `spark.executor.pyspark.memory` (unset ⇒ Python unlimited, counted in overhead).
  Must be ≤ `yarn.scheduler.maximum-allocation-mb`, else submission fails ("is above the max threshold"). YARN rounds up to `yarn.scheduler.minimum-allocation-mb` multiple.
  YARN AM (client mode) `spark.yarn.am.memory` 512m, `spark.yarn.am.cores` 1; in cluster mode AM = driver so driver settings apply.
- `spark.executor.pyspark.memory` sets RLIMIT_AS for Python workers (resource module; not on Windows/macOS reliably). `spark.python.worker.memory` 512m
  = Python-side aggregation spill threshold (not a limit). `spark.python.worker.reuse` true, `spark.python.use.daemon` true.
- `spark.driver.cores` 1 (cluster mode only), `spark.executor.cores` 1 per source default (docs: 1 on YARN/K8s; standalone = all worker cores
  if unset, with multiple executors per worker only when set). `spark.cores.max` (standalone/Mesos total cap, unset ⇒ `spark.deploy.defaultCores` Int.MaxValue).
- Rule of thumb: 4–5 cores/executor (HDFS client throughput, GC), heap ≤ ~32 GiB for compressed oops (tuning.md), ≤ 75% of node RAM for Spark (hardware-provisioning.md), JVM > 200 GiB misbehaves.

### Spilling & sort
- `ExternalSorter` (sort shuffle, map-side combine), `ExternalAppendOnlyMap` (reduce-side aggregation, cogroup), `UnsafeExternalSorter` (SQL);
  spill when execution memory can't be acquired; initial threshold `spark.shuffle.spill.initialMemoryThreshold` 5 MiB, batches `spark.shuffle.spill.batchSize` 10000,
  forced spill `spark.shuffle.spill.numElementsForceSpillThreshold` Integer.MAX_VALUE. `spark.shuffle.spill.compress` true. Metrics: "Spill (memory)" (deserialized size) / "Spill (disk)".
- `spark.shuffle.sort.useRadixSort` true; `spark.shuffle.sort.initialBufferSize` 4096; `spark.unsafe.sorter.spill.reader.buffer.size` 1 MiB.

### Storage levels & persistence
- `cache()` = `persist(MEMORY_ONLY)` for RDD; Dataset `cache()` = MEMORY_AND_DISK (SQL). Levels: MEMORY_ONLY, MEMORY_ONLY_SER, MEMORY_AND_DISK,
  MEMORY_AND_DISK_SER, DISK_ONLY, DISK_ONLY_2/_3, *_2 replicated, OFF_HEAP. In Python, data is always serialized (pickled).
- `spark.rdd.compress` false (compress serialized partitions). MEMORY_ONLY partitions that don't fit are recomputed (not spilled).
- Serialization: `spark.serializer` default `org.apache.spark.serializer.JavaSerializer`; Kryo recommended: `org.apache.spark.serializer.KryoSerializer`
  — `spark.kryo.registrationRequired` false, `spark.kryo.registrator`, `spark.kryo.classesToRegister`, `spark.kryo.unsafe` **true** (3.5 source & docs),
  `spark.kryo.pool` true, `spark.kryo.referenceTracking` true, `spark.kryoserializer.buffer` 64k, `spark.kryoserializer.buffer.max` 64m
  (raise on "Buffer overflow"; must be < 2048m). Spark SQL uses its own UnsafeRow encoders; serializer matters for RDD shuffle/cache & closures (closures always JavaSerializer).
  `spark.serializer.objectStreamReset` 100.

## 3. Shuffle
### SortShuffleManager (core:shuffle/sort/SortShuffleManager.scala; only built-in; `spark.shuffle.manager` "sort", alias "tungsten-sort")
- Writer selection in `registerShuffle`:
  1. `BypassMergeSortShuffleWriter` if no map-side combine and numPartitions ≤ `spark.shuffle.sort.bypassMergeThreshold` (200) — one file per reduce partition, then concatenated (many open files, buffers `spark.shuffle.file.buffer` 32k each).
  2. `UnsafeShuffleWriter` ("serialized"/tungsten-sort) if serializer supports relocation of serialized objects (Kryo, SQL UnsafeRowSerializer; NOT JavaSerializer),
     no map-side combine, numPartitions ≤ 16,777,216 (`PackedRecordPointer.MAXIMUM_PARTITION_ID`+1). Sorts 8-byte record pointers (radix); `ShuffleExternalSorter`;
     fast spill merge via NIO transferTo (`spark.shuffle.unsafe.fastMergeEnabled` true, `spark.file.transferTo` true); `spark.shuffle.unsafe.file.output.buffer` 32k.
  3. `SortShuffleWriter` otherwise (ExternalSorter, supports aggregation).
- Output per map task: one data file + one index file (+ checksum file when `spark.shuffle.checksum.enabled` true, algorithm ADLER32 → diagnoses corruption cause).
  Plugin API `spark.shuffle.sort.io.plugin.class` = `LocalDiskShuffleDataIO` (ShuffleDataIO for remote shuffle services).
- Compression: `spark.shuffle.compress` true; `spark.io.compression.codec` lz4 (options lz4, lzf, snappy, zstd; short names or class);
  `spark.io.compression.lz4.blockSize` 32k, `snappy.blockSize` 32k, `zstd.level` 1, `zstd.bufferSize` 32k, `zstd.bufferPool.enabled` true.
  `spark.shuffle.detectCorrupt` true (`.useExtraMemory` false).
- Reader: `BlockStoreShuffleReader` → `ShuffleBlockFetcherIterator`: `spark.reducer.maxSizeInFlight` 48m, `spark.reducer.maxReqsInFlight` Int.MaxValue,
  `spark.reducer.maxBlocksInFlightPerAddress` Int.MaxValue (lower e.g. 100s to protect ESS), blocks > `spark.network.maxRemoteBlockSizeFetchToMem` (200m) streamed to disk.
  Host-local disk reads: `spark.shuffle.readHostLocalDisk` true (reads other executors' files on same host directly; needs ESS or shuffle tracking).
  Batch fetch of contiguous blocks (SQL AQE `spark.sql.adaptive.fetchShuffleBlocksInBatch`).
- Network retries (TransportConf, module prefix `spark.shuffle.io.*` / `spark.rpc.io.*`): `maxRetries` 3, `retryWait` 5s (total ≈15s per fetch),
  `numConnectionsPerPeer` 1, `connectionTimeout` = `spark.network.timeout` (120s), `io.mode` NIO (EPOLL/KQUEUE/AUTO options), `preferDirectBufs` true,
  `serverThreads`/`clientThreads` 0 = 2×cores, `spark.shuffle.maxAttemptsOnNettyOOM` 10, `spark.shuffle.io.backLog`. `spark.port.maxRetries` 16.
- Registration with ESS: `spark.shuffle.registration.timeout` 5000ms, `.maxAttempts` 3. `spark.shuffle.useOldFetchProtocol` false (true needed with ESS < 3.0).

### External Shuffle Service (ESS)
- `spark.shuffle.service.enabled` false; port `spark.shuffle.service.port` 7337; name `spark.shuffle.service.name` "spark_shuffle" (3.2+, run multiple versions).
  Serves shuffle files (and disk RDD blocks if `fetch.rdd.enabled`) after executors exit → required for safe dynamic allocation on YARN.
- Implementations: `core:deploy/ExternalShuffleService.scala` (standalone/Mesos; `start-shuffle-service.sh`), YARN NodeManager aux service
  `common/network-yarn/.../YarnShuffleService.java` (jar `yarn/spark-<ver>-yarn-shuffle.jar`; yarn-site: `yarn.nodemanager.aux-services=spark_shuffle`,
  `yarn.nodemanager.aux-services.spark_shuffle.class=org.apache.spark.network.yarn.YarnShuffleService`; raise NM heap `YARN_HEAPSIZE`).
  K8s has NO built-in ESS → use shuffle tracking/decommission.
- ESS state DB for recovery: `spark.shuffle.service.db.enabled` true, `spark.shuffle.service.db.backend` LEVELDB (ROCKSDB option);
  `spark.shuffle.service.index.cache.size` 100m; `spark.shuffle.service.removeShuffle` false (3.3+: delete shuffle files via ESS when shuffle GC'd);
  YARN: `spark.yarn.shuffle.stopOnFailure` false, `spark.yarn.shuffle.server.recovery.disabled` false. Server-side `spark.shuffle.maxChunksBeingTransferred` Long.MAX,
  `spark.shuffle.server.chunkFetchHandlerThreadsPercent`.
- Auth: ESS must share `spark.authenticate` settings; on YARN secret per app is passed automatically.

### Push-based shuffle ("Magnet", SPARK-30602; YARN + ESS only)
- Client `spark.shuffle.push.enabled` false; server `spark.shuffle.push.server.mergedShuffleFileManagerImpl` =
  `org.apache.spark.network.shuffle.RemoteBlockPushResolver` (default NoOpMergedShuffleFileManager = disabled).
- Map tasks (after writing) push blocks (`ShuffleBlockPusher`; ≤ `spark.shuffle.push.maxBlockSizeToPush` 1m, batches `maxBlockBatchSize` 3m) to
  merger ESSs selected by driver (`maxRetainedMergerLocations` 500; needs ≥ max(`mergersMinStaticThreshold` 5, `mergersMinThresholdRatio` 0.05×partitions) mergers).
  Driver finalizes merge after `spark.shuffle.push.finalize.timeout` 10s (only waits if shuffle ≥ `minShuffleSizeToWait` 500m and `minCompletedPushRatio` 1.0 not reached);
  reducers read merged chunks (`spark.shuffle.push.server.minChunkSizeInMergedShuffleFile` 2m, `mergedIndexCacheSize` 100m) + unmerged blocks as fallback
  (`PushBasedFetchHelper`). Best-effort: failure to merge falls back to normal fetch. Not beneficial for small/short shuffles. Requires
  `spark.shuffle.service.enabled`, not compatible with `spark.shuffle.useOldFetchProtocol`, `Utils.isPushBasedShuffleEnabled` silently disables it (warning) unless master=yarn AND ESS enabled AND
  `spark.io.encryption.enabled`=false AND serializer supports relocation (Kryo/SQL).

### Shuffle tracking & decommissioning
- `spark.dynamicAllocation.shuffleTracking.enabled` **true** (default since 3.4): without ESS, `ExecutorMonitor` keeps executors holding live shuffle
  data until shuffle is GC'd or `spark.dynamicAllocation.shuffleTracking.timeout` (Long.MaxValue = never) — executors may linger; set timeout for long apps.
- Graceful decommission (3.1+): `spark.decommission.enabled` false; `spark.storage.decommission.enabled` false; when both on (3.4+ default sub-flags true):
  `spark.storage.decommission.shuffleBlocks.enabled` true (migrate shuffle files to peers, `.maxThreads` 8, `.maxDiskSize` opt),
  `spark.storage.decommission.rddBlocks.enabled` true (`maxReplicationFailuresPerBlock` 3, `replicationReattemptInterval` 30s),
  `spark.storage.decommission.fallbackStorage.path` (e.g. s3a://…/ for last resort; `cleanUp` false). `BlockManagerDecommissioner`, `FallbackStorage`.
  Trigger: signal `spark.executor.decommission.signal` PWR (K8s preStop `/opt/decom.sh` = `spark.kubernetes.decommission.script`), standalone worker `spark.worker.decommission.signal` PWR,
  dyn-alloc scale-down uses decommission when enabled. `spark.executor.decommission.killInterval` / `forceKillTimeout` (unset).
  Master UI decommission `spark.master.ui.decommission.allow.mode` LOCAL.
- Fetch failures from decommissioned executors: `spark.stage.ignoreDecommissionFetchFailure` false; `spark.scheduler.maxRetainedRemovedDecommissionExecutors` 0.

## 4. Dynamic allocation (core:ExecutorAllocationManager.scala, core:scheduler/dynalloc/ExecutorMonitor.scala)
- Supported: YARN, K8s, standalone, Mesos coarse. `spark.dynamicAllocation.enabled` false. Validation requires one of: ESS enabled; shuffle tracking
  (default true → basically always satisfied in 3.5); decommission + shuffleBlocks; or ShuffleDataIO with reliable storage. Ratio must be in (0,1].
- Configs: `minExecutors` 0, `initialExecutors` = minExecutors (also ≥ `spark.executor.instances` if set → max of three), `maxExecutors` Int.MaxValue,
  `executorAllocationRatio` 1.0, `schedulerBacklogTimeout` 1s, `sustainedSchedulerBacklogTimeout` = schedulerBacklogTimeout,
  `executorIdleTimeout` 60s, `cachedExecutorIdleTimeout` Integer.MAX_VALUE (s) = executors with cached blocks never released by default.
- Scale-up: when tasks pending for backlogTimeout, request 1, then 2, 4, 8… each sustained interval (exponential), capped by target
  maxNeeded = ceil((pending+running tasks) × ratio / tasksPerExecutor) where tasksPerExecutor = executor cores / task cpus (per ResourceProfile).
  Speculative tasks counted. Unschedulable tasksets due to exclusion add executors.
- Scale-down: executor idle > idleTimeout (no running tasks, no cached blocks [or cachedIdleTimeout], no tracked shuffle) → killed or decommissioned.
- Each ResourceProfile has independent targets. Streaming has separate `spark.streaming.dynamicAllocation.*` (mutually exclusive).
- Gotchas: `spark.executor.instances` + dyn alloc → initial count only; low maxExecutors protects shared queues; large `--num-executors` with dyn alloc logs warning.
  K8s: `spark.kubernetes.allocation.batch.size` 5, `batch.delay` 1s, `spark.kubernetes.allocation.maxPendingPods` Int.MaxValue,
  `spark.kubernetes.dynamicAllocation.deleteGracePeriod` 5s, `spark.kubernetes.allocation.executor.timeout` 600s (pending pod timeout).

## 5. Stage-level scheduling, ResourceProfiles, GPUs (core:resource/)
- `ResourceProfileBuilder` + `ExecutorResourceRequests` (cores, memory, memoryOverhead, offHeap, pysparkMemory, custom resource amount/discoveryScript/vendor)
  + `TaskResourceRequests` (cpus, resource amount) → `rdd.withResources(rp)`; RDD API only (Scala/Java/Python), not DataFrame (3.5).
- With dyn alloc (YARN, K8s, standalone): new executors acquired per profile, exact match only; executors never reused across profiles.
  Without dyn alloc (3.4 standalone; 3.5 YARN & K8s too): only `TaskResourceProfile` (task requests) allowed, running on default-profile executors.
- Conflicting profiles in one stage (e.g. join of two RDDs) error unless `spark.scheduler.resource.profileMergeConflicts` true (merges with max).
- `ResourceProfileManager` validates; DEFAULT_RESOURCE_PROFILE_ID 0. Profile id shown in UI (Stages, Executors).
- GPU/custom resources: `spark.executor.resource.{name}.amount`, `.discoveryScript` (must print JSON `{"name":"gpu","addresses":["0","1"]}`;
  example `examples/src/main/scripts/getGpusResources.sh`), `.vendor` (K8s device plugin e.g. nvidia.com); `spark.driver.resource.{name}.*`;
  `spark.task.resource.{name}.amount` (fractional ≤1 allowed: 0.25 ⇒ 4 tasks share one GPU; >1 must be integer). Task sees `TaskContext.resources()`
  (`BarrierTaskContext` too). Custom discovery `spark.resources.discoveryPlugin` (ResourceDiscoveryPlugin). Standalone: `spark.worker.resource.{name}.*`,
  `spark.worker.resourcesFile`, `spark.driver.resourcesFile`. YARN maps gpu→`yarn.io/gpu` (`spark.yarn.resourceGpuDeviceName`), fpga→`yarn.io/fpga`;
  other resources via `spark.yarn.{executor,driver,am}.resource.*` (YARN 3.1+). Executor cores still limit slots: slots = min(cores/task.cpus, resource/amount).

## 6. Deployment
### spark-submit (core:deploy/SparkSubmit.scala, SparkSubmitArguments.scala; launcher/ `SparkLauncher`, `InProcessLauncher`)
- `bin/spark-submit` → `spark-class` → `org.apache.spark.launcher.Main` builds command → `SparkSubmit`. Options: `--master` (local[*], spark://h:7077,
  yarn, k8s://https://h:443, mesos://), `--deploy-mode client|cluster` (`spark.submit.deployMode` "client"), `--class`, `--name`, `--jars`, `--packages`
  (Ivy; `--exclude-packages`, `--repositories`, `spark.jars.ivy`, `spark.jars.ivySettings`), `--py-files`, `--files`, `--archives` (`#alias` unpack),
  `--conf k=v`, `--properties-file` (default conf/spark-defaults.conf), `--driver-memory`, `--driver-java-options`, `--driver-library-path`,
  `--driver-class-path`, `--executor-memory`, `--proxy-user`, `--driver-cores`, `--supervise` (standalone/Mesos cluster mode), `--kill`/`--status` (standalone/Mesos/K8s cluster mode),
  `--total-executor-cores` (standalone & Mesos only), `--executor-cores` (standalone/YARN/K8s), `--num-executors` (YARN/K8s; default 2 =
  `SchedulerBackendUtils.DEFAULT_NUMBER_EXECUTORS`; with dyn alloc initial ≥ NUM), `--principal`/`--keytab` (YARN/K8s), `--queue` (YARN),
  `--remote sc://host:port` (Spark Connect, experimental), `--verbose`, `--version`.
- Precedence: SparkConf set in code > spark-submit flags/--conf > properties file. `spark.driver.extraJavaOptions` cannot set -Xmx (use driver memory);
  in client mode driver JVM options must be via `--driver-java-options` / defaults file. `spark.{driver,executor}.extraClassPath`, `extraLibraryPath`,
  `userClassPathFirst` (false; experimental conflict resolution). `spark.submit.proxyUser.allowCustomClasspathInClusterMode` false.
- `spark.jars`, `spark.files`, `spark.archives` distributed; `SparkFiles.get(name)`; `spark.files.overwrite` false, `spark.files.useFetchCache` true,
  `spark.files.fetchTimeout` 60s. `local:` URI = already present on every node (no upload).
- Client mode: driver in submitting process (spark-shell/notebooks; driver must be network-reachable from executors; `spark.driver.host`, `spark.driver.port` 0=random,
  `spark.driver.bindAddress`, `spark.blockManager.port` 0, `spark.driver.blockManager.port`). Cluster mode: driver runs inside cluster (YARN AM / K8s pod / standalone worker).
  Python apps in standalone cluster mode not supported.

### YARN (resource-managers/yarn; docs/running-on-yarn.md)
- `--master yarn`; `HADOOP_CONF_DIR`/`YARN_CONF_DIR` must point to client configs. `Client.scala` uploads to staging dir
  `spark.yarn.stagingDir` (default FS home) `/.sparkStaging/<appId>` (deleted unless `spark.yarn.preserve.staging.files` true), localizes
  `__spark_conf__` (zip of Hadoop+Spark conf) and `__spark_libs__`. If neither `spark.yarn.jars` nor `spark.yarn.archive` set → warns and zips &
  uploads all `$SPARK_HOME/jars` every submit (slow!). Put jars on HDFS: `spark.yarn.archive=hdfs:///spark/spark-libs.zip` (uncompressed zip/jar of jars, cached by NM
  PUBLIC visibility if world-readable) or `spark.yarn.jars=hdfs:///spark/jars/*`.
- `ApplicationMaster` (deploy/yarn/ApplicationMaster.scala): cluster mode runs user main in AM ("Driver" thread; waits `spark.yarn.am.waitTime` 100s for SparkContext);
  client mode runs `ExecutorLauncher`. `YarnAllocator` requests containers (heartbeat `spark.yarn.scheduler.heartbeat.interval-ms` 3s,
  `initial-allocation.interval` 200ms when pending), `spark.yarn.containerLauncherMaxThreads` 25.
- Attempts: `spark.yarn.maxAppAttempts` (unset ⇒ `yarn.resourcemanager.am.max-attempts`, typically 2) — beware re-running non-idempotent jobs; `spark.yarn.am.attemptFailuresValidityInterval`.
- App fails when executor failures ≥ `spark.executor.maxNumFailures` (3.5 name; old `spark.yarn.max.executor.failures` deprecated) default max(3, 2×numExecutors)
  (numExecutors = maxExecutors with dyn alloc, capped to avoid overflow) — core:deploy/ExecutorFailureTracker.scala; window `spark.executor.failuresValidityInterval`
  (old `spark.yarn.executor.failuresValidityInterval` deprecated).
- Queue `spark.yarn.queue` "default"; `spark.yarn.tags`, `spark.yarn.priority`, `spark.yarn.applicationType` "SPARK", node labels `spark.yarn.am.nodeLabelExpression`,
  `spark.yarn.executor.nodeLabelExpression`. `spark.yarn.submit.waitAppCompletion` true (cluster mode client waits), `spark.yarn.report.interval` 1s.
  `spark.yarn.dist.{archives,files,jars,pyFiles}`, `spark.yarn.dist.forceDownloadSchemes`, `spark.yarn.submit.file.replication`, `spark.yarn.user.classpath.first` false,
  `spark.yarn.populateHadoopClasspath`, `spark.yarn.unmanagedAM.enabled` false, `spark.yarn.am.clientModeTreatDisconnectAsFailed` false,
  `spark.yarn.am.clientModeExitOnError` false, `spark.yarn.am.extraJavaOptions`, `spark.yarn.am.memoryOverhead`.
- Env: `spark.yarn.appMasterEnv.X` (cluster-mode driver env), `spark.executorEnv.X`.
- Logs: with `yarn.log-aggregation-enable`, `yarn logs -applicationId <id>`; else under `yarn.nodemanager.log-dirs`. Rolling for long-running apps:
  `spark.yarn.rolledLog.includePattern`/`excludePattern` + YARN `rolling-monitoring-interval`. Use `spark.yarn.historyServer.address` (+`allowTracking` false)
  to link RM UI to SHS. Custom log URL `spark.history.custom.executor.log.url` with {{HTTP_SCHEME}}, {{NM_HOST}}, {{NM_PORT}}, {{CONTAINER_ID}}, {{FILE_NAME}}…
- YARN exit codes in `YarnAllocator`: -104 PMEM_EXCEEDED "Container killed by YARN for exceeding physical memory limits … Consider boosting
  spark.executor.memoryOverhead"; -103 VMEM_EXCEEDED (disable `yarn.nodemanager.vmem-check-enabled` / raise `vmem-pmem-ratio`, YARN-4714); preemption (-102) not counted against app.
- Kerberos: `--principal/--keytab` (`spark.kerberos.principal/keytab`): AM logs in and periodically obtains new delegation tokens
  (`HadoopDelegationTokenManager`; renew at `spark.security.credentials.renewalRatio` 0.75 of lifetime, retry `spark.security.credentials.retryWait` 1h),
  distributes to executors. Without keytab, tokens from kinit expire (max lifetime typically 7d) → long-running apps fail.
  `spark.kerberos.renewal.credentials` keytab (or ccache), `spark.kerberos.relogin.period` 1m, `spark.kerberos.access.hadoopFileSystems` (extra secure FS URIs),
  `spark.yarn.kerberos.renewal.excludeHadoopFileSystems`, `spark.security.credentials.{hadoopfs,hive,hbase,kafka}.enabled` true; custom providers via
  ServiceLoader `o.a.s.security.HadoopDelegationTokenProvider`. Debug: `HADOOP_JAAS_DEBUG=true`, `-Dsun.security.krb5.debug=true`, `spark.yarn.am.tokenConfRegex`.
- Proxy user `--proxy-user` cannot be combined with keytab/principal.

### Kubernetes (resource-managers/kubernetes/core; docs/running-on-kubernetes.md)
- `--master k8s://https://<apiserver>:<port>`; spark-submit creates driver pod (cluster mode) via fabric8 client (`KubernetesClientApplication`), driver creates
  executor pods directly (`ExecutorPodsAllocator`), headless driver Service (`spark.kubernetes.driver.service.deleteOnTermination` true), ConfigMap with conf
  (`spark.kubernetes.configMap.maxSize` 1 MiB), executor pods ownerReference the driver pod → GC on driver deletion. Driver pod persists after completion (Completed) for logs.
- Images: `bin/docker-image-tool.sh -r <repo> -t <tag> [-p python Dockerfile] [-R R Dockerfile] build|push`; `spark.kubernetes.container.image`
  (driver/executor overrides), `pullPolicy` IfNotPresent, `pullSecrets`. Namespace `spark.kubernetes.namespace` "default"; context `spark.kubernetes.context`.
- RBAC: driver serviceAccount (`spark.kubernetes.authenticate.driver.serviceAccountName`) needs create/get/list/watch/delete on pods, services, configmaps, PVCs.
- Dependencies: `local://` paths inside image; client-local files in cluster mode uploaded to `spark.kubernetes.file.upload.path` (HCFS, e.g. s3a://); `--packages` resolved in driver.
- Resources: `spark.kubernetes.{driver,executor}.request.cores` (fractional, e.g. 0.5) / `limit.cores`; memory request=limit=heap+overhead(+offheap,+pyspark).
  Overhead factor default 0.1 JVM / 0.4 non-JVM. `spark.kubernetes.local.dirs.tmpfs` false (true → emptyDir medium Memory counted against pod memory).
- Pod templates `spark.kubernetes.{driver,executor}.podTemplateFile` + `podTemplateContainerName` (Spark overwrites some fields: name, namespace, image, resources, env,
  restartPolicy Never, owner refs…). Feature steps `spark.kubernetes.{driver,executor}.pod.featureSteps` (custom KubernetesFeatureConfigStep, e.g. Volcano `VolcanoFeatureStep`).
- Volumes `spark.kubernetes.{driver|executor}.volumes.[hostPath|emptyDir|nfs|persistentVolumeClaim].<name>.mount.path|readOnly|subPath` and `.options.*`;
  PVC `claimName=OnDemand` (+storageClass, sizeLimit) per executor; volume names prefixed `spark-local-dir-` become local dirs (shuffle/spill).
  3.4+: `spark.kubernetes.driver.ownPersistentVolumeClaim` true, `reusePersistentVolumeClaim` true (reuse on-demand PVCs incl. their shuffle data),
  `waitToReusePersistentVolumeClaim` false (PVC-oriented allocation).
- Secrets `spark.kubernetes.{driver,executor}.secrets.<name>=<mountPath>`, `secretKeyRef.<ENV>=<name>:<key>`; labels/annotations/env/node selectors via
  `spark.kubernetes.{driver,executor}.label.*`, `.annotation.*`, `spark.kubernetes.driverEnv.*`, `spark.executorEnv.*`, `spark.kubernetes.node.selector.*`.
- Scheduling: `spark.kubernetes.scheduler.name` (Volcano/YuniKorn), priority classes via templates; `spark.kubernetes.allocation.pods.allocator` direct (or statefulset).
- Pod lifecycle: `spark.kubernetes.executor.deleteOnTermination` true (false for debugging), `spark.kubernetes.submission.waitAppCompletion` true,
  `spark.kubernetes.report.interval` 1s, API watch + polling (`apiPollingInterval` 30s), `spark.kubernetes.executor.missingPodDetectDelta`,
  `spark.kubernetes.executor.checkAllContainers` false (sidecars). Manage: `spark-submit --kill|--status <namespace>:<driver-pod-glob> --master k8s://…`.
- Dyn alloc on K8s: no ESS → relies on `shuffleTracking` (default on) or decommission w/ shuffle migration; executors with live shuffle data are not removed.
- Executor rolling (3.3+): `spark.plugins=org.apache.spark.scheduler.cluster.k8s.ExecutorRollPlugin`, `spark.kubernetes.executor.rollInterval` 0 (disabled),
  `rollPolicy` OUTLIER (ID, ADD_TIME, TOTAL_GC_TIME, TOTAL_DURATION, AVERAGE_DURATION, FAILED_TASKS, PEAK_JVM_ONHEAP_MEMORY, PEAK_JVM_OFFHEAP_MEMORY,
  TOTAL_SHUFFLE_WRITE, DISK_USED, OUTLIER, OUTLIER_NO_FALLBACK), `minTasksPerExecutorBeforeRolling` 0; decommissions one executor per interval.
- Decommission: `spark.decommission.enabled` → preStop hook runs `/opt/decom.sh` sending SIGPWR; optional `spark.kubernetes.executor.decommissionLabel`(+Value).
- Kerberos on K8s: `spark.kubernetes.kerberos.krb5.path|krb5.configMapName`, `spark.kubernetes.hadoop.configMapName`, `spark.kubernetes.kerberos.tokenSecret.name|itemKey`.
- Client mode on K8s: set `spark.driver.host` (e.g. headless service), `spark.kubernetes.driver.pod.name` so executors get ownerRef for GC.
- IPv6/dual-stack: `spark.kubernetes.driver.service.ipFamilyPolicy` SingleStack, `ipFamilies` IPv4.

### Standalone (core:deploy/master/Master.scala, deploy/worker/Worker.scala; docs/spark-standalone.md)
- `sbin/start-master.sh`, `start-worker.sh spark://host:7077`, `start-all.sh` (conf/workers + ssh), `start-history-server.sh`, `start-shuffle-service.sh`.
  Ports: master 7077, master UI `spark.master.ui.port` 8080, worker UI 8081, REST submission `spark.master.rest.port` 6066 (`spark.master.rest.enabled` false; unauthenticated!).
- Scheduling: FIFO across apps; `spark.deploy.spreadOut` true (spread executors over workers vs consolidate), `spark.deploy.defaultCores` Int.MaxValue
  (set to stop one app grabbing whole cluster), `spark.cores.max`, `spark.executor.cores` (allows multiple executors per worker).
- HA: `spark.deploy.recoveryMode` NONE | ZOOKEEPER (`spark.deploy.zookeeper.url`, `.dir`) | FILESYSTEM (`spark.deploy.recoveryDirectory`) | CUSTOM (`recoveryMode.factory`);
  multiple masters `spark://m1:7077,m2:7077`. `spark.worker.timeout` 60s; `spark.dead.worker.persistence` 15; `spark.deploy.retainedApplications` 200, `retainedDrivers` 200;
  `spark.deploy.maxExecutorRetries` 10 (app removed after repeated executor failures w/o any running executor).
- Worker: `SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY`, `SPARK_WORKER_DIR`, `spark.worker.cleanup.enabled` false (interval 1800s, `appDataTtl` 7d),
  `spark.worker.ui.retainedExecutors` 1000, `--supervise` restarts driver on non-zero exit (`spark.driver.supervise` false). `spark.standalone.submit.waitAppCompletion` false.
- Executor log rolling (standalone): `spark.executor.logs.rolling.strategy` ""(off)|time|size, `.time.interval` daily, `.maxSize` 1 MiB (bytes), `.maxRetainedFiles` -1, `.enableCompression` false.

### Mesos — deprecated since 3.2 (MesosClusterDispatcher, coarse/fine-grained); avoid for new deployments.

## 7. Config reference (defaults verified in source; "opt" = no default/unset)
Application / driver / executor (internal/config/package.scala)
- spark.app.name (required) · spark.master · spark.submit.deployMode = client · spark.driver.memory = 1g · spark.driver.cores = 1
- spark.driver.memoryOverhead = opt (max(0.1×mem,384m)) · spark.driver.memoryOverheadFactor = 0.1 · spark.driver.maxResultSize = 1g
- spark.driver.extraJavaOptions / extraClassPath / extraLibraryPath = opt · spark.driver.userClassPathFirst = false · spark.driver.supervise = false
- spark.driver.host = local canonical hostname · spark.driver.port = 0 · spark.driver.bindAddress → driver.host · spark.blockManager.port = 0
- spark.driver.log.persistToDfs.enabled = false (`spark.driver.log.dfsDir`; client-mode driver logs → SHS) · spark.log.level = opt (3.5: overrides log level at startup)
- spark.executor.memory = 1g · spark.executor.cores = 1 · spark.executor.instances = opt · spark.executor.memoryOverhead = opt · spark.executor.memoryOverheadFactor = 0.1
- spark.executor.pyspark.memory = opt · spark.executor.extraJavaOptions = opt (no -Xmx; use spark.executor.memory) · spark.executor.userClassPathFirst = false
- spark.executor.heartbeatInterval = 10s · spark.executor.heartbeat.maxFailures = 60 · spark.executor.allowSparkContext = false
- spark.executor.killOnFatalError.depth = 5 · spark.executor.processTreeMetrics.enabled = false · spark.executor.metrics.pollingInterval = 0 (sample at heartbeat)
- spark.executor.metrics.fileSystemSchemes = file,hdfs · spark.executor.maxNumFailures = opt · spark.executor.failuresValidityInterval = opt
- spark.cores.max = opt · spark.default.parallelism = (not a ConfigEntry) cluster: max(total cores,2); local: cores · spark.task.cpus = 1 · spark.task.maxFailures = 4
- spark.memory.fraction = 0.6 · spark.memory.storageFraction = 0.5 · spark.memory.offHeap.enabled = false · spark.memory.offHeap.size = 0 · spark.buffer.pageSize = opt(computed)
- spark.local.dir = java.io.tmpdir · spark.plugins = Nil · spark.extraListeners = opt · spark.jars/files/archives = Nil · spark.jars.packages = Nil
- spark.files.maxPartitionBytes = 128m · spark.files.openCostInBytes = 4m · spark.files.ignoreCorruptFiles = false · spark.files.ignoreMissingFiles = false
  (3.5.4+: AccessControlException/BlockMissingException always fail even if ignoreCorruptFiles) · spark.hadoopRDD.ignoreEmptySplits = true (3.2+)
- spark.redaction.regex = (?i)secret|password|token|access[.]?key|credential · spark.redaction.string.regex = opt
Network / RPC (Network.scala, TransportConf)
- spark.network.timeout = 120s (fallback for rpc.askTimeout, rpc.lookupTimeout, shuffle/rpc io.connectionTimeout, blockManagerHeartbeatTimeoutMs)
- spark.network.timeoutInterval = 60s · spark.rpc.message.maxSize = 128 (MiB) · spark.rpc.askTimeout = opt(→network.timeout) · spark.rpc.lookupTimeout = opt
- spark.rpc.connect.threads = 64 · spark.rpc.io.numConnectionsPerPeer = 1 · spark.rpc.io.threads = opt · spark.rpc.netty.dispatcher.numThreads = opt
- spark.port.maxRetries = 16 · spark.network.io.preferDirectBufs = true · spark.network.sharedByteBufAllocators.enabled = true · spark.network.maxRemoteBlockSizeFetchToMem = 200m
Scheduling / speculation / locality
- spark.scheduler.mode = FIFO · spark.scheduler.allocation.file = opt · spark.scheduler.minRegisteredResourcesRatio = opt (0.8 YARN/K8s, 0 otherwise)
- spark.scheduler.maxRegisteredResourcesWaitingTime = 30s · spark.scheduler.revive.interval = opt(1s) · spark.scheduler.listenerbus.eventqueue.capacity = 10000
- spark.scheduler.listenerbus.logSlowEvent = true (threshold 1s) · spark.locality.wait = 3s (.process/.node/.rack fallback) · spark.locality.wait.legacyResetOnTaskLaunch = false
- spark.speculation = false · .interval = 100ms · .multiplier = 1.5 · .quantile = 0.75 · .minTaskRuntime = 100ms · .task.duration.threshold = opt
- spark.speculation.efficiency.enabled = true · .processRateMultiplier = 0.75 · .longRunTaskFactor = 2.0
- spark.stage.maxConsecutiveAttempts = 4 (DAGScheduler const) · spark.stage.maxAttempts = Int.MaxValue · spark.barrier.sync.timeout = 365d
- spark.excludeOnFailure.enabled = opt(off) · .timeout = opt(1h) · .task.maxTaskAttemptsPerExecutor = 1 · .task.maxTaskAttemptsPerNode = 2
- .stage.maxFailedTasksPerExecutor = 2 · .stage.maxFailedExecutorsPerNode = 2 · .application.maxFailedTasksPerExecutor = 2 · .application.maxFailedExecutorsPerNode = 2
- .killExcludedExecutors = false · .application.fetchFailure.enabled = false · spark.scheduler.excludeOnFailure.unschedulableTaskSetTimeout = 120s
- spark.task.reaper.enabled = false · spark.task.maxDirectResultSize = 1m
Dynamic allocation
- spark.dynamicAllocation.enabled = false · minExecutors = 0 · initialExecutors = minExecutors · maxExecutors = Int.MaxValue · executorAllocationRatio = 1.0
- schedulerBacklogTimeout = 1s · sustainedSchedulerBacklogTimeout = backlogTimeout · executorIdleTimeout = 60s · cachedExecutorIdleTimeout = Integer.MAX_VALUE s
- shuffleTracking.enabled = true · shuffleTracking.timeout = Long.MaxValue
Shuffle
- spark.shuffle.manager = sort · spark.shuffle.compress = true · spark.shuffle.spill.compress = true · spark.shuffle.file.buffer = 32k · spark.shuffle.unsafe.file.output.buffer = 32k
- spark.shuffle.spill.diskWriteBufferSize = 1m · spark.shuffle.sort.bypassMergeThreshold = 200 · spark.shuffle.accurateBlockThreshold = 100m
- spark.shuffle.minNumPartitionsToHighlyCompress = 2000 · spark.shuffle.mapOutput.minSizeForBroadcast = 512k · spark.shuffle.mapOutput.dispatcher.numThreads = 8
- spark.shuffle.mapOutput.parallelAggregationThreshold = 10000000 · spark.shuffle.mapStatus.compression.codec = zstd · spark.shuffle.checksum.enabled = true (ADLER32)
- spark.shuffle.detectCorrupt = true · spark.shuffle.sync = false · spark.shuffle.reduceLocality.enabled = true · spark.shuffle.readHostLocalDisk = true
- spark.shuffle.io.maxRetries = 3 · spark.shuffle.io.retryWait = 5s · spark.shuffle.io.numConnectionsPerPeer = 1 · spark.shuffle.io.mode = NIO
- spark.reducer.maxSizeInFlight = 48m · spark.reducer.maxReqsInFlight = Int.MaxValue · spark.reducer.maxBlocksInFlightPerAddress = Int.MaxValue
- spark.shuffle.service.enabled = false · .port = 7337 · .name = spark_shuffle · .db.enabled = true · .db.backend = LEVELDB · .fetch.rdd.enabled = false · .removeShuffle = false
- spark.shuffle.service.index.cache.size = 100m · spark.shuffle.registration.timeout = 5000ms · .maxAttempts = 3 · spark.shuffle.useOldFetchProtocol = false
- spark.shuffle.push.enabled = false (+server mergedShuffleFileManagerImpl) · spark.shuffle.sort.io.plugin.class = LocalDiskShuffleDataIO
Compression / serialization / IO
- spark.io.compression.codec = lz4 · lz4.blockSize = 32k · snappy.blockSize = 32k · zstd.level = 1 · zstd.bufferSize = 32k · zstd.bufferPool.enabled = true
- spark.broadcast.compress = true · spark.broadcast.blockSize = 4m · spark.broadcast.checksum = true · spark.rdd.compress = false · spark.checkpoint.compress = false
- spark.serializer = JavaSerializer · spark.kryoserializer.buffer = 64k · .buffer.max = 64m · spark.kryo.registrationRequired = false · spark.kryo.unsafe = true · spark.kryo.referenceTracking = true
- spark.file.transferTo = true · spark.buffer.size = 65536 · spark.io.warning.largeFileThreshold = 1g · spark.rdd.parallelListingThreshold = 10
Storage / decommission
- spark.storage.memoryMapThreshold = 2m · spark.storage.unrollMemoryThreshold = 1m · spark.storage.replication.proactive = true · spark.storage.maxReplicationFailures = 1
- spark.storage.blockManagerTimeoutIntervalMs = 60s · spark.storage.blockManagerHeartbeatTimeoutMs = opt(→network.timeout) · blockManagerMasterDriverHeartbeatTimeoutMs = 10m
- spark.storage.localDiskByExecutors.cacheSize = 1000 · spark.diskStore.subDirectories = 64 · spark.rdd.cache.visibilityTracking.enabled = false
- spark.decommission.enabled = false · spark.storage.decommission.enabled = false · .shuffleBlocks.enabled = true · .rddBlocks.enabled = true · .fallbackStorage.path = opt
- spark.executor.decommission.signal = PWR · spark.cleaner.periodicGC.interval = 30min
Event log / UI / history (package.scala, UI.scala, History.scala, Status.scala)
- spark.eventLog.enabled = false · spark.eventLog.dir = /tmp/spark-events (EventLoggingListener.DEFAULT_LOG_DIR) · spark.eventLog.compress = false
- spark.eventLog.compression.codec = zstd (3.2+) · spark.eventLog.buffer.kb = 100k · spark.eventLog.overwrite = false · spark.eventLog.logBlockUpdates.enabled = false
- spark.eventLog.logStageExecutorMetrics = false · spark.eventLog.longForm.enabled = false · spark.eventLog.rolling.enabled = false · .rolling.maxFileSize = 128m
- spark.eventLog.erasureCoding.enabled = false (EC files lack hflush → in-progress logs invisible)
- spark.ui.enabled = true · spark.ui.port = 4040 (4041… on conflict) · spark.ui.killEnabled = true · spark.ui.reverseProxy = false · spark.ui.reverseProxyUrl = opt
- spark.ui.retainedJobs = 1000 · retainedStages = 1000 · retainedTasks = 100000 · retainedDeadExecutors = 100 · spark.ui.dagGraph.retainedRootRDDs = Int.MaxValue
- spark.ui.liveUpdate.period = 100ms · spark.ui.prometheus.enabled = false · spark.ui.showConsoleProgress = false · spark.ui.threadDumpsEnabled = true
- spark.ui.heapHistogramEnabled = true on Java 11+ · spark.ui.timelineEnabled = true · spark.ui.store.path = opt (3.4+ RocksDB-backed live UI store)
- spark.ui.filters = Nil · spark.ui.requestHeaderSize = 8k · spark.ui.xXssProtection = "1; mode=block" · spark.ui.xContentTypeOptions.enabled = true · spark.ui.strictTransportSecurity = opt
- spark.history.fs.logDirectory = file:/tmp/spark-events · spark.history.fs.update.interval = 10s · spark.history.ui.port = 18080 · spark.history.retainedApplications = 50
- spark.history.fs.cleaner.enabled = false · .interval = 1d · .maxAge = 7d · .maxNum = Int.MaxValue · spark.history.fs.numReplayThreads = ceil(cores/4)
- spark.history.store.path = opt (disk KV cache; else in-memory) · spark.history.store.maxDiskUsage = 10g · spark.history.store.serializer = JSON (PROTOBUF option)
- spark.history.store.hybridStore.enabled = false · .maxMemoryUsage = 2g · .diskBackend = ROCKSDB (3.4+) · spark.history.fs.inProgressOptimization.enabled = true
- spark.history.fs.eventLog.rolling.maxFilesToRetain = Integer.MAX_VALUE (set to enable compaction) · compaction.score.threshold = 0.7
- spark.history.fs.driverlog.cleaner.* → fs.cleaner.* · spark.history.ui.acls.enable = false · spark.history.kerberos.enabled = false · spark.history.ui.maxApplications = Integer.MAX_VALUE
Security
- spark.authenticate = false · spark.authenticate.secret = opt · .secretBitLength = 256 · spark.authenticate.secret.file (+driver/executor variants, K8s)
- spark.network.crypto.enabled = false · spark.network.crypto.authEngineVersion = 1 (2 recommended) · spark.network.crypto.cipher = AES/CTR/NoPadding (AES/GCM/NoPadding recommended; 3.5.2+)
- spark.network.crypto.saslFallback = true · spark.authenticate.enableSaslEncryption = false · spark.network.sasl.serverAlwaysEncrypt = false
- spark.io.encryption.enabled = false · .keySizeBits = 128 · .keygen.algorithm = HmacSHA1 · spark.io.crypto.cipher.transformation = AES/CTR/NoPadding
- spark.acls.enable = false · spark.ui.view.acls / modify.acls / admin.acls (+ .groups) = Nil · spark.user.groups.mapping = ShellBasedGroupsMappingProvider
- spark.kerberos.keytab/principal = opt · spark.kerberos.relogin.period = 1m · spark.kerberos.renewal.credentials = keytab · spark.security.credentials.renewalRatio = 0.75 · retryWait = 1h

## 8. Monitoring & observability
### Web UI (core:ui/, core:status/AppStatusListener.scala → AppStatusStore/KVStore)
- Tabs: Jobs (event timeline, DAG), Stages (task summary quantiles, per-executor aggregates, skew, spill, GC, shuffle read/write, locality, DAG),
  Storage (cached RDDs/Datasets), Environment (resolved conf, system props, classpath, Hadoop props, resource profiles), Executors (memory, disk, cores,
  tasks, GC time — red if > 10% of task time, shuffle, logs, thread dump, heap histogram), SQL/DataFrame (plans, metrics, AQE), Structured Streaming,
  Streaming (DStreams), JDBC/ODBC Server. Live UI on driver :4040; retention limits above (UI shows "dropped" data when exceeded).
- Large apps: lower `spark.ui.retainedTasks`, enable `spark.ui.store.path` to keep driver heap low.
- Behind proxies: `spark.ui.reverseProxy` (standalone master proxies workers/apps), `spark.ui.proxyRedirectUri`; YARN uses RM web proxy (AmIpFilter).
### Event logs & History Server (core:scheduler/EventLoggingListener.scala, core:deploy/history/FsHistoryProvider.scala)
- Event log = JSON lines of SparkListener events (`JsonProtocol`). Files `<appId>[_<attemptId>][.zstd][.inprogress]`; rolling mode creates dir
  `eventlog_v2_<appId>` with `events_<n>_<appId>` files + `appstatus_` marker. Compaction (lossy; drops finished jobs/SQL executions, unused executor events)
  produces `.compact` file when files > `spark.history.fs.eventLog.rolling.maxFilesToRetain`.
- `sbin/start-history-server.sh` (`SPARK_DAEMON_MEMORY` 1g default, `SPARK_HISTORY_OPTS`); apps listed after logDirectory scan every 10s; parsing large logs can be slow
  → use `spark.history.store.path` (LevelDB/RocksDB) + hybrid store, rolling logs, `spark.eventLog.compress`. Incomplete apps (crashed drivers) remain ".inprogress".
- `spark.history.provider` = `org.apache.spark.deploy.history.FsHistoryProvider`; SHS auth via `spark.ui.filters` + ACLs (`spark.history.ui.acls.enable`, `spark.history.ui.admin.acls`).
### REST API (`/api/v1`, core:status/api/v1/) — live UI :4040 and SHS :18080
- `/applications` (?status=completed|running, minDate, maxDate, minEndDate, maxEndDate, limit), `/applications/[app-id]/jobs` (?status), `/jobs/[job-id]`,
  `/stages` (?status, details, withSummaries, quantiles, taskStatus), `/stages/[stage-id]`, `/stages/[stage-id]/[attempt-id]`, `/.../taskSummary` (?quantiles),
  `/.../taskList` (?offset, length, sortBy=runtime|-runtime, status), `/executors` (active), `/allexecutors`, `/executors/[id]/threads`,
  `/storage/rdd`, `/storage/rdd/[rdd-id]`, `/applications/[base-app-id]/logs` & `/[attempt-id]/logs` (zip of event logs), `/streaming/statistics|receivers|batches/...`,
  `/sql` (?details, planDescription, offset, length), `/sql/[execution-id]`, `/environment`, `/version`. In YARN cluster mode app-id needs attempt-id: `/applications/[app-id]/[attempt-id]/...`.
- Executor-level memory metrics (peakMemoryMetrics) in `/executors`; Prometheus format `/metrics/executors/prometheus` when `spark.ui.prometheus.enabled`=true (experimental).
### Metrics system (core:metrics/MetricsSystem.scala; Dropwizard 4.2.19; conf/metrics.properties.template)
- Config file `$SPARK_HOME/conf/metrics.properties` or `spark.metrics.conf`, or inline `spark.metrics.conf.[instance|*].sink.[name].[param]`.
  Instances: master, applications, worker, executor, driver, shuffleService, applicationMaster, mesos_cluster.
- Sinks (o.a.s.metrics.sink): ConsoleSink, CSVSink, JmxSink, MetricsServlet (default, `/metrics/json`), PrometheusServlet (experimental; `/metrics/prometheus`
  on driver UI; `*.sink.prometheusServlet.class=org.apache.spark.metrics.sink.PrometheusServlet`, `.path=/metrics/prometheus`), GraphiteSink, Slf4jSink, StatsdSink,
  GangliaSink (LGPL build only). Namespace `spark.metrics.namespace` (default spark.app.id; e.g. `${spark.app.name}`) for driver/executor metrics.
- Sources: DAGScheduler, BlockManager, JVM (`*.source.jvm.class=org.apache.spark.metrics.source.JvmSource`), ExecutorMetrics (`spark.metrics.executorMetricsSource.enabled` true),
  AppStatus (`spark.metrics.appStatusSource.enabled` false), static sources (CodeGenerator, HiveExternalCatalog; `spark.metrics.staticSources.enabled` true),
  LiveListenerBus (queue sizes/dropped events), executor (threadpool, filesystem, task metrics), shuffle service (`spark.shuffle.service` ESS metrics, YARN NM via
  `spark.yarn.shuffle.service.metrics.namespace`), plugins. Executor metric types (`core:metrics/ExecutorMetricType.scala`): JVMHeapMemory, JVMOffHeapMemory,
  On/OffHeapExecution/Storage/UnifiedMemory, DirectPoolMemory, MappedPoolMemory, ProcessTreeMetrics (RSS/Virtual for JVM/Python/Other; Linux procfs,
  `spark.executor.processTreeMetrics.enabled`), GarbageCollectionMetrics (Minor/MajorGCCount/Time, `spark.eventLog.gcMetrics.*GarbageCollectors`).
- Task metrics: executorRunTime, executorCpuTime, executorDeserializeTime, resultSerializationTime, jvmGCTime, resultSize, memoryBytesSpilled, diskBytesSpilled,
  peakExecutionMemory, input/output bytes & records, shuffle read (remote/local blocks & bytes, remoteBytesReadToDisk, fetchWaitTime, recordsRead, push-merged metrics)
  and write (bytesWritten, writeTime, recordsWritten).
### Plugins (core/src/main/java/o/a/s/api/plugin/; `spark.plugins` comma list, since 3.0 replacing ExecutorPlugin)
- `SparkPlugin { DriverPlugin driverPlugin(); ExecutorPlugin executorPlugin(); }`. DriverPlugin: `init(SparkContext, PluginContext)` → Map passed to executors,
  `registerMetrics(appId, ctx)`, `receive(msg)` (executor→driver RPC via `PluginContext.send/ask`), `shutdown()`. ExecutorPlugin: `init(ctx, extraConf)`,
  `onTaskStart/onTaskSucceeded/onTaskFailed` (3.1+), `shutdown()`. `PluginContext`: metricRegistry(), conf(), executorID(), hostname(), resources().
  Plugin metrics appear under `plugin.<className>` namespace. Examples: K8s `ExecutorRollPlugin`, RAPIDS `com.nvidia.spark.SQLPlugin`.
- Listeners: `spark.extraListeners` (SparkListener classes with no-arg or SparkConf ctor), `sc.addSparkListener`; `StatsReportListener`.
### Logging
- log4j2 (`conf/log4j2.properties`; `-Dlog4j.configurationFile=`), `sc.setLogLevel`, `spark.log.level` (3.5), `spark.log.callerContext` (HDFS/YARN audit), structured logging is 4.0 (not 3.5).

## 9. Security (docs/security.md; core:SecurityManager.scala, common/network-common crypto/sasl)
- Nothing is secure by default. RPC auth `spark.authenticate=true`: shared secret. YARN: unique per-app secret generated & distributed automatically
  (relies on YARN RPC encryption for distribution); K8s: per-app secret propagated to executors via env vars (anyone who can list pods sees it → RBAC!) or
  `spark.authenticate.secret.file` (+`.driver.file` / `.executor.file`, mounted secrets); standalone/Mesos: `spark.authenticate.secret` must be set on all
  daemons & apps (one secret for everybody). ESS must use same settings. REST submission server (6066) & MesosClusterDispatcher don't support auth.
- RPC encryption: AES-based `spark.network.crypto.enabled` (requires auth), `authEngineVersion` 1 default (2 recommended, incompatible with 1),
  `spark.network.crypto.cipher` AES/CTR/NoPadding default (AES/GCM/NoPadding recommended, added 3.5.2), `spark.network.crypto.config.*` → commons-crypto.
  SASL encryption (`spark.authenticate.enableSaslEncryption`) deprecated; only for ESS < 2.2. TLS for RPC (`spark.ssl.rpc.*`) does NOT exist in 3.5 (added in 4.0).
- Local storage encryption `spark.io.encryption.enabled` (shuffle files, spills, disk-cached & broadcast blocks; not app output); key 128 bits; not Mesos.
  Disables push-based shuffle. Slight CPU cost.
- Web UI: `spark.ui.filters` (javax servlet filters for authn, e.g. SPNEGO/`org.apache.hadoop.security.authentication.server.AuthenticationFilter`;
  params `spark.<filterClass>.param.<name>`), `spark.acls.enable`, `spark.ui.view.acls`, `spark.modify.acls` (kill jobs), `spark.admin.acls` (+ `.groups`,
  `spark.user.groups.mapping`); YARN adds the submitting user and propagates ACLs to RM; `spark.ui.allowFramingFrom`, XSS/HSTS headers.
- SSL/TLS (Jetty UIs): `spark.ssl.enabled` with namespaces `spark.ssl` (global), `spark.ssl.ui`, `spark.ssl.standalone`, `spark.ssl.historyServer`;
  keys `keyStore`, `keyStorePassword`, `keyPassword`, `keyStoreType`, `trustStore`, `trustStorePassword`, `protocol`, `enabledAlgorithms`, `needClientAuth`, `port`;
  passwords via Hadoop credential provider (`hadoop.security.credential.provider.path`); YARN: keystore can be distributed with `--files`;
  standalone `spark.ssl.useNodeLocalConf`.
- Ports to firewall: driver (spark.driver.port), block manager (spark.blockManager.port), UI 4040, SHS 18080, master 7077/8080, worker random/8081, REST 6066, ESS 7337.
- Kerberos: `kinit` creds or `--principal/--keytab`; delegation tokens for HDFS (home dir FS + `spark.kerberos.access.hadoopFileSystems`), Hive metastore
  (if `hive.metastore.uris` set), HBase (if on classpath & kerberos), Kafka (`spark.kafka.clusters.*`). Tokens supported on YARN, K8s, Mesos.
  K8s: pass via `spark.kubernetes.kerberos.*` or pre-created token secret. Proxy user (`--proxy-user`) requires Hadoop impersonation config.
- Redaction of secrets in UI/logs/event logs via `spark.redaction.regex`; event logs and SHS dirs should be ACL-protected (`spark.eventLog.dir` world-writable with sticky bit 1777).
- Driver log persistence (client mode) `spark.driver.log.persistToDfs.enabled` with dir permissions 770.

## 10. Cloud object stores (docs/cloud-integration.md; module `hadoop-cloud` → artifact `spark-hadoop-cloud_2.12/2.13`, profile `-Phadoop-cloud`)
- Object stores aren't filesystems: rename = copy (S3 O(data)), slow listing, directory semantics emulated. S3 is now strongly consistent (since Dec 2020);
  Azure ABFS rename O(1) safe; GCS rename O(files) non-atomic dirs.
- Hadoop conf via `spark.hadoop.*` (e.g. `spark.hadoop.fs.s3a.access.key`, better: credential providers / IAM roles / IRSA). Connectors: s3a (hadoop-aws + AWS SDK bundle),
  abfs/wasb (hadoop-azure), gs (gcs-connector).
- Committers: `FileOutputCommitter` v1 (rename task → job dir; safe but slow on S3) vs v2 (`spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version 2`,
  faster, not atomic job commit; partial output visible on failure). `...cleanup-failures.ignored true` recommended.
- S3A "zero-rename" committers (Hadoop 3.1+; part of hadoop-aws 3.3.4 shipped): `spark.hadoop.fs.s3a.committer.name` = `directory` | `partitioned` (staging committers:
  write to local disk, upload as uncommitted multipart at task commit, complete at job commit; conflict mode `fs.s3a.committer.staging.conflict-mode` fail/append/replace)
  | `magic` (writes directly to `__magic` paths as pending multipart uploads; check `fs.s3a.committer.magic.enabled` for your Hadoop version).
  Wire up: `spark.sql.sources.commitProtocolClass=org.apache.spark.internal.io.cloud.PathOutputCommitProtocol`,
  `spark.sql.parquet.output.committer.class=org.apache.spark.internal.io.cloud.BindingParquetOutputCommitter` (hadoop-cloud/src/main/scala/o/a/s/internal/io/cloud/).
  S3A committers do NOT support dynamic partition overwrite ("PathOutputCommitter does not support dynamicPartitionOverwrite"). `_SUCCESS` file becomes JSON manifest.
- Manifest committer (ABFS/GCS) needs Hadoop ≥ 3.3.5 — NOT available with bundled 3.3.4. EMR: EMRFS S3-optimized committer. IBM: Stocator.
- Hygiene: lifecycle rule to abort incomplete multipart uploads; delete stray `_temporary` dirs. Parquet: `spark.hadoop.parquet.enable.summary-metadata false`,
  `spark.sql.parquet.mergeSchema false`, `spark.sql.parquet.filterPushdown true`, `spark.sql.hive.metastorePartitionPruning true`. ORC: `spark.sql.orc.filterPushdown true`,
  `spark.sql.orc.splits.include.file.footer true`, `spark.sql.orc.cache.stripe.details.size 10000`.
- Streaming checkpoints to object stores: use checkpoint file manager that avoids rename (S3A abortable stream in Hadoop ≥3.3.1).
- Locality is meaningless for cloud storage → `spark.locality.wait=0` can help; `spark.hadoop.fs.s3a.connection.maximum`, `fs.s3a.threads.max` for throughput.

## 11. RDD programming essentials (core:rdd/, core:Partitioner.scala, core:Dependency.scala)
- RDD = partitions + compute + dependencies (+ optional partitioner, preferred locations). Lazy transformations; actions trigger jobs.
- Narrow deps (`OneToOneDependency`, `RangeDependency`): map, filter, flatMap, mapPartitions, union, coalesce(shuffle=false), zipPartitions, joins of co-partitioned RDDs
  → pipelined in one stage. Wide (`ShuffleDependency`): groupByKey, reduceByKey, aggregateByKey, combineByKey, join (non-co-partitioned), cogroup, distinct,
  repartition, sortByKey, partitionBy, intersection, subtract.
- Prefer reduceByKey/aggregateByKey (map-side combine) over groupByKey (all values shuffled; OOM for hot keys). `mapPartitions` for per-partition setup (connections).
- Partitioners: `HashPartitioner` (default; can't hash Java arrays as keys), `RangePartitioner` (sortByKey; samples input → extra job). `Partitioner.defaultPartitioner`
  uses largest upstream partitioner if its partition count is reasonable, else `spark.default.parallelism` if set, else max upstream partitions.
  `mapValues`/`flatMapValues` preserve partitioner; `map` drops it.
- `repartition(n)` = coalesce(n, shuffle=true) (round-robin, indeterminate order—see DAG retries); `coalesce(n)` merges without shuffle (can reduce parallelism of upstream work!).
- Persistence: `persist(level)`, `unpersist(blocking=false)`; persist RDDs reused across actions/iterations; Spark auto-persists shuffle outputs (skipped stages).
- Checkpointing: `sc.setCheckpointDir(hdfs path)`; `rdd.checkpoint()` (reliable; runs an extra job after action — persist first to avoid recompute) truncates lineage
  (iterative algorithms, long lineage StackOverflowError); `localCheckpoint()` (executor-local, faster, not fault-tolerant); `spark.checkpoint.compress` false;
  `cleaner.referenceTracking.cleanCheckpoints` false.
- Closures: functions serialized with JavaSerializer (`ClosureCleaner` removes unneeded outer refs). "Task not serializable" when closure captures non-serializable
  object (often `this` via a field/method reference of a class) → use local val copy, make object Serializable, mark `@transient lazy val`, create in mapPartitions,
  or use a Scala `object`. Driver-side vars mutated in closures don't propagate (use accumulators). `spark.serializer.extraDebugInfo` true prints serialization stack.
- Don't call RDD ops inside other RDD ops (SPARK-5063); no SparkContext in executors.
- `collect()`/`take`/`toLocalIterator` bring data to driver (bounded by driver memory & maxResultSize); `take` uses `spark.rdd.limit.initialNumPartitions` 1 and
  `scaleUpFactor` 4. `countApprox`, `sample`, `saveAs*File`. Shared variables: broadcast (read-only), accumulators (add-only).
- `sc.textFile` partitions = Hadoop splits (≥ minPartitions default min(defaultParallelism,2)); `wholeTextFiles` for small files; `sc.binaryFiles` (`spark.files.maxPartitionBytes`/`openCostInBytes` used by PortableDataStream/binaryFiles; SQL uses `spark.sql.files.*` 128MB).
- Job groups & cancellation: `sc.setJobGroup(id, desc, interruptOnCancel)`, `sc.cancelJobGroup`, `sc.setJobDescription`, tags `sc.addJobTag` (3.5), `sc.cancelJobsWithTag`.

## 12. Tuning (docs/tuning.md, hardware-provisioning.md, job-scheduling.md)
- Serialization: switch RDD-heavy apps to Kryo and register classes (`spark.kryo.classesToRegister`; `registrationRequired=true` to catch misses).
- Memory: object overhead (headers 16B, String ~40B+2B/char, boxed primitives, linked structures); prefer arrays/primitives (fastutil), avoid nested small objects,
  `-XX:+UseCompressedOops` for heaps < 32 GiB; measure via cached RDD size in Storage tab or `SizeEstimator.estimate`. Serialized caching (`MEMORY_ONLY_SER`/Kryo) trades CPU for memory.
- GC: check "GC Time" in Executors/Stages tab; enable logs `-verbose:gc -XX:+PrintGCDetails -XX:+PrintGCTimeStamps` (Java 8) or `-Xlog:gc*` (11+), set in
  `spark.executor.extraJavaOptions`. G1GC (`-XX:+UseG1GC`, default on Java 9+) for large heaps, bump `-XX:G1HeapRegionSize` for humongous allocs; lower `spark.memory.fraction`
  if old gen fills with cache; fewer cores per executor reduces concurrent allocation; use off-heap for big Tungsten workloads. Don't set -Xmx/-Xms via extraJavaOptions.
- Parallelism: 2–3 tasks per CPU core; `spark.default.parallelism` (RDD) / `spark.sql.shuffle.partitions` 200 (SQL; AQE `spark.sql.adaptive.enabled` true by default coalesces).
  Target task input ~100–200 MB; task launch overhead ~ms → tasks < 100ms indicate too many partitions. Reduce-side OOM ("Memory Usage of Reduce Tasks") → more partitions.
- Input listing: `spark.hadoop.mapreduce.input.fileinputformat.list-status.num-threads` (default 1), `spark.rdd.parallelListingThreshold` 10, SQL parallel partition discovery.
- Broadcast large read-only data (> ~20 KiB task serialization warning: "Stage contains a task of very large size"). Data locality: tune `spark.locality.wait`.
- Hardware: 4–8 disks/node, no RAID, `noatime`, `spark.local.dir` across disks; 8 GiB–hundreds GiB RAM/node, ≤75% for Spark; 10 GbE+; 8–16 cores/node;
  run on/near HDFS nodes; separate YARN NM memory for OS & page cache.
- Job scheduling across apps: static partitioning (standalone `spark.cores.max`, YARN `--num-executors`/queues) or dynamic allocation. Within app: FIFO default; FAIR pools
  give short interactive jobs quick response; cancel via job groups/tags.

## 13. Troubleshooting playbook
### Driver OOM / instability
- Causes: `collect()`/`toPandas()` large results, `spark.driver.maxResultSize` raised too high, broadcast joins (driver builds relation), huge number of tasks/partitions
  (TaskSetManager & MapStatus memory, UI store with 100k tasks), many files listing, event log/UI listener backlog, accumulators with large values, query plan explosion.
- Fix: write results to storage instead of collect; `toLocalIterator`; raise `--driver-memory` (client mode set before JVM!); reduce partitions; lower `spark.ui.retained*`,
  use `spark.ui.store.path`; lower `spark.sql.autoBroadcastJoinThreshold`; heap dumps `-XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=...`.
- "Total size of serialized results of N tasks (X) is bigger than spark.driver.maxResultSize" → reduce result size (aggregate on cluster) or raise carefully (0=unlimited risks OOM).
- "Dropping event from queue appStatus/eventLog" → raise `spark.scheduler.listenerbus.eventqueue.<queue>.capacity`, driver CPU/memory.
### Executor OOM (java.lang.OutOfMemoryError: Java heap space / GC overhead limit exceeded)
- Skewed keys (one huge partition), groupByKey, large records/rows, too few partitions, user code caching data in maps, too many cores per executor (memory per task
  = pool/N), Kryo buffer, large broadcast variables per executor, Python/pandas UDF batches (Arrow) → `spark.sql.execution.arrow.maxRecordsPerBatch`.
- Fix: increase partitions (`spark.sql.shuffle.partitions`, repartition), salt hot keys / AQE skew join, reduceByKey instead of groupByKey, fewer cores/executor or more memory,
  persist with `MEMORY_AND_DISK_SER`, lower `spark.memory.fraction` if user objects big. `spark.executor.killOnFatalError.depth` 5 — OOM inside wrapped exceptions still kills executor
  (SparkUncaughtExceptionHandler exits with code 52 `SparkExitCode.OOM`).
### Container killed by YARN / K8s OOMKilled (exit 137 / -104 / 143)
- "Container killed by YARN for exceeding physical memory limits. X GB of Y GB physical memory used. Consider boosting spark.executor.memoryOverhead" → off-heap
  usage: Netty direct buffers (shuffle fetch; lower `spark.reducer.maxSizeInFlight`, `spark.shuffle.io.preferDirectBufs=false`/`spark.network.io.preferDirectBufs=false`),
  Python workers (set `spark.executor.pyspark.memory` or overhead; K8s 0.4 factor for PySpark), Arrow, native compression libs, thread stacks, glibc malloc arenas
  (`MALLOC_ARENA_MAX=2` via `spark.executorEnv.MALLOC_ARENA_MAX`), memory-mapped files. Raise `spark.executor.memoryOverhead` (e.g. 10–20%+ of heap) rather than heap.
- K8s: pod OOMKilled (137) — same; check `kubectl describe pod`, raise overhead/factor; tmpfs local dirs count toward memory.
- Exit 143 = SIGTERM (killed by RM/preemption/decommission/dyn-alloc); look at RM/NM logs. Exit codes (core:util/SparkExitCode.scala, core:executor/ExecutorExitCode.scala): 11 EXCEED_MAX_EXECUTOR_FAILURES, 50 UNCAUGHT_EXCEPTION, 51 twice,
  52 OOM, 53 DISK_STORE_FAILED_TO_CREATE_DIR, 54/55 external block store, 56 HEARTBEAT_FAILURE.
### FetchFailedException / shuffle fetch errors
- "FetchFailedException: Failed to connect to host:port" / "Connection reset" / "Too large frame" / missing shuffle files ("MetadataFetchFailedException: Missing an output location for shuffle")
  → map-side executor died (OOM, YARN kill, preemption, node loss, dyn-alloc removal without ESS/tracking), ESS overloaded or GC pauses, network timeouts, corrupted blocks.
- Fix: find root-cause executor loss (OOM/overhead), enable ESS on YARN (`spark.shuffle.service.enabled`), increase `spark.shuffle.io.maxRetries`/`retryWait`,
  `spark.network.timeout` (e.g. 300s+), lower `spark.reducer.maxReqsInFlight`/`maxBlocksInFlightPerAddress` to throttle ESS, more partitions to shrink blocks
  (blocks > 2 GB were a historic limit; now streamed to disk above `maxRemoteBlockSizeFetchToMem` 200m), enable decommission/shuffle migration on spot/preemptible nodes.
  Corruption: `spark.shuffle.detectCorrupt` + checksums identify disk vs network cause. Repeated FetchFailed for 4 consecutive stage attempts aborts the job.
### Lost executors / heartbeats
- "Executor heartbeat timed out after X ms" / "Lost executor N … Container marked as failed / exited" → GC pauses longer than timeout, overloaded node, OOM, preemption.
  Check executor stderr (YARN logs, kubectl logs, standalone work dir), GC logs; raise `spark.network.timeout` (keep `spark.executor.heartbeatInterval` ≪ it).
- Too many failures → app killed by `spark.executor.maxNumFailures` (YARN/K8s); nodes repeatedly failing → enable excludeOnFailure.
### Task not serializable / ClassNotFound / dependency conflicts
- `NotSerializableException` stack shows the field path (serialization trace). Fix per §11.
- Guava/Jackson/protobuf/netty conflicts: shade in fat jar; `spark.{driver,executor}.userClassPathFirst=true` (experimental); YARN `spark.yarn.user.classpath.first`.
  "Provided" scope for spark-* deps; same Scala binary version. `--packages` conflicts → `--exclude-packages`.
### Stragglers & skew
- Stage tab task-duration quantiles (max ≫ 75th) → skew (input size column) vs slow node (same input, longer time, same host) vs GC.
- Skew: salting, AQE skew join (`spark.sql.adaptive.skewJoin.enabled`), isolate hot keys, broadcast small side. Slow nodes: speculation (`spark.speculation=true`
  with care for non-idempotent outputs), excludeOnFailure, decommission bad nodes. Locality waits: if tasks sit waiting for locality → lower `spark.locality.wait`.
### Too many small tasks / files
- Thousands of tiny tasks (<100ms): scheduling overhead, driver memory, MapStatus size. Coalesce, raise `spark.sql.files.maxPartitionBytes`, compact small files,
  AQE coalescing; for RDD `coalesce`. Too few large tasks: underutilized cores & spills → repartition.
### Slow job start / submit
- YARN: no `spark.yarn.archive`/`jars` → 200+ MB upload per submit; queue capacity waits (ACCEPTED state); AM waits for resources; `spark.scheduler.minRegisteredResourcesRatio`
  0.8 + `maxRegisteredResourcesWaitingTime` 30s delays first stage. K8s: image pull (use IfNotPresent, smaller images), pod pending (quota/limits), batch allocation 5 per 1s.
### Disk / local dirs
- "No space left on device" → shuffle/spill in `spark.local.dir`/YARN local dirs; add disks, compress, clean shuffle (ContextCleaner, periodic GC), `spark.shuffle.service.removeShuffle`,
  shuffle tracking timeouts; K8s use PVC/`spark-local-dir-` volumes rather than container overlay fs.
### Streaming/long-running driver hygiene
- Rolling event logs + SHS compaction; executor log rolling (standalone) / YARN rolled log aggregation; keytab-based token renewal; periodic GC interval; `spark.cleaner.*`.

## 14. Key classes index (core = core/src/main/scala/org/apache/spark/)
- core:SparkContext.scala, SparkEnv.scala, SparkConf.scala (deprecated-key mapping `SparkConf.deprecatedConfigs` / `configsWithAlternatives`), ContextCleaner.scala,
  HeartbeatReceiver.scala, ExecutorAllocationManager.scala, MapOutputTracker.scala, Partitioner.scala, Dependency.scala, BarrierTaskContext.scala, SecurityManager.scala.
- core:scheduler/ DAGScheduler, TaskSchedulerImpl, TaskSetManager, HealthTracker, TaskSetExcludeList, OutputCommitCoordinator, LiveListenerBus/AsyncEventQueue,
  EventLoggingListener, MapStatus, cluster/CoarseGrainedSchedulerBackend, cluster/StandaloneSchedulerBackend, dynalloc/ExecutorMonitor, local/LocalSchedulerBackend.
- core:executor/ Executor, CoarseGrainedExecutorBackend, ExecutorMetricsPoller, ProcfsMetricsGetter. core:memory/ UnifiedMemoryManager, MemoryManager, ExecutionMemoryPool,
  StorageMemoryPool, TaskMemoryManager.java, MemoryConsumer.java.
- core:shuffle/ sort/SortShuffleManager, sort/SortShuffleWriter, BlockStoreShuffleReader, IndexShuffleBlockResolver, ShuffleBlockPusher;
  core/src/main/java/o/a/s/shuffle/sort/{UnsafeShuffleWriter, BypassMergeSortShuffleWriter, ShuffleExternalSorter, PackedRecordPointer}.java.
- core:storage/ BlockManager, BlockManagerMaster(Endpoint), MemoryStore, DiskStore, DiskBlockManager, ShuffleBlockFetcherIterator, PushBasedFetchHelper,
  BlockManagerDecommissioner, FallbackStorage. core:broadcast/TorrentBroadcast. core:util/AccumulatorV2, ClosureCleaner, SizeEstimator, collection/ExternalSorter, ExternalAppendOnlyMap.
- core:resource/ ResourceProfile, ResourceProfileBuilder, ResourceProfileManager, ResourceUtils. core:deploy/ SparkSubmit, SparkSubmitArguments, ExternalShuffleService,
  ExecutorFailureTracker, master/Master, worker/Worker, history/{HistoryServer, FsHistoryProvider, EventLogFileWriters, EventLogFileCompactor},
  security/HadoopDelegationTokenManager. core:status/ AppStatusListener, AppStatusStore, api/v1/*. core:metrics/ MetricsSystem, sink/*, source/*, ExecutorMetricType.
  core:internal/plugin/ PluginContainer, PluginContextImpl; API core/src/main/java/o/a/s/api/plugin/*.
- common/network-common: TransportConf, TransportContext, crypto/AuthEngine, sasl/*. common/network-shuffle: ExternalBlockStoreClient, ExternalShuffleBlockResolver,
  RemoteBlockPushResolver, Constants. common/network-yarn: YarnShuffleService.
- resource-managers/yarn/src/main/scala/o/a/s/deploy/yarn/: Client, ApplicationMaster, YarnAllocator, YarnRMClient, config.scala;
  o/a/s/scheduler/cluster/YarnSchedulerBackend, YarnClusterManager.
- resource-managers/kubernetes/core/src/main/scala/o/a/s/deploy/k8s/: Config.scala, Constants.scala, submit/KubernetesClientApplication, features/BasicDriverFeatureStep,
  BasicExecutorFeatureStep, MountVolumesFeatureStep, PodTemplateConfigMapStep; scheduler/cluster/k8s/: KubernetesClusterSchedulerBackend, ExecutorPodsAllocator,
  StatefulSetPodsAllocator, ExecutorPodsLifecycleManager, ExecutorRollPlugin. Docker files: resource-managers/kubernetes/docker/src/main/dockerfiles/spark/ (entrypoint.sh, decom.sh).
- launcher/src/main/java/o/a/s/launcher/: SparkLauncher, SparkAppHandle, InProcessLauncher, Main, SparkSubmitCommandBuilder.
- hadoop-cloud/src/main/scala/o/a/s/internal/io/cloud/: PathOutputCommitProtocol, BindingParquetOutputCommitter.
