# Spark 3.5.10 — SQL engine internals & tuning (verified against tag v3.5.10 source)
Paths relative to repo root. C=sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst, X=sql/core/src/main/scala/org/apache/spark/sql/execution.
SQLConf = sql/catalyst/src/main/scala/org/apache/spark/sql/internal/SQLConf.scala (~431 buildConf entries + a few keyed via SqlApiConfHelper constants);
StaticSQLConf = same dir StaticSQLConf.scala; Hive confs = sql/hive/src/main/scala/org/apache/spark/sql/hive/HiveUtils.scala.
"(I)" = marked `.internal()` (works but undocumented). Defaults below are copied from source.

## 1. Query lifecycle (map of the engine)
- Entry: `SparkSession.sql` (sql/core/.../sql/SparkSession.scala) -> `sessionState.sqlParser.parsePlan` -> `Dataset.ofRows` -> `QueryExecution` (X/QueryExecution.scala).
- QueryExecution lazy phases: `logical` -> `analyzed` (analyzer.executeAndCheck) -> `withCachedData` (CacheManager.useCachedData) -> `optimizedPlan` (sessionState.optimizer) -> `sparkPlan` (planner.plan(...).next(), first plan only, no cost-based physical choice) -> `executedPlan` (preparations rules) -> `toRdd`.
  - Commands (`Command`) are executed eagerly at analysis (`eagerlyExecuteCommands`, mode CommandExecutionMode) and replaced by `CommandResult`.
  - `QueryPlanningTracker` records phase times (parsing/analysis/optimization/planning) — visible in EXPLAIN-ish UI and listener.
- Session wiring: X/../internal/BaseSessionStateBuilder.scala (analyzer, optimizer, planner, catalogManager, v2SessionCatalog); Hive: sql/hive/.../HiveSessionStateBuilder.scala. Extension hooks: `SparkSessionExtensions` (sql/core/.../sql/SparkSessionExtensions.scala) via static conf `spark.sql.extensions`: injectParser, injectResolutionRule, injectPostHocResolutionRule, injectCheckRule, injectOptimizerRule, injectPreCBORule, injectPlannerStrategy, injectColumnar, injectQueryStagePrepRule, injectQueryStageOptimizerRule (AQE), injectRuntimeOptimizerRule, injectFunction, injectTableFunction.

### 1.1 Parser
- Grammar (ANTLR4) lives in **sql/api** in 3.5: `sql/api/src/main/antlr4/org/apache/spark/sql/catalyst/parser/SqlBaseLexer.g4` and `SqlBaseParser.g4`.
- `AstBuilder` (C/parser/AstBuilder.scala) builds unresolved logical plans; `SparkSqlParser`/`SparkSqlAstBuilder` (X/SparkSqlParser.scala) adds Spark-specific commands (SET, CACHE, etc.). Variable substitution `${var}` via `spark.sql.variable.substitute`=true.
- ANSI parser: when `spark.sql.ansi.enabled` AND `spark.sql.ansi.enforceReservedKeywords` -> reserved keywords enforced. `spark.sql.ansi.doubleQuotedIdentifiers` (with ANSI on) makes "x" an identifier. `spark.sql.ansi.relationPrecedence` makes JOIN bind tighter than comma.
- Hints parsed as `UnresolvedHint`; `/*+ ... */` comments.
- Grammar features notable in 3.4/3.5: `IDENTIFIER(strExpr)` (IDENTIFIER_KW, parser lines ~457/1177), named args `key => value` (FAT_ARROW, `namedArgumentExpression`), TABLE arguments for TVFs (`functionTableSubqueryArgument`: `TABLE t`, `TABLE(t)`, `TABLE(query)`; no PARTITION BY clause in 3.5), `INSERT INTO|OVERWRITE ... BY NAME` (3.5), `DEFAULT` column values (3.4), `OFFSET` (3.4), lateral subqueries `LATERAL (...)`.

### 1.2 Analyzer (C/analysis/Analyzer.scala)
- `RuleExecutor` batches; fixedPoint = `spark.sql.analyzer.maxIterations` (I, 100).
- earlyBatches:
  - "Substitution" (fixedPoint): OptimizeUpdateFields, **CTESubstitution**, **BindParameters**, WindowsSubstitution, EliminateUnions, SubstituteUnresolvedOrdinals.
  - "Disable Hints" (DisableHints), "Hints": ResolveJoinStrategyHints, ResolveCoalesceHints; "Simple Sanity Check": LookupFunctions; "Keep Legacy Outputs".
- "Resolution" (fixedPoint) main rules, in order: ResolveCatalogs, ResolveInsertInto, ResolveRelations, ResolvePartitionSpec, ResolveFieldNameAndPosition, AddMetadataColumns, DeduplicateRelations, ResolveReferences, **ResolveLateralColumnAliasReference**, ResolveExpressionsWithNamePlaceholders, ResolveDeserializer, ResolveNewInstance, ResolveUpCast, ResolveGroupingAnalytics, ResolvePivot, ResolveUnpivot, ResolveOrdinalInOrderByAndGroupBy, ExtractGenerator, ResolveGenerate, ResolveFunctions, ResolveTableSpec, ResolveAliases, ResolveSubquery, ResolveSubqueryColumnAliases, ResolveWindowOrder, ResolveWindowFrame, ResolveNaturalAndUsingJoin, ResolveOutputRelation, ResolveDataFrameDropColumns, ExtractWindowExpressions, GlobalAggregates, ResolveAggregateFunctions, TimeWindowing, SessionWindowing, ResolveWindowTime, ResolveInlineTables, ResolveLambdaVariables, ResolveTimeZone, ResolveRandomSeed, ResolveBinaryArithmetic, **ResolveIdentifierClause**, ResolveUnion, ResolveRowLevelCommandAssignments, + typeCoercionRules (ANSI vs default) + ResolveWithCTE, ExtractDistributedSequenceID + extendedResolutionRules.
  - extendedResolutionRules (BaseSessionStateBuilder): FindDataSourceTable, ResolveSQLOnFile, FallBackFileSourceV2, ResolveEncodersInScalaAgg, **ResolveSessionCatalog** (V2 cmd -> V1 cmd for session catalog), ResolveWriteToStream, EvalSubqueriesForTimeTravel, + extensions.
- Later batches: "Remove TempResolvedColumn", "Post-Hoc Resolution" (ResolveCommandsWithIfExists + DetectAmbiguousSelfJoin, QualifyLocationWithWarehouse, PreprocessTableCreation, PreprocessTableInsertion, DataSourceAnalysis, ApplyCharTypePadding, ReplaceCharWithVarchar), "Remove Unresolved Hints", "Nondeterministic" (PullOutNondeterministic), "ScalaUDF Null Handling" (HandleNullInputsForUDF — primitive-arg Scala UDFs return null on null input), "UDF" (ResolveEncodersInUDF), "DML rewrite" (RewriteDeleteFromTable, RewriteUpdateTable, RewriteMergeIntoTable -> row-level ops for V2), "Subquery" (UpdateOuterReferences), "Cleanup" (CleanupAliases), "HandleSpecialCommand", "Remove watermark for batch query".
- Type coercion rule lists:
  - Default (C/analysis/TypeCoercion.scala `typeCoercionRules`): UnpivotCoercion, WidenSetOperationTypes, CombinedTypeCoercionRule(InConversion, PromoteStrings, DecimalPrecision, BooleanEquality, FunctionArgumentConversion, ConcatCoercion, MapZipWithCoercion, EltCoercion, CaseWhenCoercion, IfCoercion, StackCoercion, Division, IntegralDivision, ImplicitTypeCasts, DateTimeOperations, WindowFrameCoercion, StringLiteralCoercion).
  - ANSI (C/analysis/AnsiTypeCoercion.scala): same minus BooleanEquality, plus GetDateFieldOperations; uses type precedence list (no string->numeric promotion except in limited cases).
- `CheckAnalysis` (C/analysis/CheckAnalysis.scala) `checkAnalysis`: unresolved attrs (UNRESOLVED_COLUMN with suggestions), data type mismatches (DATATYPE_MISMATCH.*), non-aggregate expression not in GROUP BY (MISSING_AGGREGATION), nested aggregates, non-deterministic in invalid ops, correlated subquery checks (UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.*), set-op column counts, generator placement, map type in GROUP BY/set ops/distinct, invalid hints logged only. extendedCheckRules: PreWriteCheck, PreReadCheck, TableCapabilityCheck, CommandCheck, ViewSyncSchemaToMetaStore etc.
- Errors use error classes (common/utils/src/main/resources/error/error-classes.json); `spark.sql.error.messageFormat`=PRETTY (MINIMAL/STANDARD JSON).

### 1.3 Logical optimizer (C/optimizer/Optimizer.scala + X/SparkOptimizer.scala)
- fixedPoint = `spark.sql.optimizer.maxIterations` (I, 100). Exclude rules with `spark.sql.optimizer.excludedRules` (comma-list of full rule names); effective batches = defaultBatches − (excluded − nonExcludableRules).
- SparkOptimizer preOptimizationBatches, then Optimizer.defaultBatches:
  1. "Finish Analysis" (Once, FinishAnalysis = EliminateResolvedHint, EliminateSubqueryAliases, EliminateView, ReplaceExpressions, RewriteNonCorrelatedExists, PullOutGroupingExpressions, ComputeCurrentTime (one now() per query), ReplaceCurrentLike, SpecialDatetimeValues, RewriteAsOfJoin, EvalInlineTables) — also applied to subqueries.
  2. "Eliminate Distinct"; 3. "Inline CTE" (InlineCTE()); 4. "Union" (RemoveNoopOperators, CombineUnions, RemoveNoopUnion); 5. "LocalRelation early" (ConvertToLocalRelation, PropagateEmptyRelation, UpdateAttributeNullability); 6. "Pullup Correlated Expressions" (OptimizeOneRowRelationSubquery, PullupCorrelatedPredicates); 7. "Subquery" FixedPoint(1) OptimizeSubqueries; 8. "Replace Operators" (RewriteExceptAll, RewriteIntersectAll, ReplaceIntersectWithSemiJoin, ReplaceExceptWithFilter, ReplaceExceptWithAntiJoin, ReplaceDistinctWithAggregate, ReplaceDeduplicateWithAggregate); 9. "Aggregate" (RemoveLiteralFromGroupExpressions, RemoveRepetitionFromGroupExpressions).
  10. operatorOptimizationBatch: "Operator Optimization before Inferring Filters" (fixedPoint) -> "Infer Filters" (InferFiltersFromGenerate, InferFiltersFromConstraints) -> "Operator Optimization after Inferring Filters" -> "Push extra predicate through join".
     - operatorOptimizationRuleSet: PushProjectionThroughUnion, PushProjectionThroughLimit, ReorderJoin, EliminateOuterJoin, PushDownPredicates, PushDownLeftSemiAntiJoin, PushLeftSemiLeftAntiThroughJoin, LimitPushDown, LimitPushDownThroughWindow, ColumnPruning, GenerateOptimization, CollapseRepartition, CollapseProject, OptimizeWindowFunctions, CollapseWindow, EliminateOffsets, EliminateLimits, CombineUnions, OptimizeRepartition, TransposeWindow, NullPropagation, RewriteNonCorrelatedExists, NullDownPropagation, ConstantPropagation, FoldablePropagation, OptimizeIn (In->InSet when > `spark.sql.optimizer.inSetConversionThreshold` (I,10)), OptimizeRand, ConstantFolding, EliminateAggregateFilter, ReorderAssociativeOperator, LikeSimplification, BooleanSimplification, SimplifyConditionals, PushFoldableIntoBranches, RemoveDispensableExpressions, SimplifyBinaryComparison, ReplaceNullWithFalseInPredicate, PruneFilters, SimplifyCasts, SimplifyCaseConversionExpressions, RewriteCorrelatedScalarSubquery, RewriteLateralSubquery, EliminateSerialization, RemoveRedundantAliases, RemoveRedundantAggregates, **UnwrapCastInBinaryComparison**, RemoveNoopOperators, OptimizeUpdateFields, SimplifyExtractValueOps, OptimizeCsvJsonExprs, CombineConcats, PushdownPredicatesAndPruneColumnsForCTEDef.
  11. "Clean Up Temporary CTE Info"; "Pre CBO Rules" (OptimizeMetadataOnlyDeleteFromTable); **"Early Filter and Projection Push-Down"** (SparkOptimizer.earlyScanPushDownRules: SchemaPruning, GroupBasedRowLevelOperationScanPlanning, V1Writes, **V2ScanRelationPushDown**, V2ScanPartitioningAndOrdering, V2Writes, **PruneFileSourcePartitions**); "Update CTE Relation Stats"; "Join Reorder" (CostBasedJoinReorder, needs CBO); "Eliminate Sorts"; "Decimal Optimizations" (DecimalAggregates); "Distinct Aggregate Rewrite" (RewriteDistinctAggregates -> Expand for multiple distinct); "Object Expressions Optimization"; "LocalRelation"; "Optimize One Row Plan"; "Check Cartesian Products"; "RewriteSubquery" (RewritePredicateSubquery: IN/EXISTS -> semi/anti join, + PushPredicateThroughJoin, LimitPushDown, ColumnPruning, CollapseProject, RemoveRedundantAliases, RemoveNoopOperators); "NormalizeFloatingNumbers"; "ReplaceUpdateFieldsExpression".
- SparkOptimizer appended batches: "Optimize Metadata Only Query" (OptimizeMetadataOnlyQuery; gated by legacy `spark.sql.optimizer.metadataOnly`), **"PartitionPruning"** (PartitionPruning = DPP, RowLevelOperationRuntimeGroupFiltering), **"InjectRuntimeFilter"** (bloom filter/semi-join reduction), "MergeScalarSubqueries" (+RewriteDistinctAggregates), "Pushdown Filters from PartitionPruning", "Cleanup filters that cannot be pushed down" (CleanupDynamicPruningFilters, BooleanSimplification, PruneFilters), postHoc batches, "Extract Python UDFs" (ExtractPythonUDFFromJoinCondition, CheckCartesianProducts, ExtractPythonUDFFromAggregate, ExtractGroupingPythonUDFFromAggregate, ExtractPythonUDFs, ExtractPythonUDTFs, ColumnPruning, LimitPushDown, PushPredicateThroughNonJoin, PushProjectionThroughLimit, RemoveNoopOperators), "Infer window group limit" (InferWindowGroupLimit — rank/row_number top-K filter -> WindowGroupLimit, threshold `spark.sql.optimizer.windowGroupLimitThreshold` (I,1000, 3.5.0)), "User Provided Optimizers" (experimental.extraOptimizations), "Replace CTE with Repartition" (ReplaceCTERefWithRepartition).
- **nonExcludableRules** (Optimizer): FinishAnalysis, RewriteDistinctAggregates, ReplaceDeduplicateWithAggregate, ReplaceIntersectWithSemiJoin, ReplaceExceptWithFilter, ReplaceExceptWithAntiJoin, RewriteExceptAll, RewriteIntersectAll, ReplaceDistinctWithAggregate, PullupCorrelatedPredicates, RewriteCorrelatedScalarSubquery, RewritePredicateSubquery, NormalizeFloatingNumbers, ReplaceUpdateFieldsExpression, RewriteLateralSubquery, OptimizeSubqueries; SparkOptimizer adds ExtractPythonUDFFromJoinCondition, ExtractPythonUDFFromAggregate, ExtractGroupingPythonUDFFromAggregate, ExtractPythonUDFs, GroupBasedRowLevelOperationScanPlanning, V2ScanRelationPushDown, V2ScanPartitioningAndOrdering, V2Writes, ReplaceCTERefWithRepartition.
- Debug rule activity: `spark.sql.planChangeLog.level` (I, "trace"; set WARN to see), `.rules`, `.batches`; `spark.sql.planChangeValidation` (I,false). `RuleExecutor.dumpTimeSpent()` for rule timing.
  - `spark.sql.optimizer.metadataOnly` (I, default false, deprecated since 3.0 — can be wrong on empty files, SPARK-26709).

### 1.4 Physical planning (X/SparkPlanner.scala, X/SparkStrategies.scala)
- `SparkPlanner.strategies` order:
  1. experimentalMethods.extraStrategies, extraPlanningStrategies (extensions.injectPlannerStrategy)
  2. LogicalQueryStageStrategy (AQE re-planning of materialized stages)
  3. PythonEvals
  4. DataSourceV2Strategy (X/datasources/v2/DataSourceV2Strategy.scala; V2 scans -> BatchScanExec, V2 commands -> *Exec)
  5. FileSourceStrategy (X/datasources/FileSourceStrategy.scala; HadoopFsRelation -> FileSourceScanExec)
  6. DataSourceStrategy (other V1 sources, InsertIntoDataSource etc.)
  7. SpecialLimits (CollectLimitExec, TakeOrderedAndProjectExec when limit < `spark.sql.execution.topKSortFallbackThreshold`)
  8. Aggregation (HashAggregate / ObjectHashAggregate / SortAggregate; partial+final split)
  9. Window, WindowGroupLimit
  10. JoinSelection
  11. InMemoryScans (InMemoryTableScanExec)
  12. SparkScripts (TRANSFORM)
  13. BasicOperators (everything else)
- `planLater` placeholders; `QueryPlanner.plan` returns an iterator; Spark takes `.next()` (no physical cost model).
- Aggregation choice (X/aggregate/AggUtils.scala):
  - HashAggregateExec if all agg buffer types are mutable fixed-width (UnsafeRow-able).
  - else ObjectHashAggregateExec (`spark.sql.execution.useObjectHashAggregateExec` (I,true); falls back to sort-based after `spark.sql.objectHashAggregate.sortBased.fallbackThreshold` (I,128) keys).
  - else SortAggregateExec. `spark.sql.execution.replaceHashWithSortAgg` (I,false).
  - Distinct aggs: single distinct -> 4-phase agg; multiple distinct -> RewriteDistinctAggregates + Expand (data blow-up).

### 1.5 Preparation rules (QueryExecution.preparations, X/QueryExecution.scala)
- Order: [InsertAdaptiveSparkPlan if AQE] -> CoalesceBucketsInJoin -> PlanDynamicPruningFilters -> PlanSubqueries -> RemoveRedundantProjects -> **EnsureRequirements** -> ReplaceHashWithSortAgg -> RemoveRedundantSorts -> RemoveRedundantWindowGroupLimits -> DisableUnnecessaryBucketedScan -> ApplyColumnarRulesAndInsertTransitions -> **CollapseCodegenStages** -> ReuseExchangeAndSubquery (not for subqueries).
- With AQE, AdaptiveSparkPlanExec is a leaf; subsequent rules are no-ops on it; AQE runs its own copies per stage.
- **EnsureRequirements** (X/exchange/EnsureRequirements.scala): for each operator compare child `outputPartitioning`/`outputOrdering` vs `requiredChildDistribution`/`requiredChildOrdering`; inserts ShuffleExchangeExec (HashPartitioning / RangePartitioning / SinglePartition) and SortExec.
  - Multi-child (joins): picks "best" ShuffleSpec among children that can create partitioning; prefers children without an existing exchange; considers `spark.sql.shuffle.partitions` min parallelism only if ALL children need reshuffle (e.g. Hash(5) vs Hash(6) with 200 -> only reshuffle left to 6).
  - Storage-partitioned join: if both children report compatible `KeyGroupedPartitioning` -> skip shuffle (checkKeyGroupCompatible).
  - `spark.sql.requireAllClusterKeysForCoPartition` (I,true): join children must be hash-partitioned on all join keys to avoid shuffle; `spark.sql.requireAllClusterKeysForDistribution` (I,false) analog for single-child (agg/window).
  - Shuffle origin: ENSURE_REQUIREMENTS vs REPARTITION_BY_COL/NUM/REBALANCE — AQE treats them differently (user repartition by num is not coalesced; skew-split only for ENSURE_REQUIREMENTS shuffles).
- Exchange reuse: `spark.sql.exchange.reuse` (I,true); ReuseExchangeAndSubquery dedups identical (canonicalized) exchanges & subqueries -> ReusedExchangeExec.

### 1.6 Whole-stage codegen (X/WholeStageCodegenExec.scala)
- CollapseCodegenStages wraps chains of `CodegenSupport` operators into `WholeStageCodegenExec` (*(n) in explain); boundaries at exchanges, non-codegen operators, `InputAdapter`.
- Disabled per-stage if output schema has > `spark.sql.codegen.maxFields` (I,100) nested fields (`isTooManyFields`).
- `spark.sql.codegen.wholeStage` (I,true); `spark.sql.codegen.fallback` (I,true) -> falls back to interpreted on compile failure; `spark.sql.codegen.hugeMethodLimit` (I,65535 bytecode; methods > 8000 bytes are not JIT-ed by HotSpot by default — tune down to 8000 to force fallback); `spark.sql.codegen.methodSplitThreshold` (I,1024 chars); `spark.sql.codegen.splitConsumeFuncByOperator` (I,true); `spark.sql.codegen.factoryMode` (I,FALLBACK: CODEGEN_ONLY/NO_CODEGEN); `spark.sql.codegen.comments` (static,false); `spark.sql.codegen.cache.maxEntries` (static,100).
- Agg hash map: `spark.sql.codegen.aggregate.map.twolevel.enabled` (I,true; fast first-level map), `...twolevel.partialOnly` (I,true), `...fastHashMap.capacityBit` (I,16), `...map.vectorized.enable` (I,false), `spark.sql.codegen.aggregate.splitAggregateFunc.enabled` (I,true), `...sortAggregate.enabled` (I,true).
- Join codegen: `spark.sql.codegen.join.fullOuterShuffledHashJoin.enabled` (I,true,3.3), `...buildSideOuterShuffledHashJoin.enabled` (I,true,**3.5.0**), `...fullOuterSortMergeJoin.enabled` (I,true), `...existenceSortMergeJoin.enabled` (I,true).
- Subexpression elimination: `spark.sql.subexpressionElimination.enabled` (I,true), `.cache.maxEntries` (I,100), `.skipForShortcutExpr` (I,false,3.5.0).
- Inspect: `EXPLAIN CODEGEN`, `df.queryExecution.debug.codegen()`, `org.apache.spark.sql.execution.debug._` (`debugCodegen`).
- `spark.sql.execution.usePartitionEvaluator` (I,false,3.5.0) — new PartitionEvaluator API for operators.

### 1.7 Columnar execution (X/Columnar.scala)
- `ColumnarRule` (pre/postColumnarTransitions) injected by `SparkSessionExtensions.injectColumnar` (Gluten/RAPIDS hook).
- ApplyColumnarRulesAndInsertTransitions inserts `ColumnarToRowExec` / `RowToColumnarExec`; ColumnarToRow is codegen'd and batch-reads `ColumnarBatch` (`ColumnVector`: OnHeapColumnVector / OffHeapColumnVector (`spark.sql.columnVector.offheap.enabled` (I,false)) / Arrow).
- FileSourceScanExec.supportsColumnar = wholeStage enabled && !tooManyFields(schema) && fileFormat.supportBatch -> **>100 columns in scan schema disables vectorized batch output** (common perf pitfall with wide tables).
- Parquet `supportBatch` (ParquetUtils.isBatchReadSupportedForSchema): `spark.sql.parquet.enableVectorizedReader`(true) and all types atomic, or nested (array/map/struct) when `spark.sql.parquet.enableNestedColumnVectorizedReader` (true, 3.3; default-on since 3.4). ORC: `spark.sql.orc.enableVectorizedReader`(true) + `spark.sql.orc.enableNestedColumnVectorizedReader`(true).
- Batch sizes: `spark.sql.parquet.columnarReaderBatchSize` 4096; `spark.sql.orc.columnarReaderBatchSize` 4096; `spark.sql.orc.columnarWriterBatchSize` 1024.
- Vectorized reader classes: sql/core/src/main/java/org/apache/spark/sql/execution/datasources/parquet/VectorizedParquetRecordReader.java (+ VectorizedColumnReader, ParquetVectorUpdaterFactory); ORC: OrcColumnarBatchReader.java.

## 2. Adaptive Query Execution (X/adaptive/)
- `spark.sql.adaptive.enabled` = **true** (default since 3.2). AQE inserted by `InsertAdaptiveSparkPlan` only if plan has an Exchange, a required child distribution, a subquery, or an InMemoryTableScan (if cached plan is AQE, or `canChangeCachedPlanOutputPartitioning`); not for streaming, ExecutedCommandExec, or plans lacking logicalLink. `spark.sql.adaptive.forceApply` (I,false) forces it.
- `AdaptiveSparkPlanExec` (AdaptiveSparkPlanExec.scala): splits plan into QueryStages (ShuffleQueryStageExec, BroadcastQueryStageExec, TableCacheQueryStageExec), materializes them bottom-up, and after each stage completes re-optimizes the remaining *logical* plan with runtime stats (`AQEOptimizer`) and re-plans; picks new plan only if cost (SimpleCostEvaluator = number of shuffles; `spark.sql.adaptive.customCostEvaluatorClass`) not higher (unless forced).
  - queryStagePreparationRules: CoalesceBucketsInJoin, RemoveRedundantProjects, EnsureRequirements, AdjustShuffleExchangePosition, ValidateSparkPlan, ReplaceHashWithSortAgg, RemoveRedundantSorts, RemoveRedundantWindowGroupLimits, DisableUnnecessaryBucketedScan, **OptimizeSkewedJoin**, + extension queryStagePrepRules.
  - queryStageOptimizerRules (per stage before execution): PlanAdaptiveDynamicPruningFilters, ReuseAdaptiveSubquery, **OptimizeSkewInRebalancePartitions**, **CoalesceShufflePartitions**, **OptimizeShuffleWithLocalRead** (+ extensions). Final stage: AQEShuffleReadRule ones skipped if `spark.sql.adaptive.applyFinalStageShuffleOptimizations` (I,true,3.4.2) is false.
  - postStageCreationRules: ApplyColumnarRulesAndInsertTransitions, CollapseCodegenStages.
  - AQEOptimizer (logical, AQEOptimizer.scala) batches: "Propagate Empty Relations" (AQEPropagateEmptyRelation, ConvertToLocalRelation, UpdateAttributeNullability), "Dynamic Join Selection" (DynamicJoinSelection), "Eliminate Limits", "Optimize One Row Plan", "User Provided Runtime Optimizers". Exclude via `spark.sql.adaptive.optimizer.excludedRules`.
- Explain shows `AdaptiveSparkPlan isFinalPlan=false|true`; final plan shows `AQEShuffleRead coalesced|skewed|local`.
- **Coalesce partitions** (CoalesceShufflePartitions + ShufflePartitionsUtil):
  - `spark.sql.adaptive.coalescePartitions.enabled` true.
  - `spark.sql.adaptive.advisoryPartitionSizeInBytes` = fallback to `spark.sql.adaptive.shuffle.targetPostShuffleInputSize` (I, deprecated) = **64MB**.
  - `spark.sql.adaptive.coalescePartitions.parallelismFirst` **true** -> ignores advisory size, targets parallelism = default parallelism (cores), only respects `minPartitionSize`. Doc recommends setting false on busy clusters so 64MB target is honored.
  - `spark.sql.adaptive.coalescePartitions.minPartitionSize` 1MB; `.initialPartitionNum` (none -> spark.sql.shuffle.partitions); `.minPartitionNum` (I, deprecated).
  - Pattern: set `spark.sql.shuffle.partitions` (or initialPartitionNum) high and let AQE coalesce.
  - Only applies to ENSURE_REQUIREMENTS/REPARTITION_BY_COL/REBALANCE shuffles, never repartition(n).
- **Skew join** (OptimizeSkewedJoin.scala):
  - `spark.sql.adaptive.skewJoin.enabled` true; partition is skewed if size > max(`skewedPartitionThresholdInBytes` 256MB, `skewedPartitionFactor` 5.0 × median).
  - Target split size = max(advisoryPartitionSize, avg size of non-skewed partitions).
  - Splits by **mapper ranges** (createSkewPartitionSpecs) -> can't split finer than #map tasks; a skewed partition coming from a single huge map output can't be split.
  - Only SortMergeJoinExec (both children Sort over ShuffleQueryStage) and ShuffledHashJoinExec whose both children are materialized **ShuffleQueryStageExec with ENSURE_REQUIREMENTS origin**. Not for BHJ, not when a side is bucketed/no shuffle.
  - Splittable sides: left for Inner/Cross/LeftSemi/LeftAnti/LeftOuter; right for Inner/Cross/RightOuter. **FullOuter: not handled.**
  - If splitting would break downstream distribution (needs extra shuffle, e.g. multi-join chains/agg on same keys), skipped unless `spark.sql.adaptive.forceOptimizeSkewedJoin` (false).
  - Debug: log "Optimizing skewed join" at DEBUG; explain shows `isSkewJoin=true` / `AQEShuffleRead skewed`.
- **Skew in REBALANCE** (OptimizeSkewInRebalancePartitions): `spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled` true; small splits merged if < `spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor` 0.2 × advisory. Use `/*+ REBALANCE */` or `df.rebalance` (not repartition) to get AQE-sized output files.
- **Dynamic join selection** (DynamicJoinSelection.scala, logical, sets hints on materialized stages):
  - SMJ -> BHJ when runtime size ≤ `spark.sql.adaptive.autoBroadcastJoinThreshold` (none -> falls back to spark.sql.autoBroadcastJoinThreshold); `canBroadcastBySize` uses adaptive threshold when `stats.isRuntime`. Shuffle already done, but local shuffle reader avoids reading over network.
  - Demote BHJ (NO_BROADCAST_HASH) when side has many empty partitions: non-empty ratio < `spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin` (I,0.2) (not for outer/anti where it can't short-circuit).
  - PREFER_SHUFFLE_HASH when all partitions ≤ `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold` (0 = off) and advisory ≤ that threshold -> SMJ becomes SHJ.
- **Local shuffle reader** (OptimizeShuffleWithLocalRead): `spark.sql.adaptive.localShuffleReader.enabled` true; after SMJ->BHJ conversion, reads shuffle files per mapper locally (no partition-level shuffle fetch).
- Empty relation propagation: joins/aggs with empty materialized side are short-circuited.
- `spark.sql.adaptive.fetchShuffleBlocksInBatch` (I,true), `spark.sql.adaptive.logLevel` (I,"debug").

## 3. Join selection (X/SparkStrategies.scala `JoinSelection`; helpers C/optimizer/joins.scala `JoinSelectionHelper`)
- Equi-join (ExtractEquiJoinKeys), **no hints**: BHJ -> SHJ -> SMJ (if keys orderable) -> CartesianProduct (inner-like only) -> BroadcastNestedLoopJoin (fallback, build smaller side).
- Equi-join **with hints**: BHJ(hint-only) -> SMJ if MERGE hinted -> SHJ(hint-only) -> Cartesian if SHUFFLE_REPLICATE_NL -> else no-hint path. Precedence: **BROADCAST > MERGE > SHUFFLE_HASH > SHUFFLE_REPLICATE_NL** (docs/sql-performance-tuning.md). Both sides same hint -> build side by join type + size.
- Non-equi join: BNLJ (if a side broadcastable by size/hint) -> Cartesian (inner) -> BNLJ forced (can be very slow/OOM).
- Null-aware anti join (`NOT IN` subquery, single column): BHJ with isNullAwareAntiJoin (`spark.sql.optimizeNullAwareAntiJoin` (I,true)).
- Hint aliases (C/plans/logical/hints.scala): BROADCAST|BROADCASTJOIN|MAPJOIN; SHUFFLE_MERGE|MERGE|MERGEJOIN; SHUFFLE_HASH; SHUFFLE_REPLICATE_NL. Internal-only (AQE): NO_BROADCAST_HASH, NO_BROADCAST_AND_REPLICATION, PREFER_SHUFFLE_HASH. Partitioning hints (ResolveHints.COALESCE_HINT_NAMES): COALESCE(n), REPARTITION(n?, cols?), REPARTITION_BY_RANGE(n?, cols), REBALANCE(n?, cols?).
- Invalid/unsupported hints only warn (HintErrorLogger), never fail.
- BHJ build-side capability: build left only for Inner/Cross/RightOuter; build right for Inner/Cross/LeftOuter/LeftSemi/LeftAnti/ExistenceJoin. **FullOuter can't BHJ** (-> SHJ or SMJ).
- SHJ build-side: left for InnerLike/LeftOuter/FullOuter/RightOuter (left-outer build-left = "build side outer" SHJ new in 3.5 codegen); right for InnerLike/LeftOuter/FullOuter/RightOuter/LeftSemi/LeftAnti/Existence.
- Broadcast by size: `plan.stats.sizeInBytes` in [0, `spark.sql.autoBroadcastJoinThreshold`=**10MB**]; -1 disables. Size from catalog stats (HiveTableRelation needs ANALYZE or `spark.sql.statistics.fallBackToHdfs` false) or file sizes for datasource tables; after Project/Filter, size estimation scales by row width ratio (SizeInBytesOnlyStatsPlanVisitor) — filters do NOT reduce estimate without CBO.
- SHJ chosen without hint only if `spark.sql.join.preferSortMergeJoin` (I, **true**) is false AND side size < autoBroadcastJoinThreshold × numShufflePartitions AND side × `spark.sql.shuffledHashJoinFactor` (3) ≤ other side; or internal `spark.sql.join.forceApplyShuffledHashJoin` (test only).
- Broadcast limits (X/exchange/BroadcastExchangeExec.scala): built relation must be < 8GB (`MAX_BROADCAST_TABLE_BYTES = 8L << 30`) and < ~341M rows for UnsafeHashedRelation (BytesToBytesMap.MAX_CAPACITY/1.5); timeout `spark.sql.broadcastTimeout` = 300s; threads static `spark.sql.broadcastExchange.maxThreadThreshold` 128. Broadcast collects to driver first -> driver memory (spark.driver.maxResultSize) matters.
- `spark.sql.crossJoin.enabled` (I,true) — Cartesian allowed by default since 3.0.
- SMJ spill buffers: `spark.sql.sortMergeJoinExec.buffer.in.memory.threshold` (I, MAX_ROUNDED_ARRAY_LENGTH), `...spill.threshold` (I, spark.shuffle.spill.numElementsForceSpillThreshold default). Window/cartesian equivalents (`spark.sql.windowExec.buffer.in.memory.threshold` I,4096).
- Bucket coalescing: `spark.sql.bucketing.coalesceBucketsInJoin.enabled` false; `.maxBucketRatio` 4 (CoalesceBucketsInJoin rule).

## 4. Dynamic partition pruning & runtime filters
- **DPP**: X/dynamicpruning/PartitionPruning.scala (logical, SparkOptimizer "PartitionPruning" batch), PlanDynamicPruningFilters (non-AQE) / PlanAdaptiveDynamicPruningFilters (AQE), CleanupDynamicPruningFilters.
  - Trigger: equi-join where one side scans a partitioned table (HadoopFsRelation partition column, HiveTableRelation partition col, or V2 `SupportsRuntimeV2Filtering`) on the join key, and the other side has a selective filter (`hasPartitionPruningFilter`/isLikelySelective); join type must allow pruning that side (canPruneLeft: Inner/LeftSemi/RightOuter; canPruneRight: Inner/LeftSemi/LeftOuter — `canPruneLeft/Right` in C/optimizer/joins.scala).
  - Inserts `Filter(DynamicPruningSubquery(...))`; at planning becomes `DynamicPruningExpression(InSubqueryExec)` reusing the broadcast exchange of the BHJ when possible.
  - `spark.sql.optimizer.dynamicPartitionPruning.enabled` true; `.useStats` (I,true); `.fallbackFilterRatio` (I,0.5); `.reuseBroadcastOnly` (I,true) => DPP only applied if a broadcast can be reused (i.e. the join is a BHJ); otherwise pruning subquery is dropped unless benefit estimate is positive and reuseBroadcastOnly=false.
  - Explain: `PartitionFilters: [isnotnull(x), dynamicpruningexpression(x IN dynamicpruning#..)]`, `SubqueryBroadcast`.
- **Runtime bloom filter / semi-join reduction**: C/optimizer/InjectRuntimeFilter.scala (SparkOptimizer "InjectRuntimeFilter" batch).
  - `spark.sql.optimizer.runtime.bloomFilter.enabled` **true** (default-on since 3.4); `spark.sql.optimizer.runtimeFilter.semiJoinReduction.enabled` false.
  - Applies to probably-shuffle joins (neither side broadcastable) where the creation side has a selective filter over a scan and estimated size ≤ `...bloomFilter.creationSideThreshold` 10MB, and application side scan ≥ `...bloomFilter.applicationSideScanSizeThreshold` 10GB.
  - Sizing: `expectedNumItems` 1,000,000; `maxNumItems` 4,000,000; `numBits` 8,388,608; `maxNumBits` 67,108,864. Max filters per query `spark.sql.optimizer.runtimeFilter.number.threshold` 10.
  - Expression: `BloomFilterMightContain(scalar-subquery(bloom_filter_agg(xxhash64(key))), xxhash64(key))` (C/expressions/BloomFilterMightContain.scala); skipped if DPP already applies to that key.
- `spark.sql.optimizer.runtime.rowLevelOperationGroupFilter.enabled` true (3.4) — runtime group filtering for V2 MERGE/UPDATE/DELETE.

## 5. Statistics & CBO
- Stats classes: `Statistics(sizeInBytes, rowCount, attributeStats, isRuntime)`; visitors in C/plans/logical/statsEstimation/: SizeInBytesOnlyStatsPlanVisitor (default), BasicStatsPlanVisitor (CBO), FilterEstimation, JoinEstimation, AggregateEstimation.
- `spark.sql.cbo.enabled` false; `spark.sql.cbo.planStats.enabled` false (fetch row count/col stats from catalog into logical plan); `spark.sql.cbo.joinReorder.enabled` false (CostBasedJoinReorder, DP up to `spark.sql.cbo.joinReorder.dp.threshold` 12 items; `.card.weight` I 0.7; `.dp.star.filter` false); `spark.sql.cbo.starSchemaDetection` false (`spark.sql.cbo.starJoinFTRatio` I 0.9).
- Without CBO, ReorderJoin only does heuristic reordering (pushes cartesian last; star-join if starSchemaDetection).
- `ANALYZE TABLE t COMPUTE STATISTICS [NOSCAN | FOR COLUMNS c1,.. | FOR ALL COLUMNS]`; partitions `PARTITION(...)`. Histograms: `spark.sql.statistics.histogram.enabled` false (`.numBins` I 254); NDV error `spark.sql.statistics.ndv.maxError` (I,0.05).
- `spark.sql.statistics.size.autoUpdate.enabled` false (update sizeInBytes after writes); `spark.sql.statistics.fallBackToHdfs` false (Hive tables without stats -> compute from file size; otherwise `spark.sql.defaultSizeInBytes` (I, Long.MaxValue) => never broadcast).
- `DESCRIBE EXTENDED t [col]` shows stats; `EXPLAIN COST` shows `Statistics(sizeInBytes=..., rowCount=...)` per logical node.
- Distinct keys propagation `spark.sql.optimizer.propagateDistinctKeys.enabled` (I,true) – removes redundant aggregates/joins.

## 6. Bucketing (V1) and Storage-Partitioned Join (V2)
- V1 bucketing: `CREATE TABLE ... USING parquet CLUSTERED BY (k) [SORTED BY] INTO N BUCKETS` / `df.write.bucketBy(n, cols).saveAsTable` (only saveAsTable). Bucket hash = Murmur3 `pmod(hash, n)` (NOT Hive-compatible bucketing).
- `spark.sql.sources.bucketing.enabled` true; `.maxBuckets` 100000; `.autoBucketedScan.enabled` true (DisableUnnecessaryBucketedScan turns off bucketed scan when no join/agg benefits).
- Join of two tables bucketed on join keys with same N -> no Exchange. Different N -> shuffle unless coalesceBucketsInJoin. Sort is still added unless one file per bucket and `spark.sql.legacy.bucketedTableScan.outputOrdering` (I,false).
- Bucketed scan task count = #buckets (can't split -> large buckets = slow tasks; AQE coalescing not applied to scans).
- **SPJ** (storage-partitioned join, V2): source implements `SupportsReportPartitioning` returning `KeyGroupedPartitioning` (sql/catalyst/src/main/java/org/apache/spark/sql/connector/read/partitioning/KeyGroupedPartitioning.java, partitions implement `HasPartitionKey`).
  - `spark.sql.sources.v2.bucketing.enabled` **false** (3.3) — must enable; `spark.sql.sources.v2.bucketing.pushPartValues.enabled` false (3.4; fill missing partitions on one side with empty splits); `spark.sql.sources.v2.bucketing.partiallyClusteredDistribution.enabled` false (3.4; replicate the other side so skewed side not grouped). (allowJoinKeysSubsetOfPartitionKeys / allowCompatibleTransforms are NOT in 3.5.)
  - Typically used with Iceberg (`spark.sql.iceberg.planning.preserve-data-grouping=true` on Iceberg side) — joins on all partition transforms; requires `spark.sql.requireAllClusterKeysForCoPartition` semantics (join keys == partition keys).
  - Explain: BatchScan shows `KeyGroupedPartitioning`; no Exchange under SMJ.

## 7. File source scan, partition pruning, pushdown
- V1 file sources (`spark.sql.sources.useV1SourceList` (I) = "avro,csv,json,kafka,orc,parquet,text") -> HadoopFsRelation + FileSourceScanExec; V2 FileTable only if removed from that list.
- Partition discovery: `InMemoryFileIndex` (parallel listing beyond `spark.sql.sources.parallelPartitionDiscovery.threshold` 32 paths); catalog tables use `CatalogFileIndex` + metastore partition pruning (`spark.sql.hive.metastorePartitionPruning` true; `spark.sql.hive.manageFilesourcePartitions` true; `spark.sql.hive.filesourcePartitionFileCacheSize` 250MB default; `spark.sql.hive.metastorePartitionPruningFallbackOnException` false; `...FastFallback` false).
- Static partition pruning: PruneFileSourcePartitions (logical, early pushdown batch) -> `PartitionFilters` in explain; dynamic: DPP.
- `spark.sql.sources.partitionColumnTypeInference.enabled` true (partition dir values inferred as int/date/...; set false to keep strings).
- **Split sizing** (X/datasources/FilePartition.scala `maxSplitBytes`):
  - maxSplitBytes = min(`spark.sql.files.maxPartitionBytes` 128MB, max(`spark.sql.files.openCostInBytes` (I) 4MB, totalBytes/minPartitionNum)), where totalBytes = Σ(fileLen + openCost) and minPartitionNum = `spark.sql.files.minPartitionNum` or `spark.sql.leafNodeDefaultParallelism` or sparkContext.defaultParallelism.
  - Files packed (sorted by size desc, next-fit) into FilePartitions. `spark.sql.files.maxPartitionNum` (3.5.0, none) rescales if too many partitions.
  - Splittable only if format/codec splittable (parquet/orc yes; gzip csv/json no).
- `spark.sql.files.ignoreCorruptFiles` false; `spark.sql.files.ignoreMissingFiles` false (3.5.4+: AccessControlException/BlockMissingException always fail); `spark.sql.files.maxRecordsPerFile` 0 (unlimited).
- **Filter pushdown**: DataSourceStrategy.translateFilter -> `sources.Filter`; explain `PushedFilters:` (for Parquet these prune row groups/pages via min-max stats, dictionaries, bloom filters, column index; row-level filtering only with `spark.sql.parquet.recordLevelFilter.enabled` (false) AND the non-vectorized reader). Rows still re-filtered by Spark `Filter`.
  - Parquet: `spark.sql.parquet.filterPushdown` true; .date/.timestamp/.decimal/.string.startsWith (I,true); `.stringPredicate` (I, 3.4, contains/endsWith); `spark.sql.parquet.pushdown.inFilterThreshold` (I,10) for IN -> OR; ParquetFilters.scala. Column indexes/bloom filters in parquet-mr used.
  - ORC: `spark.sql.orc.filterPushdown` true (OrcFilters.scala). CSV/JSON/Avro: `spark.sql.{csv,json,avro}.filterPushdown.enabled` true.
  - Nested: `spark.sql.optimizer.nestedSchemaPruning.enabled` (I,true); `spark.sql.optimizer.nestedPredicatePushdown.supportedFileSources` (I,"parquet,orc").
  - Aggregate pushdown (MIN/MAX/COUNT from footers, V2 only): `spark.sql.parquet.aggregatePushdown` false; `spark.sql.orc.aggregatePushdown` false.
  - UnwrapCastInBinaryComparison turns `cast(intCol as bigint) = 1L` into `intCol = 1` so it can be pushed down.
  - Casts on partition columns / UDFs in predicates prevent pushdown & pruning.
- Schema: `spark.sql.parquet.mergeSchema` false; `spark.sql.orc.mergeSchema` false; `spark.sql.parquet.respectSummaryFiles` false; `spark.sql.parquet.binaryAsString` false; `spark.sql.parquet.int96AsTimestamp` true; `spark.sql.parquet.fieldId.read.enabled` false / `.write.enabled` true; `spark.sql.parquet.inferTimestampNTZ.enabled` true (3.4: INT64 isAdjustedToUTC=false -> TIMESTAMP_NTZ).
- Hive tables: `spark.sql.hive.convertMetastoreParquet` true, `.convertMetastoreOrc` true, `.convertMetastoreCtas` true, `.convertInsertingPartitionedTable` true, `.convertMetastoreInsertDir` true, `spark.sql.hive.convertMetastoreParquet.mergeSchema` false (HiveUtils) — converts Hive SerDe tables to native readers (HiveStrategies RelationConversions).
- Writes: `spark.sql.sources.partitionOverwriteMode` STATIC (DYNAMIC overwrites only touched partitions); `spark.sql.parquet.compression.codec` snappy; `spark.sql.orc.compression.codec` snappy; `spark.sql.avro.compression.codec` snappy; `spark.sql.parquet.writeLegacyFormat` false (set true for Hive/Impala decimal compat); `spark.sql.parquet.outputTimestampType` INT96; `spark.sql.optimizer.plannedWrite.enabled` (I,true,3.4: V1Writes adds required sort for dynamic partitions logically); `spark.sql.maxConcurrentOutputFileWriters` (I,0).
- Data source V2 pushdown (V2ScanRelationPushDown, X/datasources/v2/V2ScanRelationPushDown.scala): filters (SupportsPushDownV2Filters/Filters) -> aggregates (SupportsPushDownAggregates) -> limit/offset/topN/sample -> required columns. JDBC: pushDownAggregate/Limit/Offset/TableSample default **true since 3.5**.

## 8. Key SQLConf entries (name = default [version] (I=internal, S=static, L=legacy) — meaning)
### 8.1 Shuffle / AQE / parallelism
- spark.sql.shuffle.partitions = 200 — default #partitions for join/agg shuffles (AQE initial count).
- spark.sql.adaptive.enabled = true — AQE.
- spark.sql.adaptive.coalescePartitions.enabled = true — merge small post-shuffle partitions.
- spark.sql.adaptive.coalescePartitions.parallelismFirst = true [3.2] — ignore advisory size, keep default parallelism; set false to honor 64MB target.
- spark.sql.adaptive.coalescePartitions.minPartitionSize = 1MB [3.2].
- spark.sql.adaptive.coalescePartitions.initialPartitionNum = (none → shuffle.partitions).
- spark.sql.adaptive.advisoryPartitionSizeInBytes = fallback spark.sql.adaptive.shuffle.targetPostShuffleInputSize (I) = 64MB.
- spark.sql.adaptive.localShuffleReader.enabled = true.
- spark.sql.adaptive.skewJoin.enabled = true; .skewedPartitionFactor = 5.0; .skewedPartitionThresholdInBytes = 256MB.
- spark.sql.adaptive.forceOptimizeSkewedJoin = false [3.3] — allow extra shuffle to fix skew.
- spark.sql.adaptive.autoBroadcastJoinThreshold = (none → autoBroadcastJoinThreshold) [3.2] — runtime BHJ threshold.
- spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold = 0 [3.2] — >0 enables SMJ→SHJ when partitions small.
- spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin = 0.2 (I).
- spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled = true [3.2]; spark.sql.adaptive.rebalancePartitionsSmallPartitionFactor = 0.2 [3.3].
- spark.sql.adaptive.optimizer.excludedRules = (none) [3.1]; spark.sql.adaptive.customCostEvaluatorClass = (none) [3.2].
- spark.sql.adaptive.forceApply = false (I); spark.sql.adaptive.applyFinalStageShuffleOptimizations = true (I) [3.4.2].
- spark.sql.leafNodeDefaultParallelism = (none → sc.defaultParallelism) [3.2] — parallelism for file scans/range.
- spark.sql.files.maxPartitionBytes = 128MB; spark.sql.files.openCostInBytes = 4MB (I); spark.sql.files.minPartitionNum = (none) [3.1]; spark.sql.files.maxPartitionNum = (none) [3.5.0].
- spark.sql.maxSinglePartitionBytes = Long.MaxValue [3.4] — planner adds shuffle if a single partition (e.g. SinglePartition requirement) would exceed it.
- spark.sql.execution.sortBeforeRepartition = true (I) — makes round-robin repartition deterministic on retry.
- spark.sql.execution.rangeExchange.sampleSizePerPartition = 100 (I) — range partition sampling (orderBy/repartitionByRange).
- spark.sql.limit.scaleUpFactor = 4 (I); spark.sql.limit.initialNumPartitions = 1 (I) [3.4] — take()/limit incremental scanning.
- spark.sql.execution.topKSortFallbackThreshold = MAX_ROUNDED_ARRAY_LENGTH — ORDER BY ... LIMIT k uses TakeOrderedAndProject when k below this.
### 8.2 Joins / broadcast / runtime filtering
- spark.sql.autoBroadcastJoinThreshold = 10MB (-1 disables).
- spark.sql.broadcastTimeout = 300 (seconds).
- spark.sql.join.preferSortMergeJoin = true (I).
- spark.sql.shuffledHashJoinFactor = 3 [3.3].
- spark.sql.crossJoin.enabled = true (I).
- spark.sql.optimizeNullAwareAntiJoin = true (I) [3.1].
- spark.sql.optimizer.dynamicPartitionPruning.enabled = true; .useStats = true (I); .fallbackFilterRatio = 0.5 (I); .reuseBroadcastOnly = true (I).
- spark.sql.optimizer.runtime.bloomFilter.enabled = true [3.3; default true since 3.4]; .creationSideThreshold = 10MB; .applicationSideScanSizeThreshold = 10GB; .expectedNumItems = 1000000; .maxNumItems = 4000000; .numBits = 8388608; .maxNumBits = 67108864.
- spark.sql.optimizer.runtimeFilter.semiJoinReduction.enabled = false; spark.sql.optimizer.runtimeFilter.number.threshold = 10.
- spark.sql.exchange.reuse = true (I).
- spark.sql.bucketing.coalesceBucketsInJoin.enabled = false; .maxBucketRatio = 4.
- spark.sql.sources.bucketing.enabled = true; .autoBucketedScan.enabled = true; .maxBuckets = 100000.
- spark.sql.sources.v2.bucketing.enabled = false [3.3]; .pushPartValues.enabled = false [3.4]; .partiallyClusteredDistribution.enabled = false [3.4].
- spark.sql.requireAllClusterKeysForCoPartition = true (I); spark.sql.requireAllClusterKeysForDistribution = false (I).
### 8.3 Optimizer / CBO / stats
- spark.sql.optimizer.excludedRules = (none).
- spark.sql.optimizer.maxIterations = 100 (I); spark.sql.analyzer.maxIterations = 100 (I).
- spark.sql.optimizer.inSetConversionThreshold = 10 (I); spark.sql.optimizer.inSetSwitchThreshold = 400 (I).
- spark.sql.optimizer.collapseProjectAlwaysInline = false [3.3] — avoids inlining expensive exprs (prevents duplicate UDF eval).
- spark.sql.optimizer.nestedSchemaPruning.enabled = true (I); spark.sql.optimizer.expression.nestedPruning.enabled = true (I).
- spark.sql.optimizer.decorrelateInnerQuery.enabled = true (I) [3.2]; spark.sql.optimizer.decorrelateSetOps.enabled = true (I) [3.4]; spark.sql.optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled = false (I) [3.5.0].
- spark.sql.optimizer.windowGroupLimitThreshold = 1000 (I) [3.5.0].
- spark.sql.optimizer.canChangeCachedPlanOutputPartitioning = true (I) [default true since 3.5 per migration guide] — AQE can apply to cached plans.
- spark.sql.optimizer.plannedWrite.enabled = true (I) [3.4].
- spark.sql.optimizer.enableJsonExpressionOptimization = true; spark.sql.optimizer.enableCsvExpressionOptimization = true.
- spark.sql.cbo.enabled = false; .planStats.enabled = false; .joinReorder.enabled = false; .joinReorder.dp.threshold = 12; .starSchemaDetection = false.
- spark.sql.statistics.histogram.enabled = false; spark.sql.statistics.size.autoUpdate.enabled = false; spark.sql.statistics.fallBackToHdfs = false; spark.sql.defaultSizeInBytes = Long.MaxValue (I).
### 8.4 Codegen / execution
- spark.sql.codegen.wholeStage = true (I); spark.sql.codegen.maxFields = 100 (I); spark.sql.codegen.fallback = true (I); spark.sql.codegen.hugeMethodLimit = 65535 (I); spark.sql.codegen.methodSplitThreshold = 1024 (I); spark.sql.codegen.factoryMode = FALLBACK (I).
- spark.sql.subexpressionElimination.enabled = true (I).
- spark.sql.execution.useObjectHashAggregateExec = true (I); spark.sql.objectHashAggregate.sortBased.fallbackThreshold = 128 (I).
- spark.sql.execution.removeRedundantProjects = true (I); .removeRedundantSorts = true (I); .replaceHashWithSortAgg = false (I).
- spark.sql.windowExec.buffer.in.memory.threshold = 4096 (I); spark.sql.windowExec.buffer.spill.threshold = shuffle.spill.numElementsForceSpillThreshold default (I).
- spark.sql.decimalOperations.allowPrecisionLoss = true (I).
- spark.sql.ui.explainMode = formatted [3.1]; spark.sql.debug.maxToStringFields = 25; spark.sql.maxPlanStringLength = MAX_ROUNDED_ARRAY_LENGTH; spark.sql.maxMetadataStringLength = 100.
### 8.5 Caching
- spark.sql.inMemoryColumnarStorage.compressed = true; .batchSize = 10000; .partitionPruning = true (I); .enableVectorizedReader = true; spark.sql.inMemoryTableScanStatistics.enable = false (I).
- spark.sql.cache.serializer (S) = org.apache.spark.sql.execution.columnar.DefaultCachedBatchSerializer — pluggable CachedBatchSerializer (e.g. GPU/parquet).
### 8.6 Parquet / ORC / Avro / files
- spark.sql.parquet.enableVectorizedReader = true; .enableNestedColumnVectorizedReader = true [3.3]; .columnarReaderBatchSize = 4096.
- spark.sql.parquet.filterPushdown = true; .aggregatePushdown = false [3.3]; .recordLevelFilter.enabled = false; .pushdown.inFilterThreshold = 10 (I).
- spark.sql.parquet.mergeSchema = false; .respectSummaryFiles = false; .binaryAsString = false; .int96AsTimestamp = true; .int96TimestampConversion = false.
- spark.sql.parquet.compression.codec = snappy; .writeLegacyFormat = false; .outputTimestampType = INT96 (TIMESTAMP_MICROS / TIMESTAMP_MILLIS alternatives).
- spark.sql.parquet.fieldId.write.enabled = true; .fieldId.read.enabled = false; .fieldId.read.ignoreMissing = false; .inferTimestampNTZ.enabled = true [3.4].
- spark.sql.orc.impl = native (I); spark.sql.orc.enableVectorizedReader = true; .enableNestedColumnVectorizedReader = true; .filterPushdown = true; .aggregatePushdown = false; .mergeSchema = false; .compression.codec = snappy; .columnarReaderBatchSize = 4096; .columnarWriterBatchSize = 1024 [3.4].
- spark.sql.avro.compression.codec = snappy; spark.sql.avro.filterPushdown.enabled = true; spark.sql.csv.filterPushdown.enabled = true; spark.sql.json.filterPushdown.enabled = true.
- spark.sql.sources.default = parquet; spark.sql.sources.partitionOverwriteMode = STATIC; spark.sql.sources.partitionColumnTypeInference.enabled = true; spark.sql.sources.parallelPartitionDiscovery.threshold = 32.
- spark.sql.files.ignoreCorruptFiles = false; .ignoreMissingFiles = false; .maxRecordsPerFile = 0.
- spark.sql.columnNameOfCorruptRecord = _corrupt_record; spark.sql.jsonGenerator.ignoreNullFields = true; spark.sql.json.enablePartialResults = true (I) [3.4].
- spark.sql.hive.convertMetastoreParquet = true; .convertMetastoreOrc = true; .convertMetastoreCtas = true; .metastorePartitionPruning = true; .manageFilesourcePartitions = true; .filesourcePartitionFileCacheSize = 250MB; spark.sql.hive.convertCTAS = false (I).
### 8.7 Datetime rebase (Julian↔Proleptic Gregorian for pre-1582/1900 values)
- spark.sql.parquet.datetimeRebaseModeInRead = EXCEPTION (I in 3.5; alt key spark.sql.legacy.parquet.datetimeRebaseModeInRead) — LEGACY|CORRECTED|EXCEPTION; only applies when file writer metadata unknown (Spark writes `org.apache.spark.legacyDateTime` metadata).
- spark.sql.parquet.datetimeRebaseModeInWrite = EXCEPTION (I); spark.sql.parquet.int96RebaseModeInRead = EXCEPTION (I) [3.1]; spark.sql.parquet.int96RebaseModeInWrite = EXCEPTION (I) [3.1].
- spark.sql.avro.datetimeRebaseModeInRead/InWrite = EXCEPTION (I). ORC: no rebase conf (ORC uses hybrid-calendar-aware reader).
- Typical fix for SparkUpgradeException INCONSISTENT_BEHAVIOR_CROSS_VERSION.READ_ANCIENT_DATETIME: set ...InRead=CORRECTED (data written by proleptic writers) or LEGACY (written by Spark 2.x/Hive legacy).
### 8.8 ANSI / types / SQL semantics
- spark.sql.ansi.enabled = false (unless env SPARK_ANSI_SQL_MODE=true) [3.0] — key from SqlApiConfHelper.ANSI_ENABLED_KEY.
- spark.sql.ansi.enforceReservedKeywords = false [3.3]; spark.sql.ansi.doubleQuotedIdentifiers = false [3.4]; spark.sql.ansi.relationPrecedence = false [3.4].
- spark.sql.storeAssignmentPolicy = ANSI [3.0] — ANSI | LEGACY | STRICT for INSERT casts.
- spark.sql.timestampType = TIMESTAMP_LTZ [3.4] — default for TIMESTAMP keyword/literals/inference; TIMESTAMP_NTZ alternative.
- spark.sql.session.timeZone = JVM default TimeZone.getDefault.getID [2.2].
- spark.sql.datetime.java8API.enabled = false — Instant/LocalDate vs java.sql.Timestamp/Date external types.
- spark.sql.legacy.timeParserPolicy = EXCEPTION (I, L) — LEGACY (SimpleDateFormat) | CORRECTED (java.time) | EXCEPTION (fail when results would differ).
- spark.sql.caseSensitive = false (I) — analyzer identifier resolution (discouraged to change).
- spark.sql.mapKeyDedupPolicy = EXCEPTION — LAST_WIN alternative for duplicate map keys.
- spark.sql.groupByOrdinal = true; spark.sql.orderByOrdinal = true; spark.sql.groupByAliases = true.
- spark.sql.lateralColumnAlias.enableImplicitResolution = true (I) [3.4] — lateral column alias.
- spark.sql.allowNamedFunctionArguments = true [3.5.0].
- spark.sql.tvf.allowMultipleTableArguments.enabled = false [3.5.0].
- spark.sql.parser.quotedRegexColumnNames = false; spark.sql.parser.escapedStringLiterals = false (I); spark.sql.variable.substitute = true.
- spark.sql.charAsVarchar = false [3.3]; spark.sql.readSideCharPadding = true [3.4]; spark.sql.legacy.charVarcharAsString = false (I,L); spark.sql.legacy.noCharPaddingInPredicate = false (I,L) [3.5.2].
- spark.sql.function.concatBinaryAsString = false; spark.sql.function.eltOutputAsString = false.
- spark.sql.chunkBase64String.enabled = true [3.5.2] — base64() output chunked (MIME 76-char lines) when true.
- spark.sql.pivotMaxValues = 10000.
- spark.sql.defaultCatalog = spark_catalog; spark.sql.catalog.spark_catalog = (none) — V2 impl wrapping session catalog (e.g. Iceberg SparkSessionCatalog, Delta DeltaCatalog).
- spark.sql.error.messageFormat = PRETTY [3.4].
### 8.9 Python / Arrow
- spark.sql.execution.arrow.pyspark.enabled = fallback spark.sql.execution.arrow.enabled = false — Arrow for toPandas/createDataFrame(pandas).
- spark.sql.execution.arrow.pyspark.fallback.enabled = true; spark.sql.execution.arrow.maxRecordsPerBatch = 10000; spark.sql.execution.arrow.pyspark.selfDestruct.enabled = false; spark.sql.execution.arrow.localRelationThreshold = 48MB [3.4].
- spark.sql.execution.pythonUDF.arrow.enabled = false [3.4] — Arrow-optimized regular Python UDFs; spark.sql.execution.pythonUDTF.arrow.enabled = false [3.5.0].
- spark.sql.execution.pandas.structHandlingMode = legacy [3.5.0]; spark.sql.execution.pandas.udf.buffer.size = fallback spark.buffer.size; spark.sql.execution.arrow.useLargeVarTypes = false (I) [3.5.0]; spark.sql.execution.pyspark.udf.simplifiedTraceback.enabled = true.
### 8.10 Static confs (StaticSQLConf; set at session start)
- spark.sql.warehouse.dir = ./spark-warehouse; spark.sql.catalogImplementation = in-memory (hive with enableHiveSupport); spark.sql.globalTempDatabase = global_temp; spark.sql.extensions; spark.sql.queryExecutionListeners; spark.sql.ui.retainedExecutions = 1000; spark.sql.broadcastExchange.maxThreadThreshold = 128; spark.sql.subquery.maxThreadThreshold = 16; spark.sql.codegen.cache.maxEntries = 100; spark.sql.metadataCacheTTLSeconds = -1; spark.sql.sources.schemaStringLengthThreshold = 4000; spark.sql.filesourceTableRelationCacheSize = 1000.
### 8.11 Legacy flags worth knowing (all I; 63 `spark.sql.legacy.*` keys in 3.5)
- spark.sql.legacy.createHiveTableByDefault = true — CREATE TABLE without USING/STORED AS creates **Hive** table (set false to use spark.sql.sources.default).
- spark.sql.legacy.sizeOfNull = true — size(NULL) = -1 (null when false or ANSI on).
- spark.sql.legacy.statisticalAggregate = false — stddev etc. on 1 row returns NULL (true → NaN).
- spark.sql.legacy.allowNegativeScaleOfDecimal = false; spark.sql.legacy.exponentLiteralAsDecimal = false (1E2 is DOUBLE); spark.sql.legacy.literal.pickMinimumPrecision = true.
- spark.sql.legacy.ctePrecedencePolicy = EXCEPTION — nested CTE name conflict errors (CORRECTED: inner wins; LEGACY: outer wins).
- spark.sql.legacy.typeCoercion.datetimeToString.enabled = false; spark.sql.legacy.castComplexTypesToString.enabled = false; spark.sql.legacy.doLooseUpcast = false.
- spark.sql.legacy.setopsPrecedence.enabled = false (INTERSECT binds tighter than UNION/EXCEPT per SQL std).
- spark.sql.legacy.interval.enabled = false (ANSI year-month/day-time intervals instead of CalendarInterval).
- spark.sql.legacy.integerGroupingId = false (grouping_id() returns BIGINT); spark.sql.legacy.groupingIdWithAppendedUserGroupBy = false.
- spark.sql.legacy.allowUntypedScalaUDF = false; spark.sql.legacy.allowParameterlessCount = false; spark.sql.legacy.allowHashOnMapType = false; spark.sql.legacy.allowStarWithSingleTableIdentifierInCount = false.
- spark.sql.legacy.storeAnalyzedPlanForView = false; spark.sql.legacy.useCurrentConfigsForView = false (views capture SQL confs at creation); spark.sql.legacy.allowAutoGeneratedAliasForView = false.
- spark.sql.legacy.keepCommandOutputSchema = false; spark.sql.legacy.setCommandRejectsSparkCoreConfs = true; spark.sql.legacy.useV1Command = false (3.3; "use legacy V1 SQL commands"); spark.sql.legacy.v1IdentifierNoCatalog = false (3.4).
- spark.sql.legacy.allowNonEmptyLocationInCTAS = false; spark.sql.legacy.parseNullPartitionSpecAsStringLiteral = false; spark.sql.legacy.keepPartitionSpecAsStringLiteral = false.
- spark.sql.legacy.nullInEmptyListBehavior = **true** [3.5.0] — keeps legacy `NULL IN ()` = NULL (correct is false); spark.sql.legacy.inSubqueryNullability = false [3.5.0].
- spark.sql.legacy.negativeIndexInArrayInsert = false [3.4.2] (array_insert -1 now appends); spark.sql.legacy.percentileDiscCalculation = false; spark.sql.legacy.lpadRpadAlwaysReturnString = false; spark.sql.legacy.followThreeValuedLogicInArrayExists = true.
- spark.sql.legacy.json.allowEmptyString.enabled = false; spark.sql.legacy.csv/json.enableDateTimeParsingFallback = (none); spark.sql.legacy.nullValueWrittenAsQuotedEmptyStringCsv = false; spark.sql.legacy.parquet.nanosAsLong = false [3.2.4]; spark.sql.legacy.avro.allowIncompatibleSchema = false [3.5.1]; spark.sql.legacy.bucketedTableScan.outputOrdering = false; spark.sql.legacy.replaceDatabricksSparkAvro.enabled = true; spark.sql.legacy.dataFrameWriterV2IgnorePathOption = false [3.5.6].

## 9. SQL semantics: ANSI mode, coercion, casts, decimals, datetime, nulls
### 9.1 ANSI mode (docs/sql-ref-ansi-compliance.md) — `spark.sql.ansi.enabled` default **false** in 3.5 (true only in 4.0)
- Two knobs: `spark.sql.ansi.enabled` (runtime errors + ANSI coercion) and `spark.sql.storeAssignmentPolicy` (default ANSI, independent; governs INSERT).
- ANSI on: integer/interval arithmetic overflow → SparkArithmeticException [ARITHMETIC_OVERFLOW] (off: Java wrap-around, e.g. 2147483647+1 = -2147483648; decimal overflow → NULL).
- ANSI on: invalid CAST throws (CAST_INVALID_INPUT, CAST_OVERFLOW); off: returns NULL (string→number) or wraps/truncates (numeric overflow, e.g. cast(300 as tinyint)). Use `try_cast`.
- ANSI disallows casts that non-ANSI allows: Numeric↔Binary, Date↔Boolean, Timestamp↔Boolean, Date→Numeric (doc cast table: Numeric→Timestamp and Timestamp→Numeric still allowed; Numeric↔Date and Numeric↔Timestamp_NTZ not).
- Division by zero: off → NULL; on → DIVIDE_BY_ZERO (use `try_divide`). `%`/pmod same.
- ANSI-on function behaviour changes: size(NULL) → NULL; element_at/elt/array[idx] invalid index → error (INVALID_ARRAY_INDEX); map missing key → NULL (since 3.4); parse_url invalid → error; to_date/to_timestamp/unix_timestamp/to_unix_timestamp invalid input or pattern → error; make_date/make_timestamp/make_interval invalid → error; next_day invalid dow → error.
- try_* helpers: try_cast, try_add, try_subtract, try_multiply, try_divide, try_sum, try_avg, try_element_at, try_to_timestamp, try_to_number, try_to_binary, try_aes_decrypt (3.5).
- ANSI type coercion (AnsiTypeCoercion): **Type precedence list**: Byte→Short→Int→Long→Decimal→Float*→Double; Date→Timestamp_NTZ→Timestamp; String → {Long→Double, Date→Timestamp_NTZ→Timestamp, Boolean, Binary}. Least common type: narrowest type reachable by all; FLOAT with INT/BIGINT/DECIMAL → DOUBLE. Untyped NULL → any type. Ex: coalesce(1, '2147483648') → BIGINT; coalesce(1.0,'2147483648') → DOUBLE; coalesce(1, DATE'2020-01-01') → error.
- ANSI function invocation follows store-assignment rules (string literal → numeric OK; string *column* to numeric arg → DATATYPE_MISMATCH, e.g. ceil(strCol) fails).
- Reserved keywords only if also `spark.sql.ansi.enforceReservedKeywords`=true; `SQL_KEYWORDS()` TVF (3.5) lists keywords.
### 9.2 Default (non-ANSI) type coercion (TypeCoercion.scala)
- PromoteStrings / `findCommonTypeForBinaryComparison`: string vs date → DATE; string vs timestamp → TIMESTAMP (STRING if legacy datetimeToString); string vs decimal → DOUBLE (SPARK-22469); string vs other atomic (int, bigint, double, boolean...) → that atomic type (not interval). Invalid strings become NULL silently → rows drop from filters (pitfall: `WHERE intCol = 'abc'`, or `bigintId = '123456789012345678901'`).
- Implicit string→numeric for arithmetic: `'1' + 1` → DOUBLE in non-ANSI.
- BooleanEquality: `bool = 1` → compare with literal.
- WidenSetOperationTypes for UNION/EXCEPT/INTERSECT by position (not name; use unionByName).
- CASE/IF/COALESCE branches widened via findWiderCommonType (may promote to string in non-ANSI!).
### 9.3 Store assignment (INSERT/UPDATE/MERGE; TableOutputResolver.scala)
- `spark.sql.storeAssignmentPolicy`: ANSI (default) — allow only "reasonable" conversions (numeric→numeric with runtime overflow error CAST_OVERFLOW_IN_TABLE_INSERT, string→string, date/timestamp combos, anything→string), reject e.g. string→int at analysis (INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST); LEGACY — any Cast allowed (Spark 2.x, string→int yields NULL on bad input); STRICT — only up-cast (no precision loss), e.g. long→int disallowed.
- INSERT matches by position unless `INSERT ... BY NAME` (3.5) or column list. Missing columns get DEFAULT values (3.4, `spark.sql.defaultColumn.*`).
- Table output columns are nullability-checked at runtime (NOT NULL constraint, CheckNullability in V2).
### 9.4 Casts (C/expressions/Cast.scala; `Cast.canCast`, `canAnsiCast`, `canUpCast`)
- String→integral non-ANSI: trims whitespace; allows fractional part and truncates ('1.9' → 1); invalid → NULL; overflow → NULL. ANSI: fractional not allowed (`toIntExact` uses allowDecimal=false) → error.
- String→date accepts `yyyy`, `yyyy-[m]m`, `yyyy-[m]m-[d]d`, with optional `T...` suffix; string→timestamp ISO-like with optional zone; not affected by pattern configs.
- Float/double→int truncates toward zero; NaN → 0 (non-ANSI); ANSI overflow error.
- Timestamp→long = seconds since epoch (floor); long→timestamp interprets seconds. Use timestamp_millis/micros, unix_millis/micros for other units.
- Complex → string: `[1, 2]`, `{a -> 1}`, `{1, a}` (legacy `spark.sql.legacy.castComplexTypesToString.enabled` uses [] for structs/maps).
- `UpCast` (used by Dataset encoders `as[T]`) disallows lossy casts → "Cannot up cast" errors.
### 9.5 Decimal precision (C/analysis/DecimalPrecision.scala + result types in C/expressions/arithmetic.scala)
- Max precision 38 (`DecimalType.MAX_PRECISION`), `MINIMUM_ADJUSTED_SCALE` = 6. Integral→decimal: BYTE→(3,0), SHORT→(5,0), INT→(10,0), LONG→(20,0); literals use minimal precision (`spark.sql.legacy.literal.pickMinimumPrecision` true). Decimal op with FLOAT/DOUBLE → DOUBLE.
- e1 + e2 / e1 − e2: scale = max(s1,s2), precision = max(p1−s1, p2−s2) + scale + 1.
- e1 × e2: precision = p1+p2+1, scale = s1+s2.
- e1 / e2: scale = max(6, s1+p2+1), precision = p1−s1+s2+scale.
- e1 % e2 (Remainder/Pmod): scale = max(s1,s2), precision = min(p1−s1, p2−s2) + scale.
- e1 div e2: decimal(p1−s1+s2, 0) internally; result LongType.
- Union/coalesce widening: scale = max(s1,s2), precision = max(s1,s2)+max(p1−s1,p2−s2) (bounded at 38 → may lose integral digits).
- If precision > 38 and `spark.sql.decimalOperations.allowPrecisionLoss` (I,true): `adjustPrecisionScale` keeps integral digits, reduces scale to no less than min(scale, 6) (→ e.g. decimal(38,6) results); else bounded (truncate scale, risk overflow → NULL or error under ANSI).
- Decimal overflow: non-ANSI → NULL; ANSI → NUMERIC_VALUE_OUT_OF_RANGE. sum(decimal(p,s)) → decimal(min(38,p+10), s); avg → DecimalType.bounded(p+4, s+4) (Sum.scala, Average.scala).
- DecimalAggregates optimizer rule: sum/avg of small-precision decimals computed on unscaled longs.
### 9.6 Division semantics
- `/` (Divide): non-decimal operands cast to DOUBLE (Division coercion) → `5/2 = 2.5`; decimals stay decimal (rules above). `div` (IntegralDivide): byte/short/int cast to LONG, result BIGINT (`5 div 2 = 2`). Division by 0: NULL (non-ANSI) / error (ANSI).
### 9.7 TIMESTAMP vs TIMESTAMP_NTZ
- TIMESTAMP = TIMESTAMP_LTZ (TimestampType): microseconds since epoch UTC; rendered/parsed in `spark.sql.session.timeZone`. TIMESTAMP_NTZ (TimestampNTZType, 3.4 GA): wall-clock fields, no zone.
- `spark.sql.timestampType` (TIMESTAMP_LTZ default) decides the type of `TIMESTAMP` keyword in DDL/CAST, `TIMESTAMP '...'` literals, to_timestamp(), make_timestamp(), and schema inference for CSV/JSON. Explicit: `TIMESTAMP_NTZ '...'`, `TIMESTAMP_LTZ '...'`, to_timestamp_ntz/ltz, make_timestamp_ntz/ltz, localtimestamp() (NTZ) vs current_timestamp() (LTZ).
- Casts: NTZ→LTZ interprets wall-clock in session tz; LTZ→NTZ converts to session-tz local time; date→NTZ midnight.
- Parquet: LTZ written per `spark.sql.parquet.outputTimestampType` (INT96 default; TIMESTAMP_MICROS recommended for interop); NTZ written INT64 TIMESTAMP(MICROS, isAdjustedToUTC=false); reading such columns infers NTZ if `spark.sql.parquet.inferTimestampNTZ.enabled`.
- JDBC source: `preferTimestampNTZ` option reads TIMESTAMP WITHOUT TIME ZONE as NTZ.
- current_timestamp()/now() fixed once per query (ComputeCurrentTime in FinishAnalysis).
### 9.8 Datetime patterns (docs/sql-ref-datetime-pattern.md; sql/api/.../catalyst/util/DateTimeFormatterHelper.scala)
- Used by to_date/to_timestamp/unix_timestamp/date_format/from_unixtime/to_unix_timestamp, CSV/JSON `dateFormat`/`timestampFormat`. Backed by java.time DateTimeFormatter (CORRECTED) — legacy SimpleDateFormat only with timeParserPolicy=LEGACY.
- Letters: G era, y year, D day-of-year, M/L month, d day, Q/q quarter, E day-of-week, F aligned week-of-month, a am-pm, h(1-12) K(0-11) k(1-24) H(0-23), m, s, S fraction (up to 9; micro precision, extra truncated), V zone-id (exactly 2 letters `VV`), z zone name, O localized offset, X/x/Z offsets, '' escape, [ ] optional section.
- **Week-based letters Y, W, w, u, e, c are rejected** (`weekBasedLetters`) → use `extract`/`weekofyear`/`dayofweek`. Unsupported entirely: A, B, n, N, p. E, F, q, Q allowed for formatting only, not parsing.
- Count semantics: Number(n) — doc: "In parsing, the exact count of digits is expected" (e.g. `dd` rejects "1"; use single `d` for 1-2 digits). 'yy' parses two-digit year with base 2000. ≥4 M = full month name; 3 = short.
- EXCEPTION policy: if the new parser fails but legacy would succeed (e.g. '2020-1-1' with 'yyyy-MM-dd'), Spark throws SparkUpgradeException (INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER) instead of returning NULL; fix pattern or set policy.
- Fraction parsing: `[.SSSSSS]` optional section idiom for variable fractions.
### 9.9 Null semantics (docs/sql-ref-null-semantics.md)
- Comparison/arithmetic with NULL → NULL; `<=>` (EqualNullSafe) treats NULL=NULL true; `NOT (NULL)` NULL; AND/OR three-valued (FALSE AND NULL = FALSE, TRUE OR NULL = TRUE).
- WHERE/HAVING/JOIN ON keep only TRUE rows. IN list with NULL and no match → NULL; `NOT IN (subquery containing NULL)` → no rows (null-aware anti join; avoid or use NOT EXISTS).
- Aggregates ignore NULL (count(*) counts rows; count(col) skips nulls); all-null → NULL except count → 0. GROUP BY/DISTINCT/set ops treat NULLs as equal. ORDER BY ASC default NULLS FIRST; DESC NULLS LAST.
- EXISTS/NOT EXISTS never return NULL. Joins on nullable keys never match NULL (use `<=>` / eqNullSafe); InferFiltersFromConstraints adds `isnotnull(k)` to join sides (helps pushdown).
- Scala UDF with primitive params returns NULL on NULL input (HandleNullInputsForUDF); Python UDF receives None.

## 10. DataSource V2 & catalogs (sql/catalyst/src/main/java/org/apache/spark/sql/connector/)
- **catalog/**: `CatalogPlugin` (initialize(name, options), name) — registered by `spark.sql.catalog.<name>=<class>` + `spark.sql.catalog.<name>.<opt>=...`; loaded lazily by `CatalogManager` (sql/catalyst/src/main/scala/org/apache/spark/sql/connector/catalog/CatalogManager.scala).
  - `TableCatalog` (listTables, loadTable [+ time travel versions/timestamps], createTable, alterTable(TableChange...), dropTable, purgeTable, renameTable), `SupportsNamespaces`, `StagingTableCatalog` (atomic CTAS/RTAS via StagedTable), `ViewCatalog`, `FunctionCatalog` (UnboundFunction → BoundFunction: ScalarFunction/AggregateFunction with magic `invoke` method for codegen), `CatalogExtension`/`DelegatingCatalogExtension` (wrap session catalog), `TableCatalogCapability` (e.g. SUPPORT_COLUMN_DEFAULT_VALUE).
  - `Table` (name, schema/columns, partitioning(): Transform[], properties, capabilities()) + `SupportsRead`, `SupportsWrite`, `SupportsDelete(V2)`, `SupportsRowLevelOperations` (MERGE/UPDATE/DELETE via RowLevelOperation: group-based copy-on-write or delta-based `SupportsDelta` merge-on-read), `SupportsMetadataColumns`, `SupportsPartitionManagement`, `TruncatableTable`. `TableCapability`: BATCH_READ, BATCH_WRITE, MICRO_BATCH_READ, CONTINUOUS_READ, STREAMING_WRITE, TRUNCATE, OVERWRITE_BY_FILTER, OVERWRITE_DYNAMIC, ACCEPT_ANY_SCHEMA, V1_BATCH_WRITE.
  - `TableProvider` (for `format("x")` path-based sources without catalog; inferSchema/inferPartitioning/getTable); `SessionConfigSupport` (keyPrefix → spark.datasource.<prefix>.* options); `SupportsCatalogOptions`.
- **read/**: `ScanBuilder` → `Scan` (readSchema, description, toBatch/toMicroBatchStream, supportedCustomMetrics) → `Batch` (planInputPartitions, createReaderFactory) → `PartitionReaderFactory` → `PartitionReader<InternalRow|ColumnarBatch>` (supportColumnarReads).
  - Pushdown mix-ins on ScanBuilder: SupportsPushDownFilters (V1 `sources.Filter`), SupportsPushDownV2Filters (`Predicate`), SupportsPushDownRequiredColumns, SupportsPushDownAggregates (complete or partial), SupportsPushDownLimit, SupportsPushDownOffset, SupportsPushDownTopN, SupportsPushDownTableSample.
  - Scan mix-ins: SupportsReportStatistics (feeds CBO/broadcast decision!), SupportsReportPartitioning (KeyGroupedPartitioning → SPJ), SupportsReportOrdering, SupportsRuntimeFiltering / SupportsRuntimeV2Filtering (DPP for V2), LocalScan.
- **write/**: `WriteBuilder` (+ SupportsTruncate, SupportsOverwrite(V2), SupportsDynamicOverwrite) → `Write` (toBatch, `RequiresDistributionAndOrdering`: requiredDistribution/requiredOrdering/requiredNumPartitions/distributionStrictlyRequired/advisoryPartitionSizeInBytes — applied by V2Writes/DistributionAndOrderingUtils, AQE can coalesce) → `BatchWrite` (createBatchWriterFactory, commit/abort with WriterCommitMessage) → `DataWriter`. Delta: DeltaWrite/DeltaWriter.
- distributions/: ClusteredDistribution, OrderedDistribution, UnspecifiedDistribution; expressions/: Transform (identity, bucket, years, months, days, hours), NamedReference, SortOrder, aggregate funcs, filter.Predicate.
- Planning: DataSourceV2Relation (logical, unresolved scan) → V2ScanRelationPushDown builds Scan → DataSourceV2ScanRelation → DataSourceV2Strategy → BatchScanExec (X/datasources/v2/BatchScanExec.scala). Writes: AppendData / OverwriteByExpression / OverwritePartitionsDynamic / ReplaceData / WriteDelta logical nodes → AppendDataExec etc.
- **Session catalog**: name `spark_catalog` (CatalogManager.SESSION_CATALOG_NAME); V1 `SessionCatalog` (C/catalog/SessionCatalog.scala, backed by ExternalCatalog: InMemoryCatalog or HiveExternalCatalog) wrapped by `V2SessionCatalog` (X/datasources/v2/V2SessionCatalog.scala). Override with `spark.sql.catalog.spark_catalog` = CatalogExtension impl (Delta `org.apache.spark.sql.delta.catalog.DeltaCatalog`, Iceberg `org.apache.iceberg.spark.SparkSessionCatalog`).
- `spark.sql.defaultCatalog` = spark_catalog; `USE catalog.ns`; identifiers resolved: [catalog.]namespace.table (3.4+: V1 identifiers include `spark_catalog` unless `spark.sql.legacy.v1IdentifierNoCatalog`). Temp views live outside catalogs; global temp views in `global_temp`.
- **V1 vs V2 commands**: Parser produces V2 logical commands (e.g. CreateTable, DropTable, ShowTables, AlterTableAddColumns...) with UnresolvedIdentifier/UnresolvedTable; `ResolveCatalogs` picks catalog; **ResolveSessionCatalog** (sql/core/src/main/scala/org/apache/spark/sql/catalyst/analysis/ResolveSessionCatalog.scala) converts them into V1 RunnableCommands (X/command/*) when target is session catalog and the table provider is V1 (or `spark.sql.legacy.useV1Command`); otherwise DataSourceV2Strategy plans V2 execs (X/datasources/v2/*Exec.scala). V1 commands: `ExecutedCommandExec`/`DataWritingCommandExec` (InsertIntoHadoopFsRelationCommand, CreateDataSourceTableAsSelectCommand, InsertIntoHiveTable...).
- V1Writes (3.4, `plannedWrite`): adds logical Sort for dynamic partition columns + bucket ids so writers don't sort at runtime; required ordering is visible in plan.
- Row-level ops on V2 (DELETE/UPDATE/MERGE): RewriteDeleteFromTable/RewriteUpdateTable/RewriteMergeIntoTable → ReplaceData (CoW) or WriteDelta (MoR); runtime group filtering re-scans to prune files.

## 11. Caching (X/CacheManager.scala, X/columnar/InMemoryRelation.scala, InMemoryTableScanExec.scala)
- `Dataset.cache()` = `persist()` = **MEMORY_AND_DISK** (unlike RDD.cache MEMORY_ONLY); `persist(level)`; `unpersist(blocking=false)`.
- SQL: `CACHE [LAZY] TABLE t [OPTIONS ('storageLevel' 'DISK_ONLY')] [AS query]` — eager by default (runs count); `UNCACHE TABLE [IF EXISTS] t`; `CLEAR CACHE`; `spark.catalog.cacheTable/isCached/uncacheTable/clearCache`.
- Matching: QueryExecution.withCachedData → CacheManager.useCachedData replaces any subtree whose canonicalized plan `sameResult` as a cached plan with InMemoryRelation; done per query at `withCachedData` time, so a DataFrame planned *before* `cache()` was called won't use it until re-executed (new QueryExecution). Plans from different SQL text that canonicalize identically hit the cache.
- Lazy materialization: InMemoryRelation's CachedRDDBuilder builds `RDD[CachedBatch]` on first action; columnar compressed batches (`spark.sql.inMemoryColumnarStorage.batchSize` 10000 rows, `.compressed` true; encodings RunLengthEncoding, DictionaryEncoding, BooleanBitSet, IntDelta, LongDelta, PassThrough). Batch-level min/max stats prune (partitionPruning).
- Invalidation: writes to a table (INSERT/overwrite/REFRESH/DROP) call recacheByPlan/uncacheQuery with cascade → dependent caches dropped/rebuilt. `REFRESH TABLE t` invalidates metadata+file listing cache; `spark.sql.metadataCacheTTLSeconds` (static,-1).
- Cached plan output partitioning: AQE plan is cached; `spark.sql.optimizer.canChangeCachedPlanOutputPartitioning` true (3.5) allows AQE coalescing inside cached plan (may change partitioning seen by consumers).
- Explain: `InMemoryTableScan`, `InMemoryRelation [cols], StorageLevel(disk, memory, deserialized, 1 replicas)`; Storage tab in UI.
- Pitfalls: caching huge wide DataFrames (serialization cost, evicts execution memory), caching before filters, forgetting unpersist, cache hit missed because plan differs (e.g. different column order / non-deterministic exprs).

## 12. CTEs, subqueries, lateral alias, HOFs, parameters, identifiers
### CTEs
- CTESubstitution (C/analysis/CTESubstitution.scala) at analysis: either inlines (legacy) or produces `WithCTE(plan, Seq[CTERelationDef])` + `CTERelationRef`. Nested name-conflict policy: `spark.sql.legacy.ctePrecedencePolicy` (EXCEPTION).
- Optimizer InlineCTE (C/optimizer/InlineCTE.scala): inline a CTE if referenced once, OR deterministic, OR it contains outer references. **Non-deterministic CTE referenced multiple times is NOT inlined** → stays a CTERelationDef → `ReplaceCTERefWithRepartition` turns it into a shuffle (Repartition) which is then reused via exchange reuse (computed once). Deterministic multi-ref CTEs are recomputed per reference (no automatic materialization) — cache or checkpoint manually if expensive.
- PushdownPredicatesAndPruneColumnsForCTEDef pushes OR of predicates / union of columns into non-inlined CTE defs. Recursive CTEs not supported in 3.5 (4.0+).
### Subqueries
- Types: ScalarSubquery, ListQuery (IN), Exists, LateralSubquery, DynamicPruningSubquery. Correlated subqueries decorrelated: PullupCorrelatedPredicates, DecorrelateInnerQuery (C/optimizer/DecorrelateInnerQuery.scala; `spark.sql.optimizer.decorrelateInnerQuery.enabled`), RewriteCorrelatedScalarSubquery (→ left outer join + aggregate; COUNT bug handling), RewritePredicateSubquery (IN/EXISTS → LeftSemi/LeftAnti/ExistenceJoin; NOT IN → null-aware anti join), RewriteLateralSubquery (→ join).
- Correlated scalar subquery must be aggregated / return ≤1 row (CheckAnalysis). Uncorrelated scalar subqueries run as separate jobs (ScalarSubquery exec, `spark.sql.subquery.maxThreadThreshold` 16) and are merged by MergeScalarSubqueries when they scan the same relation.
- Subquery reuse: ReuseExchangeAndSubquery / ReuseAdaptiveSubquery.
### Lateral column alias (3.4; C/analysis/ResolveLateralColumnAliasReference.scala)
- `SELECT salary*2 AS d, d+1 AS e FROM t` and in aggregates `SELECT dept, avg(s) AS a, a*2 FROM t GROUP BY dept`. Phase 1 wraps references as LateralColumnAliasReference; phase 2 pushes aliases into a lower Project (for Aggregate: extracts aggs into Aggregate and adds Project on top). Real columns take precedence over aliases. Toggle `spark.sql.lateralColumnAlias.enableImplicitResolution` (I,true). Not allowed referencing alias inside the same aggregate function / window in some cases (errors explain).
### Higher-order functions (C/expressions/higherOrderFunctions.scala; C/analysis/higherOrderFunctions.scala ResolveLambdaVariables)
- transform, filter, exists, forall, aggregate/reduce (3.4 `reduce` alias), zip_with, map_filter, map_zip_with, transform_keys, transform_values, array_sort(arr, comparator). Lambda `x -> expr`, `(acc, x) -> ...`. Codegen: interpreted lambda eval (CodegenFallback) → slower than built-ins but faster than UDFs. `exists` 3-valued per spark.sql.legacy.followThreeValuedLogicInArrayExists (true).
### Named arguments (3.5)
- `func(arg1 => v1, arg2 => v2)` (FAT_ARROW); `spark.sql.allowNamedFunctionArguments` true. Built-ins with signatures (FunctionBuilderBase.functionSignature, C/plans/logical/FunctionBuilderBase.scala `NamedParametersSupport`): mask, count_min_sketch, explode/explode_outer (generators) and a few others (grep `functionSignature`). Named args for Python UDFs/UDTFs are NOT in 3.5 (added in 4.0). Positional args must precede named ones.
### Parameterized queries
- Named markers `:name` (3.4) — `spark.sql(sql, args = Map("name" -> value))` (Scala Map[String, Any] / Java Map / Python dict); positional markers `?` (**3.5**) — `spark.sql(sql, args = Array(...))` / Python list. Implemented by `BindParameters` (C/analysis/parameters.scala: NamedParameter, PosParameter, NameParameterizedQuery, PosParameterizedQuery). Values bound as literals (no SQL injection); can't parameterize identifiers directly → combine with IDENTIFIER(:p). Can't mix named and positional.
### IDENTIFIER clause (3.5; docs/sql-ref-identifier-clause.md; C/analysis/ResolveIdentifierClause.scala)
- `IDENTIFIER(strExpr)` where strExpr is a constant string expression (literal, parameter marker, concat ||) → table/column/function/schema names: `SELECT * FROM IDENTIFIER(:tab)`, `CREATE TABLE IDENTIFIER('default.' || :t)(c INT)`. Cannot be qualified or used as a qualifier itself (`IDENTIFIER('a').b` invalid). Resolved by ResolveIdentifierClause (re-runs early batches on the result).

## 13. Python UDTF (new in 3.5; python/pyspark/sql/udtf.py, python/docs/source/user_guide/sql/python_udtf.rst, examples/src/main/python/sql/udtf.py)
- Define class with `eval(self, *args)` yielding tuples (rows), optional `__init__` (once per partition/task instance) and `terminate()` (emit final rows); decorate `@udtf(returnType="word: string, n: int")` or `udtf(cls, returnType=...)`. In 3.5 **returnType is required** (no `analyze` static method — that's 4.0). Params: `deterministic` (default False), `useArrow` (None → `spark.sql.execution.pythonUDTF.arrow.enabled`, false).
- Use in DataFrame API: `MyUDTF(lit(1), lit(2)).show()`; register for SQL: `spark.udtf.register("split_words", WordSplitter)` then `SELECT * FROM split_words('a b')` or lateral: `SELECT * FROM t, LATERAL split_words(t.text)`.
- TABLE arguments: `SELECT * FROM my_udtf(TABLE(t))` / `TABLE(SELECT ...)` — eval receives `Row`; only one TABLE arg unless `spark.sql.tvf.allowMultipleTableArguments.enabled` (false). PARTITION BY / ORDER BY / WITH SINGLE PARTITION on TABLE args is NOT in 3.5.
- Planning: ExtractPythonUDTFs (SparkOptimizer "Extract Python UDFs") → BatchEvalPythonUDTFExec / ArrowEvalPythonUDTFExec (X/python/). Logical node PythonUDTF / Generate-like; output joined laterally with input.

## 14. New SQL functions / features in 3.5.0
- New SQL expressions (ExpressionDescription since="3.5.0"): `array_prepend`, `luhn_check`, `try_aes_decrypt`, `sql_keywords()` (TVF/generator), DataSketches HLL: `hll_sketch_agg(expr[, lgConfigK])`, `hll_union_agg(sketch[, allowDifferentLgConfigK])`, `hll_sketch_estimate(sketch)`, `hll_union(a, b[, allow])` (C/expressions/datasketchesExpressions.scala, aggregate/datasketchesAggregates.scala); bitmap functions for exact count-distinct of ints: `bitmap_bucket_number`, `bitmap_bit_position`, `bitmap_construct_agg`, `bitmap_or_agg`, `bitmap_count` (C/expressions/bitmapExpressions.scala). Alias `to_varchar` (= to_char) since 3.5.0.
- PySpark/Scala `functions` gained ~157 wrappers (versionadded 3.5.0) for SQL functions that previously existed only in SQL, e.g.: try_add/try_avg/try_divide/try_multiply/try_subtract/try_sum, try_to_timestamp, try_element_at, try_to_number, try_to_binary, regr_* (avgx, avgy, count, intercept, r2, slope, sxx, sxy, syy), every/some/bool_and/bool_or, bit_and/bit_or/bit_xor/bit_count/bit_get/getbit, array_agg, any_value, first_value, last_value, count_if, histogram_numeric, percentile, approx_percentile, width_bucket, count_min_sketch, curdate, current_timezone, now, dateadd, date_diff, datepart/date_part/extract, date_from_unix_date, unix_date/unix_micros/unix_millis/unix_seconds, timestamp_millis/micros, to_timestamp_ltz/ntz, to_unix_timestamp, make_dt_interval, make_ym_interval, make_interval, make_timestamp(_ltz/_ntz), convert_timezone, xpath_*, current_catalog/database/schema/user, regexp/regexp_like/rlike/regexp_count/regexp_extract_all/regexp_substr/regexp_instr, to_binary/to_char/to_varchar/to_number, replace, split_part, substr, parse_url, printf, url_encode/url_decode, position, startswith/endswith/contains, char/btrim/char_length/character_length, elt, find_in_set, like/ilike, lcase/ucase, left/right, mask, json_array_length, json_object_keys, array_size, cardinality, reduce, str_to_map, ifnull/nvl/nvl2/nullif/equal_null/isnotnull, aes_encrypt/aes_decrypt/try_aes_decrypt, sha, reflect/java_method, version, typeof, stack, input_file_block_length/start, e, pi, ln, negative, positive, std, named_struct, **call_function** (call any registered function by name), **udtf**.
- Other 3.5 SQL/engine features: positional parameters `?`; IDENTIFIER clause; named function arguments; `INSERT ... BY NAME`; Python UDTF; Arrow-optimized Python UDTF; `spark.sql.files.maxPartitionNum`; `dropDuplicatesWithinWatermark` (streaming); JDBC DS V2 pushdown options default true (pushDownAggregate/Limit/Offset/TableSample); `array_insert` negative-index 1-based semantics; canChangeCachedPlanOutputPartitioning on by default; thriftserver interruptOnCancel default true.
- Earlier-but-relevant (3.4): lateral column alias, `OFFSET`, DEFAULT column values, TIMESTAMP_NTZ GA, named parameter markers `:p`, `spark.sql.timestampType`, bloom-filter join default on, nested vectorized readers default on, error classes everywhere, UNPIVOT (3.4), `array_append`, `array_insert`, `array_compact`, `to_char`/`to_number`, `mask`.

## 15. EXPLAIN & diagnostics
- `EXPLAIN [EXTENDED | CODEGEN | COST | FORMATTED] stmt`; `df.explain(mode)` with mode ∈ simple | extended | codegen | cost | formatted (X/ExplainMode.scala). `spark.sql.ui.explainMode` = formatted for SQL tab.
  - SIMPLE: physical plan only. EXTENDED: parsed, analyzed, optimized logical + physical. COST: optimized logical plan with `Statistics(sizeInBytes, rowCount)` (rowCount needs CBO stats) + physical. CODEGEN: generated Java per WholeStageCodegen subtree. FORMATTED: operator tree with ids + per-node details (Output, PushedFilters, PartitionFilters, ReadSchema, Join type/condition, Arguments) and subqueries listed separately.
- Read plan clues: `*(n)` = in WSCG stage n; `Exchange hashpartitioning(k, 200), ENSURE_REQUIREMENTS`; `BroadcastExchange HashedRelationBroadcastMode`; `ReusedExchange`; `AQEShuffleRead coalesced/skewed/local`; `BroadcastHashJoin ... BuildRight`; `SortMergeJoin [isSkewJoin=true]`; `FileScan parquet ... Batched: true, DataFilters, PartitionFilters, PushedFilters, ReadSchema`; `ColumnarToRow`; `BatchEvalPython`/`ArrowEvalPython` (Python UDF boundary); `ObjectHashAggregate`/`SortAggregate` (fallback agg); `Expand` (multiple distinct / grouping sets); `BroadcastNestedLoopJoin` / `CartesianProduct` (danger).
- With AQE, `df.explain()` before execution shows `isFinalPlan=false` (initial plan); run the action and check the SQL UI tab (or `df.queryExecution.executedPlan` after action) for the final plan.
- `df.queryExecution.{logical, analyzed, optimizedPlan, sparkPlan, executedPlan}`, `.debug.codegen()`, `.stringWithStats`; `spark.sql.planChangeLog.level=WARN` to log rule-by-rule diffs; `sc.setLogLevel` for `org.apache.spark.sql.execution.adaptive` DEBUG to see AQE decisions.
- SQL UI metrics: per-operator rows, spill size, peak memory, shuffle bytes/records, "number of partitions" in AQEShuffleRead, scan time, "number of files read", "size of files read", "dynamic partition pruning time", broadcast "data size"/"time to build".

## 16. Performance pitfalls → diagnosis → fix
- **Skewed join/agg**: Stage with few long tasks; task metrics max >> median shuffle read. Fix: AQE skew join (only SMJ/SHJ over shuffles; not full outer; split limited by #mappers; may be skipped if it adds shuffle → forceOptimizeSkewedJoin), lower skewedPartitionThresholdInBytes/factor, broadcast the small side, salt keys (add random suffix on skewed side + explode on other), handle NULL keys separately (nulls all hash to one partition in outer joins), two-phase aggregation (partial agg already default; skew in agg rarely fixed by AQE).
- **Too many small shuffle partitions/tasks**: 200 tiny tasks; fix: AQE coalesce (default on), parallelismFirst=false to honor 64MB, or lower shuffle.partitions.
- **Too few partitions / huge tasks & spill**: "Spill (memory/disk)" in stage metrics; fix: raise spark.sql.shuffle.partitions / initialPartitionNum and let AQE coalesce, raise advisoryPartitionSizeInBytes appropriately, more executor memory/`spark.memory.fraction`, avoid wide rows.
- **Small files on write**: many output files per partition; fix: `REBALANCE` hint / `df.rebalance()` (AQE-aware), `repartition(partCols)` before partitionBy write, `spark.sql.files.maxRecordsPerFile`, compaction. Reading many small files: openCostInBytes packing; `spark.sql.files.maxPartitionBytes` higher; avoid list-heavy layouts (partition discovery cost; use catalog tables w/ metastore pruning).
- **Broadcast OOM / timeouts**: driver OOM collecting build side, "Cannot broadcast the table that is larger than 8GB", "rows > 341M", broadcastTimeout 300s exceeded (often the build side query itself slow). Fix: lower autoBroadcastJoinThreshold, avoid wrong size estimates (stale/absent stats → huge or tiny estimates; Hive tables w/o stats = Long.MaxValue → never broadcast), remove broadcast hints, increase spark.driver.memory/maxResultSize, raise broadcastTimeout. Note BHJ build side is held as a HashedRelation in memory on the driver and every executor (larger than its on-disk/shuffle size) — several hundred MB is already risky.
- **Wrong join strategy**: SMJ when one side tiny after filter → ANALYZE TABLE + `spark.sql.cbo.enabled`/planStats, or AQE converts at runtime, or BROADCAST hint. BNLJ/Cartesian from non-equi or OR join conditions → rewrite to equi-joins/unions, range-join bucketing trick.
- **Partition pruning not happening**: PartitionFilters empty → predicate on expression of partition column (cast, UDF, function on col), type mismatch (string partition vs int literal causes cast), partitionColumnTypeInference; DPP not triggered (needs BHJ reuse with reuseBroadcastOnly, selective dimension filter).
- **Filter pushdown not happening**: PushedFilters missing → UDFs, non-deterministic exprs, casts on column (UnwrapCastInBinaryComparison helps literals), nested fields for non-parquet/orc, Python UDF evaluation between scan and filter.
- **Wide schemas**: >100 columns (`spark.sql.codegen.maxFields`) disables WSCG and vectorized batch scan output (`Batched: false`), large codegen methods > hugeMethodLimit fall back to interpretation; select only needed columns; nested schema pruning.
- **UDF overhead**: Scala UDFs are black boxes (no pushdown, no constant folding, null handling, CollapseProject may duplicate evaluation — set `asNondeterministic` or `spark.sql.optimizer.collapseProjectAlwaysInline` default false helps); Python UDFs: serialization + separate process; prefer built-ins/HOFs, pandas_udf (Arrow) or `spark.sql.execution.pythonUDF.arrow.enabled`; avoid UDFs in join conditions (ExtractPythonUDFFromJoinCondition → cartesian!).
- **Multiple COUNT(DISTINCT)**: Expand blows rows by #distinct groups; use approx_count_distinct / hll_sketch_agg (3.5) / bitmap_* functions.
- **Repeated subplans**: same CTE/DataFrame recomputed per reference; cache/persist or checkpoint; exchange reuse only for identical exchanges.
- **Window without PARTITION BY**: all rows to single partition ("No Partition Defined for Window operation!" warning); rank-filter top-K helped by InferWindowGroupLimit (3.5).
- **orderBy/global sort**: range partition sampling (extra job); skewed sort keys → skewed range partitions.
- **collect/toPandas** large results: driver OOM; enable Arrow (`spark.sql.execution.arrow.pyspark.enabled`), use limit/aggregates.
- **Datetime/ANSI surprises**: NULLs from bad casts (non-ANSI) silently filter rows; SparkUpgradeException for patterns/ancient dates (set timeParserPolicy/rebase modes); session timezone differences between writers/readers for LTZ.
- **Decimal**: unexpected precision loss (scale reduced to 6) or NULL on overflow in big multiplications — cast operands down to required precision first.
- **Stale cache/metadata**: files changed externally → FileNotFoundException; run `REFRESH TABLE` / `spark.catalog.refreshTable`, or ignoreMissingFiles.

## 17. Physical operator cheat-sheet (X = sql/core/src/main/scala/org/apache/spark/sql/execution)
- Scans
  - FileSourceScanExec — X/DataSourceScanExec.scala; V1 files; `Batched`, bucketed scans, DPP.
  - BatchScanExec — X/datasources/v2/BatchScanExec.scala; V2 sources; SPJ grouping of input partitions.
  - InMemoryTableScanExec — X/columnar/InMemoryTableScanExec.scala.
  - LocalTableScanExec — X/LocalTableScanExec.scala; small local data / VALUES.
  - RowDataSourceScanExec — X/DataSourceScanExec.scala; JDBC & other V1 non-file sources.
  - HiveTableScanExec — sql/hive; only when convertMetastore* is off or the SerDe is unsupported.
- Joins (X/joins/)
  - BroadcastHashJoinExec — build side is a HashedRelation: LongHashedRelation for a single long-compatible key, else UnsafeHashedRelation (HashedRelation.scala).
  - ShuffledHashJoinExec — builds a per-partition hash map; can OOM on skewed partitions (no spill for the build side).
  - SortMergeJoinExec — spillable buffered side (ExternalAppendOnlyUnsafeRowArray).
  - BroadcastNestedLoopJoinExec, CartesianProductExec.
  - `spark.sql.execution.broadcastHashJoin.outputPartitioningExpandLimit` (I, 8).
- Aggregates (X/aggregate/)
  - HashAggregateExec — TungstenAggregationIterator; falls back to sort-based on memory pressure (UnsafeKVExternalSorter).
  - ObjectHashAggregateExec — for TypedImperativeAggregate (collect_list, percentile, approx_percentile, hll_sketch_agg...).
  - SortAggregateExec.
  - Partial/final pairs separated by Exchange; partial aggregation runs before the shuffle (map-side combine).
- Others
  - SortExec — UnsafeExternalSorter; radix sort via `spark.sql.sort.enableRadixSort` (I, true).
  - ShuffleExchangeExec — X/exchange; ShuffledRowRDD; UnsafeRowSerializer.
  - BroadcastExchangeExec — runs on a separate thread pool; collects to the driver first.
  - WindowExec — X/window/; `spark.sql.windowExec.buffer.*` thresholds control spill.
  - WindowGroupLimitExec — new in 3.5; top-k per partition.
  - ExpandExec — grouping sets, multiple distinct aggregates.
  - GenerateExec — explode etc.
  - CollectLimitExec, GlobalLimitExec, LocalLimitExec, TakeOrderedAndProjectExec — X/limit.scala.
  - Python operators — X/python/: BatchEvalPythonExec, ArrowEvalPythonExec, FlatMapGroupsInPandasExec (applyInPandas), MapInPandasExec, AggregateInPandasExec, WindowInPandasExec, (Batch|Arrow)EvalPythonUDTFExec.
- Subquery execs: SubqueryExec, SubqueryBroadcastExec (DPP), SubqueryAdaptiveBroadcastExec, ReusedSubqueryExec.
- `spark.sql.execution.reuseSubquery` (I, true).

## 18. Key class/file index (quick lookup)
- Grammar
  - sql/api/src/main/antlr4/org/apache/spark/sql/catalyst/parser/SqlBaseParser.g4
  - sql/api/src/main/antlr4/org/apache/spark/sql/catalyst/parser/SqlBaseLexer.g4
  - keyword list: docs/sql-ref-ansi-compliance.md "SQL Keywords" table
- Parser
  - C/parser/AstBuilder.scala
  - sql/api/src/main/scala/org/apache/spark/sql/catalyst/parser/ (ParseDriver, parser utils)
  - X/SparkSqlParser.scala
- Analysis
  - C/analysis/Analyzer.scala
  - C/analysis/CheckAnalysis.scala
  - C/analysis/TypeCoercion.scala, AnsiTypeCoercion.scala, DecimalPrecision.scala
  - C/analysis/ResolveHints.scala
  - C/analysis/CTESubstitution.scala
  - C/analysis/parameters.scala
  - C/analysis/ResolveIdentifierClause.scala
  - C/analysis/ResolveLateralColumnAliasReference.scala
  - C/analysis/FunctionRegistry.scala (all builtin SQL names + aliases)
  - C/analysis/TableOutputResolver.scala (store assignment)
- Optimizer
  - C/optimizer/Optimizer.scala
  - C/optimizer/subquery.scala
  - C/optimizer/InlineCTE.scala
  - C/optimizer/InjectRuntimeFilter.scala
  - C/optimizer/joins.scala (ReorderJoin, EliminateOuterJoin, JoinSelectionHelper)
  - C/optimizer/CostBasedJoinReorder.scala
  - C/optimizer/expressions.scala (ConstantFolding, OptimizeIn, BooleanSimplification, LikeSimplification...)
  - C/optimizer/UnwrapCastInBinaryComparison.scala
  - X/SparkOptimizer.scala
- Physical planning and execution
  - X/SparkPlanner.scala, X/SparkStrategies.scala
  - X/QueryExecution.scala
  - X/exchange/EnsureRequirements.scala
  - X/WholeStageCodegenExec.scala
  - X/Columnar.scala
  - X/adaptive/*
  - X/dynamicpruning/*
- Partitioning model: C/plans/physical/partitioning.scala
  - Distributions: UnspecifiedDistribution, AllTuples, ClusteredDistribution, StatefulOpClusteredDistribution, OrderedDistribution, BroadcastDistribution.
  - Partitionings: UnknownPartitioning, RoundRobinPartitioning, SinglePartition, HashPartitioning, CoalescedHashPartitioning (AQE-coalesced hash partitioning that still satisfies distribution), KeyGroupedPartitioning, RangePartitioning, PartitioningCollection, BroadcastPartitioning.
  - ShuffleSpec.
- Statistics: C/plans/logical/statsEstimation/*; `CatalogStatistics` in C/catalog/interface.scala; ANALYZE commands in X/command/AnalyzeTableCommand.scala and AnalyzeColumnCommand.scala.
- Data sources
  - X/datasources/: DataSource.scala, FileFormat, FileScanRDD, FilePartition, PartitioningAwareFileIndex, InMemoryFileIndex, CatalogFileIndex
  - X/datasources/parquet/ (ParquetFileFormat, ParquetFilters, ParquetSchemaConverter, ParquetWriteSupport, ParquetReadSupport)
  - X/datasources/orc/
  - X/datasources/v2/
  - X/datasources/jdbc/
- Configuration
  - SQLConf.scala, StaticSQLConf.scala (sql/catalyst/.../internal/)
  - SqlApiConfHelper (sql/api) holds the keys for ansi.enabled, caseSensitive, session.timeZone and legacy.timeParserPolicy.
- Cache: X/CacheManager.scala, X/columnar/*.
- Errors: common/utils/src/main/resources/error/error-classes.json; QueryCompilationErrors / QueryExecutionErrors (sql/catalyst/.../errors/).
- Tests and golden files: sql/core/src/test/resources/sql-tests/inputs/*.sql with results in .../results/ (good for exact semantics, e.g. ansi/, decimalArithmeticOperations.sql, datetime-parsing*.sql, null-handling.sql).

## 19. Tuning checklist (practical defaults for 3.5)
- Keep AQE on.
  - Set `spark.sql.shuffle.partitions` (or `spark.sql.adaptive.coalescePartitions.initialPartitionNum`) to about total shuffle bytes / 100-200MB, rounded up generously; AQE coalesces it back down.
  - Consider `spark.sql.adaptive.coalescePartitions.parallelismFirst=false` and `advisoryPartitionSizeInBytes` 128-256MB for large ETL.
- Broadcast
  - Raise `spark.sql.autoBroadcastJoinThreshold` carefully (e.g. 64-100MB) only with accurate stats.
  - Rely on AQE runtime broadcast (`spark.sql.adaptive.autoBroadcastJoinThreshold`) for post-filter small sides.
- Stats: `ANALYZE TABLE ... COMPUTE STATISTICS [FOR ALL COLUMNS]` on Hive/catalog tables; enable `spark.sql.cbo.enabled` + `spark.sql.cbo.planStats.enabled` for multi-way star joins, plus `joinReorder.enabled` if the stats are good.
- Skew: verify `AQEShuffleRead skewed` appears in the final plan.
  - If it doesn't, the usual causes are: full outer join, BHJ on the other side, non-ENSURE_REQUIREMENTS shuffle, a single huge mapper, or a skew-split that would need an extra shuffle (→ forceOptimizeSkewedJoin).
- Files
  - Target 128MB-1GB Parquet files; use `REBALANCE` before writes.
  - Partition by low-cardinality columns only.
  - Prefer the TIMESTAMP_MICROS output type for interop.
  - Use zstd/snappy compression.
- Avoid > 100 selected columns in hot scans, or raise `spark.sql.codegen.maxFields` (internal; affects WSCG compile size).
- Python
  - Prefer built-ins over UDFs.
  - Use Arrow: `spark.sql.execution.arrow.pyspark.enabled=true` for toPandas, plus pandas UDFs / `useArrow=True` (3.5 Arrow Python UDF).
- ANSI: consider `spark.sql.ansi.enabled=true` for correctness (4.0 default); audit casts, division and overflow first. Use try_* functions where nulls are acceptable.
- Datetime: pin `spark.sql.session.timeZone` (e.g. UTC) across jobs.
  - Prefer TIMESTAMP_NTZ for wall-clock business dates/times.
  - Set rebase modes explicitly when reading legacy Parquet/Avro.
- Caching: cache only reused, expensive, reasonably sized results; `unpersist()` them; prefer `MEMORY_AND_DISK` (the default) or DISK_ONLY for huge results.

## 20. Error classes you will meet (common/utils/src/main/resources/error/error-classes.json)
- Analysis errors
  - UNRESOLVED_COLUMN (.WITH_SUGGESTION), AMBIGUOUS_REFERENCE, TABLE_OR_VIEW_NOT_FOUND, SCHEMA_NOT_FOUND, UNRESOLVED_ROUTINE.
  - DATATYPE_MISMATCH.* (e.g. .BINARY_OP_DIFF_TYPES, .CAST_WITHOUT_SUGGESTION).
  - MISSING_AGGREGATION, GROUP_BY_AGGREGATE, UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.*.
  - INCOMPATIBLE_DATA_FOR_TABLE.* (store assignment).
  - UNBOUND_SQL_PARAMETER (parameter markers), UNRECOGNIZED_PARAMETER_NAME (named arguments).
- Runtime errors (most only with ANSI on)
  - CAST_INVALID_INPUT, CAST_OVERFLOW, CAST_OVERFLOW_IN_TABLE_INSERT (the last also without ANSI under the store-assignment ANSI policy).
  - ARITHMETIC_OVERFLOW, DIVIDE_BY_ZERO, NUMERIC_VALUE_OUT_OF_RANGE, INVALID_ARRAY_INDEX(_IN_ELEMENT_AT), DATETIME_OVERFLOW, CANNOT_PARSE_TIMESTAMP.
  - DUPLICATED_MAP_KEY (mapKeyDedupPolicy=EXCEPTION).
  - INVALID_FORMAT (to_number/to_char).
- Upgrade errors (SparkUpgradeException): INCONSISTENT_BEHAVIOR_CROSS_VERSION
  - .PARSE_DATETIME_BY_NEW_PARSER and .DATETIME_PATTERN_RECOGNITION → set `spark.sql.legacy.timeParserPolicy` or fix the pattern.
  - .READ_ANCIENT_DATETIME and .WRITE_ANCIENT_DATETIME → set the rebase mode confs.
- Every error message names its bypass, e.g. "Use `try_cast` ... If necessary set spark.sql.ansi.enabled to false".

## 21. SQL syntax snippets relevant to tuning
- Hints:
  - `SELECT /*+ BROADCAST(d) */ ... FROM f JOIN d ON ...`
  - `/*+ MERGE(a, b) */`, `/*+ SHUFFLE_HASH(b) */`, `/*+ SHUFFLE_REPLICATE_NL(b) */`
  - `/*+ REPARTITION(200, col) */`, `/*+ COALESCE(10) */`, `/*+ REBALANCE(col) */`, `/*+ REPARTITION_BY_RANGE(col) */`
  - Hints reference relation names or aliases; several hints can be comma-separated in one comment.
- Statistics:
  - `ANALYZE TABLE t COMPUTE STATISTICS NOSCAN` (size only)
  - `ANALYZE TABLE t PARTITION(dt='2024-01-01') COMPUTE STATISTICS`
  - `ANALYZE TABLE t COMPUTE STATISTICS FOR COLUMNS a, b` or `FOR ALL COLUMNS`
  - `ANALYZE TABLES IN db COMPUTE STATISTICS`
- Caching:
  - `CACHE LAZY TABLE c AS SELECT ...`
  - `CACHE TABLE t OPTIONS ('storageLevel' 'DISK_ONLY')`
  - `UNCACHE TABLE IF EXISTS t`, `CLEAR CACHE`, `REFRESH TABLE t`, `REFRESH <path>`, `MSCK REPAIR TABLE t` / `ALTER TABLE t RECOVER PARTITIONS`.
- Explain:
  - `EXPLAIN FORMATTED SELECT ...`, `EXPLAIN COST SELECT ...`, `EXPLAIN CODEGEN SELECT ...`, `EXPLAIN EXTENDED SELECT ...`.
- Settings:
  - `SET spark.sql.shuffle.partitions=400`, `RESET`, `SET -v` (all confs with docs), `SET` (all explicitly set confs).
- Parameters (3.5):
  - `spark.sql("SELECT * FROM t WHERE id = ? AND dt > ?", args=[5, "2024-01-01"])` (PySpark list)
  - `spark.sql("SELECT * FROM IDENTIFIER(:tbl) WHERE x = :v", args={"tbl": "db.t", "v": 1})`
- Writes:
  - `INSERT INTO t BY NAME SELECT ...` (3.5)
  - `INSERT OVERWRITE t PARTITION (dt) SELECT ...` with `spark.sql.sources.partitionOverwriteMode=dynamic`
  - `DESCRIBE HISTORY` is Delta, not core Spark.
- Lateral constructs:
  - Lateral column alias: `SELECT price*qty AS amt, amt*0.15 AS tax FROM sales`
  - `SELECT * FROM t, LATERAL (SELECT ... WHERE t.k = u.k)`
  - `LATERAL VIEW explode(arr) e AS x` (Hive syntax) vs `SELECT * FROM t, LATERAL explode(t.arr)`
- Window top-K (3.5 WindowGroupLimit): `SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY ts DESC) rn FROM t) WHERE rn <= 3`.
  - Inferred limit applies to rank, dense_rank and row_number with `=`, `<` or `<=` filters, while k ≤ windowGroupLimitThreshold (1000).
