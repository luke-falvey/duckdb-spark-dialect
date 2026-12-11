# DuckDB v2.0.1 engine internals (beyond the parser)

This file was written on 2026-12-06 by reading the DuckDB source at tag `v2.0.1`, commit
`8d78114e90a53823803660bf821f6073ac87da8c` (`git -C <clone> rev-parse HEAD`). Every statement names the file (relative
to the DuckDB repository root) and the symbol that was opened and read at that commit. A statement without a file and
a symbol is not a fact: re-verify it before relying on it. Where something the reviewer brief asked about does not
exist at v2.0.1, this file says "not found at v2.0.1" and names what exists instead. Signatures are quoted as they
appear in the headers; ellipses (`...`) mark lines left out.

Many APIs at v2.0.1 differ from DuckDB 1.x (e.g. `ScalarFunction` callbacks behind getters/setters, `Identifier`
names, casts as `__cast` function expressions, `LogicalTypeInfo` instead of `ExtraTypeInfo`). Treat any 1.x memory as
suspect: grep the clone.

## Table of contents

1. [Scope and how to verify](#1-scope-and-how-to-verify)
2. [Binder and function resolution](#2-binder-and-function-resolution)
3. [LogicalType aliases, extension types and casts](#3-logicaltype-aliases-extension-types-and-casts)
4. [Scalar function binding and properties](#4-scalar-function-binding-and-properties)
5. [Aggregate functions](#5-aggregate-functions)
6. [Planner, optimizer and client-context extension hooks](#6-planner-optimizer-and-client-context-extension-hooks)
7. [Optimizer rules](#7-optimizer-rules)
8. [Vector execution](#8-vector-execution)
9. [How this repository uses these APIs](#9-how-this-repository-uses-these-apis)
10. [Pitfalls for extension authors at v2.0.1](#10-pitfalls-for-extension-authors-at-v201)
11. [Brief items not found at v2.0.1](#11-brief-items-not-found-at-v201)

---

# 1. Scope and how to verify

Scope: binder, function binding and overload selection, type aliases and casts, scalar and aggregate function
callbacks, planner/optimizer/client-context hooks, optimizer passes that react to function properties, vector
execution. The PEG parser and dialect machinery are covered by the `duckdb-peg-parser-expert` agent files.

Clone (shallow, tag only):

```sh
git clone --depth 1 --branch v2.0.1 https://github.com/duckdb/duckdb.git duckdb-v2.0.1
git -C duckdb-v2.0.1 rev-parse HEAD   # expect 8d78114e90a53823803660bf821f6073ac87da8c
```

Grep recipes (run from the clone root):

```sh
#: a callback typedef and its setter
grep -n "typedef.*function_statistics_t\|SetStatisticsCallback" src/include/duckdb/function/scalar_function.hpp
#: where the optimizer consults fallibility / volatility
grep -rn "CanThrow()" src/optimizer src/execution --include=*.cpp
#: the optimizer pass order
grep -n "RunOptimizer(OptimizerType::" src/optimizer/optimizer.cpp
#: who calls a ClientContextState hook
grep -rn "OnPlanningError\|CanRequestRebind" src --include=*.cpp
#: type alias behaviour
grep -rn "GetAlias()\|HasAlias()\|WithAlias(" src/function/cast_rules.cpp src/function/combine_types_rules.cpp src/common/types.cpp
#: extension registration API
grep -n "DUCKDB_API" src/include/duckdb/main/extension/extension_loader.hpp
```

When reviewing a change, quote the v2.0.1 signature from the header and the 1-3 lines of the `.cpp` that show the
behaviour, as this file does.

---

# 2. Binder and function resolution

## 2.1 Binder entry points

- `src/include/duckdb/planner/binder.hpp`, `class Binder`:
  - `DUCKDB_API static shared_ptr<Binder> CreateBinder(ClientContext &context, optional_ptr<Binder> parent = nullptr, ...`
  - `DUCKDB_API BoundStatement Bind(SQLStatement &statement);` and `DUCKDB_API BoundStatement Bind(QueryNode &node);`
  - per node kind: `BoundStatement BindNode(SelectNode &node);`, `BindNode(SetOperationNode &node)`,
    `BindNode(RecursiveCTENode &node)`, `BindNode(InsertQueryNode &node)`, `BindNode(UpdateQueryNode &node)`, ...
  - `BoundStatement BindSelectNode(SelectNode &statement, BoundStatement from_table);`
  - `void SetAlwaysRequireRebind();`
- `src/planner/planner.cpp`, `Planner::CreatePlan(SQLStatement &statement)`: sets parameters, runs
  `RunPreBindExtensions(context, *binder, statement)`, then `binder->Bind(statement)`, then
  `RunPostBindExtensions(...)`. On an exception it builds `ErrorData error(ex)`: `PARAMETER_NOT_RESOLVED` yields an
  `unknown` result type; any type other than `ExceptionType::INVALID` lets each `OperatorExtension::Bind` try the
  statement (post-bind extensions then run on that result); otherwise it rethrows.

## 2.2 SELECT bind flow

`src/planner/binder/query_node/bind_select_node.cpp`:

- `Binder::BindNode(SelectNode &statement)` binds `from_table` first (`Bind(*from)`), then calls
  `BindSelectNode(statement, std::move(from_table))`.
- `Binder::BindSelectNode` order, as read: sample clause, `ExpandStarExpressions(statement.select_list, ...)`,
  WHERE star expansion, then the expression binders in this order:
  1. `WhereBinder where_binder(*this, context, alias_binder)` (with a `ColumnAliasBinder`), result planned with
     `PlanFilter`.
  2. `GroupBinder group_binder(*this, context, result, bind_state)` per group expression.
  3. `QualifyBinder qualify_binder(*this, context, result)` (QUALIFY is bound before the SELECT list).
  4. `SelectBinder select_binder(*this, context, result)`; `select_binder.Bind(statement.select_list[i], &result_type, true)`.
  5. `HavingBinder having_binder(*this, context, result, statement.aggregate_handling)` (after the SELECT list).
  6. `BindModifiers(result, ...)` for DISTINCT / ORDER BY (uses an `OrderBinder`).

## 2.3 ExpressionBinder hierarchy

`src/include/duckdb/planner/expression_binder.hpp`, `class ExpressionBinder`:

- `unique_ptr<Expression> Bind(unique_ptr<ParsedExpression> &expr, optional_ptr<LogicalType> result_type = nullptr, bool root_expression = true);`
- `[[nodiscard]] BindResult Bind(unique_ptr<ParsedExpression> &expr, idx_t depth, bool root_expression = false);`
- `virtual BindResult BindExpression(unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, ...`
- `BindResult BindExpression(FunctionExpression &expr, idx_t depth, unique_ptr<ParsedExpression> &expr_ptr);`
- `virtual BindResult BindFunction(FunctionExpression &expr, ScalarFunctionCatalogEntry &function, idx_t depth);`
- `virtual BindResult BindAggregate(FunctionExpression &expr, AggregateFunctionCatalogEntry &function, idx_t depth);`
- `virtual string UnsupportedAggregateMessage();`
- `static void CombineErrors(ErrorData &current, ErrorData new_error);` (comment: prefers a missing-column error).
- `BindResult` holds an `ErrorData error`; `Bind(...)` at the root throws it (`bind_result.error.Throw()` in
  `src/planner/expression_binder.cpp`).

Subclasses (headers in `src/include/duckdb/planner/expression_binder/`): `class BaseSelectBinder : public ExpressionBinder`,
`class SelectBinder : public BaseSelectBinder`, `class HavingBinder : public BaseSelectBinder`,
`class QualifyBinder : public BaseSelectBinder`, `class GroupBinder : public ExpressionBinder`,
`class WhereBinder : public ExpressionBinder`, `class ConstantBinder : public ExpressionBinder`. `OrderBinder` and
`ColumnAliasBinder` are standalone classes (not `ExpressionBinder` subclasses). Other binders in that directory:
alter, check, index, insert, lateral, projection, relation, returning, table_function, update.

## 2.4 FunctionBinder and overload selection

`src/include/duckdb/function/function_binder.hpp`:

- `struct FunctionOverloads` (free-standing overload selection):
  - `DUCKDB_API static optional_idx Cost(optional_ptr<ClientContext> context, const SimpleFunction &func, const vector<LogicalType> &arguments, const vector<pair<Identifier, LogicalType>> &named_arguments);`
  - `template <class T> static vector<idx_t> Candidates(...)` and `template <class T> static optional_idx Select(...)`.
- `class FunctionBinder` (members `optional_ptr<Binder> binder; ClientContext &context; bool arguments_collated`):
  - `DUCKDB_API explicit FunctionBinder(Binder &binder);` / `DUCKDB_API explicit FunctionBinder(ClientContext &context);`
  - `DUCKDB_API optional_idx BindFunction(const Identifier &name, const ScalarFunctionSet &functions, const vector<LogicalType> &regular_args, const vector<pair<Identifier, LogicalType>> &keyword_args, ErrorData &error);` (overloads for aggregate, window, table, pragma sets)
  - `DUCKDB_API unique_ptr<Expression> BindScalarFunction(const Identifier &schema, const Identifier &name, vector<unique_ptr<Expression>> children, bool is_operator = false, optional_ptr<Binder> binder = nullptr);` (throws; a sibling overload takes `ErrorData &error` and returns nullptr)
  - `DUCKDB_API unique_ptr<Expression> BindScalarFunction(const ScalarFunction &function, vector<unique_ptr<Expression>> children, bool is_operator = false, optional_ptr<Binder> binder = nullptr);` (comment: "the function is copied into a definition of its own")
  - `DUCKDB_API unique_ptr<BoundAggregateExpression> BindAggregateFunction(const AggregateFunction &function, vector<unique_ptr<Expression>> children, unique_ptr<Expression> filter = nullptr, AggregateType aggr_type = AggregateType::NON_DISTINCT);`
  - `pair<BoundScalarFunction, unique_ptr<FunctionData>> ResolveFunction(shared_ptr<const ScalarFunction> function, vector<unique_ptr<Expression>> &children, vector<pair<Identifier, unique_ptr<Expression>>> &keyword_args);`
  - `void CastToFunctionArguments(BoundSimpleFunction &function, vector<unique_ptr<Expression>> &children);`

Behaviour read in `src/function/function_binder.cpp`:

- `ImplicitCastCost` (static): with a context it calls `CastFunctionSet::ImplicitCastCost(*context, source, target)`,
  without one `CastRules::ImplicitCast(source, target)` ("no registered casts are reachable").
- `FunctionOverloads::Cost`: every parameter without a default must be filled; per argument adds the implicit cast
  cost; any `-1` disqualifies the overload; an `UNKNOWN` (prepared parameter) argument makes the total cost `0`.
- `FunctionOverloads::Candidates`: keeps all overloads at the lowest cost; no match builds
  `BinderException::NoMatchingFunction(...)` (message starts "No function matches the given name and argument types",
  `src/common/exception/binder_exception.cpp`).
- `FunctionOverloads::Select`: more than one candidate with an unknown argument throws
  `ParameterNotResolvedException()`; otherwise `MultipleCandidateException` sets an `ExceptionType::BINDER` error
  "Could not choose a best candidate function for the function call ...".
- `FunctionBinder::BindScalarFunction(const ScalarFunctionCatalogEntry &, vector<pair<Identifier, unique_ptr<Expression>>>, ...)`:
  after selecting the overload, if the function has `FunctionNullHandling::DEFAULT_NULL_HANDLING` and any argument
  is an untyped NULL or a constant that evaluates to NULL, the call is replaced by a NULL `BoundConstantExpression`
  without calling the bind callbacks. `FoldConstantArgument` also folds every foldable non-NULL argument to a
  constant during binding (uses `ExpressionExecutor::TryEvaluateScalar`; failure leaves the argument in place).
- `ResolveScalarFunctionTypes` -> `ResolveArguments`, `ResolveTemplateTypes`, `resolve_types` callback,
  `PushArgumentCollations`, then `CastToFunctionArguments`. So the scalar `bind` callback sees arguments already cast
  to the parameter types (comment in `ResolveFunction`: "The bind callback is called with arguments that are cast").
- `FunctionBinder::BindScalarFunction(shared_ptr<const ScalarFunction>, children, keyword_args, ...)`: builds the
  `BoundFunctionExpression`; if stability is `CONSISTENT_WITHIN_QUERY` and a binder exists it calls
  `binder->SetAlwaysRequireRebind()`; then, if `HasBindExpressionCallback()`, calls it and uses its non-null result
  instead of the function expression.
- `CastToFunctionArguments` / static `RequiresCast`: target `ANY` -> no cast; `source_type == target_type` (alias
  included, see 3.1) -> no cast; otherwise `BoundCastExpression::AddCastToType(context, ..., target_type)`.

## 2.5 Cast function lookup and cost

`src/include/duckdb/function/cast/cast_function_set.hpp`, `class CastFunctionSet`:

- `DUCKDB_API BoundCastInfo GetCastFunction(const LogicalType &source, const LogicalType &target, GetCastFunctionInput &input);`
- `DUCKDB_API int64_t ImplicitCastCost(optional_ptr<ClientContext> context, const LogicalType &source, const LogicalType &target);`
- `DUCKDB_API void RegisterCastFunction(const LogicalType &source, const LogicalType &target, BoundCastInfo function, int64_t implicit_cast_cost = -1);`
- `DUCKDB_API void RegisterCastFunction(const LogicalType &source, const LogicalType &target, bind_cast_function_t bind, int64_t implicit_cast_cost = -1);`
- `DUCKDB_API void RegisterCombineTypesRule(CombineTypesRule rule);`
- `typedef BoundCastInfo (*bind_cast_function_t)(BindCastInput &input, const LogicalType &source, const LogicalType &target);`

Behaviour in `src/function/cast/cast_function_set.cpp`:

- `CastFunctionSet::GetCastFunction`: `source == target` -> `DefaultCasts::NopCast`. Registered providers are tried
  newest-first; the built-in `DefaultCasts::GetDefaultCastFunction` is the fallback and gets
  `CastStatistics::Propagate` if it has no statistics callback; registered casts keep only their own statistics
  callback. No cast at all -> `DefaultCasts::TryVectorNullCast` (throws for any non-NULL value).
- `CastFunctionSet::ImplicitCastCost`: if a registered entry matches (`MapCastInfo::GetEntry`) its
  `implicit_cast_cost` is returned (so `-1` = explicit-only); otherwise `CastRules::ImplicitCast`, with the
  `old_implicit_casting` setting allowing anything->VARCHAR at a huge cost.
- `MapCastInfo::GetEntry`: lookup by `source.id()` then exact `LogicalType` (alias-sensitive equality), then
  `RelaxedTypeMatch` (LIST(ANY), STRUCT, MAP, DECIMAL, ENUM, ...; `default:` falls back to `LogicalType::ANY`), and the
  same for the target. A source with an alias that has no exact entry falls back to the `ANY` key, not to the plain
  un-aliased type.
- `src/function/cast_rules.cpp`, `CastRules::ImplicitCast`: `STRING_LITERAL` -> VARCHAR costs 1 only if the target has
  no alias (else 20); after literal handling, `if (from.GetAlias() != to.GetAlias())` returns `-1` (except a UNION
  target).

## 2.6 Errors: ErrorData and ExceptionType

- `src/include/duckdb/common/error_data.hpp`, `class ErrorData`: `DUCKDB_API ErrorData(const std::exception &ex);`,
  `DUCKDB_API ErrorData(ExceptionType type, const string &raw_message);`,
  `[[noreturn]] DUCKDB_API void Throw(const string &prepended_message = "") const;`,
  `DUCKDB_API const ExceptionType &Type() const;`, `RawMessage()`, `Message()`, `HasError()`,
  `AddQueryLocation(...)`.
- `src/include/duckdb/common/exception.hpp`, `enum class ExceptionType : uint8_t` (0 `INVALID` ... 44
  `RESOURCE_IN_USE`; `BINDER = 24`, `CONVERSION = 2`, `INVALID_INPUT = 32`, `OUT_OF_RANGE = 1`,
  `DIVIDE_BY_ZERO = 6`, `INTERNAL = 31`, `PARAMETER_NOT_RESOLVED = 35`).
- `src/common/exception.cpp`, `Exception::IsExecutionError(ExceptionType type)`: true only for `INVALID_INPUT`,
  `OUT_OF_RANGE`, `CONVERSION`, `PARAMETER_NOT_ALLOWED`. This predicate drives TRY (8.6), the non-fallible check (4.4)
  and `init_local_state` error deferral (8.5). `DIVIDE_BY_ZERO` is not an execution error by this definition.

---

# 3. LogicalType aliases, extension types and casts

## 3.1 Alias API and equality

`src/include/duckdb/common/types.hpp`, `struct LogicalType`:

- `DUCKDB_API LogicalType WithAlias(string alias) const;` (comment: "Returns a copy of this type with "alias" as its
  alias - never modifies types that share our type info")
- `DUCKDB_API bool HasAlias() const;`, `DUCKDB_API string GetAlias() const;`
- `DUCKDB_API LogicalType WithExtensionInfo(unique_ptr<ExtensionTypeInfo> info) const;`, `HasExtensionInfo()`,
  `GetExtensionInfo()`
- `DUCKDB_API bool operator==(const LogicalType &rhs) const;`, `DUCKDB_API hash_t Hash() const;`
- `LogicalType::SetAlias`: not found at v2.0.1 (types are immutable; use `WithAlias`).

`struct LogicalTypeInfo` (same header) is the ref-counted info behind every type: members `string alias;` and
`unique_ptr<ExtensionTypeInfo> extension_info;`, `enum class LogicalTypeInfoType` (`GENERIC_TYPE_INFO = 1`,
`DECIMAL_TYPE_INFO = 2`, ..., `LEGACY_AGGREGATE_STATE_TYPE_INFO = 8`, `GEO_TYPE_INFO = 13`). The constructor
`explicit LogicalTypeInfo(LogicalTypeInfoType type, string alias);` lets a type be built with an alias directly,
e.g. `LogicalType(LogicalTypeId::VARCHAR, make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO, "x"))`
(the JSON type is built this way: `LogicalType::JSON()` in `src/common/types.cpp`). `ExtraTypeInfo`: not found at
v2.0.1; `LogicalTypeInfo` is its replacement.

Behaviour (`src/common/types.cpp`, `src/common/logical_type_info.cpp`):

- `LogicalType::WithAlias` copies the info (`CopyTypeInfo`) unless the alias is unchanged.
- `LogicalType::operator==` -> same id and `EqualTypeInfo` -> `LogicalTypeInfo::Equals`, whose first check is
  `if (alias != other.alias) return false;`, then `ExtensionTypeInfo::Equals`. Aliased and plain types are unequal.
- `LogicalType::Hash()` is `duckdb::Hash<uint8_t>((uint8_t)id())`: id only. `type_map_t` / `type_set_t`
  (`src/include/duckdb/common/types/type_map.hpp`) use this hash plus `operator==`, so all aliases of one id share a
  hash bucket.
- `LogicalType::IsJSONType()` = VARCHAR with alias `JSON_TYPE_NAME`; `LogicalType::IsAggregateState()` = alias
  `"AGGREGATE_STATE"`.
- `LogicalType::ToString` prints the alias (plus extension modifiers) instead of the underlying type when set.

## 3.2 How aliases survive (or not)

- Function arguments: `RequiresCast` (`src/function/function_binder.cpp`) treats an aliased argument passed to a
  plain parameter as `DIFFERENT_TYPES`, so a cast to the plain parameter type is inserted (via the registered cast if
  one matches). Parameters of type `ANY` receive the aliased type unchanged.
- Return types: a function's declared return type is used as is; nothing in `ResolveFunction` copies argument
  aliases to the result (read in `FunctionBinder::ResolveFunction`).
- Implicit casts: `CastRules::ImplicitCast` refuses alias mismatches (2.5); only registered casts with a cost `>= 0`
  make an aliased type implicitly reachable.
- Common types: `src/function/combine_types_rules.cpp`, `DefaultCombineTypesRules()` lists
  `{MatchesNoAlias, CombineNoAliasTypes}` first: if either side has an alias, the result is the aliased left side,
  else the right side ("we always prefer aliased types"); an aggregate state never combines with a plain value.
  `CastFunctionSet::RegisterCombineTypesRule` inserts extension rules at the front (`combine_rules.insert(combine_rules.begin(), rule)`),
  ahead of the built-in alias rule. `CastFunctionSet::TryCombineTypes`: "first matching rule wins": a rule whose
  `matches` returns true decides the outcome even if its function returns false.
- Casts: `src/planner/expression/bound_cast_expression.cpp`, `BoundCastExpression::CastCanThrow`: "Casts involving
  custom types are implemented by extensions" -> any cast whose source or target `HasAlias()` is treated as able to
  throw, even `TRY_CAST`. `src/function/scalar/operator/cast.cpp`, `BindCastFun` sets
  `FunctionErrors::CAN_THROW_RUNTIME_ERROR` on the `__cast` function when `BoundCastCanThrow` is true and copies the
  cast's stability.
- `src/catalog/catalog_entry/type_catalog_entry.cpp`, `TypeCatalogEntry::ToSQL()` strips the alias
  (`user_type.WithAlias("")`) before printing `CREATE TYPE ... AS ...`.

## 3.3 Serialization of aliased types

- `src/common/types.cpp`, `LogicalType::Serialize`: writes property 100 `"id"` and 101 `"type_info"` (omitted for
  `INVALID_TYPE_INFO`). `WithAlias` on a parameterless type creates a `GENERIC_TYPE_INFO`, so the alias is written.
- `src/storage/serialization/serialize_types.cpp`, `LogicalTypeInfo::Serialize`: 100 `"type"`, 101 `"alias"`,
  (102 `"modifiers"` deleted), 103 `"extension_info"`. `LogicalTypeInfo::Deserialize` restores alias and extension
  info onto whichever info subclass was read.
- `LogicalType::Deserialize`: builds the type from id + info without a catalog lookup (the alias string comes back
  even if the extension that registered it is not loaded). `LEGACY_AGGREGATE_STATE` ids deserialize as
  `LogicalType::BLOB`. Storage-version gates: GEOMETRY / UNBOUND / TUPLE are rewritten for older targets
  (`ShouldSerialize(StorageVersion::V1_5_0)` / `V2_0_0`).

## 3.4 Catalog type entries and registration

- `src/include/duckdb/parser/parsed_data/create_type_info.hpp`:
  `CreateTypeInfo(string name_p, LogicalType type_p, bind_logical_type_function_t bind_function_p = nullptr);` and
  `CreateTypeInfo(string name_p, LogicalType type_p, TypeConstructorSet constructors_p);`.
- `src/catalog/catalog_entry/type_catalog_entry.cpp`, `TypeCatalogEntry::TypeCatalogEntry`: a type without
  constructors gets `TypeConstructor::Identity(name)`; `src/function/type_constructor.cpp`, `BindIdentityType`
  returns `input.base_type`, i.e. the registered `LogicalType` exactly (alias only if the extension put one on it).
- `src/planner/binder/expression/bind_type_expression.cpp`, `ExpressionBinder::BindExpression(TypeExpression &, ...)`:
  `type_entry.constructors.Bind(context, type_entry.user_type, bound_parameters, ...)` selects the constructor for
  modifiers like `t(10)`.
- Extension API: `src/include/duckdb/main/extension/extension_loader.hpp`, `class ExtensionLoader`:
  - `DUCKDB_API void RegisterType(string type_name, LogicalType type, bind_logical_type_function_t bind_function = nullptr);`
  - `DUCKDB_API void RegisterType(string type_name, LogicalType type, TypeConstructorSet constructors);`
  - `DUCKDB_API void RegisterCastFunction(const LogicalType &source, const LogicalType &target, bind_cast_function_t function, int64_t implicit_cast_cost = -1);`
  - `DUCKDB_API void RegisterCastFunction(const LogicalType &source, const LogicalType &target, BoundCastInfo function, int64_t implicit_cast_cost = -1);`
  - `DUCKDB_API void RegisterCombineTypesRule(CombineTypesRule rule);`
  - `ExtensionUtil`: not found at v2.0.1 (`grep -rln "class ExtensionUtil" src/include` is empty).
- `src/main/extension/extension_loader.cpp`, `ExtensionLoader::RegisterType(CreateTypeInfo &info)`: marks the
  entry temporary + internal, places it in `loader_info.extension_schema`, `system_catalog.CreateType(...)`.
  `ExtensionLoader::RegisterCastFunction` forwards to `DBConfig::GetConfig(db).GetCastFunctions().RegisterCastFunction`.
- `ExtensionLoader::UseDefaultSchema(const Identifier &name)` throws if the extension schema is already a
  non-default schema and `name` is a different non-default schema; switching to `DEFAULT_SCHEMA` and back is allowed.

## 3.5 Casting with aliased types

- `src/include/duckdb/function/cast/default_casts.hpp`: `BoundCastInfo(cast_function_t function, unique_ptr<BoundCastData> cast_data = nullptr, init_cast_local_state_t init_local_state = nullptr);`,
  `typedef bool (*cast_function_t)(Vector &source, Vector &result, idx_t count, CastParameters &parameters);`,
  `struct BindCastInput { CastFunctionSet &function_set; optional_ptr<BindCastInfo> info; optional_ptr<ClientContext> context; QueryLocation query_location; FunctionStability stability = ...; DUCKDB_API BoundCastInfo GetCastFunction(const LogicalType &source, const LogicalType &target); }`.
- `BindCastInput::GetCastFunction` (in `cast_function_set.cpp`) lowers the outer cast's stability to the least
  stable child cast.
- `DefaultCasts::ReinterpretCast` (`src/function/cast/default_casts.cpp`) is `result.Reinterpret(source)`: the cheap
  way to move between an aliased type and its physical twin.
- `HandleCastError::AssignError`: throws `ConversionException` when `parameters.error_message` is null, otherwise
  stores the first message (TRY_CAST path).
- `CastFunctionSet` has no mutex member (header read in full): `RegisterCastFunction` mutates `map_info` /
  `registered_bind_functions` without locking, while `GetCastFunction` and `ImplicitCastCost` read them.

---

# 4. Scalar function binding and properties

## 4.1 ScalarFunction layout

`src/include/duckdb/function/scalar_function.hpp`:

- `class ScalarFunctionCallbacks` holds every callback as a public member: `function`, `select_function`,
  `resolve_types`, `bind`, `init_local_state`, `statistics`, `bind_lambda`, `bind_expression`,
  `get_modified_databases`, `to_string`, `unbind`, `get_expression_type`, `serialize`, `deserialize`,
  `legacy_serialize`, `filter_prune`.
- `template <class IMPL> class BaseScalarFunction` exposes them through getters/setters, e.g.
  `auto SetBindCallback(bind_scalar_function_t callback) -> void`,
  `auto SetBindExpressionCallback(function_bind_expression_t callback) -> void`,
  `auto SetStatisticsCallback(function_statistics_t callback) -> void`,
  `auto SetFilterPruneCallback(propagate_filter_t callback) -> void`,
  `auto SetInitStateCallback(init_local_state_t callback) -> void`,
  `auto SetSerializeCallback(function_serialize_t callback) -> void`, `SetDeserializeCallback(...)`,
  `auto SetResolveTypesCallback(resolve_scalar_types_t callback) -> void`,
  and properties `SetStability`, `SetNullHandling`, `SetErrorMode`, `SetCollationHandling`,
  `SetCaptureArgumentAliases`, `SetRequiresOrderedExecution`, `void SetFallible()`, `void SetVolatile()`.
  Per-argument monotonicity: `IMPL &SetArgProperties(idx_t arg_idx, ArgProperties props)`.
- `class ScalarFunction : public BaseScalarFunction<ScalarFunction>, public SimpleFunction` constructors, e.g.
  `DUCKDB_API ScalarFunction(Identifier name, vector<LogicalType> arguments, LogicalType return_type, scalar_function_t function, bind_scalar_function_t bind = nullptr, function_statistics_t statistics = nullptr, init_local_state_t init_local_state = nullptr, LogicalType varargs = LogicalType(LogicalTypeId::INVALID), FunctionStability stability = FunctionStability::CONSISTENT, FunctionNullHandling null_handling = FunctionNullHandling::DEFAULT_NULL_HANDLING, bind_lambda_function_t bind_lambda = nullptr);`
- `class BoundScalarFunction : public BaseScalarFunction<BoundScalarFunction>, public BoundSimpleFunction`:
  `const shared_ptr<const ScalarFunction> &GetDefinition() const` (comment: "Unaffected by later mutation of the
  bound function, e.g. statistics propagation swapping in a specialized implementation"),
  `void SetDefinition(shared_ptr<const ScalarFunction> definition_p)`.

## 4.2 Callback typedefs (exact)

```cpp
typedef std::function<void(DataChunk &, ExpressionState &, Vector &)> scalar_function_t;
typedef unique_ptr<FunctionData> (*bind_scalar_function_t)(BindScalarFunctionInput &input);
typedef void (*resolve_scalar_types_t)(ResolveScalarFunctionTypesInput &input);
typedef unique_ptr<FunctionLocalState> (*init_local_state_t)(ExpressionState &state, const BoundFunctionExpression &expr, FunctionData *bind_data);
typedef unique_ptr<BaseStatistics> (*function_statistics_t)(ClientContext &context, FunctionStatisticsInput &input);
typedef FilterPropagateResult (*propagate_filter_t)(const FunctionStatisticsPruneInput &input);
typedef unique_ptr<Expression> (*function_bind_expression_t)(FunctionBindExpressionInput &input);
typedef void (*function_serialize_t)(Serializer &serializer, const optional_ptr<FunctionData> bind_data, const BoundScalarFunction &function);
typedef unique_ptr<FunctionData> (*function_deserialize_t)(Deserializer &deserializer, BoundScalarFunction &function);
```

Input structs (same header):

- `struct FunctionStatisticsInput { BoundFunctionExpression &expr; optional_ptr<FunctionData> bind_data; vector<BaseStatistics> &child_stats; unique_ptr<Expression> *expr_ptr; }`
- `struct FunctionStatisticsPruneInput { const BoundFunctionExpression &function; optional_ptr<FunctionData> bind_data; const vector<optional_ptr<const BaseStatistics>> &child_stats; optional_ptr<const BaseStatistics> ChildStats(idx_t i) const; }`
- `struct FunctionBindExpressionInput { ClientContext &context; BoundScalarFunction &bound_function; optional_ptr<FunctionData> bind_data; vector<unique_ptr<Expression>> &children; }`
- `class BindScalarFunctionInput : public BindFunctionInput`: `GetBoundFunction()`, `HasBinder()`, `Binder &GetBinder()`
  (throws `InternalException` "... cannot be bound without a Binder!" when none).
- `class BindFunctionInput` (`src/include/duckdb/function/function.hpp`): `GetClientContext()`, `GetArguments()`,
  `GetArgumentNames()`, `DUCKDB_API Value GetConstant(idx_t arg_idx, bool accept_null = true) const;`,
  `GetNonNullConstant(...)`, `DUCKDB_API optional<Value> TryGetConstant(idx_t arg_idx) const;`.
- `class ResolveScalarFunctionTypesInput : private BindFunctionInput`: argument expressions are read-only;
  `GetArgumentType(idx_t)` is the type before the cast to the parameter.

## 4.3 Bind order for a scalar call

From `FunctionBinder::ResolveScalarFunctionTypes`, `FunctionBinder::ResolveFunction` and
`FunctionBinder::BindScalarFunction` (`src/function/function_binder.cpp`):

1. NULL short-circuit for `DEFAULT_NULL_HANDLING` (2.4) - no callbacks run.
2. `ResolveArguments` (named args, varargs), `ResolveTemplateTypes`, `resolve_types` callback.
3. Collations pushed, `CastToFunctionArguments`.
4. `bind` callback (`BindScalarFunctionInput`), then `VerifyBindArgumentTypes` (argument types may not change in bind:
   message "argument types must be resolved in the resolve_types callback").
5. `get_modified_databases` callback (only with a binder).
6. `BoundFunctionExpression` constructed; `CONSISTENT_WITHIN_QUERY` -> `SetAlwaysRequireRebind()`.
7. `bind_expression` callback; a non-null return replaces the whole call.

## 4.4 Fallibility: FunctionErrors

- `src/include/duckdb/common/enums/function_errors.hpp`: `enum class FunctionErrors : uint8_t { CANNOT_ERROR = 0, CAN_THROW_RUNTIME_ERROR = 1 };`
- Default: `FunctionProperties::errors = FunctionErrors::CANNOT_ERROR` (`src/include/duckdb/function/function.hpp`).
- `BaseScalarFunction::Execute` / `Select` (`scalar_function.hpp`): when `errors == CANNOT_ERROR` the callback is
  wrapped in try/catch and `ThrowNonFallibleFunctionError(Name(), ex)` is called. In
  `src/function/scalar_function.cpp` that rethrows non-execution errors unchanged and turns execution errors
  (`Exception::IsExecutionError`) into `InternalException("Scalar function %s threw an execution error, but the function is not marked as fallible - the function must call SetFallible(). ...")`.
  Header comment: "many parts of the system rely on this (e.g. dictionary expression caching, filter pushdown, TRY)".
- `src/planner/expression/bound_function_expression.cpp`, `BoundFunctionExpression::CanThrow()`:
  `function.GetErrorMode() == FunctionErrors::CAN_THROW_RUNTIME_ERROR || (lambda && lambda->CanThrow()) || Expression::CanThrow()`.
  `Expression::CanThrow()` (`src/planner/expression.cpp`) ORs the children.
- Consumers of `CanThrow()` read at v2.0.1: see 7.3. Plus `src/execution/expression_executor/execute_function.cpp`,
  `ExecuteFunctionState::ExecuteFunctionState`: dictionary optimization only if `IsConsistent() && !IsVolatile() && !CanThrow()`;
  `src/common/vector_operations/unary_executor.hpp`, `UnaryExecutor::ExecuteInternal`: evaluates a dictionary's
  values instead of rows only when `errors == FunctionErrors::CANNOT_ERROR`.

## 4.5 Stability and null handling

- `src/include/duckdb/function/function.hpp`:
  `enum class FunctionStability : uint8_t { CONSISTENT = 0, VOLATILE = 1, CONSISTENT_WITHIN_QUERY = 2 };`
  (comment: `CONSISTENT_WITHIN_QUERY` "the optimizer treats it as consistent, statements that call it are bound again
  at every execution, and index keys cannot contain it").
  `enum class FunctionNullHandling : uint8_t { DEFAULT_NULL_HANDLING = 0, SPECIAL_HANDLING = 1 };`
- `BoundFunctionExpression::IsFoldable()`: false for `VOLATILE` (or a volatile lambda).
  `BoundFunctionExpression::RequiresRebind()`: true for `CONSISTENT_WITHIN_QUERY`.
- `src/execution/expression_executor/execute_function.cpp`, `ExpressionExecutor::Execute(const BoundFunctionExpression &, ...)`:
  for `DEFAULT_NULL_HANDLING` a constant-NULL argument vector makes the result constant NULL without calling the
  function; a `VOLATILE` function is never run once for all-constant input. Per-row NULLs are the function's job;
  `VerifyNullHandling` checks it only under `DebugVerificationMode::VERIFY_FUNCTIONS`.

## 4.6 Statistics and filter-prune callbacks

- `src/optimizer/statistics/expression/propagate_function.cpp`, `StatisticsPropagator::PropagateExpression(BoundFunctionExpression &func, unique_ptr<Expression> &expr_ptr)`:
  1. children are propagated; missing stats become `BaseStatistics::CreateUnknown`;
  2. returns nullptr if a child is an invalidated parameter or has an incomplete type;
  3. `PropagateConstantInputs` runs first: for a non-volatile, non-lambda function whose children are all foldable or
     have stats with `min == max` (or all-NULL), it evaluates the function on those constants and returns
     `BaseStatistics::FromConstant(result)`; the statistics callback is then not called;
  4. else, `if (func.Function().HasStatisticsCallback())` it calls the callback with
     `FunctionStatisticsInput input(func, func.BindInfo().get(), stats, &expr_ptr)`;
  5. else `PropagateMonotoneBounds` (uses `ArgProperties` monotonicity).
- The callback receives `expr` by mutable reference and `expr_ptr`; `BoundScalarFunction::GetDefinition()`'s comment
  documents that statistics propagation may swap in a specialized implementation.
- `src/planner/filter/expression_filter.cpp` (function at line ~674 handling `BoundFunctionExpression`): barriers are
  seen through, comparisons/BETWEEN have built-in pruning, otherwise without `HasFilterPruneCallback()` a BOOLEAN
  function prunes from its derived statistics; with it, `GetFilterPruneCallback()(input)` decides
  (`FunctionStatisticsPruneInput`, child stats may be null).

## 4.7 Local state and serialization

- `init_local_state` is called in `ExpressionExecutor::InitializeState(const BoundFunctionExpression &, ...)`
  (`execute_function.cpp`); inside TRY an execution error from it is stored in `init_error` and thrown at first
  execution; otherwise it propagates. Read it with `ExecuteFunctionState::GetFunctionState(ExpressionState &state)`
  (`src/include/duckdb/execution/expression_executor_state.hpp`).
- `src/include/duckdb/function/function_serialization.hpp`, `FunctionSerializer::Serialize`: at storage
  `V2_0_0` writes 507 `"qname"`, else 500 `"name"` + 505/506 catalog/schema; 501 `"arguments"`; 503
  `"has_serialize"`; with callbacks, 504 `"function_data"` via `GetSerializeCallback()`. Deserialization finds the
  function by qualified name + arguments in the catalog; without callbacks it re-binds through
  `ResolveFunction` (errors become `SerializationException("Error during bind of function in deserialization: ...")`);
  with callbacks it calls `GetDeserializeCallback()`.
- `src/planner/planner.cpp`, `Planner::VerifyPlan`: serializes the plan only if `DebugVerifySerializerSetting` is on.

## 4.8 Equality of bound functions (CSE)

- `src/function/scalar_function.cpp`, `ScalarFunctionCallbacks::operator==` compares `resolve_types`, `bind`,
  `init_local_state`, `statistics`, `bind_lambda`, `bind_expression`, `get_modified_databases`, `serialize`,
  `deserialize`, `filter_prune`, `unbind` - not `function` (the `std::function` kernel) nor `select_function`.
- `BoundScalarFunction::operator==` adds properties, name, return type, arguments.
- `BoundFunctionExpression::Equals` (`bound_function_expression.cpp`) = function `==`, children equal,
  `FunctionData::Equals(bind_info...)`. Two calls differing only by kernel are equal unless their bind data differ.

---

# 5. Aggregate functions

## 5.1 Callbacks

`src/include/duckdb/function/aggregate_function.hpp`:

```cpp
typedef idx_t (*aggregate_size_t)(AggregateStateInput &input);
typedef void (*aggregate_initialize_t)(AggregateStateInput &input, data_ptr_t *states, idx_t count);
typedef void (*aggregate_update_t)(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count, Vector &state, idx_t count);
typedef void (*aggregate_combine_t)(Vector &state, Vector &combined, AggregateInputData &aggr_input_data, idx_t count);
typedef void (*aggregate_finalize_t)(Vector &state, AggregateFinalizeInputData &finalize_input_data, Vector &result, idx_t count, idx_t offset);
typedef unique_ptr<BaseStatistics> (*aggregate_statistics_t)(ClientContext &context, BoundAggregateExpression &expr, AggregateStatisticsInput &input);
typedef unique_ptr<FunctionData> (*bind_aggregate_function_t)(BindAggregateFunctionInput &input);
typedef void (*aggregate_destructor_t)(Vector &state, AggregateInputData &aggr_input_data, idx_t count);
typedef void (*aggregate_cluster_update_t)(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count, const ClusteredAggr &clustered, idx_t count);
typedef void (*aggregate_window_t)(AggregateInputData &aggr_input_data, const WindowPartitionInput &partition, const_data_ptr_t g_state, data_ptr_t l_state, const SubFrames &subframes, Vector &result, idx_t rid);
typedef AggregateStateLayout (*aggregate_get_state_type_t)(AggregateLayoutInput &input);
typedef void (*aggregate_import_state_t)(AggregateImportInputData &input);
```

- `class AggregateFunctionCallbacks` members: `state_size`, `initialize` (batched), `update`, `combine`, `finalize`,
  `init_local_state_finalize`, `cluster_update`, `window`, `window_init`, `window_batch`, `bind`, `unbind`,
  `destructor` ("MAY NOT throw"), `statistics`, `serialize`, `deserialize`, `direct_rewrite`, `rewrite` (+ policy,
  optimizer type, cost), `get_state_type`, `export_aggregate_state`, `import_aggregate_state`.
- `simple_update`: not found at v2.0.1 (`update` and `cluster_update` exist).
- `class AggregateFunctionProperties : public FunctionProperties`: `order_dependent` (default `ORDER_DEPENDENT`),
  `distinct_dependent` (default `DISTINCT_DEPENDENT`), `single_value_identity`, `is_holistic`.
  Enums in `src/include/duckdb/function/aggregate_state.hpp`:
  `enum class AggregateOrderDependent : uint8_t { ORDER_DEPENDENT = 1, NOT_ORDER_DEPENDENT = 2 };`,
  `enum class AggregateDistinctDependent : uint8_t { DISTINCT_DEPENDENT = 1, NOT_DISTINCT_DEPENDENT = 2 };`,
  `enum class AggregateType : uint8_t { NON_DISTINCT = 1, DISTINCT = 2 };`.
- `class BaseAggregateFunction` setters: `SetBindCallback`, `SetStatisticsCallback`, `SetOrderDependent`,
  `SetDistinctDependent`, `SetFallible()`, `SetVolatile()`, `SetNullHandling`, `SetExportAggregateStateCallback`, ...
- `struct AggregateStatisticsInput { optional_ptr<FunctionData> bind_data; vector<BaseStatistics> &child_stats; optional_ptr<NodeStatistics> node_stats; }`
  (`aggregate_state.hpp`), called from `src/optimizer/statistics/expression/propagate_aggregate.cpp` and
  `src/optimizer/statistics/operator/propagate_window.cpp`.
- The non-fallible try/catch wrapper of 4.4 exists only on `BaseScalarFunction::Execute`/`Select`; no equivalent
  wrapper was found on aggregate callbacks in `aggregate_function.hpp`.

## 5.2 Aggregate bind

`src/function/function_binder.cpp`, `FunctionBinder::ResolveFunction(shared_ptr<const AggregateFunction>, ...)`:
`ResolveArguments`, `ResolveTemplateTypes`, then the `bind` callback with `BindAggregateFunctionInput`, then
`children.resize(...)` ("we may have lost some arguments in the bind"), then `CastToFunctionArguments`. Unlike the
scalar path, the aggregate `bind` callback sees the arguments before they are cast to the parameter types.

## 5.3 Modifiers: FILTER, DISTINCT, ORDER BY

`src/planner/binder/expression/bind_aggregate_expression.cpp` (`BaseSelectBinder::BindAggregate`):

- FILTER: bound with `inside_aggregate_filter = true`, then
  `bound_filter = BoundCastExpression::AddCastToType(context, std::move(bound_filter_child), LogicalType::BOOLEAN);`
  after all children bound, and passed to `BindAggregateFunction`.
- DISTINCT with ORDER BY: ORDER BY expressions must appear in the argument list (`BinderException`);
  `EXPORT_STATE` is rejected for DISTINCT aggregates.
- The aggregate is bound with `aggr.Distinct() ? AggregateType::DISTINCT : AggregateType::NON_DISTINCT`; ORDER BYs
  are stored as `BoundOrderModifier` on the expression (`GetOrderBysMutable()`).
- Optimizer: `src/optimizer/rule/ordered_aggregate_optimizer.cpp`, `OrderedAggregateOptimizer::Apply` drops the
  ORDER BY of a `NOT_ORDER_DEPENDENT` aggregate and simplifies the rest; `src/optimizer/rule/distinct_aggregate_optimizer.cpp`,
  `DistinctAggregateOptimizer::Apply` turns DISTINCT into NON_DISTINCT for `NOT_DISTINCT_DEPENDENT`.
- Physical: `src/execution/physical_plan/plan_aggregate.cpp` calls `FunctionBinder::BindSortedAggregate(context, bound_aggr, groups, grouping_sets)`;
  `src/function/aggregate/sorted_aggregate_function.cpp`, `FunctionBinder::BindSortedAggregate` wraps an ordered
  aggregate (skips when no ORDER BY or no children; keeps an exported state's layout verbatim).

## 5.4 Aggregate state export

- `SetStructStateExport` / `SetStateExportCallbacks` on `AggregateFunction` (`aggregate_function.hpp`):
  `AggregateFunction &SetStructStateExport(aggregate_get_state_type_t get_state_type_callback)` and
  `AggregateFunction &SetStateExportCallbacks(aggregate_get_state_type_t, aggregate_finalize_t export_aggregate_state_callback, aggregate_import_state_t import_aggregate_state_callback)`.
- `AggregateFunction::WireStructStateType<STATE>` is called by `UnaryAggregate` / `BinaryAggregate` / nullary
  templates: a `STATE` with `using STATE_TYPE = StructStateType<...>` (and `STATE_NAMES`) gets
  `SetStructStateExport(StructStateLayout<STATE>)` automatically (`src/include/duckdb/function/aggregate_state_layout.hpp`
  comment on `StructStateType`).
- `struct AggregateStateLayout { LogicalType type; AggregateStateField field; idx_t total_state_size; unordered_map<idx_t, Value> constant_parameters; aggregate_validate_state_t validate_state; }`.
- `src/include/duckdb/function/scalar/generic_common.hpp`, `struct ExportAggregateFunction`:
  `static unique_ptr<BoundAggregateExpression> Bind(unique_ptr<BoundAggregateExpression> child_aggregate);`,
  `static void SetStateExport(BoundAggregateExpression &aggregate, LogicalType state_layout);`.
  `ExportAggregateFunction` is a helper struct (no callback named `export_state`; the parser flag
  `FunctionExpression::export_state` exists in `src/include/duckdb/parser/expression/function_expression.hpp`).
- `src/function/scalar/system/aggregate_export.cpp`, `ExportAggregateFunction::Bind`: requires a combine callback
  ("Cannot use EXPORT_STATE for non-combinable function"), both or neither export/import callbacks
  (`InternalException`), and `HasGetStateTypeCallback()` (`NotImplementedException`). `SetStateExport` replaces the
  finalize with the export callback or `ExportAggregateFinalize`, clears the statistics callback, sets
  `SPECIAL_HANDLING` and the return type. The state type is the layout type `WithAlias("AGGREGATE_STATE")` plus
  extension info (`CreateAggregateStateType`). "AggregateStateType" as a class: not found at v2.0.1.
- Re-binding an exported state (`finalize`, `combine`, `to_aggregate_state`, `combine_aggr` scalar/aggregate
  functions in the same file): `BindExportedAggregate` looks the aggregate up with
  `Catalog::GetSystemCatalog(context).GetEntry<AggregateFunctionCatalogEntry>(context, QualifiedName(<system>, Identifier::DefaultSchema(), Identifier(function_name)))`,
  i.e. only in `system.main`.
- The optimizer exports states itself: `ExportAggregateFunction::Bind` is called from
  `src/optimizer/aggregate_reuse.cpp`, `src/optimizer/partial_aggregate_pushdown.cpp` (eligibility requires
  `HasGetStateTypeCallback()` at line ~113 and a combine callback), `src/planner/binder/query_node/plan_select_node.cpp`,
  and `GroupingSetsOptimizer` mirrors its requirements.

---

# 6. Planner, optimizer and client-context extension hooks

## 6.1 PlannerExtension

`src/include/duckdb/planner/planner_extension.hpp`:

```cpp
struct PlannerExtensionInput { ClientContext &context; Binder &binder; optional_ptr<PlannerExtensionInfo> info; };
typedef void (*pre_bind_function_t)(PlannerExtensionInput &input, SQLStatement &statement);
typedef void (*post_bind_function_t)(PlannerExtensionInput &input, BoundStatement &statement);
typedef GetSQLValueFunctionReturnType (*get_sql_value_function_t)(PlannerExtensionInput &input, const string &column_name, unique_ptr<ParsedExpression> &result);
class PlannerExtension {
public:
	pre_bind_function_t pre_bind_function = nullptr;
	post_bind_function_t post_bind_function = nullptr;
	get_sql_value_function_t get_sql_value_function = nullptr;
	shared_ptr<PlannerExtensionInfo> planner_info;
	static void Register(DBConfig &config, PlannerExtension extension);
	...
};
```

- Called only from `src/planner/planner.cpp`, `RunPreBindExtensions` / `RunPostBindExtensions` inside
  `Planner::CreatePlan` (top-level statement of one `Planner`); `get_sql_value_function` from
  `src/planner/column_qualifier.cpp`. Subqueries and views bound by nested binders do not pass through
  `RunPreBindExtensions`.
- `src/planner/planner.cpp`, `Planner::PrepareSQLStatement` copies the statement before `CreatePlan`
  (`prepared_data->unbound_statement = std::move(copied_statement)`), so a rebind of a prepared statement starts
  from the unmodified copy and pre-bind runs again. `src/planner/binder/statement/bind_prepare.cpp` and
  `bind_execute.cpp` create their own `Planner` and call `PrepareSQLStatement`, so for `PREPARE x AS SELECT ...` the
  hook runs once for the outer `PrepareStatement` and once for the inner statement.
- Registration: `src/main/extension_callback_manager.cpp`, `PlannerExtension::Register` ->
  `config.GetCallbackManager().Register(std::move(extension))`; `ExtensionCallbackManager::Register(PlannerExtension)`
  appends (`planner_extensions.push_back`) under `registry_lock` with a copy-on-write registry. Extensions run in
  registration order. `DBConfig` has no `planner_extensions` / `optimizer_extensions` vector field at v2.0.1
  (`src/include/duckdb/main/config.hpp` exposes `ExtensionCallbackManager &GetCallbackManager();`).

## 6.2 OptimizerExtension

`src/include/duckdb/optimizer/optimizer_extension.hpp`:

```cpp
struct OptimizerExtensionInput { ClientContext &context; Optimizer &optimizer; optional_ptr<OptimizerExtensionInfo> info; };
typedef void (*optimize_function_t)(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan);
typedef void (*pre_optimize_function_t)(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan);
class OptimizerExtension {
public:
	optimize_function_t optimize_function = nullptr;
	pre_optimize_function_t pre_optimize_function = nullptr;
	shared_ptr<OptimizerExtensionInfo> optimizer_info;
	static void Register(DBConfig &config, OptimizerExtension extension);
	...
};
```

`src/optimizer/optimizer.cpp`, `Optimizer::Optimize`:

- `LowerMandatoryAggregateRewrites` first; then `if (!Settings::Get<EnableOptimizerSetting>(context))` it returns
  immediately - no pre- or post-optimize extension runs.
- Each `pre_optimize_function` runs inside `RunOptimizer(OptimizerType::EXTENSION, ...)` (after
  `CTEFilterPusher::ClearDependencies(*plan)`), then `RunBuiltInOptimizers()`, then each `optimize_function` also under
  `OptimizerType::EXTENSION`, then `Planner::VerifyPlan`.
- `Optimizer::RunOptimizer` skips a pass when `OptimizerDisabled(type)` (`DBConfig::IsOptimizerDisabled`), so
  disabling the `EXTENSION` optimizer type disables all extension passes.
- `src/planner/planner.cpp`, `Planner::Optimize`: the optimizer runs only if `plan->RequireOptimizer()`; with
  `DebugDisableOptimizerSetting` it is disabled except for EXPLAIN.

## 6.3 ClientContextState

`src/include/duckdb/main/client_context_state.hpp`, `class ClientContextState` virtuals:

```cpp
virtual void QueryBegin(ClientContext &context)
virtual void QueryEnd(ClientContext &context, optional_ptr<ErrorData> error)   // also QueryEnd() / QueryEnd(context)
virtual void StatementBegin(ClientContext &context)
virtual void StatementEnd(ClientContext &context, optional_ptr<ErrorData> error)
virtual void TransactionBegin / TransactionCommit / TransactionRollback(MetaTransaction &, ClientContext &[, optional_ptr<ErrorData>])
virtual bool CanRequestRebind()                                   // default false
virtual RebindQueryInfo OnPlanningError(ClientContext &context, SQLStatement &statement, ErrorData &error)
virtual RebindQueryInfo OnFinalizePrepare(ClientContext &context, PreparedStatementData &prepared_statement, PreparedStatementMode mode)
virtual RebindQueryInfo OnRebindPreparedStatement(ClientContext &context, BindPreparedStatementCallbackInfo &info, RebindQueryInfo current_rebind)
virtual void WriteProfilingInformation(std::ostream &ss)
virtual void OnTaskStart(ClientContext &context) / OnTaskStop(ClientContext &context)
```

`enum class RebindQueryInfo { DO_NOT_REBIND, ATTEMPT_TO_REBIND };`. `class RegisteredStateManager`:
`template <class T, typename... ARGS> shared_ptr<T> GetOrCreate(const string &key, ARGS &&... args)`, `Get`,
`Insert`, `Remove`, `States()`, `ForEachState`. `ClientContext` holds `unique_ptr<RegisteredStateManager> registered_state;`
(`src/include/duckdb/main/client_context.hpp`).

Call sites read:

- `src/main/client_context.cpp`, `ClientContext::CreatePreparedStatement`: only if some state returns
  `CanRequestRebind()` true is the statement bound on `statement->Copy()` first; on exception each state's
  `OnPlanningError(*this, *statement, error)` is asked (the original statement, which the state may modify); if any
  says `ATTEMPT_TO_REBIND`, `CreatePreparedStatementInternal` runs once more on the original statement; on success
  `OnFinalizePrepare(..., PreparedStatementMode::PREPARE_AND_EXECUTE)` may also request one rebind. Without any state
  returning `CanRequestRebind()`, `OnPlanningError` is never called.
- `ClientContext::SubmitStatementInternal` reaches `CreatePreparedStatement` for ordinary queries.
  `ClientContext::PrepareInternal` (C++ `Prepare` API) wraps the statement in a `PrepareStatement` and runs it, so
  `OnPlanningError` then sees a statement of type PREPARE.
- `src/planner/binder/statement/bind_execute.cpp` calls `OnRebindPreparedStatement`.
- `src/main/client_context_execution.cpp`: `QueryBegin` for each state at query start; `QueryEnd(*this, &error)` or
  `QueryEnd(*this, previous_error)` at the end; `StatementBegin`/`StatementEnd` via `ForEachState`.
- `DebugClientContextState` in `client_context.cpp` (under `#ifdef DEBUG`, rebind variant under
  `DUCKDB_DEBUG_REBIND`) always requests rebinds in those builds.

## 6.4 Registration summary (v2.0.1)

| Hook | Registration call | File |
|---|---|---|
| Planner pre/post-bind | `PlannerExtension::Register(DBConfig &, PlannerExtension)` | `src/main/extension_callback_manager.cpp` |
| Optimizer pre/post | `OptimizerExtension::Register(DBConfig &, OptimizerExtension)` | same |
| Operator bind fallback | `OperatorExtension::Register(DBConfig &, shared_ptr<OperatorExtension>)` | same |
| Client state | `context.registered_state->GetOrCreate<T>(key, ...)` | `client_context_state.hpp` |
| Functions, types, casts | `ExtensionLoader::RegisterFunction/RegisterType/RegisterCastFunction/RegisterCombineTypesRule` | `src/main/extension/extension_loader.cpp` |

`DBConfig::GetConfig(loader.GetDatabaseInstance())` is the usual way to reach the config from an `ExtensionLoader`
(`DUCKDB_API DatabaseInstance &GetDatabaseInstance() const;` in `extension_loader.hpp`).

---

# 7. Optimizer rules

## 7.1 Pass order

`src/optimizer/optimizer.cpp`, `Optimizer::RunBuiltInOptimizers` (simple plans such as SET/PRAGMA/transaction
without children return early), in source order:

1. `LogicalSecureView::AnalyzeStatistics(*plan)` (not a `RunOptimizer` pass)
2. `EXPRESSION_REWRITER` (`rewriter.VisitOperator`, then `ConstantOrNullSimplification`)
3. `CTE_INLINING`
4. `SELF_JOIN_AGGREGATE`
5. `AGGREGATE_FUNCTION_REWRITER` (AVG -> SUM/COUNT, SUM(x+C))
6. `FILTER_PULLUP`
7. `FILTER_PUSHDOWN` (`FilterPushdown filter_pushdown(*this); filter_pushdown.CheckMarkToSemi(...); Rewrite(...)`)
8. `FilterStatisticsOptimizer` (if no DML CTE; not a `RunOptimizer` pass)
9. `CTE_FILTER_PUSHER`, then `CTEFilterPusher::ClearDependencies`
10. `REGEX_RANGE`, `IN_CLAUSE`, `DELIMINATOR`, `GROUPING_SETS`
11. `MultiStageAggregateRewriter(..., AggregateRewritePolicy::UNCONDITIONAL, ...)` (not a `RunOptimizer` pass)
12. `CTE_INLINING` (again), `EMPTY_RESULT_PULLUP`, `WINDOW_SELF_JOIN`, `PROJECTION_PULLUP`,
    `OUTER_JOIN_SIMPLIFICATION`
13. `JOIN_ORDER` (`JoinOrderOptimizer optimizer(context); plan = optimizer.Optimize(std::move(plan));`)
14. `AGGREGATE_REUSE`, `PARTIAL_AGGREGATE_PUSHDOWN`, `JOIN_ELIMINATION`, `REDUNDANT_ORDER_KEYS`, `UNNEST_REWRITER`,
    `UNUSED_COLUMNS`, `DUPLICATE_GROUPS`, `COMMON_SUBEXPRESSIONS`, `COLUMN_LIFETIME`, `BUILD_SIDE_PROBE_SIDE`
15. `COMMON_SUBPLAN` (if no DML CTE), `LIMIT_PUSHDOWN`, `ROW_GROUP_PRUNER`, `SAMPLING_PUSHDOWN`
16. `TOP_N` (`TopN topn(context); plan = topn.Optimize(std::move(plan));`), `LATE_MATERIALIZATION`
17. `STATISTICS_PROPAGATION` (if no DML CTE), then a cost-based `MultiStageAggregateRewriter` (re-propagates if it
    changed anything) and `PROJECTION_PLACEMENT`
18. `TOP_N_WINDOW_ELIMINATION`, `COMMON_AGGREGATE`, `UNUSED_COLUMNS` (only if stats removed expressions or TopN used
    late materialization), `COLUMN_LIFETIME`, `REORDER_FILTER`, `PARTITIONED_EXECUTION`, `JOIN_FILTER_PUSHDOWN`,
    `ROW_NUMBER_REWRITER`, `TYPE_PUSHDOWN`, `SCALAR_FN_PUSHDOWN`

Compressed materialization is not a top-level pass: `src/optimizer/statistics_propagator.cpp`,
`StatisticsPropagator::PropagateStatistics(LogicalOperator &, ...)` runs `CompressedMaterialization::Compress` per
materializing node in `StatisticsPropagationMode::FULL` unless `OptimizerType::COMPRESSED_MATERIALIZATION` is
disabled. `CompressedMaterialization::GetCompressExpression` (`src/optimizer/compressed_materialization.cpp`) skips
aggregate states and requires `type == stats.GetType()` (alias-sensitive) before compressing integrals or VARCHAR.

## 7.2 Expression rewriter rules and constant folding

- `Optimizer::Optimizer` registers rules in this order: `ConstantOrderNormalizationRule`, `ConstantFoldingRule`,
  `StructExtractStructPackFoldingRule`, `DistributivityRule`, `ArithmeticSimplificationRule`,
  `LeastGreatestSimplificationRule`, `CaseSimplificationRule`, `ConjunctionSimplificationRule`,
  `DatePartSimplificationRule`, `DateTruncSimplificationRule`, `ComparisonSimplificationRule`,
  `RowComparisonSimplificationRule`, `InClauseSimplificationRule`, `InEnumSimplificationRule`,
  `EnumCompareSimplificationRule`, `EqualOrNullSimplification`, `MoveConstantsRule`, `MoveUnaryMinusRule`,
  `MonotonePreimageRule`, `LikeOptimizationRule`, `StringPrefixRule`, `InstrPrefixRule`, `OrderedAggregateOptimizer`,
  `DistinctAggregateOptimizer`, `DistinctWindowedOptimizer`, `RegexOptimizationRule`, `RegexpReplaceExtractRule`,
  `EmptyNeedleRemovalRule`, `NoopReplaceRemovalRule`, `EnumComparisonRule`, `JoinDependentFilterRule`,
  `TimeStampComparison`, `PredicateFactoringRule`, `ListComprehensionRewriteRule`, `ContainsToInClauseRule`,
  `NotComparisonSimplificationRule`, `NotConjunctionSimplificationRule`.
- `src/optimizer/rule/constant_folding.cpp`, `ConstantFoldingRule::Apply`: matches any foldable non-constant
  expression (`ConstantFoldingExpressionMatcher`), evaluates with `ExpressionExecutor::TryEvaluateScalar`, and on
  failure returns nullptr (leaves the expression to fail at runtime).
- `src/execution/expression_executor.cpp`, `ExpressionExecutor::TryEvaluateScalar`: catches everything except
  `InternalException`, which it rethrows.
- Foldability = `Expression::IsFoldable()` (all children foldable) and `BoundFunctionExpression::IsFoldable()`
  (false for `VOLATILE`). Constant folding also happens earlier, at bind time (`FoldConstantArgument`, 2.4).

## 7.3 What blocks movement of throwing / volatile expressions

All read at v2.0.1:

- `src/optimizer/pushdown/pushdown_projection.cpp`, `FilterPushdown::PushdownProjection`: a filter stays above the
  projection if volatile, references a compress expression, or `CanThrow() && !has_barrier`.
- `src/optimizer/pushdown/pushdown_get.cpp`: volatile filters are not pushed into the scan; throwing `IN` filters are
  skipped; "Allow pushing down filters that can throw only if there is a single expression"
  (`if (expr.CanThrow() && filters.size() > 1) continue;`).
- `src/optimizer/pushdown/pushdown_outer_join.cpp`: `if (filter->IsVolatile() || filter->CanThrow())`.
- `src/optimizer/expression_heuristics.cpp` (`REORDER_FILTER`): no reordering at all if any expression `CanThrow()`
  or contains a barrier.
- `src/execution/adaptive_filter.cpp`, `AdaptiveFilter::AdaptiveFilter`: `disable_permutations = true` if a
  conjunct can throw or has a barrier.
- `src/optimizer/projection_pullup.cpp`, `src/optimizer/pullup/pullup_projection.cpp`,
  `src/optimizer/cte_filter_pusher.cpp`, `src/optimizer/filter_combiner.cpp`,
  `src/optimizer/partial_aggregate_pushdown.cpp` (`AggregateArgumentsCanThrow`),
  `src/optimizer/statistics/expression/propagate_conjunction.cpp`,
  `src/optimizer/rule/not_conjunction_simplification.cpp`, `src/optimizer/rule/contains_to_in_clause.cpp`,
  `src/planner/subquery/flatten_dependent_join.cpp`: all consult `CanThrow()` (grep recipe in section 1).
- `src/optimizer/cse_optimizer.cpp`: no CSE of volatile expressions or inside TRY.
- Barriers: `src/include/duckdb/planner/expression/expression_barrier.hpp`, `struct ExpressionBarrier`
  (`IsBarrier`, `Contains`, `Required`, `Wrap`); `src/function/scalar/generic/barrier.cpp`,
  `ExpressionBarrier::Required` = `CanThrow() || IsVolatile() || HasSubquery()`.

## 7.4 Statistics propagation

- `StatisticsPropagator` runs once (`STATISTICS_PROPAGATION`) plus once more after a cost-based aggregate rewrite;
  it is skipped when a CTE contains DML (`CTEContainsDML`).
- Function statistics: 4.6. Aggregate statistics: `propagate_aggregate.cpp`
  (`AggregateStatisticsInput input(aggr.BindInfo(), stats, node_stats.get())`).
- `PropagateMonotoneBounds` throws `InternalException("Monotonic arg annotation violated ...")` if an annotated
  function's output bounds come out reversed.

## 7.5 Join order and TopN entry points

- `src/include/duckdb/optimizer/join_order/join_order_optimizer.hpp`: `explicit JoinOrderOptimizer(ClientContext &context);`,
  `unique_ptr<LogicalOperator> Optimize(unique_ptr<LogicalOperator> plan, optional_ptr<RelationStats> stats = nullptr);`.
- `src/include/duckdb/optimizer/topn_optimizer.hpp`: `unique_ptr<LogicalOperator> Optimize(unique_ptr<LogicalOperator> op);`,
  `static bool CanOptimize(LogicalOperator &op, optional_ptr<ClientContext> context = nullptr);`.

---

# 8. Vector execution

## 8.1 Vector types and size

- `src/include/duckdb/common/enums/vector_type.hpp`: `enum class VectorType : uint8_t { FLAT_VECTOR, FSST_VECTOR, CONSTANT_VECTOR, DICTIONARY_VECTOR, SEQUENCE_VECTOR, SHREDDED_VECTOR };`
- `src/include/duckdb/common/vector_size.hpp`: `#define DEFAULT_STANDARD_VECTOR_SIZE 2048U`; `STANDARD_VECTOR_SIZE`
  defaults to it unless defined at build time.
- Vector helpers live in `src/include/duckdb/common/vector/` (`flat_vector.hpp`, `constant_vector.hpp`,
  `dictionary_vector.hpp`, `sequence_vector.hpp`, `string_vector.hpp`, `struct_vector.hpp`, `list_vector.hpp`,
  `unified_vector_format.hpp`, ...).

## 8.2 UnifiedVectorFormat

`src/include/duckdb/common/vector/unified_vector_format.hpp`, `struct UnifiedVectorFormat`: members
`const SelectionVector *sel; const_data_ptr_t data; ValidityMask validity; SelectionVector owned_sel; PhysicalType physical_type;`;
copy disabled, move enabled; `template <class T> static inline const T *GetDataUnsafe(const UnifiedVectorFormat &format)`;
`VerifyVectorType<T>()` throws via `ThrowVectorTypeMismatch` unless `DUCKDB_DEBUG_NO_SAFETY`. Obtain with
`Vector::ToUnifiedFormat(count, format)` and index rows as `format.sel->get_index(row)` (usage seen in this repo's
`all_not_null`, section 9).

## 8.3 Executors

`src/include/duckdb/common/vector_operations/unary_executor.hpp`, `struct UnaryExecutor`:

- `template <class INPUT_TYPE, class RESULT_TYPE, class OP> static void Execute(const Vector &input, Vector &result, idx_t count);`
- `template <class INPUT_TYPE, class RESULT_TYPE, class FUNC = std::function<RESULT_TYPE(INPUT_TYPE)>> static void Execute(const Vector &input, Vector &result, idx_t count, FUNC fun, FunctionErrors errors = FunctionErrors::CAN_THROW_RUNTIME_ERROR);`
- `GenericExecute<INPUT_TYPE, RESULT_TYPE, OP, DATA_TYPE>(input, result, count, data, ...)`,
  `ExecuteString<...>`, `Select<INPUT_TYPE, FUNC>(input, sel, count, fun, true_sel, false_sel)`; count-less overloads
  use `input.size()`.
- A lambda returning `optional<RESULT_TYPE>` marks the row NULL when empty (`UnaryLambdaWrapper::Operation`,
  `adds_nulls` computed with `std::is_same<std::invoke_result_t<FUNC &, INPUT_TYPE>, optional<RESULT_TYPE>>`).
- `UnaryExecutor::ExecuteInternal`: for a `DICTIONARY_VECTOR` input whose dictionary is at most half the row count,
  it computes over the dictionary only if `errors == FunctionErrors::CANNOT_ERROR` (the lambda overload's default is
  `CAN_THROW_RUNTIME_ERROR`, so pass `CANNOT_ERROR` explicitly to get this optimization).

`src/include/duckdb/common/vector_operations/binary_executor.hpp`, `struct BinaryExecutor`:

- `template <class LEFT_TYPE, class RIGHT_TYPE, class RESULT_TYPE, class FUNC = ...> static void Execute(const Vector &left, const Vector &right, Vector &result, idx_t count, FUNC fun);`
  (`optional<RESULT_TYPE>` return -> NULL via `BinaryLambdaWrapper<true>`)
- `template <class LEFT_TYPE, class RIGHT_TYPE, class RESULT_TYPE, class OP, class OPWRAPPER = BinarySingleArgumentOperatorWrapper> static void Execute(const Vector &left, const Vector &right, Vector &result, idx_t count);`
- `ExecuteStandard<..., OP>(left, right, result, count)`, `ExecuteWithWrapper<...>(..., fun)`, `Select(...)`.

`src/include/duckdb/common/vector_operations/ternary_executor.hpp`: `static void Execute(const Vector &a, const Vector &b, const Vector &c, Vector &result, FUN fun)`,
`ExecuteStandard`, `Select`. `src/include/duckdb/common/vector_operations/generic_executor.hpp`, `struct GenericExecutor`:
`ExecuteUnary`, `ExecuteBinary`, `ExecuteTernary`, `ExecuteQuaternary` over `PrimitiveType<T>`,
`StructTypeUnary/Binary/Ternary/Quaternary`, `GenericListType<CHILD_TYPE>`.
`ScalarFunction::UnaryFunction` / `BinaryFunction` / `TernaryFunction` (scalar_function.hpp) wrap these executors.

## 8.4 string_t

`src/include/duckdb/common/types/string_type.hpp`, `struct string_t`: `PREFIX_BYTES = 4`, `INLINE_BYTES = 12`,
`INLINE_LENGTH` (0 under `DUCKDB_DEBUG_NO_INLINE`), `IsInlined()` = size `<= INLINE_LENGTH`,
`const char *GetData() const`, `char *GetDataWriteable() const`, `void Finalize()`, `SetSizeAndFinalize(...)`.
`src/include/duckdb/common/vector/string_vector.hpp`, `struct StringVector`:
`DUCKDB_API static string_t AddString(Vector &vector, const char *data, idx_t len);` (and `string_t`, `const string &`
overloads), `AddStringOrBlob` (no UTF-8 requirement), `DUCKDB_API static string_t EmptyString(Vector &vector, idx_t len);`
(write via `GetDataWriteable()`, then `Finalize()`), `GetStringHeap`, `GetStringAllocator`. Non-inlined strings
returned from a kernel must live in the result vector's heap.

## 8.5 ExpressionState and local state

`src/include/duckdb/execution/expression_executor_state.hpp`: `struct ExpressionState` (`DUCKDB_API ClientContext &GetContext();`),
`struct ExecuteFunctionState : public ExpressionState` with `unique_ptr<FunctionLocalState> local_state;` and
`static optional_ptr<FunctionLocalState> GetFunctionState(ExpressionState &state)`.
`struct FunctionLocalState` (`function.hpp`) is a virtual base with `Cast<TARGET>()`.

## 8.6 Raising errors from kernels; TRY

- Throw a DuckDB exception (`InvalidInputException`, `ConversionException`, `OutOfRangeException`) from the kernel
  and mark the function `SetFallible()`; otherwise 4.4 turns it into an `InternalException`.
- TRY: `src/execution/expression_executor/execute_operator.cpp`, `OPERATOR_TRY` branch: runs the child once; on an
  execution error (`Exception::IsExecutionError`) it re-runs the child row by row (resetting dictionary states) and
  stores NULL for failing rows; other error types propagate. `src/planner/binder/expression/bind_operator_expression.cpp`:
  TRY rejects scalar subqueries and volatile children at bind time.
- Casts: `CastParameters` (`default_casts.hpp`) carries `bool strict` and `string *error_message`;
  `HandleCastError::AssignError` throws when `error_message` is null, else records the message (TRY_CAST).

---

# 9. How this repository uses these APIs

Repository files read: `src/spark_semantics.cpp`, `src/spark_functions.cpp`, `src/spark_aggregates.cpp`,
`src/spark_dialect_extension.cpp`, `src/spark_extras.cpp` (registration and cast parts), `src/spark_types.cpp`,
`src/include/spark_dialect.hpp`. Line numbers are approximate pointers at the time of reading.

## 9.1 Map: repo symbol -> DuckDB API

| Repo file / symbol | DuckDB API used | DuckDB reference |
|---|---|---|
| `spark_dialect_extension.cpp` `LoadInternal` | `ExtensionLoader::CreateSchema`, `UseDefaultSchema(SPARK_SCHEMA)`, `DialectExtension::Register`, `config.AddExtensionOption("spark_ansi_enabled", ...)`; entry `DUCKDB_CPP_EXTENSION_ENTRY` | 3.4, 6.4 |
| `spark_semantics.cpp` `RegisterSparkSemantics` / `SparkSemanticsPreBind` | `PlannerExtension::pre_bind_function`, `PlannerExtension::Register`; rewrites the parsed `SQLStatement` in place (GROUP BY / ORDER BY ordinals, aliases, CTE policy, CHAR, view aliases) | 6.1, `planner.cpp` `RunPreBindExtensions` |
| `spark_functions.cpp` `RegisterSparkFunctions` (end) | `PlannerExtension::post_bind_function = SparkPostBind`; `OptimizerExtension::pre_optimize_function = SparkPreOptimize` | 6.1, 6.2 |
| `spark_functions.cpp` `SparkPostBind` | post-bind plan checks that throw (orderability, typed literals, interval range casts) | `planner.cpp` `RunPostBindExtensions` |
| `spark_functions.cpp` `SparkPreOptimize` | pre-optimize plan rewrites and checks (store assignment, interval alias casts, scalar subquery errors, ...); also runs outside the Spark dialect for interval aliases | `optimizer.cpp` `Optimizer::Optimize` |
| `spark_functions.cpp` `class SparkErrorClassState final : public ClientContextState` | `CanRequestRebind()` returns the atomic `strict`; `OnPlanningError` for SELECT statements with an unclassified BINDER error replaces the statement node with `SELECT spark.__spark_bind_error('[DATATYPE_MISMATCH] ...')` and returns `ATTEMPT_TO_REBIND` | 6.3, `client_context.cpp` `CreatePreparedStatement` |
| `spark_functions.cpp` `SparkTrackErrorClasses` (called from `spark_grammar.cpp` ~4078) | `context.registered_state->GetOrCreate<SparkErrorClassState>("spark_error_classes")` | `RegisteredStateManager::GetOrCreate` |
| `spark_functions.cpp` `BindSparkBindError` | `bind_expression` callback that evaluates its constant with `ExpressionExecutor::EvaluateScalar` and throws `BinderException` | 4.3 |
| `spark_functions.cpp` `Dispatcher` / `ClassifiedBind` | `ScalarFunction(Identifier(name), {}, ANY, NotExecutable, ..., LogicalType::ANY)` + `SetNullHandling(SPECIAL_HANDLING)` + `SetBindExpressionCallback`; `ErrorData(ex)`, `error.Type()`, `error.RawMessage()` string matching to rethrow as `[DATATYPE_MISMATCH]` | 4.2, 4.3, 2.6 |
| `include/spark_dialect.hpp` `RegisterFallible` | `function.SetFallible(); loader.RegisterFunction(...)` (12 uses in spark_functions.cpp, 35 in spark_extras.cpp, 7 in spark_datetime.cpp, 1 in spark_library.cpp) | 4.4 |
| `spark_functions.cpp` `BindSparkKernelImpl` | `FunctionBinder(context).BindScalarFunction(function, args)` (no binder), `SetQualifiedName(system.spark.spark_kernel)`, `SetSerializeCallback/SetDeserializeCallback`, `BindInfoMutable() = SparkKernelData(key)`; kernel key from `GetFunctionCallback().target<raw_fn_t>()` | 2.4, 4.7, 4.8 |
| `spark_functions.cpp` `SparkKernelCatalogEntry` / `DeserializeSparkKernel` | catalog entry `spark_kernel(ANY...)` so `FunctionSerializer` can find it; deserialize restores `SetFunctionCallback`, `SetNullHandling`, `SetErrorMode` from a process-local registry | 4.7 |
| `spark_functions.cpp` `AnsiIntegralStatistics<OP>` (registered with `fn.SetStatisticsCallback(...)` next to `fn.SetFallible()`) | `FunctionStatisticsInput` (`child_stats`, `expr`), `NumericStats::CreateEmpty/SetMin/SetMax`; when the result range fits, swaps `expr.FunctionMutable().SetFunctionCallback(wrap)`, `SetErrorMode(FunctionErrors::CANNOT_ERROR)`, `BindInfoMutable()` | 4.6, 4.1 (`GetDefinition` comment) |
| `spark_functions.cpp` `IntegralBinaryFunction`, `CheckedBinaryKernel`, `IntDivKernel`, ... | `BinaryExecutor::Execute<T,T,T>(..., args.size(), lambda -> optional<T>)` for NULL-on-overflow | 8.3 |
| `spark_functions.cpp` `InvalidByFilterType` / `BindByFilter` / `RejectByFilterCast` | `LogicalType(INTEGER).WithAlias("__spark_invalid_by_filter")`; `loader.RegisterCastFunction(InvalidByFilterType(), BOOLEAN, RejectByFilterCast)` - relies on the aggregate binder casting FILTER to BOOLEAN | 3.1, 5.3 (`bind_aggregate_expression.cpp` FILTER cast) |
| `spark_functions.cpp` `IsNtzType`, many `HasAlias()` checks | alias tests on `TIMESTAMP` alias `spark_timestamp_ntz` and INTERVAL aliases | 3.1 |
| `spark_functions.cpp` `RegisterSparkFunctions` interval casts | `loader.RegisterCastFunction(SparkIntervalType(s,e), VARCHAR, BoundCastInfo(IntervalRangeToVarcharCast, make_uniq<IntervalRangeCastData>(...)))` | 3.5 |
| `spark_functions.cpp` `KernelRegistrySize` (function `spark_kernel_registry_size`) | `SetStability(FunctionStability::VOLATILE)` | 4.5 |
| `spark_extras.cpp` `RegisterSparkCasts` | `loader.RegisterType` for interval aliases, `spark_timestamp_ntz`, `spark_char_N` / `spark_varchar_N` (N <= 255), `spark_char` / `spark_varchar` with modifier binds; `RegisterCastFunction` with `DefaultCasts::ReinterpretCast` and costs 1 / 1000 / -1 (`SparkRejectedAliasCast`); a bind lambda delegating NTZ -> JSON to `input.GetCastFunction(TIMESTAMP, target)` | 3.4, 3.5, 2.5 |
| `spark_extras.cpp` `SparkCharType` / `SparkVarcharType` | `LogicalType(VARCHAR, make_uniq<LogicalTypeInfo>(GENERIC_TYPE_INFO, "spark_char_<n>"))` | 3.1 |
| `spark_extras.cpp` `BindSparkChar` / `BindSparkVarchar` | type-modifier bind (`BindLogicalTypeInput`); for n > 255 registers casts at bind time via `CastFunctionSet::Get(*input.context).RegisterCastFunction` guarded by a function-local static mutex | 3.4, 3.5 |
| `spark_extras.cpp` `RegisterSparkExtras` | `zone_id.SetBindCallback(ZoneIdBind); zone_id.SetBindExpressionCallback(BindZoneId);` `encrypt.SetVolatile();` | 4.3, 4.5 |
| `spark_types.cpp` `RegisterSparkTypeRules` | nine `loader.RegisterCombineTypesRule(CombineTypesRule {Matches..., Combine...})`; dialect checked inside the combine functions via `resolver.context`; `CastFunctionSet::Get(...).ImplicitCastCost(...)` | 3.2, 2.5 |
| `spark_aggregates.cpp` state structs (`IntegerSumState`, ... with `using STATE_TYPE = StructStateType<...>`) | automatic `SetStructStateExport` through `UnaryAggregate`/`BinaryAggregate` (`WireStructStateType`) | 5.4 |
| `spark_aggregates.cpp` builders | `AggregateFunction::UnaryAggregate/BinaryAggregate`, `SetOrderDependent(NOT_ORDER_DEPENDENT)`, `SetFallible()` (ANSI overflow), `SetBindCallback(...)`, `SetNullHandling(SPECIAL_HANDLING)` on `all_not_null` | 5.1, 5.3 |
| `spark_aggregates.cpp` `RegisterInMain` | `loader.UseDefaultSchema(DEFAULT_SCHEMA); RegisterFunction(set); UseDefaultSchema(SPARK_SCHEMA)` so `BindExportedAggregate` (system.main lookup) can re-bind `spark_sum`/`spark_avg` states | 5.4, 3.4 |
| `spark_aggregates.cpp` `StringAsDouble` | `BoundCastExpression::AddCastToType(..., try_cast)` and `FunctionBinder(context).BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("cast_value"), args)` | 2.4 |
| `spark_aggregates.cpp` `all_not_null` | `UnifiedVectorFormat`, `ToUnifiedFormat`, `FlatVector::SetNull`, `SetVectorType(CONSTANT_VECTOR)` when `args.AllConstant()` | 8.2 |

## 9.2 Notes / risks a reviewer should keep in mind (observations, each with evidence)

1. Pre-optimize checks depend on the optimizer running. `SparkPreOptimize` raises Spark errors (e.g. store
   assignment, interval range casts); `Optimizer::Optimize` returns before any extension when `enable_optimizer` is
   false, and `RunOptimizer(OptimizerType::EXTENSION, ...)` is skipped when that optimizer type is disabled
   (`src/optimizer/optimizer.cpp`).
2. The error-class rebind only fires when `CanRequestRebind()` is true at prepare time (`ClientContext::CreatePreparedStatement`)
   and only for `StatementType::SELECT_STATEMENT` (`SparkErrorClassState::OnPlanningError`). `ClientContext::PrepareInternal`
   wraps API-prepared statements in a `PrepareStatement`, so those errors are not reclassified. `CanRequestRebind`
   reads an atomic set by the last parse in `SparkTrackErrorClasses`.
3. `SparkErrorClassState::pending_message` is declared but no other reference was found in `src/*.cpp`.
4. `ClassifiedBind` and `IsUnclassifiedTypeError` match DuckDB message text ("No function matches", "Could not choose
   a best candidate", "Cannot combine types", "Unimplemented type for cast", ...). At v2.0.1 these strings exist in
   `binder_exception.cpp` (`NoMatchingFunction`), `function_binder.cpp` (`MultipleCandidateException`),
   `src/common/types.cpp` ("Cannot combine types %s and %s - an explicit cast is required", thrown as
   `NotImplementedException`) and `src/common/operator/cast_operators.cpp` ("Unimplemented type for cast"). Message
   text is not an API; re-check on upgrade.
5. `AnsiIntegralStatistics` changes the kernel and error mode from a statistics callback. It only runs when
   statistics propagation runs and `PropagateConstantInputs` did not already answer (`propagate_function.cpp`); with
   the optimizer off, the ANSI-checked kernel stays in place. `SetErrorMode(CANNOT_ERROR)` after the swap means
   `BaseScalarFunction::Execute` will turn any execution error of the wrap kernel into an `InternalException`.
6. Kernel identity: `ScalarFunctionCallbacks::operator==` ignores `function`, so the repo's `SparkKernelData` key in
   bind data is what keeps different kernels from comparing equal (`BoundFunctionExpression::Equals`). Kernels bound
   with `BindSparkKernelImpl` carry a process-local registry key; `DeserializeSparkKernel` throws
   `SerializationException` in another process (relevant when `DebugVerifySerializerSetting` or plan serialization
   is used).
7. Casts registered at query bind time (`BindSparkChar` / `BindSparkVarchar` for n > 255) mutate the global
   `CastFunctionSet`, which has no internal lock (`cast_function_set.hpp`), while other connections may be in
   `GetCastFunction` / `ImplicitCastCost`. The repo's static mutex only serializes the registering threads.
8. Hash buckets: `LogicalType::Hash()` is id-only, and the repo registers 512+ aliased VARCHAR types plus their casts,
   so `MapCastInfo::GetEntry` lookups for VARCHAR sources/targets compare many same-hash keys (`type_map_t`).
9. Aliased casts are always fallible: `BoundCastExpression::CastCanThrow` returns true for any aliased source or
   target, so every cast to/from `spark_char_N`, interval aliases or `spark_timestamp_ntz` (including the
   `ReinterpretCast` ones) blocks filter reordering / pushdown as in 7.3.
10. Combine-rule order: extension rules are inserted ahead of the built-in alias rule; `MatchesDecimals` matches any
    two DECIMALs (aliased or not) and `CombineDecimals` returns a plain `LogicalType::DECIMAL(...)`
    (`spark_types.cpp`), and a matching rule decides the result (`CastFunctionSet::TryCombineTypes`).
11. Aggregate state re-binding goes through `system.main` (`BindExportedAggregate`). `RegisterSparkAggregates`
    calls `RegisterInMain` for `spark_sum`, `spark_try_sum`, `spark_avg`, `spark_try_avg`, `spark_mean`; the structs
    with `STATE_TYPE` read (`IntegerSumState`, `TrySumState`, `DoubleSumState`, `DoubleAvgState`, `DecimalSumState`,
    `DecimalExactSumState`, `DecimalExactAvgState`, `DecimalAvgState`, `IntervalSumState`) appear to serve those
    families. A new aggregate given a `STATE_TYPE` becomes eligible for optimizer state export
    (`partial_aggregate_pushdown.cpp`, `aggregate_reuse.cpp` check `HasGetStateTypeCallback()`) and must also be
    findable by name in `main`.
12. `RejectByFilterCast` depends on `bind_aggregate_expression.cpp` casting FILTER to BOOLEAN with
    `BoundCastExpression::AddCastToType` after children bind (read at v2.0.1); a change to that order changes which
    error appears.
13. The pre-bind hook mutates the statement. `Planner::PrepareSQLStatement` keeps an unmodified copy for rebinds and
    `CreatePreparedStatement` binds `statement->Copy()` first when a rebind is possible, so a second pre-bind sees the
    original text; without a rebind-capable state the passed statement itself is modified.

---

# 10. Pitfalls for extension authors at v2.0.1

1. **Not marking a throwing function fallible becomes an InternalException.** `BaseScalarFunction::Execute`
   (`scalar_function.hpp`) + `ThrowNonFallibleFunctionError` (`src/function/scalar_function.cpp`). The default is
   `FunctionErrors::CANNOT_ERROR` (`FunctionProperties`).
2. **Even constant folding surfaces it.** `ExpressionExecutor::TryEvaluateScalar` rethrows `InternalException`
   (`expression_executor.cpp`), and both `ConstantFoldingRule::Apply` and bind-time `FoldConstantArgument` use it.
3. **Only four exception types count as "execution errors".** `Exception::IsExecutionError`: `INVALID_INPUT`,
   `OUT_OF_RANGE`, `CONVERSION`, `PARAMETER_NOT_ALLOWED`. TRY does not catch others (e.g. a `BinderException` or
   `DIVIDE_BY_ZERO` type) (`execute_operator.cpp` OPERATOR_TRY).
4. **DEFAULT_NULL_HANDLING skips your bind on NULL constants.** `FunctionBinder::BindScalarFunction(const ScalarFunctionCatalogEntry &, ...)`
   replaces the call with a NULL constant before `bind`/`bind_expression` run; validation in bind is skipped for
   `f(NULL)`. Use `SPECIAL_HANDLING` if bind must always run.
5. **Scalar `bind` sees cast arguments, aggregate `bind` does not.** `ResolveScalarFunctionTypes` casts before `bind`;
   aggregate `ResolveFunction` calls `bind` before `CastToFunctionArguments` (`function_binder.cpp`). Changing
   argument types inside a scalar `bind` triggers `VerifyBindArgumentTypes`; use `resolve_types`.
6. **Aliases do not pass through concrete parameters.** `RequiresCast` uses alias-sensitive `==`, so an aliased
   argument to a `VARCHAR` parameter gets a cast; use `ANY` to see the alias (`function_binder.cpp`,
   `LogicalTypeInfo::Equals`).
7. **No implicit cast across aliases unless you register one with a cost.** `CastRules::ImplicitCast` returns `-1` on
   alias mismatch; `RegisterCastFunction(..., implicit_cast_cost = -1)` is explicit-only (`cast_rules.cpp`,
   `CastFunctionSet::ImplicitCastCost`).
8. **Registered cast lookup falls back to ANY, not to the un-aliased type.** `RelaxedTypeMatch` `default:` uses
   `LogicalType::ANY` (`cast_function_set.cpp`). A cast keyed on `ANY` therefore also catches aliased types.
9. **Combine rules are first-match-wins and run before the alias rule.** `RegisterCombineTypesRule` prepends; a rule
   whose `matches` is true decides even when its function returns false (`CastFunctionSet::TryCombineTypes`). The
   `matches` signature has no context, so dialect gating must happen in the combine function and must reproduce the
   default result otherwise.
10. **Any cast involving an aliased type is fallible.** `BoundCastExpression::CastCanThrow`; this pins filters
    (7.3) and disables dictionary execution for those casts.
11. **`LogicalType::Hash()` ignores everything but the id.** Many aliases of one id collide in `type_map_t`
    (`types.cpp`, `type_map.hpp`).
12. **`CastFunctionSet` is not thread-safe for registration.** No lock in the class; register at load time
    (`cast_function_set.hpp`, `CastFunctionSet::RegisterCastFunction`).
13. **Statistics callbacks are not always called.** `PropagateConstantInputs` short-circuits when every input is
    constant or has `min == max`; nothing runs with the optimizer disabled or when `CTEContainsDML`
    (`propagate_function.cpp`, `optimizer.cpp`).
14. **Statistics returned must use the expression's exact type.** `CompressedMaterialization::GetCompressExpression`
    compares `type != stats.GetType()` (alias-sensitive) and bails; registered casts get no generic statistics
    (`CastFunctionSet::GetCastFunction`).
15. **CSE can merge functions that differ only by kernel.** `ScalarFunctionCallbacks::operator==` does not compare
    `function`; put a distinguishing key in bind data with a correct `FunctionData::Equals`
    (`scalar_function.cpp`, `bound_function_expression.cpp`).
16. **`bind_expression` replaces the call wholesale.** It runs after the `BoundFunctionExpression` is built
    (`FunctionBinder::BindScalarFunction(shared_ptr<const ScalarFunction>, ...)`); the replacement keeps none of the
    function's properties, so its own sub-expressions must carry correct fallibility/stability.
17. **`BindScalarFunctionInput::GetBinder()` throws without a binder.** `FunctionBinder(ClientContext &)` has
    `binder == nullptr` (`scalar_function.hpp`).
18. **`CONSISTENT_WITHIN_QUERY` forces rebinds.** `FunctionBinder::BindScalarFunction` and `FoldConstantArgument`
    call `SetAlwaysRequireRebind()` (`function_binder.cpp`); use it for functions whose result depends on settings.
19. **Pre-bind sees only the top-level statement of each `Planner`.** `RunPreBindExtensions` in `Planner::CreatePlan`;
    views referenced later are bound by nested binders without the hook (`planner.cpp`).
20. **OnPlanningError needs CanRequestRebind.** Otherwise it is never called (`ClientContext::CreatePreparedStatement`).
    API `Prepare` passes a `PrepareStatement` (`ClientContext::PrepareInternal`).
21. **Optimizer extensions are skipped when the optimizer is off.** `Optimizer::Optimize` returns before them when
    `EnableOptimizerSetting` is false; `OptimizerType::EXTENSION` can be disabled (`optimizer.cpp`). Do not put
    semantic checks only in an optimizer extension.
22. **Exported aggregate states are re-bound from `system.main`.** `BindExportedAggregate` (`aggregate_export.cpp`).
    Giving a state a `STATE_TYPE` opts it into optimizer state export (`partial_aggregate_pushdown.cpp`,
    `aggregate_reuse.cpp`).
23. **EXPORT_STATE requires combine + get_state_type, and both-or-neither export/import callbacks.**
    `ExportAggregateFunction::Bind` (`aggregate_export.cpp`).
24. **ORDER BY on a `NOT_ORDER_DEPENDENT` aggregate is dropped; DISTINCT on a `NOT_DISTINCT_DEPENDENT` aggregate is
    dropped.** `OrderedAggregateOptimizer::Apply`, `DistinctAggregateOptimizer::Apply`. Only declare these when true.
25. **The lambda `UnaryExecutor::Execute` defaults to `CAN_THROW_RUNTIME_ERROR`.** Dictionary-only evaluation needs
    `errors == FunctionErrors::CANNOT_ERROR` passed explicitly (`unary_executor.hpp`, `ExecuteInternal`).
26. **Return `optional<T>` from executor lambdas to produce NULL.** `UnaryLambdaWrapper` / `BinaryLambdaWrapper<true>`
    set the row invalid (`unary_executor.hpp`, `binary_executor.hpp`).
27. **Constant-NULL fast path applies only to DEFAULT_NULL_HANDLING.** `ExpressionExecutor::Execute(const BoundFunctionExpression &, ...)`;
    per-row NULLs must still be handled by the kernel (verified only in `VERIFY_FUNCTIONS` mode).
28. **`init_local_state` errors are deferred only inside TRY.** `ExpressionExecutor::InitializeState`
    (`execute_function.cpp`).
29. **`LEGACY_AGGREGATE_STATE` types deserialize as BLOB.** `LogicalType::Deserialize` (`types.cpp`).
30. **Type aliases are stored as plain strings.** `LogicalTypeInfo::Serialize` writes property 101 `"alias"`;
    deserialization does no catalog lookup, so stored columns keep the alias even if the extension is not loaded
    (`serialize_types.cpp`, `types.cpp`).
31. **`ExtensionLoader::UseDefaultSchema` cannot jump between two non-default schemas.** It throws
    `InvalidInputException` (`extension_loader.cpp`); switch through `DEFAULT_SCHEMA`.

---

# 11. Brief items not found at v2.0.1

| Named in the brief | At v2.0.1 | Evidence |
|---|---|---|
| `LogicalType::SetAlias` | `LogicalType WithAlias(string alias) const` (immutable copy) | `src/include/duckdb/common/types.hpp` |
| `ExtraTypeInfo` | `struct LogicalTypeInfo` (+ `ExtensionTypeInfo` for extension modifiers) | `types.hpp`, `src/common/logical_type_info.cpp` |
| `ExtensionUtil` | `class ExtensionLoader` (`RegisterType`, `RegisterCastFunction`, `RegisterCombineTypesRule`, `RegisterFunction`) | `src/include/duckdb/main/extension/extension_loader.hpp` |
| aggregate `simple_update` | `update` + `cluster_update` | `src/include/duckdb/function/aggregate_function.hpp` |
| `export_state` callback / `AggregateStateType` class | `get_state_type` (`SetStructStateExport`), `export_aggregate_state` / `import_aggregate_state` (`SetStateExportCallbacks`), `ExportAggregateFunction` helper; state type = `WithAlias("AGGREGATE_STATE")` | `aggregate_function.hpp`, `src/function/scalar/system/aggregate_export.cpp` |
| DBConfig planner/optimizer extension vectors | `DBConfig::GetCallbackManager()` + `PlannerExtension::Register` / `OptimizerExtension::Register` | `src/include/duckdb/main/config.hpp`, `src/main/extension_callback_manager.cpp` |
| `BoundCastExpression` as an expression class | helper `struct BoundCastExpression` over the `__cast` `BoundFunctionExpression` | `src/include/duckdb/planner/expression/bound_cast_expression.hpp`, `src/function/scalar/operator/cast.cpp` |
| Compressed materialization as a top-level pass | runs inside `StatisticsPropagator::PropagateStatistics` | `src/optimizer/statistics_propagator.cpp` |
