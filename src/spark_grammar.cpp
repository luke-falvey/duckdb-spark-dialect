//===----------------------------------------------------------------------===//
// Spark expression grammar on top of DuckDB's PEG grammar.
//
// DuckDB's Expression rule is replaced by Spark's precedence ladder (from Spark 3.5's
// SqlBaseParser.g4):
//
//   expression  : lambda | booleanExpression
//   boolean     : NOT boolean | valueExpression predicate? | boolean AND boolean | boolean OR boolean
//   predicate   : [NOT] BETWEEN | [NOT] IN | [NOT] RLIKE | [NOT] LIKE/ILIKE [ANY|ALL] | IS ...
//   value       : unary (- + ~) > * / % DIV > + - || > & > ^ > | > comparisons
//   primary     : atom ( [index] | .field | ::type )*
//
// Atoms reuse DuckDB's SingleExpression (literals, function calls, CASE, CAST, subqueries, ...).
// Operators become calls into the `spark` function schema so they get Spark semantics
// (integer overflow wraps, division by zero is NULL, 0-based array subscripts, ...).
//===----------------------------------------------------------------------===//

#include "spark_dialect.hpp"
#include "spark_catalog.hpp"
#include "spark_hive.hpp"
#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/parser/parsed_data/comment_on_column_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "spark_function_names.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include <algorithm>

#if defined(__linux__) || defined(__APPLE__)
#include <deque>
#include <pthread.h>
#if defined(__linux__)
#include <alloca.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <cstdio>
#endif
#endif

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/expression/list.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/parser/peg/parsed_grammar.hpp"
#include "duckdb/parser/peg/ast/partition_sorted_options.hpp"
#include "duckdb/parser/peg/transformer/peg_transformer.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include <atomic>
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/showref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/statement/update_statement.hpp"
#include "duckdb/parser/statement/delete_statement.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/explain_statement.hpp"
#include "duckdb/parser/statement/prepare_statement.hpp"
#include "duckdb/parser/statement/multi_statement.hpp"
#include "duckdb/parser/statement/alter_statement.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"

#include <functional>
#include <exception>

namespace duckdb {

namespace {

idx_t ExpressionSubqueryPre(PEGTransformer &, ParseResult &);
void ApplyDeferredRoutine(ParsedExpression *expr);


using ExprPtr = unique_ptr<ParsedExpression>;
typedef ExprPtr (*expr_fn_t)(PEGTransformer &, ParseResult &);

//! The hooks below transform sub-expressions recursively (DuckDB's own transformer does not), and every level
//! of nesting passes through the whole precedence ladder (about 1 KB of stack per hook, ~17 hooks per level).
//! Deeply nested input must fail with an error instead of overflowing the stack, so the stack used by nested
//! hooks is bounded by a share of the thread's stack, leaving the rest for binding and execution.
idx_t ThreadStackSize() {
#if defined(__APPLE__)
	return pthread_get_stacksize_np(pthread_self());
#elif defined(__linux__) && defined(__GLIBC__)
	pthread_attr_t attr;
	if (pthread_getattr_np(pthread_self(), &attr) == 0) {
		size_t size = 0;
		pthread_attr_getstacksize(&attr, &size);
		pthread_attr_destroy(&attr);
		if (size > 0) {
			return size;
		}
	}
	return 2 * 1024 * 1024;
#else
	return 1024 * 1024;
#endif
}

//! Runs `fn` on a thread with a large stack and waits for it; exceptions are rethrown here. Returns false (without
//! running `fn`) on platforms where the stack size of a thread cannot be chosen.
bool RunOnLargeStack(const std::function<void()> &fn, idx_t stack_size = idx_t(64) * 1024 * 1024) {
#if defined(__linux__) || defined(__APPLE__)
	struct Job {
		const std::function<void()> *fn;
		std::exception_ptr error;
	} job {&fn, nullptr};
	pthread_attr_t attr;
	if (pthread_attr_init(&attr) != 0) {
		return false;
	}
	// the stack is mapped lazily: only what a statement really uses is committed
	if (pthread_attr_setstacksize(&attr, size_t(stack_size)) != 0) {
		pthread_attr_destroy(&attr);
		return false;
	}
	pthread_t thread;
	auto entry = [](void *arg) -> void * {
		auto &j = *static_cast<Job *>(arg);
		try {
			(*j.fn)();
		} catch (...) {
			j.error = std::current_exception();
		}
		return nullptr;
	};
	if (pthread_create(&thread, &attr, entry, &job) != 0) {
		pthread_attr_destroy(&attr);
		return false;
	}
	pthread_attr_destroy(&attr);
	pthread_join(thread, nullptr);
	if (job.error) {
		std::rethrow_exception(job.error);
	}
	return true;
#else
	return false;
#endif
}

const char *const NESTED_TOO_DEEPLY = "Expression is nested too deeply for the Spark dialect";

#if defined(__linux__)
//! Whether the calling thread is the process's main thread: the only thread whose stack the kernel grows on demand
//! (a pthread's stack is mapped whole when the thread is created)
bool IsMainThread() {
	return static_cast<pid_t>(syscall(SYS_gettid)) == getpid();
}

//! Bytes of address space the process may still map (RLIMIT_AS minus its current size), or -1 without a limit
int64_t AddressSpaceHeadroom() {
	struct rlimit limit;
	if (getrlimit(RLIMIT_AS, &limit) != 0 || limit.rlim_cur == RLIM_INFINITY) {
		return -1;
	}
	unsigned long long pages = 0;
	auto statm = fopen("/proc/self/statm", "r");
	if (!statm) {
		return 0;
	}
	auto read = fscanf(statm, "%llu", &pages);
	fclose(statm);
	if (read != 1) {
		return 0;
	}
	auto size = int64_t(pages) * int64_t(sysconf(_SC_PAGESIZE));
	return int64_t(limit.rlim_cur) > size ? int64_t(limit.rlim_cur) - size : 0;
}

//! The lowest address of the calling thread's stack (for the main thread, as far as RLIMIT_STACK lets it grow), 0
//! when it is not known
uintptr_t ThreadStackLow() {
	pthread_attr_t attr;
	if (pthread_getattr_np(pthread_self(), &attr) != 0) {
		return 0;
	}
	void *addr = nullptr;
	size_t size = 0;
	auto ok = pthread_attr_getstack(&attr, &addr, &size) == 0;
	pthread_attr_destroy(&attr);
	return ok ? reinterpret_cast<uintptr_t>(addr) : 0;
}

//! Touches `bytes` of stack below the caller's frame, so that the kernel maps them now. Returns the lowest address
//! touched: the stack down to it stays mapped for the life of the thread.
__attribute__((noinline)) uintptr_t CommitStack(idx_t bytes) {
	auto area = static_cast<volatile char *>(alloca(bytes));
	for (idx_t offset = bytes; offset > 4096; offset -= 4096) {
		area[offset - 1] = 0;
	}
	area[0] = 0;
	return reinterpret_cast<uintptr_t>(area);
}
#endif

struct HookDepthGuard {
	struct State {
		idx_t depth = 0;
		bool large_stack = false;
		uintptr_t base = 0;
		idx_t budget = 0;
		//! the main thread (Linux): its stack is grown on demand, so the hooks only use stack committed up front
		bool main_thread = false;
		bool committed = false;
		//! the lowest address of this thread's stack (0 when it is not known)
		uintptr_t stack_low = 0;
		//! the lowest address the hooks may use on the main thread (the end of the committed stack); without a
		//! committed stack, the outermost hook's frame, so that every nested statement goes to the helper thread
		uintptr_t floor = 0;
	};
	static State &Get() {
		static thread_local State state;
		return state;
	}
	//! Once per thread: the stack the nested hooks may use. Statements nested deeper than this run on the helper
	//! thread, whose whole stack is mapped when it is created: a process short of address space then gets a clean
	//! error from the thread creation. The main thread's stack is different: the kernel grows it on demand, and
	//! when the process has reached its address space limit (RLIMIT_AS) growing it fails with a SIGSEGV, not an
	//! error (mutate.py seed 1: after a statement that ran out of memory, coalesce(...) nested 100 levels deep
	//! crashed in FinalizeExpr). So the main thread commits its budget (Commit) and the guard never goes below it.
	static void Initialize(State &state) {
		// pthread_getattr_np reads /proc/self/maps for the main thread. 1 MB covers a few hundred levels.
		state.budget = MinValue<idx_t>(ThreadStackSize() / 3, 1024 * 1024);
#if defined(__linux__)
		state.main_thread = IsMainThread();
		if (state.main_thread) {
			state.stack_low = ThreadStackLow();
		}
#endif
	}
#if defined(__linux__)
	//! At the outermost hook on the main thread, until it succeeds: touch the stack below this frame, when it fits in
	//! the stack (RLIMIT_STACK) with a margin and the process has address space to spare. Otherwise nested statements
	//! go to the helper thread, and the next statement tries again. Besides the hooks' budget, the commit covers what
	//! runs on this thread after them and recurses as deep as the statement is nested: the extension's walks of the
	//! parsed statement (SparkNameText, LiftInnerWindows, ...) and DuckDB's binder (about 2 MB for 900 nested calls).
	static void Commit(State &state, uintptr_t here) {
		// frames between two hooks (DuckDB's transformer, a leaf rule's transform) stay above the floor too
		const idx_t slack = 64 * 1024;
		// the kernel's stack guard gap and whatever runs below the hooks (a signal handler, the error path)
		const idx_t margin = 256 * 1024;
		auto size = MaxValue<idx_t>(state.budget + slack, MinValue<idx_t>(ThreadStackSize() / 2, 4 * 1024 * 1024));
		state.floor = here;
		if (state.stack_low == 0 || here < state.stack_low + state.budget + slack + margin) {
			return;
		}
		// as much of `size` as fits
		size = MinValue<idx_t>(size, here - state.stack_low - margin);
		auto headroom = AddressSpaceHeadroom();
		if (headroom >= 0 && idx_t(headroom) < size + 16 * 1024 * 1024) {
			return;
		}
		CommitStack(size);
		// the hooks themselves stay within their budget below the frame that committed
		state.floor = here - state.budget;
		state.committed = true;
	}
#endif
	HookDepthGuard() {
		auto &state = Get();
		char marker;
		auto here = reinterpret_cast<uintptr_t>(&marker);
		if (state.depth == 0) {
			state.base = here;
			if (state.budget == 0) {
				Initialize(state);
			}
#if defined(__linux__)
			if (state.main_thread && !state.committed) {
				Commit(state, here);
			}
#endif
		}
		state.depth++;
		auto used = state.base > here ? state.base - here : here - state.base;
		if (used > state.budget || (state.floor && here < state.floor)) {
			state.depth--;
			throw ParserException(NESTED_TOO_DEEPLY);
		}
	}
	~HookDepthGuard() {
		Get().depth--;
	}
};

//! Runs `fn`, a step that recurses once per level of nesting, under HookDepthGuard. Nested in another guarded step,
//! it just runs (a step nested too deeply throws NESTED_TOO_DEEPLY up to the outermost one). The outermost step
//! runs right here; one nested too deeply for this thread's stack runs again on a thread with a large stack.
struct RoutineDeferral {
	idx_t depth = 0;
	//! per subquery depth, the message of its first unknown function (empty: none)
	vector<string> pending;
	//! and its position in the query
	vector<QueryLocation> locations;
};

RoutineDeferral &DeferredRoutines() {
	static thread_local RoutineDeferral state;
	return state;
}

template <class F>
void RunWithStackGuard(F &&fn) {
	auto &state = HookDepthGuard::Get();
	if (state.depth > 0 || state.large_stack) {
		HookDepthGuard guard;
		fn();
		return;
	}
	// (the subquery depth of RoutineDeferral: the first attempt can leave it raised, and the retry runs on another
	// thread, whose thread_local state is carried over and back)
	auto &deferral = DeferredRoutines();
	auto saved_depth = deferral.depth;
	try {
		HookDepthGuard guard;
		fn();
		return;
	} catch (ParserException &e) {
		if (string(e.what()).find(NESTED_TOO_DEEPLY) == string::npos) {
			throw;
		}
	}
	deferral.depth = saved_depth;
	deferral.pending.resize(saved_depth + 1);
	deferral.locations.resize(saved_depth + 1);
	auto *outer_deferral = &deferral;
	bool ran = RunOnLargeStack([&]() {
		auto &inner_deferral = DeferredRoutines();
		inner_deferral = *outer_deferral;
		auto &inner = HookDepthGuard::Get();
		inner.large_stack = true;
		// enough for several thousand levels of nesting (the default max_expression_depth is 1000); with a raised
		// limit, deeper nesting fails with NESTED_TOO_DEEPLY here (operator chains do not nest hooks)
		inner.budget = size_t(24) * 1024 * 1024;
		try {
			HookDepthGuard guard;
			fn();
		} catch (...) {
			inner.large_stack = false;
			*outer_deferral = inner_deferral;
			throw;
		}
		inner.large_stack = false;
		*outer_deferral = inner_deferral;
	});
	if (!ran) {
		throw ParserException(NESTED_TOO_DEEPLY);
	}
}

//! The transform of a rule on the Spark precedence ladder. max_expression_depth is enforced by the transformer while
//! the rules marked with SetExpressionDepth (see ApplyGrammarChanges) are on its stack
template <expr_fn_t FN>
arena_ptr<TransformResultValue> FinalizeExpr(PEGTransformer &t, ParseResult &pr) {
	arena_ptr<TransformResultValue> result;
	RunWithStackGuard([&]() { result = t.MakeResult<ExprPtr>(FN(t, pr)); });
	return result;
}

arena_ptr<TransformResultValue> FinalizeUsingClause(PEGTransformer &t, ParseResult &) {
	return t.MakeResult<PartitionSortedOptions>(PartitionSortedOptions());
}

arena_ptr<TransformProcess> UsingClauseProcess(PEGTransformer &t, ParseResult &pr) {
	return t.MakeProcess<FinalizeTransformProcess>(t, pr, FinalizeUsingClause);
}

template <expr_fn_t FN>
arena_ptr<TransformProcess> ExprProcess(PEGTransformer &t, ParseResult &pr) {
	return t.MakeProcess<FinalizeTransformProcess>(t, pr, FinalizeExpr<FN>);
}

//===----------------------------------------------------------------------===//
// Parse result helpers
//===----------------------------------------------------------------------===//
//! The alias of the end bound `0 FOLLOWING` that stands for CURRENT ROW (ROWS / RANGE n FOLLOWING, see
//! SingleFrameExtentPost): the generated column name spells it CURRENT ROW like Spark
static constexpr const char *SPARK_CURRENT_ROW_BOUND = "__spark_current_row";
//! The alias of a frame offset written negative: -1 PRECEDING is kept as 1 FOLLOWING (NormalizeFrame)
static constexpr const char *SPARK_NEGATED_BOUND = "__spark_negated_bound";
//! ... and one written with a minus operator: -(x) PRECEDING is kept as x FOLLOWING
static constexpr const char *SPARK_MINUS_BOUND = "__spark_minus_bound";
//! spark_strict: the alias of a window whose frame is DuckDB's default one written out, until its call is built
static constexpr const char *SPARK_WRITTEN_FRAME = "__spark_written_frame";

ParseResult &Unwrap(ParseResult &pr) {
	if (pr.type == ParseResultType::CHOICE) {
		return Unwrap(pr.Cast<ChoiceParseResult>().GetResult());
	}
	return pr;
}

ListParseResult &AsList(ParseResult &pr) {
	return Unwrap(pr).Cast<ListParseResult>();
}

//! The matched alternative of a rule whose body is a choice (A <- B / C)
ParseResult &Alt(ParseResult &pr) {
	return Unwrap(Unwrap(pr).Cast<ListParseResult>().GetChild(0));
}

//! Text of a literal token (keyword / operator), looking through choices and single-element lists.
string Literal(ParseResult &pr_p) {
	auto &pr = Unwrap(pr_p);
	switch (pr.type) {
	case ParseResultType::KEYWORD:
		return pr.Cast<KeywordParseResult>().keyword;
	case ParseResultType::OPERATOR:
		return pr.Cast<OperatorParseResult>().operator_token;
	case ParseResultType::TOKEN:
		return pr.Cast<TokenParseResult>().text;
	case ParseResultType::LIST: {
		auto &list = pr.Cast<ListParseResult>();
		string result;
		for (auto &child : list.GetChildren()) {
			if (!result.empty()) {
				result += " ";
			}
			result += Literal(child.get());
		}
		return result;
	}
	default:
		throw InternalException("spark dialect: expected a literal token, got %s", pr.ToString());
	}
}

bool HasOptional(ParseResult &pr) {
	return pr.Cast<OptionalParseResult>().HasResult();
}

ParseResult &OptionalValue(ParseResult &pr) {
	return pr.Cast<OptionalParseResult>().GetResult();
}

ExprPtr Expr(PEGTransformer &t, ParseResult &pr) {
	return t.Transform<ExprPtr>(pr);
}

//===----------------------------------------------------------------------===//
// SET / RESET of Spark settings. The tokenizer hands over `SET '<key>' [= '<value>']`, `RESET '<key>'` (the value
// is the rest of the statement as typed, in one string token) and SET TIME ZONE LOCAL; the state lives in the
// connection (spark_conf.cpp), a setting backed by a DuckDB setting also sets that one
//===----------------------------------------------------------------------===//
ExprPtr ConfCall(const string &name, vector<ExprPtr> args) {
	return make_uniq<FunctionExpression>(QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA),
	                                                   Identifier(name)),
	                                     std::move(args));
}

ExprPtr ConfString(const string &value) {
	return ConstantExpression::String(value);
}

ExprPtr Aliased(ExprPtr expr, const string &alias) {
	expr->SetAlias(Identifier(alias));
	return expr;
}

unique_ptr<SelectStatement> ConfSelect(unique_ptr<SelectNode> node) {
	auto statement = make_uniq<SelectStatement>();
	statement->node = std::move(node);
	return statement;
}

unique_ptr<SelectNode> ConfListSelect() {
	// SELECT unnest(spark_conf_list(), recursive := true)
	vector<ExprPtr> list_args;
	auto recursive = ConstantExpression::Boolean(true);
	recursive->SetAlias(Identifier("recursive"));
	vector<ExprPtr> args;
	args.push_back(ConfCall("spark_conf_list", std::move(list_args)));
	args.push_back(std::move(recursive));
	auto node = make_uniq<SelectNode>();
	node->from_table = make_uniq<EmptyTableRef>();
	node->select_list.push_back(make_uniq<FunctionExpression>(Identifier("unnest"), std::move(args)));
	return node;
}

unique_ptr<SQLStatement> ConfSelectStatement(unique_ptr<SelectNode> node) {
	return ConfSelect(std::move(node));
}

unique_ptr<SQLStatement> ConfSelectStatement(vector<ExprPtr> columns, unique_ptr<SelectNode> from = nullptr) {
	auto node = make_uniq<SelectNode>();
	node->select_list = std::move(columns);
	node->from_table = from ? unique_ptr<TableRef>(make_uniq<SubqueryRef>(ConfSelect(std::move(from))))
	                        : make_uniq<EmptyTableRef>();
	return ConfSelectStatement(std::move(node));
}

unique_ptr<SQLStatement> ConfStatements(vector<unique_ptr<SQLStatement>> statements) {
	if (statements.size() == 1) {
		return std::move(statements[0]);
	}
	auto multi = make_uniq<MultiStatement>();
	multi->statements = std::move(statements);
	return std::move(multi);
}

unique_ptr<SQLStatement> BuildSetConf(const string &key_p, bool has_value, const string &value_p, ClientContext *context) {
	// SET ${k} = v: Spark substitutes the statement's text before parsing it, the key included
	auto key = context ? SparkSubstitutedConfKey(*context, key_p) : key_p;
	if (!has_value && (key.empty() || key == "-v")) {
		// SET: the settings changed in this session; SET -v: the same with an empty meaning column
		vector<ExprPtr> columns;
		if (key.empty()) {
			columns.push_back(make_uniq<StarExpression>());
		} else {
			columns.push_back(make_uniq<ColumnRefExpression>("key"));
			columns.push_back(make_uniq<ColumnRefExpression>("value"));
			columns.push_back(Aliased(ConfString(""), "meaning"));
		}
		return ConfSelectStatement(std::move(columns), ConfListSelect());
	}
	if (!has_value) {
		vector<ExprPtr> columns;
		columns.push_back(Aliased(ConfString(key), "key"));
		vector<ExprPtr> args;
		args.push_back(ConfString(key));
		columns.push_back(Aliased(ConfCall("spark_conf_get", std::move(args)), "value"));
		return ConfSelectStatement(std::move(columns));
	}
	auto value = value_p;
	// the settings that also set a DuckDB setting need the substituted value now; the others when the statement runs
	bool substitute_now = context && value.find("${") != string::npos &&
	                      (key == "spark.sql.session.timeZone" || key == "spark.sql.ansi.enabled");
	if (substitute_now) {
		value = SparkSubstituteVariables(*context, value);
	}
	try {
		if (value.find("${") == string::npos) {
			SparkConfCheck(key, value, context);
		} else {
			SparkConfCheckStatic(key, context);
		}
	} catch (InvalidInputException &e) {
		ErrorData error(e);
		throw ParserException("%s", error.RawMessage());
	}
	if (key == "spark.sql.session.timeZone" && context && value.find("${") == string::npos) {
		// a zone id in another case than the region's (est, asia/kolkata): Spark's ZoneId.of rejects it, in both
		// dialects (the lenient one still accepts such ids in DuckDB's SET TimeZone and the zone functions)
		auto zone = value;
		StringUtil::Trim(zone);
		if (SparkNormalizeTimeZone(zone).empty() && SparkZoneIdCaseMismatch(zone)) {
			throw ParserException("'%s' in spark.sql.session.timeZone is invalid. Cannot resolve the given timezone "
			                      "with ZoneId.of(_, ZoneId.SHORT_IDS)",
			                      zone);
		}
	}
	vector<unique_ptr<SQLStatement>> statements;
	if (key == "spark.sql.session.timeZone") {
		auto normalized = SparkNormalizeTimeZone(value);
		auto trimmed = value;
		StringUtil::Trim(trimmed);
		statements.push_back(make_uniq<SetVariableStatement>(Identifier("TimeZone"),
		                                                     ConfString(normalized.empty() ? trimmed : normalized),
		                                                     SetScope::AUTOMATIC));
	} else if (key == "spark.sql.ansi.enabled") {
		auto lowered = StringUtil::Lower(StringUtil::Replace(StringUtil::Replace(value, " ", ""), "'", ""));
		if (lowered != "true" && lowered != "false") {
			throw ParserException("spark.sql.ansi.enabled should be boolean, but was %s", value);
		}
		statements.push_back(make_uniq<SetVariableStatement>(
		    Identifier("spark_ansi_enabled"), ConstantExpression::Boolean(lowered == "true"), SetScope::AUTOMATIC));
	}
	vector<ExprPtr> columns;
	columns.push_back(Aliased(ConfString(key), "key"));
	vector<ExprPtr> args;
	args.push_back(ConfString(key));
	args.push_back(ConfString(value));
	columns.push_back(Aliased(ConfCall("spark_conf_set", std::move(args)), "value"));
	statements.push_back(ConfSelectStatement(std::move(columns)));
	return ConfStatements(std::move(statements));
}

unique_ptr<SQLStatement> BuildResetConf(const string &key_p, ClientContext *context) {
	auto key = context ? SparkSubstitutedConfKey(*context, key_p, true) : key_p;
	// RESET restores every setting (a Spark setting backed by a DuckDB setting resets that too); RESET <key> one
	try {
		SparkConfCheckStatic(key, context);
	} catch (InvalidInputException &e) {
		ErrorData error(e);
		throw ParserException("%s", error.RawMessage());
	}
	vector<unique_ptr<SQLStatement>> statements;
	if (key.empty() || key == "spark.sql.ansi.enabled") {
		statements.push_back(make_uniq<ResetVariableStatement>(Identifier("spark_ansi_enabled"), SetScope::AUTOMATIC));
	}
	if (key.empty() || key == "spark.sql.session.timeZone") {
		statements.push_back(make_uniq<ResetVariableStatement>(Identifier("TimeZone"), SetScope::AUTOMATIC));
	}
	vector<ExprPtr> args;
	args.push_back(ConfString(key));
	// Spark's RESET returns no rows: the function runs in the subquery and its (empty) result is filtered out
	auto from = make_uniq<SelectNode>();
	from->from_table = make_uniq<EmptyTableRef>();
	from->select_list.push_back(Aliased(ConfCall("spark_conf_reset", std::move(args)), "reset"));
	auto node = make_uniq<SelectNode>();
	node->select_list.push_back(make_uniq<ColumnRefExpression>("reset"));
	node->from_table = make_uniq<SubqueryRef>(ConfSelect(std::move(from)));
	node->where_clause = make_uniq<ComparisonExpression>(ExpressionType::COMPARE_NOTEQUAL,
	                                                     make_uniq<ColumnRefExpression>("reset"), ConfString(""));
	statements.push_back(ConfSelectStatement(std::move(node)));
	return ConfStatements(std::move(statements));
}

const string &ConfText(ParseResult &pr) {
	return Unwrap(pr).Cast<StringLiteralParseResult>().result;
}

arena_ptr<TransformResultValue> FinalizeSetConf(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	auto &key = ConfText(list.GetChild(1));
	auto &value_pr = list.GetChild(2);
	if (!HasOptional(value_pr)) {
		return t.MakeResult<unique_ptr<SQLStatement>>(BuildSetConf(key, false, string(), t.options.context.get()));
	}
	auto &value = ConfText(AsList(OptionalValue(value_pr)).GetChild(1));
	return t.MakeResult<unique_ptr<SQLStatement>>(BuildSetConf(key, true, value, t.options.context.get()));
}

arena_ptr<TransformResultValue> FinalizeResetConf(PEGTransformer &t, ParseResult &pr) {
	return t.MakeResult<unique_ptr<SQLStatement>>(BuildResetConf(ConfText(AsList(pr).GetChild(1)), t.options.context.get()));
}

arena_ptr<TransformResultValue> FinalizeSetTimeZoneLocal(PEGTransformer &t, ParseResult &) {
	// one query: the reset runs in the FROM subquery, before the time zone is read
	vector<unique_ptr<SQLStatement>> statements;
	statements.push_back(make_uniq<ResetVariableStatement>(Identifier("TimeZone"), SetScope::AUTOMATIC));
	vector<ExprPtr> reset_args;
	reset_args.push_back(ConfString("spark.sql.session.timeZone"));
	vector<ExprPtr> reset_columns;
	reset_columns.push_back(Aliased(ConfCall("spark_conf_reset", std::move(reset_args)), "reset"));
	auto from = make_uniq<SelectNode>();
	from->from_table = make_uniq<EmptyTableRef>();
	from->select_list = std::move(reset_columns);
	vector<ExprPtr> left_args;
	left_args.push_back(make_uniq<ColumnRefExpression>("reset"));
	left_args.push_back(ConstantExpression::Integer(0));
	// (read after the reset: spark_session_timezone() is folded when the query is planned)
	vector<ExprPtr> zone_args;
	zone_args.push_back(make_uniq<ColumnRefExpression>("reset"));
	vector<ExprPtr> concat_args;
	concat_args.push_back(ConfCall("spark_session_timezone_after", std::move(zone_args)));
	concat_args.push_back(make_uniq<FunctionExpression>(Identifier("left"), std::move(left_args)));
	vector<ExprPtr> columns;
	columns.push_back(Aliased(ConfString("spark.sql.session.timeZone"), "key"));
	columns.push_back(Aliased(make_uniq<FunctionExpression>(Identifier("||"), std::move(concat_args)), "value"));
	auto node = make_uniq<SelectNode>();
	node->select_list = std::move(columns);
	node->from_table = make_uniq<SubqueryRef>(ConfSelect(std::move(from)));
	statements.push_back(ConfSelectStatement(std::move(node)));
	return t.MakeResult<unique_ptr<SQLStatement>>(ConfStatements(std::move(statements)));
}

arena_ptr<TransformProcess> SetConfProcess(PEGTransformer &t, ParseResult &pr) {
	return t.MakeProcess<FinalizeTransformProcess>(t, pr, FinalizeSetConf);
}
arena_ptr<TransformProcess> ResetConfProcess(PEGTransformer &t, ParseResult &pr) {
	return t.MakeProcess<FinalizeTransformProcess>(t, pr, FinalizeResetConf);
}
arena_ptr<TransformProcess> SetTimeZoneLocalProcess(PEGTransformer &t, ParseResult &pr) {
	return t.MakeProcess<FinalizeTransformProcess>(t, pr, FinalizeSetTimeZoneLocal);
}

//! Elements of X* (an optional repeat) or X+ (a repeat)
vector<reference<ParseResult>> RepeatItems(ParseResult &pr) {
	vector<reference<ParseResult>> result;
	if (pr.type == ParseResultType::OPTIONAL) {
		auto &opt = pr.Cast<OptionalParseResult>();
		if (!opt.HasResult()) {
			return result;
		}
		return RepeatItems(opt.GetResult());
	}
	for (auto &item : pr.Cast<RepeatParseResult>().GetChildren()) {
		result.push_back(item.get());
	}
	return result;
}

//! Elements of a List(D) macro (D (',' D)* ','?) - returns the D parse results
vector<reference<ParseResult>> ListItems(ParseResult &pr_p) {
	vector<reference<ParseResult>> result;
	auto &list = AsList(pr_p);
	result.push_back(list.GetChild(0));
	for (auto &item : RepeatItems(list.GetChild(1))) {
		result.push_back(AsList(item.get()).GetChild(1));
	}
	return result;
}

//! ALTER TABLE t ADD COLUMNS (a INT, b INT): the tokenizer hands over `ALTER TABLE t ADD COLUMN a INT, ADD COLUMN b
//! INT` and this rule (two or more columns; one column stays DuckDB's AlterStatement) makes it ONE statement, a
//! MultiStatement of one ALTER per column, which DuckDB runs as one query in one transaction: all columns or none
arena_ptr<TransformResultValue> FinalizeAlterAddColumns(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	bool if_exists = HasOptional(list.GetChild(2));
	auto table = t.Transform<unique_ptr<BaseTableRef>>(list.GetChild(3));
	vector<reference<ParseResult>> columns;
	columns.push_back(list.GetChild(4));
	for (auto &item : RepeatItems(list.GetChild(5))) {
		columns.push_back(AsList(item.get()).GetChild(1));
	}
	vector<unique_ptr<SQLStatement>> statements;
	for (auto &column : columns) {
		// each column exactly as DuckDB's own single-column ALTER (its NOT NULL / UNIQUE / DEFAULT follow-ups, a dotted
		// path's AddFieldInfo)
		auto info = t.Transform<unique_ptr<AlterTableInfo>>(column.get());
		info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
		info->SetQualifiedName(table->GetQualifiedName());
		auto statement = PEGTransformerFactory::TransformAlterStatement(t, std::move(info));
		if (statement->type == StatementType::MULTI_STATEMENT) {
			for (auto &sub : statement->Cast<MultiStatement>().statements) {
				statements.push_back(std::move(sub));
			}
		} else {
			statements.push_back(std::move(statement));
		}
	}
	if (list.GetChildren().size() > 6) {
		// COMMENT 'text' of an added column: DuckDB's ALTER has none
		for (auto &item : RepeatItems(list.GetChild(6))) {
			auto &comment = AsList(item.get());
			auto statement = make_uniq<AlterStatement>();
			statement->info =
			    make_uniq<SetColumnCommentInfo>(table->GetQualifiedName(), Identifier(ConfText(comment.GetChild(1))),
			                                    Value(ConfText(comment.GetChild(2))), OnEntryNotFound::THROW_EXCEPTION);
			statements.push_back(std::move(statement));
		}
	}
	return t.MakeResult<unique_ptr<SQLStatement>>(ConfStatements(std::move(statements)));
}

//! FROM t INSERT INTO a SELECT ... INSERT INTO b SELECT ...: the tokenizer hands over each INSERT (and the DELETE of
//! an INSERT OVERWRITE) after a zero-length ~~SPARK_MULTI_INSERT~~; this rule makes them ONE statement, a MultiStatement
//! that DuckDB runs as one query in one transaction (Spark's multi-insert is one statement)
arena_ptr<TransformResultValue> FinalizeMultiInsert(PEGTransformer &t, ParseResult &pr) {
	vector<unique_ptr<SQLStatement>> statements;
	auto &parts = pr.type == ParseResultType::LIST ? AsList(pr).GetChild(0) : pr;
	for (auto &part : RepeatItems(parts)) {
		// SpMultiInsertInsert / SpMultiInsertDelete under the choice's unnamed wrappers: marker, statement
		reference<ParseResult> named = part.get();
		while (named.get().Name().empty()) {
			if (named.get().type == ParseResultType::CHOICE) {
				named = named.get().Cast<ChoiceParseResult>().GetResult();
			} else if (named.get().type == ParseResultType::LIST && AsList(named.get()).GetChildren().size() == 1) {
				named = AsList(named.get()).GetChild(0);
			} else {
				throw InternalException("SpMultiInsert: unexpected parse result %s", ParseResultToString(named.get().type));
			}
		}
		auto &choice = AsList(named.get()).GetChild(1);
		auto statement = t.Transform<unique_ptr<SQLStatement>>(choice);
		if (statement->type == StatementType::MULTI_STATEMENT) {
			for (auto &sub : statement->Cast<MultiStatement>().statements) {
				statements.push_back(std::move(sub));
			}
		} else {
			statements.push_back(std::move(statement));
		}
	}
	return t.MakeResult<unique_ptr<SQLStatement>>(ConfStatements(std::move(statements)));
}

arena_ptr<TransformProcess> MultiInsertProcess(PEGTransformer &t, ParseResult &pr) {
	return t.MakeProcess<FinalizeTransformProcess>(t, pr, FinalizeMultiInsert);
}

//! INSERT OVERWRITE DIRECTORY: the tokenizer's marker, then DuckDB's COPY (query) TO (spark_write.cpp)
arena_ptr<TransformResultValue> FinalizeWriteDirectory(PEGTransformer &t, ParseResult &pr) {
	return t.MakeResult<unique_ptr<SQLStatement>>(t.Transform<unique_ptr<SQLStatement>>(AsList(pr).GetChild(1)));
}

arena_ptr<TransformProcess> WriteDirectoryProcess(PEGTransformer &t, ParseResult &pr) {
	return t.MakeProcess<FinalizeTransformProcess>(t, pr, FinalizeWriteDirectory);
}

arena_ptr<TransformProcess> AlterAddColumnsProcess(PEGTransformer &t, ParseResult &pr) {
	return t.MakeProcess<FinalizeTransformProcess>(t, pr, FinalizeAlterAddColumns);
}

//! SPARK_COMMAND 'kind' 'argument' ...: a Spark catalog command the tokenizer hands over (SET / UNSET TBLPROPERTIES,
//! partitions, database properties; see SparkCommandStatements in spark_catalog.cpp). Its DuckDB statements are parsed
//! with DuckDB's own grammar and run as ONE statement (a MultiStatement: one query, one transaction)
//! Reserved table properties (provider, location, owner, external, is_managed_location) in TBLPROPERTIES / OPTIONS of
//! CREATE and ALTER TABLE SET TBLPROPERTIES, reserved namespace properties (location, owner) in DBPROPERTIES:
//! UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY / SET_NAMESPACE_PROPERTY, or dropped under
//! spark.sql.legacy.notReserveProperties (Spark's parser, AstBuilder.cleanTableProperties / cleanNamespaceProperties).
//! A 'comment' table property of CREATE TABLE is dropped in both modes (the table comment is COMMENT's; ALTER TABLE SET
//! TBLPROPERTIES ('comment' = ...) sets the comment). Returns the JSON pairs kept.
string CleanReservedProperties(ClientContext *context, const string &json, bool table, bool create = false) {
	auto pairs = SparkMetaPairs(json);
	bool keep_reserved = context && SparkConfBool(*context, "spark.sql.legacy.notReserveProperties");
	vector<pair<string, string>> kept;
	for (auto &pair : pairs) {
		auto &key = pair.first;
		string hint;
		if (table) {
			if (key == "comment") {
				if (!create) {
					kept.push_back(pair);
				}
				continue;
			}
			hint = key == "provider"              ? "please use the USING clause to specify it."
			       : key == "location"            ? "please use the LOCATION clause to specify it."
			       : key == "owner"               ? "it will be set to the current user."
			       : key == "external"            ? "please use CREATE EXTERNAL TABLE."
			       : key == "is_managed_location" ? "please remove it from the TBLPROPERTIES list.."
			                                      : "";
		} else {
			hint = key == "location" ? "please use the LOCATION clause to specify it."
			       : key == "owner"  ? "it will be set to the current user."
			                         : "";
		}
		if (hint.empty()) {
			kept.push_back(pair);
			continue;
		}
		if (keep_reserved) {
			continue;
		}
		throw ParserException("[UNSUPPORTED_FEATURE.%s] The feature is not supported: %s is a reserved %s property, %s",
		                      table ? "SET_TABLE_PROPERTY" : "SET_NAMESPACE_PROPERTY", key,
		                      table ? "table" : "namespace", hint);
	}
	return SparkMetaPairsJson(kept);
}

arena_ptr<TransformResultValue> FinalizeSparkCommand(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	vector<string> args;
	for (auto &item : RepeatItems(list.GetChild(1))) {
		args.push_back(ConfText(item.get()));
	}
	if (args.size() >= 3 && (args[0] == "set_tblproperties" || args[0] == "set_dbproperties")) {
		args[2] = CleanReservedProperties(t.options.context.get(), args[2], args[0] == "set_tblproperties");
	}
	if (args.size() >= 4 && args[0] == "unset_tblproperties") {
		// UNSET TBLPROPERTIES of a reserved key: the same check (visitUnsetTableProperties)
		vector<pair<string, string>> keys;
		for (auto &key : SparkMetaList(args[3])) {
			keys.emplace_back(key, string());
		}
		vector<string> kept;
		for (auto &pair : SparkMetaPairs(CleanReservedProperties(t.options.context.get(), SparkMetaPairsJson(keys), true))) {
			kept.push_back(pair.first);
		}
		args[3] = SparkMetaListJson(kept);
	}
	auto options = t.options;
	options.compiled_grammar = CompiledGrammar::DefaultGrammar();
	vector<unique_ptr<SQLStatement>> statements;
	for (auto &sql : SparkCommandStatements(args)) {
		Parser parser(options);
		parser.ParseQuery(sql);
		for (auto &statement : parser.statements) {
			statements.push_back(std::move(statement));
		}
	}
	return t.MakeResult<unique_ptr<SQLStatement>>(ConfStatements(std::move(statements)));
}

arena_ptr<TransformProcess> SparkCommandProcess(PEGTransformer &t, ParseResult &pr) {
	return t.MakeProcess<FinalizeTransformProcess>(t, pr, FinalizeSparkCommand);
}

//===----------------------------------------------------------------------===//
// Expression builders
//===----------------------------------------------------------------------===//
ExprPtr SparkCall(const string &name, vector<ExprPtr> args) {
	return make_uniq<FunctionExpression>(QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA),
	                                                   Identifier(name)),
	                                     std::move(args));
}

ExprPtr SparkCall(const string &name, ExprPtr a) {
	vector<ExprPtr> args;
	args.push_back(std::move(a));
	return SparkCall(name, std::move(args));
}

ExprPtr SparkCall(const string &name, ExprPtr a, ExprPtr b) {
	vector<ExprPtr> args;
	args.push_back(std::move(a));
	args.push_back(std::move(b));
	return SparkCall(name, std::move(args));
}

ExprPtr DuckCall(const string &name, vector<ExprPtr> args) {
	return make_uniq<FunctionExpression>(Identifier(name), std::move(args));
}

ExprPtr Not(ExprPtr e) {
	return make_uniq<OperatorExpression>(ExpressionType::OPERATOR_NOT, std::move(e));
}

ExprPtr MaybeNot(bool negate, ExprPtr e) {
	return negate ? Not(std::move(e)) : std::move(e);
}

//===----------------------------------------------------------------------===//
// Transforms
//===----------------------------------------------------------------------===//
ExprPtr TransformForward(PEGTransformer &t, ParseResult &pr) {
	return Expr(t, Alt(pr));
}

//! Left-associative binary chains: Head Tail* with Tail <- Op Operand
template <class BUILD>
ExprPtr TransformChain(PEGTransformer &t, ParseResult &pr, BUILD build) {
	auto &list = AsList(pr);
	auto result = Expr(t, list.GetChild(0));
	for (auto &tail_ref : RepeatItems(list.GetChild(1))) {
		auto &tail = AsList(tail_ref.get());
		auto op = StringUtil::Upper(Literal(tail.GetChild(0)));
		auto rhs = Expr(t, tail.GetChild(1));
		result = build(op, std::move(result), std::move(rhs));
	}
	return result;
}

//! `a AND (false AND e)`: the parenthesized operand is decided by its leading literal, and Spark's ConstantFolding
//! evaluates it whole, never e. DuckDB flattens the conjunctions, where e would be folded on its own (as Spark folds it
//! in `a AND false AND e`), so the operand is kept as decided_conjunction(false, e): e is bound, not evaluated
ExprPtr DecidedConjunction(ExprPtr operand, ExpressionType type) {
	if (operand->GetExpressionClass() != ExpressionClass::CONJUNCTION || operand->GetExpressionType() != type) {
		return operand;
	}
	auto &children = operand->Cast<ConjunctionExpression>().GetChildrenMutable();
	auto &first = *children[0];
	if (first.GetExpressionClass() != ExpressionClass::CONSTANT) {
		return operand;
	}
	auto value = first.Cast<ConstantExpression>().GetLiteral().ToValue();
	if (value.IsNull() || value.type().id() != LogicalTypeId::BOOLEAN ||
	    value.GetValue<bool>() != (type == ExpressionType::CONJUNCTION_OR)) {
		return operand;
	}
	for (auto &child : children) {
		if (child->HasSubquery() || child->IsWindow() || child->IsAggregate()) {
			return operand;
		}
	}
	auto location = operand->GetQueryLocation();
	auto result = SparkCall("decided_conjunction", std::move(children));
	result->SetQueryLocation(location);
	return result;
}

//! a OR b OR ... / a AND b AND ...: one conjunction built from all operands (folding pairwise re-moves the left
//! side's children at every step, quadratic in the chain length)
ExprPtr TransformConjunctionChain(PEGTransformer &t, ParseResult &pr, ExpressionType type) {
	auto &list = AsList(pr);
	auto first = Expr(t, list.GetChild(0));
	auto tails = RepeatItems(list.GetChild(1));
	if (tails.empty()) {
		return first;
	}
	vector<ExprPtr> operands;
	operands.reserve(tails.size() + 1);
	operands.push_back(std::move(first));
	for (auto &tail_ref : tails) {
		operands.push_back(DecidedConjunction(Expr(t, AsList(tail_ref.get()).GetChild(1)), type));
	}
	return make_uniq<ConjunctionExpression>(type, std::move(operands));
}

ExprPtr TransformOr(PEGTransformer &t, ParseResult &pr) {
	return TransformConjunctionChain(t, pr, ExpressionType::CONJUNCTION_OR);
}

ExprPtr TransformAnd(PEGTransformer &t, ParseResult &pr) {
	return TransformConjunctionChain(t, pr, ExpressionType::CONJUNCTION_AND);
}

ExprPtr TransformNotPrefix(PEGTransformer &t, ParseResult &pr) {
	return Not(Expr(t, AsList(pr).GetChild(1)));
}

ExprPtr TransformComparison(PEGTransformer &t, ParseResult &pr) {
	// bound to a native comparison with Spark's implicit casts (see BindComparisonAs)
	return TransformChain(t, pr, [](const string &op, ExprPtr l, ExprPtr r) -> ExprPtr {
		static const unordered_map<string, string> names = {{"=", "cmp_eq"},  {"==", "cmp_eq"}, {"!=", "cmp_ne"},
		                                                    {"<>", "cmp_ne"}, {"<", "cmp_lt"},  {">", "cmp_gt"},
		                                                    {"<=", "cmp_le"}, {">=", "cmp_ge"}, {"<=>", "cmp_nsafe"}};
		auto entry = names.find(op);
		if (entry == names.end()) {
			throw InternalException("spark dialect: unknown comparison %s", op);
		}
		return SparkCall(entry->second, std::move(l), std::move(r));
	});
}

ExprPtr BinaryOperator(const string &op, ExprPtr l, ExprPtr r) {
	static const unordered_map<string, string> names = {
	    {"+", "add"},     {"-", "subtract"}, {"*", "multiply"}, {"/", "divide"},  {"%", "remainder"},
	    {"DIV", "div"},   {"||", "concat_op"}, {"&", "op_bit_and"}, {"^", "op_bit_xor"}, {"|", "op_bit_or"}};
	auto entry = names.find(op);
	if (entry == names.end()) {
		throw InternalException("spark dialect: unknown operator %s", op);
	}
	return SparkCall(entry->second, std::move(l), std::move(r));
}

ExprPtr TransformBinary(PEGTransformer &t, ParseResult &pr) {
	return TransformChain(t, pr, BinaryOperator);
}

//! The INT literal -2147483648 as TransformUnary builds it: typed_literal(cast_value(-2147483648, CAST(NULL AS INTEGER)))
bool IsIntMinLiteral(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &outer = expr.Cast<FunctionExpression>();
	if (!StringUtil::CIEquals(outer.FunctionName().GetIdentifierName(), "typed_literal") || outer.GetArguments().size() != 1 ||
	    outer.GetArguments()[0].GetExpression().GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &cast = outer.GetArguments()[0].GetExpression().Cast<FunctionExpression>();
	if (!StringUtil::CIEquals(cast.FunctionName().GetIdentifierName(), "cast_value") || cast.GetArguments().size() != 2) {
		return false;
	}
	auto &value = cast.GetArguments()[0].GetExpression();
	auto &target = cast.GetArguments()[1].GetExpression();
	return value.GetExpressionClass() == ExpressionClass::CONSTANT && value.ToString() == "-2147483648" &&
	       target.GetExpressionClass() == ExpressionClass::CAST &&
	       target.Cast<CastExpression>().TargetType().GetTypeName().GetIdentifierName() == "INTEGER";
}

//! A GROUP BY / ORDER BY item that is an integer literal is a position (out of range for -2147483648): DuckDB only
//! takes a constant as one, so the typed INT literal becomes the plain constant again there
void IntMinAsPosition(unique_ptr<ParsedExpression> &expr) {
	if (expr && IsIntMinLiteral(*expr)) {
		auto alias = expr->GetAlias();
		expr = ConstantExpression::Number("-2147483648");
		expr->SetAlias(alias);
	}
}

void IntMinAsPosition(QueryNode &node) {
	for (auto &modifier : node.modifiers) {
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			for (auto &order : modifier->Cast<OrderModifier>().orders) {
				IntMinAsPosition(order.expression);
			}
		}
	}
}

ExprPtr TransformUnary(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	auto op = Literal(list.GetChild(0));
	auto child = Expr(t, list.GetChild(1));
	if (op == "-") {
		// fold negative literals so that -2147483648 stays an INT like in Spark
		if (child->GetExpressionClass() == ExpressionClass::CONSTANT) {
			auto &constant = child->Cast<ConstantExpression>();
			auto text = constant.ToString();
			if (!text.empty() && StringUtil::CharacterIsDigit(text[0]) &&
			    text.find_first_not_of("0123456789.") == string::npos) {
				auto digits = text.substr(MinValue(text.find_first_not_of('0'), text.size() - 1));
				if (digits == "2147483648") {
					// DuckDB (since v2.0.1) types the literal -2147483648 as BIGINT (its magnitude is no INTEGER);
					// Spark's is an INT. A typed literal keeps it a literal (its name, its digits as its precision).
					auto null_int = make_uniq<CastExpression>(
					    make_uniq<TypeExpression>(Identifier("INTEGER"), vector<ExprPtr>()), ConstantExpression::Null());
					return SparkCall("typed_literal",
					                 SparkCall("cast_value", ConstantExpression::Number("-" + text), std::move(null_int)));
				}
				return ConstantExpression::Number("-" + text);
			}
		}
		return SparkCall("negative", std::move(child));
	}
	if (op == "+") {
		return SparkCall("positive", std::move(child));
	}
	return SparkCall("op_bit_not", std::move(child));
}

//! The operand of x IS [NOT] UNKNOWN that Spark's IsUnknown checks (ExpectsInputTypes(BOOLEAN)): the check survives
//! only while the analyzer rewrites nothing under the operand (IsUnknown is an anonymous IsNull subclass that a copy
//! of the node loses), so the operand is a tree of literals whose operators need no implicit cast: unary - / + on a
//! number or an interval, ~ on an integral type, + - * % of one type (any two decimals) or of one interval type,
//! & | ^ of one integral type, / of two doubles or two decimals, div of two bigints or two decimals, || of strings
//! or of binaries. A column, a call, a CAST, NULL or an operator Spark coerces (1 + 1L, 5 div 2, 1 || 2) is
//! IS [NOT] NULL (Spark expert, live 3.5.10). The type of such a tree, or empty when the check is lost.
static string UnknownCheckedType(const ParsedExpression &expr, idx_t depth = 0) {
	if (depth > 64) {
		return string();
	}
	auto of_type = [](const LogicalType &type) -> string {
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
			return "TINYINT";
		case LogicalTypeId::SMALLINT:
			return "SMALLINT";
		case LogicalTypeId::INTEGER:
			return "INT";
		case LogicalTypeId::BIGINT:
			return "BIGINT";
		case LogicalTypeId::HUGEINT:
		case LogicalTypeId::DECIMAL:
			return "DECIMAL";
		case LogicalTypeId::FLOAT:
			return "FLOAT";
		case LogicalTypeId::DOUBLE:
			return "DOUBLE";
		case LogicalTypeId::VARCHAR:
			return "STRING";
		case LogicalTypeId::BLOB:
			return "BINARY";
		case LogicalTypeId::DATE:
			return "DATE";
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_TZ:
			return "TIMESTAMP";
		case LogicalTypeId::BOOLEAN:
			return "BOOLEAN";
		default:
			return string();
		}
	};
	auto integral = [](const string &type) {
		return type == "TINYINT" || type == "SMALLINT" || type == "INT" || type == "BIGINT";
	};
	auto numeric = [&](const string &type) {
		return integral(type) || type == "FLOAT" || type == "DOUBLE" || type == "DECIMAL";
	};
	auto interval = [](const string &type) {
		return StringUtil::StartsWith(type, "INTERVAL");
	};
	auto type_named = [](const CastExpression &c) -> string {
		auto name = StringUtil::Upper(c.TargetType().GetTypeName().GetIdentifierName());
		static const unordered_map<string, string> NAMES = {
		    {"TINYINT", "TINYINT"}, {"INT1", "TINYINT"},  {"SMALLINT", "SMALLINT"}, {"INT2", "SMALLINT"},
		    {"INTEGER", "INT"},     {"INT", "INT"},       {"INT4", "INT"},          {"BIGINT", "BIGINT"},
		    {"INT8", "BIGINT"},     {"FLOAT", "FLOAT"},   {"REAL", "FLOAT"},        {"FLOAT4", "FLOAT"},
		    {"DOUBLE", "DOUBLE"},   {"FLOAT8", "DOUBLE"}, {"DECIMAL", "DECIMAL"},   {"NUMERIC", "DECIMAL"},
		    {"DATE", "DATE"},       {"BLOB", "BINARY"},   {"VARCHAR", "STRING"}};
		auto entry = NAMES.find(name);
		return entry == NAMES.end() ? string() : entry->second;
	};
	auto cast_type = [&](const ParsedExpression &cast) -> string {
		// CAST(<constant> AS <type>) of a literal keyword (DATE '...', X'..')
		auto &c = cast.Cast<CastExpression>();
		if (c.Child().GetExpressionClass() != ExpressionClass::CONSTANT ||
		    c.Child().Cast<ConstantExpression>().GetLiteral().ToValue().IsNull()) {
			return string();
		}
		return type_named(c);
	};
	auto cast_value_type = [&](const ParsedExpression &e) -> string {
		// cast_value(<number>, CAST(NULL AS <type>)): the type
		if (e.GetExpressionClass() != ExpressionClass::FUNCTION) {
			return string();
		}
		auto &f = e.Cast<FunctionExpression>();
		auto &a = f.GetArguments();
		if (!StringUtil::CIEquals(f.FunctionName().GetIdentifierName(), "cast_value") || a.size() != 2 ||
		    a[0].GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT ||
		    a[1].GetExpression().GetExpressionClass() != ExpressionClass::CAST) {
			return string();
		}
		return type_named(a[1].GetExpression().Cast<CastExpression>());
	};
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::CONSTANT: {
		auto value = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
		return value.IsNull() ? string() : of_type(value.type());
	}
	case ExpressionClass::CAST:
		return cast_type(expr);
	case ExpressionClass::FUNCTION: {
		auto &func = expr.Cast<FunctionExpression>();
		if (!StringUtil::CIEquals(func.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA)) {
			return string();
		}
		auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		auto &args = func.GetArguments();
		vector<string> types;
		auto operands = [&]() {
			for (auto &arg : args) {
				types.push_back(UnknownCheckedType(arg.GetExpression(), depth + 1));
				if (types.back().empty()) {
					return false;
				}
			}
			return !types.empty();
		};
		if ((name == "typed_literal" || name == "floating_literal") && args.size() == 1) {
			// 5S, 1L, 1D, -2147483648: typed_literal(cast_value(n, CAST(NULL AS type)))
			auto &inner = args[0].GetExpression();
			return inner.GetExpressionClass() == ExpressionClass::CAST ? cast_type(inner) : cast_value_type(inner);
		}
		if (name == "timestamp_literal") {
			return "TIMESTAMP";
		}
		if (name == "interval_typed" && args.size() == 2 &&
		    args[1].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
			// INTERVAL '1' DAY: one type per range of fields
			return "INTERVAL " + StringUtil::Upper(
			                         args[1].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().ToString());
		}
		if (name == "cast_value") {
			// 5.0BD is cast_value(<number>, CAST(NULL AS DECIMAL)); any other is an explicit CAST, which the analyzer
			// resolves (its time zone), losing the check
			return cast_value_type(expr) == "DECIMAL" ? "DECIMAL" : string();
		}
		if ((name == "negative" || name == "positive") && args.size() == 1) {
			return operands() && (numeric(types[0]) || interval(types[0])) ? types[0] : string();
		}
		if (name == "op_bit_not" && args.size() == 1) {
			return operands() && integral(types[0]) ? types[0] : string();
		}
		if (name == "concat_op") {
			if (!operands()) {
				return string();
			}
			for (auto &type : types) {
				if (type != types[0]) {
					return string();
				}
			}
			return types[0] == "STRING" || types[0] == "BINARY" ? types[0] : string();
		}
		if (args.size() != 2 || !operands()) {
			return string();
		}
		auto &l = types[0];
		auto &r = types[1];
		bool decimals = l == "DECIMAL" && r == "DECIMAL";
		if (name == "add" || name == "subtract") {
			return l == r && (numeric(l) || interval(l)) ? l : string();
		}
		if (name == "multiply" || name == "remainder") {
			return l == r && numeric(l) ? l : string();
		}
		if (name == "op_bit_and" || name == "op_bit_or" || name == "op_bit_xor") {
			return l == r && integral(l) ? l : string();
		}
		if (name == "divide") {
			return (l == "DOUBLE" && r == "DOUBLE") || decimals ? l : string();
		}
		if (name == "div") {
			return (l == "BIGINT" && r == "BIGINT") || decimals ? "BIGINT" : string();
		}
		return string();
	}
	default:
		return string();
	}
}

static bool NonBooleanLiteralOperand(const ParsedExpression &expr) {
	auto type = UnknownCheckedType(expr);
	return !type.empty() && type != "BOOLEAN";
}

//! The value of a text of integer literals, + - * and parentheses (a Spark generated name such as "(1 + 1)")
bool FoldIntegerText(const string &text, int64_t &out) {
	idx_t i = 0;
	std::function<bool(int64_t &)> expr, term, factor;
	auto skip = [&]() {
		while (i < text.size() && text[i] == ' ') {
			i++;
		}
	};
	factor = [&](int64_t &v) {
		skip();
		if (i < text.size() && text[i] == '-') {
			i++;
			if (!factor(v)) {
				return false;
			}
			v = -v;
			return true;
		}
		if (i < text.size() && text[i] == '(') {
			i++;
			if (!expr(v)) {
				return false;
			}
			skip();
			if (i >= text.size() || text[i] != ')') {
				return false;
			}
			i++;
			return true;
		}
		idx_t start = i;
		while (i < text.size() && isdigit((unsigned char)text[i])) {
			i++;
		}
		if (i == start || i - start > 9) {
			return false;
		}
		v = std::stoll(text.substr(start, i - start));
		return true;
	};
	term = [&](int64_t &v) {
		if (!factor(v)) {
			return false;
		}
		while (true) {
			skip();
			if (i < text.size() && text[i] == '*') {
				i++;
				int64_t r;
				if (!factor(r)) {
					return false;
				}
				v *= r;
				continue;
			}
			return true;
		}
	};
	expr = [&](int64_t &v) {
		if (!term(v)) {
			return false;
		}
		while (true) {
			skip();
			if (i < text.size() && (text[i] == '+' || text[i] == '-')) {
				char op = text[i++];
				int64_t r;
				if (!term(r)) {
					return false;
				}
				v = op == '+' ? v + r : v - r;
				continue;
			}
			return true;
		}
	};
	int64_t v;
	if (!expr(v)) {
		return false;
	}
	skip();
	if (i != text.size() || v > NumericLimits<int32_t>::Maximum() || v < NumericLimits<int32_t>::Minimum()) {
		return false;
	}
	out = v;
	return true;
}

//! value SpPredicate (opt is the SpPredicate? of SpPredicated or SpPositionArgs)
ExprPtr ApplyPredicate(PEGTransformer &t, ExprPtr value, ParseResult &opt) {
	if (!HasOptional(opt)) {
		return value;
	}
	auto &predicate = Alt(OptionalValue(opt)).Cast<ListParseResult>();
	if (StringUtil::CIEquals(predicate.Name(), "SpIsPredicate")) {
		// SpIsPredicate <- 'IS' 'NOT'? (SpIsDistinct / 'NULL' / 'TRUE' / 'FALSE' / 'UNKNOWN')
		bool negate = HasOptional(predicate.GetChild(1));
		auto &tail = Alt(predicate.GetChild(2));
		if (tail.type == ParseResultType::LIST) {
			// SpIsDistinct <- 'DISTINCT' 'FROM' SpComparison
			auto rhs = Expr(t, tail.Cast<ListParseResult>().GetChild(2));
			return make_uniq<ComparisonExpression>(negate ? ExpressionType::COMPARE_NOT_DISTINCT_FROM
			                                              : ExpressionType::COMPARE_DISTINCT_FROM,
			                                       std::move(value), std::move(rhs));
		}
		auto literal = StringUtil::Upper(Literal(tail));
		if (literal == "UNKNOWN" && NonBooleanLiteralOperand(*value)) {
			// its type check (check_arg's is_unknown rule: spark_strict rejects what is not a boolean)
			vector<ExprPtr> check;
			check.push_back(std::move(value));
			check.push_back(ConstantExpression::String("is_unknown:0"));
			value = SparkCall("check_arg", std::move(check));
		}
		if (literal == "NULL" || literal == "UNKNOWN") {
			if (literal == "NULL") {
				// (not under IS UNKNOWN: its name is read from the check_arg directly under it)
				value = SparkCall("null_test_operand", std::move(value));
			}
			return make_uniq<OperatorExpression>(negate ? ExpressionType::OPERATOR_IS_NOT_NULL
			                                            : ExpressionType::OPERATOR_IS_NULL,
			                                     std::move(value));
		}
		// AstBuilder: [Not(]EqualNullSafe(value, true|false)[)], bound with the comparison's implicit casts (a number is
		// compared with the boolean cast to its type: 2 IS TRUE is false; ANSI mode rejects a number)
		auto constant = ConstantExpression::Boolean(literal == "TRUE");
		return MaybeNot(negate, SparkCall("cmp_nsafe", std::move(value), std::move(constant)));
	}
	// SpNotPredicate <- 'NOT'? (SpBetween / SpIn / SpRLike / SpLike)
	bool negate = HasOptional(predicate.GetChild(0));
	auto &body = Alt(predicate.GetChild(1)).Cast<ListParseResult>();
	auto rule = StringUtil::Lower(body.Name());
	if (rule == "spbetween") {
		auto lower = Expr(t, body.GetChild(1));
		auto upper = Expr(t, body.GetChild(3));
		// like Spark: value >= lower AND value <= upper, each comparison with Spark's implicit casts
		auto ge = SparkCall("cmp_ge", value->Copy(), std::move(lower));
		auto le = SparkCall("cmp_le", std::move(value), std::move(upper));
		return MaybeNot(negate, make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(ge), std::move(le)));
	}
	if (rule == "spin") {
		auto &in = Alt(body.GetChild(2)).Cast<ListParseResult>();
		if (StringUtil::CIEquals(in.Name(), "SpInQuery")) {
			auto subquery = make_uniq<SubqueryExpression>();
			// (an expression subquery: see RoutineDeferral)
			ExpressionSubqueryPre(t, in);
			subquery->SubqueryMutable() = t.Transform<unique_ptr<SelectStatement>>(in.GetChild(0));
			subquery->GetSubqueryTypeMutable() = SubqueryType::ANY;
			ApplyDeferredRoutine(subquery.get());
			subquery->GetChildMutable() = std::move(value);
			subquery->GetComparisonTypeMutable() = ExpressionType::COMPARE_EQUAL;
			return MaybeNot(negate, std::move(subquery));
		}
		vector<ExprPtr> children;
		children.push_back(std::move(value));
		for (auto &item : ListItems(in.GetChild(0))) {
			children.push_back(Expr(t, item.get()));
		}
		// the value and the list are brought to Spark's common type first (1 IN ('abc', 1) compares strings)
		return MaybeNot(negate, SparkCall("in_list_value", std::move(children)));
	}
	if (rule == "sprlike") {
		auto pattern = Expr(t, body.GetChild(1));
		return MaybeNot(negate, SparkCall("rlike", std::move(value), std::move(pattern)));
	}
	if (rule != "splike") {
		throw InternalException("spark dialect: unknown predicate %s", body.Name());
	}
	auto kind = StringUtil::Lower(Literal(body.GetChild(0)));
	auto &like = Alt(body.GetChild(1)).Cast<ListParseResult>();
	if (StringUtil::CIEquals(like.Name(), "SpLikeQuantified")) {
		auto quantifier = StringUtil::Upper(Literal(like.GetChild(0)));
		// x NOT LIKE ANY (p1, p2) is true if x does not match at least one pattern
		vector<ExprPtr> parts;
		auto &items = like.GetChild(2);
		if (HasOptional(items)) {
			for (auto &item : ListItems(OptionalValue(items))) {
				parts.push_back(MaybeNot(negate, SparkCall(kind, value->Copy(), Expr(t, item.get()))));
			}
		}
		if (parts.empty()) {
			throw ParserException("[_LEGACY_ERROR_TEMP_0064] Expected something between '(' and ')'.");
		}
		auto conjunction = quantifier == "ALL" ? ExpressionType::CONJUNCTION_AND : ExpressionType::CONJUNCTION_OR;
		ExprPtr result = std::move(parts[0]);
		for (idx_t i = 1; i < parts.size(); i++) {
			result = make_uniq<ConjunctionExpression>(conjunction, std::move(result), std::move(parts[i]));
		}
		return result;
	}
	// SpLikePattern <- SpComparison SpEscape?
	vector<ExprPtr> args;
	args.push_back(std::move(value));
	args.push_back(Expr(t, like.GetChild(0)));
	auto &escape = like.GetChild(1);
	if (HasOptional(escape)) {
		args.push_back(Expr(t, AsList(OptionalValue(escape)).GetChild(1)));
		if (args.back()->GetExpressionClass() == ExpressionClass::CONSTANT &&
		    StringUtil::CIEquals(args.back()->ToString(), "NULL")) {
			// Spark's grammar takes a string literal after ESCAPE
			throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near 'NULL': the escape character must be a "
			                      "single-character string literal");
		}
		if (args.back()->GetExpressionClass() != ExpressionClass::CONSTANT) {
			// Spark's grammar takes only a string literal after ESCAPE (escapeChar=stringLit): a column or an expression is
			// a syntax error at its first token (both dialects: like_escape rejects a non-constant escape when it runs)
			auto &escape_expr = *args.back();
			string near = escape_expr.ToString();
			if (escape_expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
				near = escape_expr.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
			} else if (escape_expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
				near = escape_expr.Cast<FunctionExpression>().FunctionName().GetIdentifierName();
			}
			throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", near);
		}
		if (args.back()->GetExpressionClass() == ExpressionClass::CONSTANT &&
		    args.back()->Cast<ConstantExpression>().GetLiteral().ToValue().type().id() == LogicalTypeId::VARCHAR) {
			// AstBuilder: the escape string is one Java char (UTF-16 unit) long, else INVALID_ESC
			auto text = StringValue::Get(args.back()->Cast<ConstantExpression>().GetLiteral().ToValue());
			idx_t units = 0;
			for (idx_t i = 0; i < text.size(); i++) {
				auto c = static_cast<unsigned char>(text[i]);
				units += (c & 0xC0) != 0x80 ? (c >= 0xF0 ? 2 : 1) : 0;
			}
			if (units != 1) {
				throw ParserException("[INVALID_ESC] Found an invalid escape string: '%s'. The escape string must "
				                      "contain only one character.",
				                      text);
			}
		}
	}
	if (args.size() == 2 && (kind == "like" || kind == "ilike")) {
		// no ESCAPE clause: bound by the dialect, which can use DuckDB's own (non-fallible) LIKE operators
		return SparkCall(string(negate ? "not_" : "") + kind + "_op", std::move(args));
	}
	return MaybeNot(negate, SparkCall(kind, std::move(args)));
}

//! SpPredicated <- SpComparison SpPredicate?
ExprPtr TransformPredicated(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	return ApplyPredicate(t, Expr(t, list.GetChild(0)), list.GetChild(1));
}

//! The tokenizer's __spark_identifier_ref(column) of IDENTIFIER('column').field
bool IsIdentifierRef(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &func = expr.Cast<FunctionExpression>();
	return StringUtil::CIEquals(func.FunctionName().GetIdentifierName(), "__spark_identifier_ref") &&
	       func.GetArguments().size() == 1 &&
	       func.GetArguments()[0].GetExpression().GetExpressionClass() == ExpressionClass::COLUMN_REF;
}

//! SpPrimary <- SpAtom SpIndirection*
void CollectTokens(ParseResult &pr, vector<string> &out, vector<QueryLocation> *locations = nullptr,
                   bool literals = false);

ExprPtr TransformPrimary(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	auto result = Expr(t, list.GetChild(0));
	for (auto &item_ref : RepeatItems(list.GetChild(1))) {
		auto &item = Alt(item_ref.get());
		auto name = StringUtil::Lower(item.Name());
		if (name == "spsubscript") {
			auto index = Expr(t, item.Cast<ListParseResult>().GetChild(1));
			// a subscript of the literal array() / array(NULL, ...) (CreateArray of VOID): its out-of-range item is not
			// nullable under ANSI, which only the literal shows (its base is folded to a constant list when bound)
			auto name_of_base = result->GetExpressionClass() == ExpressionClass::FUNCTION
			                        ? StringUtil::Lower(result->Cast<FunctionExpression>().FunctionName().GetIdentifierName())
			                        : string();
			// (the dialect's array constructor: unqualified or system.spark, not another schema's array (foo.array))
			bool void_literal = false;
			if (name_of_base == "array") {
				auto &qualified = result->Cast<FunctionExpression>().GetQualifiedName();
				auto schema = qualified.Schema().GetIdentifierName();
				void_literal = schema.empty() || StringUtil::CIEquals(schema, SPARK_SCHEMA);
			}
			if (void_literal) {
				for (auto &arg : result->Cast<FunctionExpression>().GetArguments()) {
					auto &value = arg.GetExpression();
					void_literal = void_literal && value.GetExpressionClass() == ExpressionClass::CONSTANT &&
					               value.Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::NULL_LITERAL;
				}
			}
			result = SparkCall(void_literal ? "void_subscript" : "subscript", std::move(result), std::move(index));
		} else if (name == "spfield") {
			auto field = t.Transform<string>(item.Cast<ListParseResult>().GetChild(1));
			vector<ExprPtr> args;
			// IDENTIFIER('t').f (the tokenizer's __spark_identifier_ref(t).f): the field of the column t
			bool identifier = IsIdentifierRef(*result);
			if (identifier) {
				result = std::move(result->Cast<FunctionExpression>().GetArgumentsMutable()[0].GetExpressionMutable());
			}
			args.push_back(std::move(result));
			args.push_back(ConstantExpression::String(field));
			result = SparkCall(identifier ? "identifier_field" : "get_field", std::move(args));
		} else {
			// '::' Type; an interval type is Spark's cast, as CAST(x AS INTERVAL [<range>]) (CastPost)
			vector<string> type_tokens;
			CollectTokens(item.Cast<ListParseResult>().GetChild(1), type_tokens);
			if (!type_tokens.empty() && StringUtil::CIEquals(type_tokens[0], "INTERVAL") &&
			    (type_tokens.size() == 1 || type_tokens.size() == 2 || type_tokens.size() == 4)) {
				vector<ExprPtr> args;
				args.push_back(std::move(result));
				if (type_tokens.size() == 1) {
					result = SparkCall("calendar_interval_cast", std::move(args));
					continue;
				}
				args.push_back(ConstantExpression::String(StringUtil::Upper(
				    type_tokens.size() == 2 ? type_tokens[1] : type_tokens[1] + " TO " + type_tokens[3])));
				args.push_back(ConstantExpression::Boolean(false));
				result = SparkCall("interval_range_cast", std::move(args));
				continue;
			}
			auto type = t.Transform<LogicalType>(item.Cast<ListParseResult>().GetChild(1));
			result = make_uniq<CastExpression>(type, std::move(result));
		}
	}
	return result;
}

//! Lambda parameters recovered from an already parsed expression (`x -> ...`, `(x, y) -> ...`)
vector<string> LambdaParamsFromExpression(const ParsedExpression &expr) {
	auto fail = []() -> vector<string> { throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near '->'"); };
	auto name_of = [&](const ParsedExpression &e, string &name) {
		if (e.GetExpressionClass() == ExpressionClass::CONSTANT && e.GetAlias().empty()) {
			// null -> ..., true -> ...: a name here, and the literal in the body, as in Spark's grammar
			auto value = e.Cast<ConstantExpression>().GetLiteral().ToValue();
			if (value.IsNull() || value.type().id() == LogicalTypeId::BOOLEAN) {
				name = value.IsNull() ? "null" : BooleanValue::Get(value) ? "true" : "false";
				return true;
			}
		}
		if (e.GetExpressionClass() != ExpressionClass::COLUMN_REF || !e.GetAlias().empty()) {
			return false;
		}
		auto &ref = e.Cast<ColumnRefExpression>();
		if (ref.ColumnNames().size() != 1) {
			return false;
		}
		name = ref.ColumnNames()[0].GetIdentifierName();
		return true;
	};
	vector<string> names;
	string name;
	if (name_of(expr, name)) {
		names.push_back(name);
		return names;
	}
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = expr.Cast<FunctionExpression>();
		auto fname = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		if (fname == "row" || fname == "struct_pack") {
			for (auto &arg : func.GetArguments()) {
				if (!name_of(arg.GetExpression(), name)) {
					return fail();
				}
				names.push_back(name);
			}
			if (!names.empty()) {
				return names;
			}
		}
	}
	return fail();
}

//! SpExpression <- SpOr SpLambdaTail?   (the parameters of `x -> body` are read from the parsed left side)
ExprPtr TransformExprMain(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	auto head = Expr(t, list.GetChild(0));
	auto &tail = list.GetChild(1);
	if (!HasOptional(tail)) {
		return head;
	}
	auto names = LambdaParamsFromExpression(*head);
	auto body = Expr(t, AsList(OptionalValue(tail)).GetChild(1));
	// a parameter named with the reserved `__l_` prefix of the dialect's own lambdas (ContainsHigherOrderFunction
	// tells a user's higher-order function from the dialect's by it) is renamed, with its references in the body; a
	// lambda variable prints as namedlambdavariable(), so the name is never seen
	unordered_set<string> reserved;
	for (auto &name : names) {
		if (StringUtil::StartsWith(StringUtil::Lower(name), "__l_")) {
			reserved.insert(StringUtil::Lower(name));
			name = "__spark_u" + name;
		}
	}
	if (!reserved.empty()) {
		std::function<void(ExprPtr &)> rename = [&](ExprPtr &e) {
			if (e->GetExpressionClass() == ExpressionClass::SUBQUERY) {
				// (the rename does not reach into a query; DuckDB's error for a subquery in any lambda)
				throw BinderException("subqueries in lambda expressions are not supported");
			}
			if (e->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
				auto &parts = e->Cast<ColumnRefExpression>().ColumnNamesMutable();
				if (!parts.empty() && reserved.count(StringUtil::Lower(parts[0].GetIdentifierName()))) {
					parts[0] = Identifier("__spark_u" + parts[0].GetIdentifierName());
				}
				return;
			}
			ParsedExpressionIterator::EnumerateChildren(*e, rename);
		};
		rename(body);
	}
	auto lambda = make_uniq<LambdaExpression>(std::move(names), std::move(body));
	lambda->GetLambdaSyntaxTypeMutable() = LambdaSyntaxType::LAMBDA_KEYWORD;
	return std::move(lambda);
}

ExprPtr StarCall(PEGTransformer &t, ParseResult &pr, ParsedExpression &expr);

//! array(*), map(*), struct(*, 1): the constructor call with its stars (StarCall); nullptr without a star
ExprPtr StarConstructor(PEGTransformer &t, ParseResult &pr, const char *name, const vector<ExprPtr> &args) {
	bool star = false;
	for (auto &arg : args) {
		star = star || arg->GetExpressionClass() == ExpressionClass::STAR;
	}
	if (!star) {
		return nullptr;
	}
	vector<ExprPtr> copies;
	for (auto &arg : args) {
		copies.push_back(arg->Copy());
	}
	FunctionExpression call(QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA), Identifier(name)),
	                        std::move(copies));
	return StarCall(t, pr, call);
}

//! SpNullIfStar <- 'NULLIF' '(' StarExpression ')': nullif(*) over two columns
ExprPtr TransformNullIfStar(PEGTransformer &t, ParseResult &pr) {
	vector<ExprPtr> args;
	args.push_back(Expr(t, AsList(pr).GetChild(2)));
	if (auto star = StarConstructor(t, pr, "nullif", args)) {
		return star;
	}
	throw ParserException(pr.GetLocation(), "[INVALID_USAGE_OF_STAR_OR_REGEX] Invalid usage of '*' in nullif.");
}

//! SpArrayCtor <- 'ARRAY' '(' List(SpExpression)? ')'
ExprPtr TransformArrayCtor(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	vector<ExprPtr> args;
	if (HasOptional(list.GetChild(2))) {
		for (auto &item : ListItems(OptionalValue(list.GetChild(2)))) {
			args.push_back(Expr(t, item.get()));
		}
	}
	if (auto star = StarConstructor(t, pr, "array", args)) {
		return star;
	}
	return SparkCall("array", std::move(args));
}

//! SpMapCtor <- 'MAP' '(' List(SpExpression)? ')'
ExprPtr TransformMapCtor(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	vector<ExprPtr> args;
	if (HasOptional(list.GetChild(2))) {
		for (auto &item : ListItems(OptionalValue(list.GetChild(2)))) {
			args.push_back(Expr(t, item.get()));
		}
	}
	if (auto star = StarConstructor(t, pr, "map", args)) {
		return star;
	}
	if (args.size() % 2 != 0) {
		throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `map` requires 2n (n > 0) parameters but the "
		                      "actual number is %llu.",
		                      (unsigned long long)args.size());
	}
	vector<ExprPtr> keys, values;
	for (idx_t i = 0; i < args.size(); i += 2) {
		keys.push_back(std::move(args[i]));
		values.push_back(std::move(args[i + 1]));
	}
	vector<ExprPtr> map_args;
	map_args.push_back(SparkCall("array", std::move(keys)));
	map_args.push_back(SparkCall("array", std::move(values)));
	// map_ctor binds as map_from_arrays; the name tells the column name that map(...) was written
	return SparkCall("map_ctor", std::move(map_args));
}

//! SpExistsQuery <- 'EXISTS' '(' SelectStatementInternal ')': EXISTS (query), tried before exists(array, lambda) so
//! that a parenthesized query (EXISTS ((SELECT 1))) is a query, like Spark's `EXISTS '(' query ')'` alternative
ExprPtr TransformExistsQuery(PEGTransformer &t, ParseResult &pr) {
	auto subquery = make_uniq<SubqueryExpression>();
	// (an expression subquery: see RoutineDeferral)
	ExpressionSubqueryPre(t, pr);
	subquery->SubqueryMutable() = t.Transform<unique_ptr<SelectStatement>>(AsList(pr).GetChild(2));
	subquery->GetSubqueryTypeMutable() = SubqueryType::EXISTS;
	ApplyDeferredRoutine(subquery.get());
	return std::move(subquery);
}

void WrapArgTypeChecks(ParsedExpression &expr, bool strict, const string *lower_name);

//! A higher-order function whose function argument is no lambda (transform(NULL, 1)): Spark casts an untyped NULL
//! collection to an array or map of VOID, where with a lambda it has no element type and is rejected
void TypeNullCollections(const string &name, vector<ExprPtr *> args) {
	static const unordered_map<string, bool> IS_MAP = {
	    {"transform", false}, {"filter", false},        {"exists", false},          {"forall", false},
	    {"zip_with", false},  {"map_filter", true},     {"transform_keys", true},   {"transform_values", true},
	    {"map_zip_with", true}};
	auto entry = IS_MAP.find(name);
	if (args.size() == 1 && name == "array_sort" && (*args[0])->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		*args[0] = SparkCall("typed_collection", std::move(*args[0]), ConstantExpression::String(name));
		return;
	}
	if (args.size() >= 2 && (*args.back())->GetExpressionClass() == ExpressionClass::LAMBDA &&
	    (entry != IS_MAP.end() || name == "aggregate" || name == "reduce" || name == "array_sort")) {
		// (spark_strict: a column of untyped NULLs is rejected too)
		idx_t collections = name == "zip_with" || name == "map_zip_with" ? 2 : 1;
		for (idx_t i = 0; i < collections && i + 1 < args.size(); i++) {
			auto &arg = *args[i];
			if (arg->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
				arg = SparkCall("typed_collection", std::move(arg), ConstantExpression::String(name));
			}
		}
		return;
	}
	if (entry == IS_MAP.end() || args.size() < 2 || (*args.back())->GetExpressionClass() == ExpressionClass::LAMBDA) {
		return;
	}
	auto &function = **args.back();
	if (function.GetExpressionClass() == ExpressionClass::CONSTANT &&
	    (name == "map_filter" || name == "filter" || name == "exists" || name == "forall")) {
		// (a predicate that is no BOOLEAN is rejected with the untyped NULL's class)
		auto kind = function.Cast<ConstantExpression>().GetLiteral().kind;
		if (kind != LiteralKind::BOOLEAN && kind != LiteralKind::NULL_LITERAL) {
			return;
		}
	}
	auto type = entry->second ? LogicalType::MAP(LogicalType::SQLNULL, LogicalType::SQLNULL)
	                          : LogicalType::LIST(LogicalType::SQLNULL);
	for (idx_t i = 0; i + 1 < args.size(); i++) {
		auto &arg = *args[i];
		if (arg->GetExpressionClass() == ExpressionClass::CONSTANT &&
		    arg->Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::NULL_LITERAL) {
			arg = make_uniq<CastExpression>(type, std::move(arg));
		}
	}
}

//! exists(array, x -> predicate): the higher-order function, not EXISTS (subquery)
template <bool STRICT>
ExprPtr TransformExistsFunction(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	vector<ExprPtr> args;
	for (auto &item : ListItems(list.GetChild(2))) {
		args.push_back(Expr(t, item.get()));
	}
	if (args.size() == 2) {
		TypeNullCollections("exists", {&args[0], &args[1]});
	}
	if (args.size() == 2 && args[1]->GetExpressionClass() != ExpressionClass::LAMBDA) {
		// exists(a, expr): an expression without a lambda is a function of no parameter
		args[1] = make_uniq<LambdaExpression>(vector<string> {"__spark_x"}, std::move(args[1]));
	}
	// the argument checks of any call (this rule bypasses the function-call hooks): checked when the call binds
	auto call = make_uniq<FunctionExpression>(Identifier("exists"), std::move(args));
	WrapArgTypeChecks(*call, STRICT, nullptr);
	call->SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA), Identifier("exists"));
	return std::move(call);
}

//! NULL if any of the (copied) inputs is NULL, else result: Spark's higher-order and zip functions return NULL
//! for a NULL array or map, where DuckDB's list functions treat it as empty
ExprPtr NullIfAnyNull(const vector<ExprPtr> &inputs, ExprPtr result) {
	ExprPtr any_null;
	for (auto &input : inputs) {
		ExprPtr check = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL, input->Copy());
		any_null = any_null ? make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(any_null),
		                                                       std::move(check))
		                    : std::move(check);
	}
	if (!any_null) {
		return result;
	}
	auto guarded = make_uniq<CaseExpression>();
	CaseCheck check;
	// (tagged: the dialect's own guard, which Spark's SimplifyConditionals never sees: zip_with(NULL, ai, f) is NULL
	// row by row, not a NULL literal)
	check.when_expr = SparkCall("hof_null_guard", std::move(any_null));
	check.then_expr = ConstantExpression::Null();
	guarded->CaseChecksMutable().push_back(std::move(check));
	guarded->ElseMutable() = std::move(result);
	return std::move(guarded);
}

//! The argument inside the check_arg(argument, ...) the grammar wraps around a function argument (WrapArgTypeChecks)
const ParsedExpression &WithoutArgumentCheck(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = expr.Cast<FunctionExpression>();
		if (func.FunctionName() == Identifier("check_arg") && !func.GetArguments().empty() &&
		    StringUtil::CIEquals(func.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA)) {
			return func.GetArguments()[0].GetExpression();
		}
	}
	return expr;
}

//! The argument inside the null_type_literal(argument) mark of a NullType-coerced argument (WrapNullTypedArguments)
const ParsedExpression &WithoutNullTypeMark(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = expr.Cast<FunctionExpression>();
		if (func.FunctionName() == Identifier("null_type_literal") && func.GetArguments().size() == 1 &&
		    StringUtil::CIEquals(func.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA)) {
			return func.GetArguments()[0].GetExpression();
		}
	}
	return expr;
}

//! The arguments of an expression that is ExpectsInputTypes but not ImplicitCastInputTypes whose expected type does
//! not accept NullType: ImplicitTypeCasts makes a NullType input a null literal, never evaluated (BindNullTypeLiteral;
//! the positions live 3.5.10 with array()[2] under ANSI, local tables fuzz seed 9172). Around the argument check
//! (before_check false), but inside it for bit_* (before_check true), whose check would give the NULL its default
//! concrete type first (BIGINT where IntegralType's is IntegerType). A call and a window function alike
void WrapNullTypedArguments(const string &name, vector<FunctionArgument> &arguments, bool before_check) {
	static const unordered_map<string, vector<idx_t>> NULL_TYPED_PARAMETERS = {
	    {"array_distinct", {0}}, {"array_join", {0, 1, 2}}, {"array_repeat", {1}}, {"arrays_zip", {}},
	    {"bit_and", {0}}, {"bit_or", {0}}, {"bit_xor", {0}}, {"format_number", {0, 1}}, {"from_csv", {0}},
	    {"from_json", {0}}, {"get_json_object", {0, 1}}, {"map_entries", {0}}, {"map_keys", {0}},
	    {"map_values", {0}}, {"map_from_arrays", {0, 1}}, {"parse_url", {0, 1, 2}}, {"sort_array", {0}},
	    {"str_to_map", {0, 1, 2}}, {"to_json", {0}}, {"to_csv", {0}}, {"xpath", {0, 1}}, {"xpath_boolean", {0, 1}},
	    {"xpath_double", {0, 1}}, {"xpath_float", {0, 1}}, {"xpath_int", {0, 1}}, {"xpath_long", {0, 1}},
	    {"xpath_number", {0, 1}}, {"xpath_short", {0, 1}}, {"xpath_string", {0, 1}}};
	bool integral = name == "bit_and" || name == "bit_or" || name == "bit_xor";
	// (arrays_zip: inside too, where its expansion reads each argument from the check, ArraysZipName)
	bool inside = integral || name == "arrays_zip";
	auto null_entry = NULL_TYPED_PARAMETERS.find(name);
	if (inside != before_check || null_entry == NULL_TYPED_PARAMETERS.end()) {
		return;
	}
	for (auto &existing : arguments) {
		if (existing.HasName()) {
			return;
		}
	}
	for (idx_t position = 0; position < arguments.size(); position++) {
		// (arrays_zip: every argument)
		auto &positions = null_entry->second;
		if (!positions.empty() && std::find(positions.begin(), positions.end(), position) == positions.end()) {
			continue;
		}
		auto *argument = &arguments[position].GetExpressionMutable();
		if (inside && &WithoutArgumentCheck(**argument) != argument->get()) {
			// (spark_strict's argument check, already around it)
			argument = &(*argument)->Cast<FunctionExpression>().GetArgumentsMutable()[0].GetExpressionMutable();
		}
		*argument = integral ? SparkCall("null_type_literal", std::move(*argument), ConstantExpression::String("INTEGER"))
		                     : SparkCall("null_type_literal", std::move(*argument));
	}
}

//! A window function's argument checks (WrapArgTypeChecks) with its NULL-typed arguments (WrapNullTypedArguments)
void WrapWindowArguments(ParsedExpression &expr, bool strict) {
	auto &window = expr.Cast<WindowExpression>();
	auto lower = StringUtil::Lower(window.FunctionName().GetIdentifierName());
	bool unqualified = window.GetQualifiedName().Schema().empty() && window.GetQualifiedName().Catalog().empty();
	if (unqualified) {
		WrapNullTypedArguments(lower, window.GetArgumentsMutable(), true);
	}
	WrapArgTypeChecks(expr, strict, nullptr);
	if (unqualified) {
		WrapNullTypedArguments(lower, window.GetArgumentsMutable(), false);
	}
}

bool IsFoldable(const ParsedExpression &expr);
ExprPtr RewriteFunction(ExprPtr expr);
ExprPtr RewritePercentileDiscWindow(ExprPtr expr);
ExprPtr RewritePercentileContWindow(ExprPtr expr);

//! Token spellings under a parse result, optionally keeping their source locations.
void CollectTokens(ParseResult &pr, vector<string> &out, vector<QueryLocation> *locations, bool literals) {
	auto append = [&](const string &text) {
		out.push_back(text);
		if (locations) {
			locations->push_back(pr.GetLocation());
		}
	};
	switch (pr.type) {
	case ParseResultType::KEYWORD:
		if (pr.Cast<KeywordParseResult>().keyword != ".") {
			append(pr.Cast<KeywordParseResult>().keyword);
		}
		break;
	case ParseResultType::IDENTIFIER:
		append(pr.Cast<IdentifierParseResult>().identifier.GetIdentifierName());
		break;
	case ParseResultType::TOKEN:
		append(pr.Cast<TokenParseResult>().text);
		break;
	case ParseResultType::OPERATOR:
		append(pr.Cast<OperatorParseResult>().operator_token);
		break;
	case ParseResultType::CHOICE:
		CollectTokens(pr.Cast<ChoiceParseResult>().GetResult(), out, locations, literals);
		break;
	case ParseResultType::OPTIONAL: {
		auto &opt = pr.Cast<OptionalParseResult>();
		if (opt.HasResult()) {
			CollectTokens(opt.GetResult(), out, locations, literals);
		}
		break;
	}
	case ParseResultType::REPEAT:
		for (auto &child : pr.Cast<RepeatParseResult>().GetChildren()) {
			CollectTokens(child.get(), out, locations, literals);
		}
		break;
	case ParseResultType::LIST:
		for (auto &child : pr.Cast<ListParseResult>().GetChildren()) {
			CollectTokens(child.get(), out, locations, literals);
		}
		break;
	case ParseResultType::NUMBER:
		if (literals) {
			append(pr.Cast<NumberParseResult>().number);
		}
		break;
	case ParseResultType::STRING:
		if (literals) {
			append("'" + pr.Cast<StringLiteralParseResult>().GetRawString() + "'");
		}
		break;
	default:
		break;
	}
}

//! The number literals under a parse result, in order (CollectTokens leaves them out)
void CollectNumbers(ParseResult &pr, vector<string> &out) {
	switch (pr.type) {
	case ParseResultType::NUMBER:
		out.push_back(pr.Cast<NumberParseResult>().number);
		break;
	case ParseResultType::CHOICE:
		CollectNumbers(pr.Cast<ChoiceParseResult>().GetResult(), out);
		break;
	case ParseResultType::OPTIONAL: {
		auto &opt = pr.Cast<OptionalParseResult>();
		if (opt.HasResult()) {
			CollectNumbers(opt.GetResult(), out);
		}
		break;
	}
	case ParseResultType::REPEAT:
		for (auto &child : pr.Cast<RepeatParseResult>().GetChildren()) {
			CollectNumbers(child.get(), out);
		}
		break;
	case ParseResultType::LIST:
		for (auto &child : pr.Cast<ListParseResult>().GetChildren()) {
			CollectNumbers(child.get(), out);
		}
		break;
	default:
		break;
	}
}

//! spark_strict: only Spark's built-in functions can be called by their plain name
void CheckSparkFunctionName(const string &name, QueryLocation location) {
	auto lower = StringUtil::Lower(name);
	// percentile_cont / percentile_disc are Spark functions (WITHIN GROUP syntax) that SHOW FUNCTIONS does not list, nor
	// timestampadd / timestampdiff (grammar rules in Spark)
	if (!IsSparkFunction(lower) && !StringUtil::StartsWith(lower, "__spark_") && lower != "percentile_cont" &&
	    lower != "percentile_disc" && lower != "timestampadd" && lower != "timestampdiff" && !SparkIsClassFunction(lower)) {
		throw BinderException(location, "[UNRESOLVED_ROUTINE] Cannot resolve function `%s`: it is not a Spark SQL function",
		                      name);
	}
}

//! any(x) / some(x) / every(x): aggregate functions whose names are keywords
ExprPtr TransformKeywordFunction(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	auto name = StringUtil::Lower(Literal(list.GetChild(0)));
	vector<ExprPtr> args;
	for (auto &item : ListItems(list.GetChild(2))) {
		args.push_back(Expr(t, item.get()));
	}
	if ((name == "any" || name == "some") && args.size() != 1) {
		throw BinderException(pr.GetLocation(),
		                      "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `%s` requires 1 parameters but the actual number "
		                      "is %llu. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' "
		                      "for a fix.",
		                      name, (unsigned long long)args.size());
	}
	// these are Spark names already (any, some, every, char, left, right)
	return RewriteFunction(make_uniq<FunctionExpression>(Identifier(name), std::move(args)));
}

//! position(first [AND ...] [OR ...], args...): the comma form of SpPosition / SpPositionNot
ExprPtr PositionCall(PEGTransformer &t, ExprPtr first, ParseResult &and_tails, ParseResult &or_tails,
                     ParseResult &more_args) {
	for (auto &and_tail : RepeatItems(and_tails)) {
		first = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(first),
		                                         Expr(t, AsList(and_tail.get()).GetChild(1)));
	}
	for (auto &or_tail : RepeatItems(or_tails)) {
		first = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(first),
		                                         Expr(t, AsList(or_tail.get()).GetChild(1)));
	}
	vector<ExprPtr> args;
	args.push_back(std::move(first));
	for (auto &arg : RepeatItems(more_args)) {
		args.push_back(Expr(t, AsList(arg.get()).GetChild(1)));
	}
	return RewriteFunction(make_uniq<FunctionExpression>(Identifier("position"), std::move(args)));
}

//! SpPosition <- 'POSITION' '(' SpComparison (SpPositionIn / SpPositionArgs), each form ending with ')'
//! The first operand is parsed once, below the predicates: POSITION(substr IN str) takes a value expression there
//! (Spark's valueExpression, so position('b' IN ('abc')) is not read as an IN list), and position(substr, str[,
//! pos]) continues it to a full expression with SpPositionArgs. Trying the two forms as separate alternatives
//! parsed a nested first operand twice per level (2^depth).
ExprPtr TransformPosition(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	auto first = Expr(t, list.GetChild(2));
	auto &tail = Alt(list.GetChild(3)).Cast<ListParseResult>();
	if (StringUtil::Lower(tail.Name()) == "sppositionin") {
		// SpPositionIn <- 'IN' Expression: position(substr IN str) is Spark's locate(substr, str) (the parser builds
		// StringLocate under that name), with its implicit casts
		vector<ExprPtr> in_args;
		in_args.push_back(std::move(first));
		in_args.push_back(Expr(t, tail.GetChild(1)));
		return RewriteFunction(make_uniq<FunctionExpression>(Identifier("locate"), std::move(in_args)));
	}
	// SpPositionArgs <- SpPredicate? SpAndTail* SpOrTail* SpPositionArg*: the rest of the first argument, with
	// the precedence of SpPredicated / SpAnd / SpOr, then the remaining arguments
	first = ApplyPredicate(t, std::move(first), tail.GetChild(0));
	return PositionCall(t, std::move(first), tail.GetChild(1), tail.GetChild(2), tail.GetChild(3));
}

//! SpPositionNot <- 'POSITION' '(' SpNotPrefix SpAndTail* SpOrTail* SpPositionArg* ')': position(NOT x, ...), whose
//! first argument is Spark's booleanExpression NOT x. It is tried before SpPosition, whose value expression would
//! read DuckDB's `NOT (subquery)` and bind position(NOT (SELECT 1) = 2, ...) as (NOT (SELECT 1)) = 2; when it fails
//! (position(NOT EXISTS (...) IN s), which Spark rejects), SpPosition still reads it as before
ExprPtr TransformPositionNot(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	return PositionCall(t, Expr(t, list.GetChild(2)), list.GetChild(3), list.GetChild(4), list.GetChild(5));
}

//! substr(str FROM pos [FOR len])
//! The spelling of the first token under a parse result (empty when there is none): descends the leftmost path only
string FirstToken(ParseResult &pr) {
	switch (pr.type) {
	case ParseResultType::KEYWORD:
	case ParseResultType::IDENTIFIER:
	case ParseResultType::TOKEN:
	case ParseResultType::OPERATOR: {
		vector<string> tokens;
		CollectTokens(pr, tokens);
		return tokens.empty() ? string() : tokens[0];
	}
	case ParseResultType::CHOICE:
		return FirstToken(pr.Cast<ChoiceParseResult>().GetResult());
	case ParseResultType::OPTIONAL: {
		auto &opt = pr.Cast<OptionalParseResult>();
		return opt.HasResult() ? FirstToken(opt.GetResult()) : string();
	}
	case ParseResultType::REPEAT:
		for (auto &child : pr.Cast<RepeatParseResult>().GetChildren()) {
			auto text = FirstToken(child.get());
			if (!text.empty()) {
				return text;
			}
		}
		return string();
	case ParseResultType::LIST:
		for (auto &child : pr.Cast<ListParseResult>().GetChildren()) {
			auto text = FirstToken(child.get());
			if (!text.empty()) {
				return text;
			}
		}
		return string();
	default:
		return string();
	}
}

ExprPtr TransformSubstrFrom(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	vector<ExprPtr> args;
	args.push_back(Expr(t, list.GetChild(2)));
	args.push_back(Expr(t, list.GetChild(4)));
	if (HasOptional(list.GetChild(5))) {
		args.push_back(Expr(t, AsList(OptionalValue(list.GetChild(5))).GetChild(1)));
	}
	// SUBSTRING(x FROM p) and SUBSTR(x FROM p) are both Spark's substring (the FROM form is parsed to Substring); its
	// INT parameters wrap a BIGINT like the call form's (narrow_int, which the qualified call does not get)
	for (idx_t i = 1; i < args.size(); i++) {
		vector<ExprPtr> checked;
		checked.push_back(std::move(args[i]));
		checked.push_back(ConstantExpression::String("substring:" + to_string(i) + ":" + to_string(args.size())));
		args[i] = SparkCall("narrow_int", SparkCall("check_arg", std::move(checked)));
	}
	return SparkCall("substring", std::move(args));
}

//! SpExtractCall <- 'EXTRACT' '(' List(Expression)? ')': Spark's function form extract(field, source), any expression
//! as the field. It is an alternative of SpecialFunctionExpression after DuckDB's ExtractExpression, so EXTRACT(field
//! FROM source) keeps its rule, and only an unqualified EXTRACT in expression position reaches it: a relation named
//! extract and main.extract(...) do not, and `extract`(...), a function name, is the macro extract (the same
//! date_part). Two arguments are date_part(field, source), named extract(field FROM source) (SparkFunctionNameText);
//! another count is the call extract(...), which RewriteFunction rejects with Spark's WRONG_NUM_ARGS
bool CheckFoldableArguments(ParsedExpression &expr);

template <bool STRICT = false>
ExprPtr TransformExtractCall(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	vector<ExprPtr> args;
	if (HasOptional(list.GetChild(2))) {
		for (auto &item : ListItems(OptionalValue(list.GetChild(2)))) {
			args.push_back(Expr(t, item.get()));
		}
	}
	auto name = args.size() == 2 ? "date_part" : "extract";
	auto result = make_uniq<FunctionExpression>(Identifier(name), std::move(args));
	if (pr.GetOffset().IsValid()) {
		// at the EXTRACT token, like DuckDB's ExtractExpression: the column name reads the call from there
		result->SetQueryLocation(pr.GetLocation());
	}
	if (STRICT && result->GetArguments().size() == 2) {
		// spark_strict: a field Spark does not fold (nullif('day', 'day'), a column) fails analysis, as for a call of
		// date_part (StrictFunctionCallPost, which SpecialFunctionExpression does not go through)
		CheckFoldableArguments(*result);
	}
	return std::move(result);
}

//! int(x), string(x), date(x), ...: shorthand casts
ExprPtr TransformCastFunction(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	auto name = StringUtil::Upper(Literal(list.GetChild(0)));
	static const unordered_map<string, string> types = {
	    {"INT", "INTEGER"},    {"INTEGER", "INTEGER"}, {"BIGINT", "BIGINT"}, {"SMALLINT", "SMALLINT"},
	    {"TINYINT", "TINYINT"}, {"DOUBLE", "DOUBLE"},  {"FLOAT", "FLOAT"},   {"STRING", "VARCHAR"},
	    {"BOOLEAN", "BOOLEAN"}, {"DATE", "DATE"},      {"TIMESTAMP", "TIMESTAMP"}, {"BINARY", "BLOB"}};
	unique_ptr<TypeExpression> type;
	if (name == "DECIMAL") {
		vector<ExprPtr> mods;
		mods.push_back(ConstantExpression::Integer(10));
		mods.push_back(ConstantExpression::Integer(0));
		type = make_uniq<TypeExpression>(Identifier("DECIMAL"), std::move(mods));
	} else {
		type = make_uniq<TypeExpression>(Identifier(types.at(name)), vector<ExprPtr>());
	}
	auto value = Expr(t, list.GetChild(2));
	// CAST(CAST(NULL AS T) AS T): the same type for the binder; the name builder reads the nesting as "a shorthand
	// cast", which Spark's FunctionRegistry builds without the USER_SPECIFIED_CAST tag (so the name is the argument's)
	auto inner = make_uniq<CastExpression>(unique_ptr_cast<ParsedExpression, TypeExpression>(type->Copy()),
	                                       ConstantExpression::Null());
	auto null_of_type = make_uniq<CastExpression>(std::move(type), std::move(inner));
	return SparkCall("cast_value", std::move(value), std::move(null_of_type));
}

//! cast_value(x, CAST(CAST(NULL AS T) AS T)): a shorthand cast (int(x), string(x), ...), see TransformCastFunction
bool IsShorthandCast(const FunctionExpression &func) {
	auto &args = func.GetArguments();
	if (args.size() != 2 || args[1].GetExpression().GetExpressionClass() != ExpressionClass::CAST) {
		return false;
	}
	return args[1].GetExpression().Cast<CastExpression>().Child().GetExpressionClass() == ExpressionClass::CAST;
}

string DefaultFieldName(const ParsedExpression &expr, idx_t index) {
	if (!expr.GetAlias().empty()) {
		return expr.GetAlias().GetIdentifierName();
	}
	if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &colref = expr.Cast<ColumnRefExpression>();
		return colref.GetColumnName().GetIdentifierName();
	}
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		// (x).a and x['a'] (Spark's UnresolvedExtractValue with a string literal): the string
		auto &func = expr.Cast<FunctionExpression>();
		auto name = func.FunctionName().GetIdentifierName();
		if ((StringUtil::CIEquals(name, "get_field") || StringUtil::CIEquals(name, "subscript") ||
		     StringUtil::CIEquals(name, "void_subscript")) &&
		    func.GetArguments().size() == 2 &&
		    func.GetArguments()[1].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
			auto &literal = func.GetArguments()[1].GetExpression().Cast<ConstantExpression>().GetLiteral();
			if (literal.kind == LiteralKind::STRING) {
				return literal.text;
			}
			if (StringUtil::CIEquals(name, "get_field")) {
				return func.GetArguments()[1].GetExpression().ToString();
			}
		}
	}
	return "col" + to_string(index + 1);
}

ExprPtr StructPack(vector<pair<string, ExprPtr>> fields) {
	vector<FunctionArgument> args;
	for (auto &field : fields) {
		args.emplace_back(Identifier(field.first), std::move(field.second));
	}
	return make_uniq<FunctionExpression>(Identifier("struct_pack"), std::move(args));
}

//! Spark's row constructor `(a, b, ...)` (DuckDB's row(), two or more items) is a struct whose field names CreateStruct
//! derives from the written items (AstBuilder.visitRowConstructor): a column's name, the key of x['k'] / (x).k, an
//! alias, else col<i>. Applied to a lambda body before its parameters are substituted (spark_grammar.cpp) and to the
//! select list (spark_semantics.cpp). The operands of IN and of comparisons stay DuckDB's unnamed rows, which match
//! by position like Spark; so do GROUP BY / GROUPING SETS lists, which are not visited. A repeated name (x, x) keeps
//! the unnamed row: a DuckDB STRUCT cannot repeat a field name.
void NameRows(ExprPtr &expr);
void NameRow(ExprPtr &expr);

bool IsRowCall(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &func = expr.Cast<FunctionExpression>();
	return func.FunctionName() == Identifier("row") && func.GetQualifiedName().Schema().empty();
}

//! An operand of IN or of a comparison: a row there stays a row (matched by position), its items are still visited
void NameOperand(ExprPtr &expr) {
	if (IsRowCall(*expr)) {
		for (auto &arg : expr->Cast<FunctionExpression>().GetArgumentsMutable()) {
			NameRows(arg.GetExpressionMutable());
		}
		return;
	}
	NameRows(expr);
}

//! A row(...) of two or more items as struct_pack(name := ...), kept out of NameRows' frame
void NameRow(ExprPtr &expr) {
	auto &func = expr->Cast<FunctionExpression>();
	vector<string> names;
	case_insensitive_set_t seen;
	bool unique = true;
	for (auto &arg : func.GetArguments()) {
		names.push_back(DefaultFieldName(arg.GetExpression(), names.size()));
		// an empty name (m['']): DuckDB's struct_pack reads it as a positional argument
		unique = unique && !names.back().empty() && seen.insert(names.back()).second;
	}
	for (auto &arg : func.GetArgumentsMutable()) {
		NameRows(arg.GetExpressionMutable());
	}
	if (!unique) {
		return;
	}
	vector<pair<string, ExprPtr>> fields;
	for (idx_t i = 0; i < names.size(); i++) {
		fields.emplace_back(std::move(names[i]), std::move(func.GetArgumentsMutable()[i].GetExpressionMutable()));
	}
	auto alias = expr->GetAlias();
	auto location = expr->GetQueryLocation();
	expr = StructPack(std::move(fields));
	expr->SetAlias(alias);
	expr->SetQueryLocation(location);
}

void NameRows(ExprPtr &expr) {
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::SUBQUERY:
		return;
	case ExpressionClass::LAMBDA:
		// `(x, y) -> body`: the parameter list is a row too
		NameRows(expr->Cast<LambdaExpression>().RightMutable());
		return;
	case ExpressionClass::COMPARISON:
		ParsedExpressionIterator::EnumerateChildren(*expr, [](ExprPtr &child) { NameOperand(child); });
		return;
	case ExpressionClass::OPERATOR:
		if (expr->GetExpressionType() == ExpressionType::COMPARE_IN ||
		    expr->GetExpressionType() == ExpressionType::COMPARE_NOT_IN) {
			ParsedExpressionIterator::EnumerateChildren(*expr, [](ExprPtr &child) { NameOperand(child); });
			return;
		}
		break;
	case ExpressionClass::FUNCTION: {
		auto &func = expr->Cast<FunctionExpression>();
		auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		if (name == "in_list_value" || (StringUtil::StartsWith(name, "cmp_") &&
		                                 StringUtil::CIEquals(func.GetQualifiedName().Schema().GetIdentifierName(),
		                                                      SPARK_SCHEMA))) {
			for (auto &arg : func.GetArgumentsMutable()) {
				NameOperand(arg.GetExpressionMutable());
			}
			return;
		}
		if (IsRowCall(func) && func.GetArguments().size() >= 2) {
			NameRow(expr);
			return;
		}
		if ((name == "aggregate" || name == "reduce") && func.GetArguments().size() >= 3 &&
		    (func.GetQualifiedName().Schema().empty() ||
		     StringUtil::CIEquals(func.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA))) {
			// ArrayAggregate casts the merge lambda's result to the accumulator's type, which it must equal
			// structurally (DataType.equalsStructurally: field names do not count): a row returned there stays a row
			// (cast by position), its items are still visited
			auto &args = func.GetArgumentsMutable();
			for (idx_t i = 0; i < args.size(); i++) {
				auto &arg = args[i].GetExpressionMutable();
				if (i == 2 && arg->GetExpressionClass() == ExpressionClass::LAMBDA) {
					// any other struct is made positional by WrapArgTypeChecks (unname_struct)
					NameOperand(arg->Cast<LambdaExpression>().RightMutable());
				} else {
					NameRows(arg);
				}
			}
			return;
		}
		break;
	}
	default:
		break;
	}
	ParsedExpressionIterator::EnumerateChildren(*expr, [](ExprPtr &child) { NameRows(child); });
}

//! Where the statement text being parsed again has a column that stands for a star with the column before it
//! (SparkParseExpandedStatement)
static set<idx_t> &ExpandedStarColumns() {
	static thread_local set<idx_t> columns;
	return columns;
}

//! SpStructCtor <- 'STRUCT' '(' List(SpStructArg)? ')' ; SpStructArg <- SpExpression SpAsAlias?
ExprPtr TransformStructCtor(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	vector<pair<string, ExprPtr>> fields;
	if (HasOptional(list.GetChild(2))) {
		idx_t index = 0;
		for (auto &item_ref : ListItems(OptionalValue(list.GetChild(2)))) {
			auto &item = AsList(item_ref.get());
			auto expr = Expr(t, item.GetChild(0));
			string name;
			if (HasOptional(item.GetChild(1))) {
				name = t.Transform<string>(AsList(OptionalValue(item.GetChild(1))).GetChild(1));
			} else {
				name = DefaultFieldName(*expr, index);
			}
			fields.emplace_back(name, std::move(expr));
			// (Spark names a field colN by its place among the arguments as written, where a star is one)
			auto location = item_ref.get().GetLocation();
			if (!location.IsValid() || !ExpandedStarColumns().count(location.offset)) {
				index++;
			}
		}
	}
	// (a repeated name, struct(x, x) or struct(1 AS a, 2 AS a), is Spark's too: CreateStruct keeps both fields; each
	// is named by its placeholder, as named_struct's)
	vector<string> names;
	for (auto &field : fields) {
		names.push_back(field.first);
	}
	SparkStructFieldNames(names);
	for (idx_t i = 0; i < fields.size(); i++) {
		fields[i].first = names[i];
	}
	bool star = false;
	for (auto &field : fields) {
		star = star || field.second->GetExpressionClass() == ExpressionClass::STAR;
	}
	auto packed = StructPack(std::move(fields));
	if (star) {
		if (auto call = StarCall(t, pr, *packed)) {
			return call;
		}
	}
	return packed;
}

//===----------------------------------------------------------------------===//
// Lambda helpers for higher-order functions
//===----------------------------------------------------------------------===//
ExprPtr ColRef(const string &name) {
	return make_uniq<ColumnRefExpression>(Identifier(name));
}

ExprPtr Operator(const string &op, ExprPtr a, ExprPtr b) {
	vector<ExprPtr> args;
	args.push_back(std::move(a));
	args.push_back(std::move(b));
	auto result = make_uniq<FunctionExpression>(Identifier(op), std::move(args));
	result->IsOperatorMutable() = true;
	return std::move(result);
}

ExprPtr DuckCall(const string &name, ExprPtr a) {
	vector<ExprPtr> args;
	args.push_back(std::move(a));
	return DuckCall(name, std::move(args));
}

ExprPtr DuckCall(const string &name, ExprPtr a, ExprPtr b) {
	vector<ExprPtr> args;
	args.push_back(std::move(a));
	args.push_back(std::move(b));
	return DuckCall(name, std::move(args));
}

bool ContainsSubquery(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		found = found || ContainsSubquery(child);
	});
	return found;
}

bool ContainsLambda(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::LAMBDA) {
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return false;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		found = found || ContainsLambda(child);
	});
	return found;
}

bool ContainsWindow(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return false;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		found = found || ContainsWindow(child);
	});
	return found;
}

ExprPtr MakeLambda(vector<string> params, ExprPtr body) {
	auto lambda = make_uniq<LambdaExpression>(std::move(params), std::move(body));
	lambda->GetLambdaSyntaxTypeMutable() = LambdaSyntaxType::LAMBDA_KEYWORD;
	return std::move(lambda);
}

//! Splits a lambda argument into its parameter names and body
bool LambdaParts(ParsedExpression &expr, vector<string> &params, ExprPtr &body) {
	if (expr.GetExpressionClass() != ExpressionClass::LAMBDA) {
		return false;
	}
	auto &lambda = expr.Cast<LambdaExpression>();
	string error;
	for (auto &colref : lambda.ExtractColumnRefExpressions(error)) {
		params.push_back(colref.get().Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
	}
	body = lambda.Right().Copy();
	NameRows(body);
	return error.empty();
}

//! Replaces references to the lambda parameter `name` in `expr`
void Substitute(ExprPtr &expr, const string &name, const ParsedExpression &replacement) {
	if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &colref = expr->Cast<ColumnRefExpression>();
		if (!colref.IsQualified() && StringUtil::CIEquals(colref.GetColumnName().GetIdentifierName(), name)) {
			expr = replacement.Copy();
			return;
		}
		auto &names = colref.ColumnNames();
		if (names.size() > 1 && StringUtil::CIEquals(names[0].GetIdentifierName(), name)) {
			// l.field.sub: the parameter is a struct value
			ExprPtr result = replacement.Copy();
			for (idx_t i = 1; i < names.size(); i++) {
				result = DuckCall("struct_extract", std::move(result), ConstantExpression::String(names[i].GetIdentifierName()));
			}
			expr = std::move(result);
			return;
		}
	}
	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](unique_ptr<ParsedExpression> &child) { Substitute(child, name, replacement); });
}

//! The lambda argument at `index` with its parameters replaced by the given expressions
ExprPtr InlineLambda(vector<ExprPtr> &args, idx_t index, const char *function, vector<ExprPtr> replacements) {
	if (index >= args.size()) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] %s expects a lambda function argument", function);
	}
	vector<string> params;
	ExprPtr body;
	if (!LambdaParts(*args[index], params, body)) {
		// an expression without a lambda is a function of no parameter (LambdaFunction.identity's kind: the analyzer
		// gives it hidden ones): map_filter(m, true)
		body = std::move(args[index]);
	}
	if (params.size() > replacements.size()) {
		throw BinderException("%s: the lambda function takes too many arguments", function);
	}
	for (idx_t i = 0; i < params.size(); i++) {
		Substitute(body, params[i], *replacements[i]);
	}
	return body;
}

ExprPtr StructField(const string &var, const string &field) {
	return DuckCall("struct_extract", ColRef(var), ConstantExpression::String(field));
}

//===----------------------------------------------------------------------===//
// Function call hook: route Spark functions to the spark schema; rewrite variadic generators
//===----------------------------------------------------------------------===//
grammar_transform_process_function_t original_function_transform;

ExprPtr GeneratorUnnest(ExprPtr list_of_structs) {
	// unnest reads its options from the alias of the argument
	vector<ExprPtr> args;
	args.push_back(std::move(list_of_structs));
	auto recursive = ConstantExpression::Boolean(true);
	recursive->SetAlias(Identifier("recursive"));
	args.push_back(std::move(recursive));
	auto max_depth = ConstantExpression::Integer(2);
	max_depth->SetAlias(Identifier("max_depth"));
	args.push_back(std::move(max_depth));
	return make_uniq<FunctionExpression>(Identifier("unnest"), std::move(args));
}

vector<ExprPtr> TakeArguments(FunctionExpression &func) {
	vector<ExprPtr> result;
	for (auto &arg : func.GetArgumentsMutable()) {
		result.push_back(std::move(arg.GetExpressionMutable()));
	}
	return result;
}

//! The key of a comparator lambda `(l, r) -> CASE WHEN f(l) < f(r) THEN -1 WHEN f(l) > f(r) THEN 1 ELSE 0 END`
//! (either order of the branches, or with the results swapped for a descending sort).
string StripSpaces(string text) {
	string out;
	for (auto c : text) {
		if (c != ' ' && c != '(' && c != ')') {
			out += c;
		}
	}
	return out;
}

//! `text` with the word `from` replaced by `to`
string ReplaceWord(const string &text, const string &from, const string &to) {
	string out;
	for (idx_t i = 0; i < text.size();) {
		bool boundary_before = i == 0 || !(isalnum(uint8_t(text[i - 1])) || text[i - 1] == '_' || text[i - 1] == '.');
		if (boundary_before && text.compare(i, from.size(), from) == 0) {
			auto after = i + from.size();
			if (after >= text.size() || !(isalnum(uint8_t(text[after])) || text[after] == '_')) {
				out += to;
				i = after;
				continue;
			}
		}
		out += text[i++];
	}
	return out;
}

bool MentionsWord(const string &text, const string &word) {
	return ReplaceWord(text, word, "\x01") != text;
}

bool MatchSortComparator(ParsedExpression &lambda, bool &descending, ExprPtr &key, string &key_param) {
	vector<string> params;
	ExprPtr body;
	if (!LambdaParts(lambda, params, body) || params.size() != 2 ||
	    body->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &outer = body->Cast<FunctionExpression>();
	if (StringUtil::Lower(outer.FunctionName().GetIdentifierName()) != "case_when" || outer.GetArguments().size() != 5 ||
	    StripSpaces(outer.GetArguments()[4].GetExpression().ToString()) != "0") {
		return false;
	}
	struct Branch {
		bool less;
		bool negative;
		string left, right;
		ExprPtr left_expr;
	};
	Branch branches[2];
	for (idx_t b = 0; b < 2; b++) {
		auto &condition = outer.GetArguments()[b * 2].GetExpression();
		if (condition.GetExpressionClass() != ExpressionClass::FUNCTION) {
			return false;
		}
		auto &compare = condition.Cast<FunctionExpression>();
		auto compare_name = StringUtil::Lower(compare.FunctionName().GetIdentifierName());
		if ((compare_name != "cmp_lt" && compare_name != "cmp_gt") || compare.GetArguments().size() != 2) {
			return false;
		}
		auto value = StripSpaces(outer.GetArguments()[b * 2 + 1].GetExpression().ToString());
		if (value != "1" && value != "-1") {
			return false;
		}
		branches[b].less = compare_name == "cmp_lt";
		branches[b].negative = value == "-1";
		branches[b].left = compare.GetArguments()[0].GetExpression().ToString();
		branches[b].right = compare.GetArguments()[1].GetExpression().ToString();
		branches[b].left_expr = compare.GetArguments()[0].GetExpression().Copy();
	}
	// both branches compare the same pair, in opposite directions with opposite results
	if (branches[0].left != branches[1].left || branches[0].right != branches[1].right ||
	    branches[0].less == branches[1].less || branches[0].negative == branches[1].negative) {
		return false;
	}
	auto &first = branches[0];
	// "x < y gives -1" or "x > y gives 1" sorts x before y: ascending in x
	bool ascending_in_left = first.less == first.negative;
	auto left = first.left, right = first.right;
	auto left_expr = std::move(first.left_expr);
	auto &p1 = params[0], &p2 = params[1];
	string param;
	if (MentionsWord(left, p1) && !MentionsWord(left, p2) && ReplaceWord(left, p1, p2) == right) {
		param = p1;
	} else if (MentionsWord(left, p2) && !MentionsWord(left, p1) && ReplaceWord(left, p2, p1) == right) {
		// f(r) compared with f(l): the sort direction flips
		param = p2;
		ascending_in_left = !ascending_in_left;
	} else {
		return false;
	}
	if (!MentionsWord(left, param)) {
		return false;
	}
	descending = !ascending_in_left;
	key = std::move(left_expr);
	key_param = param;
	return true;
}

void WrapArgTypeChecks(ParsedExpression &expr, bool strict, const string *lower_name = nullptr);

//! percentile_disc / percentile_cont(p) WITHIN GROUP (ORDER BY x) OVER (PARTITION BY ...): the list of the window's
//! sorted non-NULL values, picked like the aggregate form; Spark allows no ORDER BY or frame in the window
ExprPtr RewritePercentileDiscWindow(ExprPtr expr) {
	auto &window = expr->Cast<WindowExpression>();
	auto function = StringUtil::Lower(window.FunctionName().GetIdentifierName());
	if ((function != "percentile_disc" && function != "percentile_cont") || window.ArgOrders().size() != 1 ||
	    window.GetArguments().size() != 1) {
		return expr;
	}
	// a frame left out is RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW (a written default is not told apart)
	// or ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING, the frame Spark gives a window without ORDER BY
	// (ResolveWindowFrame), which it also accepts written out
	bool whole_partition = window.WindowEnd() == WindowBoundary::CURRENT_ROW_RANGE ||
	                       window.WindowEnd() == WindowBoundary::UNBOUNDED_FOLLOWING;
	if (!window.OrderBy().empty() || window.WindowStart() != WindowBoundary::UNBOUNDED_PRECEDING || !whole_partition ||
	    window.WindowExclude() != WindowExcludeMode::NO_OTHER) {
		throw BinderException("[INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC] Cannot specify ORDER BY or a window frame "
		                      "for %s.",
		                      function);
	}
	auto alias = expr->GetAlias();
	auto fraction = std::move(window.GetArgumentsMutable()[0].GetExpressionMutable());
	auto key = window.ArgOrders()[0].expression->Copy();
	auto not_null = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, key->Copy());
	window.GetArgumentsMutable().clear();
	window.GetArgumentsMutable().emplace_back(std::move(key));
	window.ArgOrdersMutable()[0].null_order = OrderByNullType::NULLS_LAST;
	if (window.Filter()) {
		window.FilterMutable() = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
		                                                          std::move(window.FilterMutable()), std::move(not_null));
	} else {
		window.FilterMutable() = std::move(not_null);
	}
	window.SetFunctionName("list");
	expr->SetAlias(Identifier());
	auto result = SparkCall("percentile_result", SparkCall(function + "_pick", std::move(expr), std::move(fraction)));
	result->SetAlias(alias);
	return result;
}

//! percentile_cont(p) WITHIN GROUP (ORDER BY x [DESC]) OVER (PARTITION BY ...): quantile_cont(x, p) over the window
//! (1 - p for DESC); Spark allows no ORDER BY in the window and no frame but ROWS UNBOUNDED .. UNBOUNDED
//! (CheckAnalysis INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC; a RANGE frame of the same bounds is not told apart here)
ExprPtr RewritePercentileContWindow(ExprPtr expr) {
	auto &window = expr->Cast<WindowExpression>();
	if (window.ArgOrders().size() != 1 || window.GetArguments().size() != 1) {
		return expr;
	}
	bool default_frame =
	    window.WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING && window.WindowEnd() == WindowBoundary::CURRENT_ROW_RANGE;
	bool whole_frame =
	    window.WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING && window.WindowEnd() == WindowBoundary::UNBOUNDED_FOLLOWING;
	if (!window.OrderBy().empty() || !(default_frame || whole_frame) ||
	    window.WindowExclude() != WindowExcludeMode::NO_OTHER) {
		throw BinderException("[INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC] Cannot specify ORDER BY or a window frame "
		                      "for percentile_cont.");
	}
	auto fraction = std::move(window.GetArgumentsMutable()[0].GetExpressionMutable());
	auto &order = window.ArgOrdersMutable()[0];
	auto key = order.expression->Copy();
	if (order.type == OrderType::DESCENDING) {
		vector<ExprPtr> minus;
		minus.push_back(make_uniq<ConstantExpression>(Literal::Integer(1)));
		minus.push_back(std::move(fraction));
		fraction = make_uniq<FunctionExpression>(Identifier("-"), std::move(minus));
	}
	window.GetArgumentsMutable().clear();
	window.GetArgumentsMutable().emplace_back(std::move(key));
	window.GetArgumentsMutable().emplace_back(std::move(fraction));
	window.ArgOrdersMutable().clear();
	window.SetFunctionName("quantile_cont");
	return expr;
}

//! Spark's ConstantFolding.hasNoSideEffect for the operands of a constructor, as far as Spark's optimizer still sees
//! them when the rule runs: a literal, a cast (only without ANSI: `cast` is set, the binder checks), or a nested
//! array / map / struct constructor of such. A column is not folded here: over an inline table (VALUES) Spark's
//! ConvertToLocalRelation has already evaluated the constructor (so its errors stay)
bool ConstructorOperandHasNoSideEffect(const ParsedExpression &expr, bool &cast, idx_t depth = 0) {
	if (depth > 64) {
		return false;
	}
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::CONSTANT:
		return true;
	case ExpressionClass::FUNCTION: {
		auto &func = expr.Cast<FunctionExpression>();
		auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		auto &args = func.GetArguments();
		bool spark = StringUtil::CIEquals(func.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA);
		if (spark && (name == "typed_literal" || name == "floating_literal")) {
			return true; // 1L, 1.5D
		}
		if (spark && name == "cast_value" && args.size() == 2 &&
		    args[1].GetExpression().GetExpressionClass() == ExpressionClass::CAST) {
			if (args[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT &&
			    args[1].GetExpression().Cast<CastExpression>().TargetType().GetTypeName().GetIdentifierName() ==
			        "DECIMAL") {
				return true; // a decimal literal (1.5)
			}
			if (args[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT &&
			    args[0].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().IsNull()) {
				// CAST(NULL AS type): NullPropagation makes it a NULL literal before ConstantFolding, under ANSI too
				// (size(map(CAST(NULL AS STRING), 1)) is 1, live 3.5.10)
				return true;
			}
			cast = true; // CAST(x AS type)
			return ConstructorOperandHasNoSideEffect(args[0].GetExpression(), cast, depth + 1);
		}
		bool constructor = (spark && (name == "array" || name == "map_from_arrays" || name == "map_ctor")) ||
		                   (func.GetQualifiedName().Schema().empty() && name == "struct_pack");
		if (!constructor || func.Distinct() || func.Filter()) {
			return false;
		}
		for (auto &arg : args) {
			if (!ConstructorOperandHasNoSideEffect(arg.GetExpression(), cast, depth + 1)) {
				return false;
			}
		}
		return true;
	}
	default:
		return false;
	}
}

//! size / cardinality of array(...) or map(...) whose operands have no side effect: Spark's ConstantFolding replaces
//! it with the number of elements (map(1, 'a', 1, 'b') has size 2, even under mapKeyDedupPolicy=EXCEPTION), which
//! spark.size_of_constructor returns after binding the constructor (its analysis errors stay). Not folded (Spark's
//! optimizer sees other operands then): columns, and a constructor read through a subquery (CollapseProject)
ExprPtr FoldSizeOfConstructor(FunctionExpression &func, const string &name) {
	auto &args = func.GetArgumentsMutable();
	if (args.size() != 1 || !args[0].GetName().empty() || func.Distinct() || func.Filter()) {
		return nullptr;
	}
	// spark_strict wraps the argument in its type check (check_arg(x, 'size', 0)): the constructor is inside, and the
	// check stays (it is bound with the constructor)
	const ParsedExpression *arg = &args[0].GetExpression();
	if (arg->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &wrapper = arg->Cast<FunctionExpression>();
		if (StringUtil::CIEquals(wrapper.FunctionName().GetIdentifierName(), "check_arg") &&
		    StringUtil::CIEquals(wrapper.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA) &&
		    !wrapper.GetArguments().empty()) {
			arg = &wrapper.GetArguments()[0].GetExpression();
		}
	}
	if (arg->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return nullptr;
	}
	auto &ctor = arg->Cast<FunctionExpression>();
	auto ctor_name = StringUtil::Lower(ctor.FunctionName().GetIdentifierName());
	bool cast = false;
	if (!StringUtil::CIEquals(ctor.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA) ||
	    (ctor_name != "array" && ctor_name != "map_from_arrays" && ctor_name != "map_ctor") || !ConstructorOperandHasNoSideEffect(ctor, cast)) {
		return nullptr;
	}
	int64_t count;
	if (ctor_name == "array") {
		count = int64_t(ctor.GetArguments().size());
	} else {
		if (ctor.GetArguments().size() != 2) {
			return nullptr;
		}
		auto &keys = ctor.GetArguments()[0].GetExpression();
		// only map(k, v, ...), which the grammar builds as map_from_arrays(array(k...), array(v...)) with no source
		// location: Spark evaluates a written map_from_arrays (DUPLICATED_MAP_KEY under the default policy)
		if (keys.GetExpressionClass() != ExpressionClass::FUNCTION || keys.GetQueryLocation().IsValid() ||
		    !StringUtil::CIEquals(keys.Cast<FunctionExpression>().FunctionName().GetIdentifierName(), "array")) {
			return nullptr;
		}
		count = int64_t(keys.Cast<FunctionExpression>().GetArguments().size());
	}
	vector<ExprPtr> call_args;
	call_args.push_back(std::move(args[0].GetExpressionMutable()));
	call_args.push_back(ConstantExpression::Integer(int32_t(count)));
	call_args.push_back(ConstantExpression::String(name));
	call_args.push_back(ConstantExpression::Boolean(cast));
	auto result = SparkCall("size_of_constructor", std::move(call_args));
	result->SetAlias(func.GetAlias());
	return result;
}

bool SparkNameText(const ParsedExpression &expr, string &out);

//! The alias of the null-safe equalities decode(x, k, v, ...) is rewritten to: tells its name from a written CASE's
static constexpr const char *DECODE_CONDITION = "__spark_decode";

ExprPtr RewriteFunction(ExprPtr expr) {
	if (expr->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return expr;
	}
	auto &func = expr->Cast<FunctionExpression>();
	auto &qname = func.GetQualifiedName();
	auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
	if ((name == "percentile_approx" || name == "approx_percentile") && func.Distinct() &&
	    (qname.Catalog().empty() || StringUtil::CIEquals(qname.Catalog().GetIdentifierName(), SYSTEM_CATALOG)) &&
	    (qname.Schema().empty() || StringUtil::CIEquals(qname.Schema().GetIdentifierName(), SPARK_SCHEMA)) &&
	    (func.GetArguments().size() == 2 || func.GetArguments().size() == 3) && !func.Filter() &&
	    (!func.OrderBy() || func.OrderBy()->orders.empty())) {
		// percentile_approx(DISTINCT x, p[, accuracy]): the macro takes no DISTINCT. The same form over the distinct
		// values: ignore_args(quantile_disc(DISTINCT x, percentile_accuracy(p, a)), <the macro's accuracy check>),
		// with the declared-type checks of the call's arguments and the written name kept for the column name
		auto plain = make_uniq<FunctionExpression>(Identifier(name), TakeArguments(func));
		WrapArgTypeChecks(*plain, false, &name);
		auto args = TakeArguments(*plain);
		auto accuracy = args.size() == 3 ? std::move(args[2]) : ConstantExpression::Integer(10000);
		vector<ExprPtr> picked;
		picked.push_back(std::move(args[0]));
		picked.push_back(SparkCall("percentile_accuracy", std::move(args[1]), accuracy->Copy()));
		auto quantile = make_uniq<FunctionExpression>(Identifier("quantile_disc"), std::move(picked));
		quantile->DistinctMutable() = true;
		vector<ExprPtr> check;
		check.push_back(std::move(accuracy));
		check.push_back(ConstantExpression::String(name));
		check.push_back(ConstantExpression::Integer(2));
		check.push_back(ConstantExpression::String("UNEXPECTED_INPUT_TYPE"));
		auto result = SparkCall("ignore_args", std::move(quantile),
		                        SparkCall("as_long", SparkCall("strict_no_interval", std::move(check))));
		result->SetAlias(expr->GetAlias());
		return result;
	}
	if (!qname.Schema().empty() || !qname.Catalog().empty()) {
		return expr;
	}
	if (name == "extract" && func.GetArguments().size() != 2) {
		// extract(...) with another number of arguments than (field, source) (SpExtractCall or `extract`(...))
		throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `extract` requires 2 parameters but the actual "
		                      "number is %llu. Please, refer to "
		                      "'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix.",
		                      (unsigned long long)func.GetArguments().size());
	}
	if (name == "size" || name == "cardinality") {
		if (auto folded = FoldSizeOfConstructor(func, name)) {
			return folded;
		}
	}
	// every call, including those built by the grammar's own rules (position, overlay, left / right, char, any / some /
	// every), gets its declared-type checks here, once (the strict post hook wraps the golden-derived slots before)
	bool macro_aggregate = (func.Distinct() || func.Filter()) && !func.ExportState() &&
	                       (!func.OrderBy() || func.OrderBy()->orders.empty()) && IsSparkMacroAggregate(name);
	if (macro_aggregate && IsSubqueryMacro(name)) {
		// an argument with a subquery goes to the macro's subquery variant (and its errors), as without modifiers
		for (auto &argument : func.GetArguments()) {
			macro_aggregate = macro_aggregate && !ContainsSubquery(argument.GetExpression());
		}
	}
	// the call as written, for its name when Spark's cannot be built (a `?` parameter): DuckDB's text of the call
	auto written_call = macro_aggregate ? expr->ToString() : string();
	WrapNullTypedArguments(name, func.GetArgumentsMutable(), true);
	WrapArgTypeChecks(*expr, false, &name);
	WrapNullTypedArguments(name, func.GetArgumentsMutable(), false);
	if (macro_aggregate) {
		// DuckDB rejects DISTINCT and FILTER on a macro: the body, with them on its aggregates, in a marker that keeps
		// the call's column name (bound to the body)
		string text;
		bool named;
		if (name == "array_agg") {
			// Spark's ArrayAgg is CollectList (RuntimeReplaceable) and prints as collect_list
			auto renamed = expr->Copy();
			renamed->Cast<FunctionExpression>().SetQualifiedName(QualifiedName(Identifier("collect_list")));
			named = SparkNameText(*renamed, text);
		} else {
			named = SparkNameText(*expr, text);
		}
		if (auto expanded = ExpandSparkMacroAggregate(name, func)) {
			auto result = SparkCall("macro_aggregate", std::move(expanded),
			                        ConstantExpression::String(named ? text : written_call));
			// unnamed (a `?` parameter): the call's own text names the column, not the marker's
			result->SetAlias(expr->GetAlias().empty() && !named ? Identifier(written_call) : expr->GetAlias());
			result->SetQueryLocation(expr->GetQueryLocation());
			return result;
		}
	}
	if (name == "mode" && func.GetArguments().size() == 1 && !func.Distinct() && !func.Filter() &&
	    (!func.OrderBy() || func.OrderBy()->orders.empty())) {
		// mode(x): the counts of the values (histogram) and Spark's pick of the most frequent (mode_pick: a tie goes
		// to the first value in its OpenHashMap's slot order); DuckDB's mode breaks ties otherwise
		auto args = TakeArguments(func);
		vector<ExprPtr> counted;
		counted.push_back(SparkCall("zero_mark", std::move(args[0])));
		auto result =
		    SparkCall("mode_pick", make_uniq<FunctionExpression>(Identifier("histogram"), std::move(counted)));
		result->SetAlias(expr->GetAlias());
		return result;
	}
	if ((name == "quantile_disc" || name == "quantile_cont") && func.OrderBy() && func.OrderBy()->orders.size() == 1 &&
	    func.GetArguments().size() == 1 && !func.Distinct()) {
		// percentile_disc / percentile_cont(p) WITHIN GROUP (ORDER BY x): Spark's PercentileDisc / PercentileCont pick
		// from the sorted non-NULL values (spark.percentile_disc_pick, which also has the legacy formula;
		// spark.percentile_cont_pick, which also takes ANSI intervals); the result is a DOUBLE for numbers
		auto key = func.OrderBy()->orders[0].expression->Copy();
		auto not_null = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, key->Copy());
		vector<ExprPtr> list_args;
		list_args.push_back(std::move(key));
		auto values = make_uniq<FunctionExpression>(Identifier("list"), std::move(list_args));
		auto order = make_uniq<OrderModifier>();
		auto &node = func.OrderBy()->orders[0];
		order->orders.emplace_back(node.type, OrderByNullType::NULLS_LAST, node.expression->Copy());
		values->OrderByMutable() = std::move(order);
		if (func.Filter()) {
			values->FilterMutable() = make_uniq<ConjunctionExpression>(
			    ExpressionType::CONJUNCTION_AND, std::move(func.FilterMutable()), std::move(not_null));
		} else {
			values->FilterMutable() = std::move(not_null);
		}
		auto alias = expr->GetAlias();
		auto fraction = std::move(func.GetArgumentsMutable()[0].GetExpressionMutable());
		auto pick = name == "quantile_disc" ? "percentile_disc_pick" : "percentile_cont_pick";
		auto result = SparkCall("percentile_result", SparkCall(pick, std::move(values), std::move(fraction)));
		result->SetAlias(alias);
		return result;
	}
	if ((name == "greatest" || name == "least") && func.GetArguments().size() >= 2 && !func.Distinct() &&
	    !func.Filter()) {
		// arrays / structs with NULL elements / fields are ordered like Spark's (bind time: spark.greatest_value)
		return SparkCall(name + "_value", TakeArguments(func));
	}
	// calls generated by the tokenizer's rewrites (window, session_window); they bypass the strict name check
	if (name == "__spark_unnest" || name == "__spark_struct_pack") {
		func.SetFunctionName(name.substr(8));
		for (auto &arg : func.GetArgumentsMutable()) {
			auto &argument = arg.GetExpressionMutable();
			if (argument->GetExpressionClass() == ExpressionClass::STAR) {
				// struct_pack(t.*): the row of t as a struct, i.e. struct_pack(*COLUMNS(t.*))
				argument->Cast<StarExpression>().IsColumnsMutable() = true;
				vector<ExprPtr> unpacked;
				unpacked.push_back(std::move(argument));
				argument = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_UNPACK, std::move(unpacked));
			}
		}
		return expr;
	}
	{
		// argument counts of the functions rewritten below (the rewrites index their arguments)
		static const unordered_map<string, pair<idx_t, idx_t>> ARITY = {
		    {"stack", {2, 100000}},         {"json_tuple", {1, 100000}},     {"inline", {1, 1}},
		    {"inline_outer", {1, 1}},       {"explode", {1, 1}},             {"explode_outer", {1, 1}},
		    {"posexplode", {1, 1}},         {"posexplode_outer", {1, 1}},    {"substring", {2, 3}},
		    {"str_to_map", {1, 3}},         {"reflect", {2, 100000}},        {"java_method", {2, 100000}},
		    {"try_reflect", {2, 100000}},   {"if", {3, 3}},
		    {"format_string", {1, 100000}}, {"printf", {1, 100000}},         {"elt", {2, 100000}},
		    {"concat_ws", {1, 100000}},     {"transform", {2, 2}},           {"filter", {2, 2}},
		    {"array_sort", {1, 2}},         {"zip_with", {3, 3}},            {"map_filter", {2, 2}},
		    {"transform_keys", {2, 2}},     {"transform_values", {2, 2}},    {"map_zip_with", {3, 3}}};
		auto entry = ARITY.find(name);
		auto count = func.GetArguments().size();
		if (entry != ARITY.end() && (count < entry->second.first || count > entry->second.second)) {
			if (name == "stack" && count < 2) {
				throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] stack requires at least 2 arguments");
			}
			throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `%s` requires %llu parameters but the actual "
			                      "number is %llu.",
			                      name, (unsigned long long)entry->second.first, (unsigned long long)count);
		}
	}
	{
		// INT parameters: Spark's implicit cast of a BIGINT argument wraps around (non-ANSI); DuckDB's raises an
		// out-of-range error. narrow_int does the wrapping for BIGINT arguments and leaves other types alone.
		static const unordered_map<string, vector<idx_t>> INT_PARAMETERS = {
		    {"add_months", {1}},        {"bround", {1}},            {"round", {1}},             {"bit_get", {1}},           {"getbit", {1}},
		    {"conv", {1, 2}},           {"date_from_unix_date", {0}}, {"make_dt_interval", {0, 1, 2}},
		    {"make_ym_interval", {0, 1}}, {"make_date", {0, 1, 2}}, {"make_interval", {0, 1, 2, 3, 4, 5}},
		    {"substring_index", {2}},
		    {"left", {1}},              {"right", {1}},             {"repeat", {1}},            {"space", {0}},
		    {"lpad", {1}},              {"rpad", {1}},              {"substring", {1, 2}},      {"substr", {1, 2}},
		    {"shiftleft", {1}},         {"shiftright", {1}},        {"shiftrightunsigned", {1}},
		    {"slice", {1, 2}},          {"format_number", {1}},     {"split_part", {2}},        {"overlay", {2, 3}},
		    {"locate", {2}},            {"factorial", {0}},         {"nth_value", {1}},         {"ntile", {0}},
		    {"levenshtein", {2}},       {"lag", {1}},               {"lead", {1}},              {"make_timestamp", {0, 1, 2, 3, 4}},
		    {"make_timestamp_ntz", {0, 1, 2, 3, 4}}, {"make_timestamp_ltz", {0, 1, 2, 3, 4}},
		    {"regexp_extract", {2}},    {"regexp_extract_all", {2}}, {"regexp_instr", {2}},   {"sha2", {1}}};
		// STRING parameters: Spark's implicit cast turns any atomic value into a string (upper(1) is '1'); DuckDB's
		// string functions accept only strings. as_string leaves strings alone.
		// clang-format off
		static const unordered_map<string, vector<idx_t>> STRING_PARAMETERS = {
		    {"upper", {0}},        {"lower", {0}},         {"ucase", {0}},        {"lcase", {0}},          {"initcap", {0}},
		    {"trim", {0, 1}},      {"ltrim", {0, 1}},      {"rtrim", {0, 1}},     {"btrim", {0, 1}},       {"replace", {0, 1, 2}},
		    {"translate", {0, 1, 2}}, {"unhex", {0}},      {"luhn_check", {0}},   {"repeat", {0}},         {"instr", {0, 1}},
		    {"locate", {0, 1}},    {"position", {0, 1}},   {"find_in_set", {0, 1}}, {"levenshtein", {0, 1}}, {"sentences", {0}},
		    {"split_part", {0, 1}}, {"soundex", {0}},      {"ascii", {0}},
		    {"date_format", {1}},  {"to_date", {1}},       {"to_timestamp", {1}}, {"from_unixtime", {1}},  {"unix_timestamp", {1}},
		    {"to_unix_timestamp", {1}}, {"trunc", {1}},    {"date_trunc", {0}},   {"next_day", {1}},       {"regexp_extract", {0, 1}},
		    {"regexp_extract_all", {0, 1}}, {"regexp_replace", {0, 1, 2}}, {"regexp_like", {0, 1}}, {"regexp", {0, 1}}, {"rlike", {0, 1}},
		    {"regexp_count", {0, 1}}, {"to_binary", {0}}, {"try_to_binary", {0}}, {"url_decode", {0}}, {"url_encode", {0}}, {"to_number", {0}}, {"try_to_number", {0}}, {"format_string", {0}}, {"printf", {0}}, {"regexp_instr", {0, 1}},  {"regexp_substr", {0, 1}}, {"split", {0, 1}},
		    {"substring_index", {0, 1}}};
		// clang-format on
		auto string_entry = STRING_PARAMETERS.find(name);
		if (string_entry != STRING_PARAMETERS.end()) {
			auto &arguments = func.GetArgumentsMutable();
			for (auto position : string_entry->second) {
				if (position < arguments.size()) {
					auto &argument = arguments[position].GetExpressionMutable();
					argument = SparkCall("as_string", std::move(argument));
				}
			}
		}
		// DOUBLE parameters of the math functions: a string is converted (NULL when malformed), decimals widen
		static const unordered_set<string> DOUBLE_FUNCTIONS = {
		    "acos", "acosh", "asin", "asinh", "atan", "atanh", "cbrt", "cos", "cosh", "cot", "csc", "degrees", "exp", "expm1",
		    "ln", "log10", "log1p", "log2", "radians", "rint", "sec", "sin", "sinh", "sqrt", "tan", "tanh",
		    "atan2", "hypot", "pow", "power"};
		if (DOUBLE_FUNCTIONS.count(name)) {
			for (auto &argument_entry : func.GetArgumentsMutable()) {
				auto &argument = argument_entry.GetExpressionMutable();
				argument = SparkCall("as_double_param", std::move(argument));
			}
		}
		auto entry = INT_PARAMETERS.find(name);
		if (entry != INT_PARAMETERS.end()) {
			auto &arguments = func.GetArgumentsMutable();
			for (auto position : entry->second) {
				if (position >= arguments.size()) {
					continue;
				}
				auto &argument = arguments[position].GetExpressionMutable();
				auto &bare = WithoutArgumentCheck(*argument);
				if (bare.GetExpressionClass() == ExpressionClass::CONSTANT) {
					// small literals are INT already; only a literal with many digits can be out of range
					auto text = bare.ToString();
					if (text.size() < 10 && text.find_first_not_of("-+0123456789") == string::npos) {
						continue;
					}
				}
				if (name == "format_number") {
					argument = SparkCall("narrow_int", std::move(argument), ConstantExpression::Boolean(true));
				} else {
					argument = SparkCall("narrow_int", std::move(argument));
				}
			}
		}
	}
	if ((name == "and" || name == "or" || name == "not") && !func.Distinct() && qname.Schema().empty()) {
		// `and`(a, b), `or`(a, b), `not`(x): FunctionRegistry's And / Or / Not, the operators' expressions
		auto arity = func.GetArguments().size();
		idx_t expected = name == "not" ? 1 : 2;
		if (arity != expected) {
			throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `%s` requires %llu parameters but the actual "
			                      "number is %llu.",
			                      name, (unsigned long long)expected, (unsigned long long)arity);
		}
		auto args = TakeArguments(func);
		if (name == "not") {
			return Not(std::move(args[0]));
		}
		return make_uniq<ConjunctionExpression>(name == "and" ? ExpressionType::CONJUNCTION_AND
		                                                      : ExpressionType::CONJUNCTION_OR,
		                                        std::move(args[0]), std::move(args[1]));
	}
	if (name == "struct") {
		auto args = TakeArguments(func);
		// (a repeated name, struct(x, x) or struct(1 AS a, 2 AS a), is Spark's too: its placeholder, as named_struct's)
		vector<string> names;
		for (idx_t i = 0; i < args.size(); i++) {
			names.push_back(DefaultFieldName(*args[i], i));
		}
		SparkStructFieldNames(names);
		vector<pair<string, ExprPtr>> fields;
		for (idx_t i = 0; i < args.size(); i++) {
			fields.emplace_back(names[i], std::move(args[i]));
		}
		return StructPack(std::move(fields));
	}
	if (name == "stack") {
		// stack(n, v1, ..., vk): n rows of ceil(k / n) columns col0, col1, ...
		auto args = TakeArguments(func);
		int64_t rows = 0;
		bool is_constant = args[0]->GetExpressionClass() == ExpressionClass::CONSTANT;
		bool typed_literal = args[0]->GetExpressionClass() == ExpressionClass::CAST ||
		                     (args[0]->GetExpressionClass() == ExpressionClass::FUNCTION &&
		                      StringUtil::CIEquals(args[0]->Cast<FunctionExpression>().FunctionName().GetIdentifierName(),
		                                           "timestamp_literal"));
		if (!is_constant && !typed_literal) {
			if (IsFoldable(WithoutArgumentCheck(*args[0]))) {
				// a foldable row count that is not a literal (CASE WHEN true THEN 2 END, greatest(2, 2)): Spark evaluates
				// it when the call is analyzed; the rows are laid out when the call is bound (stack_rows)
				return GeneratorUnnest(SparkCall("inline_rows", SparkCall("stack_rows", std::move(args))));
			}
			// Stack.checkInputDataTypes checks the type of n before its foldability: the error is raised when the
			// count is bound (stack_count_error), where its type is known
			return SparkCall("stack_count_error", std::move(args)); // the values are bound too (their errors first)
		}
		if (!is_constant || !args[0]->Cast<ConstantExpression>().GetLiteral().TryGetInt64(rows) ||
		    rows < NumericLimits<int32_t>::Minimum() || rows > NumericLimits<int32_t>::Maximum()) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"stack\" due to data type "
			                      "mismatch: Parameter 1 requires the \"INT\" type, however \"%s\" is not an INT.",
			                      args[0]->ToString());
		}
		if (rows <= 0) {
			throw BinderException("[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve \"stack\" due to data type "
			                      "mismatch: The `n` must be between (0, 2147483647] (current value = %lld).",
			                      (long long)rows);
		}
		idx_t values = args.size() - 1;
		idx_t columns = (values + NumericCast<idx_t>(rows) - 1) / NumericCast<idx_t>(rows);
		vector<ExprPtr> structs;
		// Don't materialize a syntax tree for each trailing all-NULL row.
		auto populated = (values + columns - 1) / columns;
		for (idx_t r = 0; r < populated; r++) {
			vector<pair<string, ExprPtr>> fields;
			for (idx_t c = 0; c < columns; c++) {
				idx_t index = 1 + r * columns + c;
				ExprPtr value = index < args.size() ? args[index]->Copy() : ConstantExpression::Null();
				fields.emplace_back("col" + to_string(c), std::move(value));
			}
			structs.push_back(StructPack(std::move(fields)));
		}
		auto list = SparkCall("__stack_list", std::move(structs));
		if (populated < idx_t(rows)) {
			vector<ExprPtr> resize;
			resize.push_back(std::move(list));
			resize.push_back(ConstantExpression::Integer(rows));
			list = make_uniq<FunctionExpression>(
			    QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier("list_resize")),
			    std::move(resize));
		}
		return GeneratorUnnest(SparkCall("inline_rows", std::move(list)));
	}
	if (name == "json_tuple") {
		auto args = TakeArguments(func);
		if (args.size() < 2) {
			throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `json_tuple` requires > 1 parameters but the "
			                      "actual number is %d. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' "
			                      "for a fix.",
			                      NumericCast<int32_t>(args.size()));
		}
		vector<pair<string, ExprPtr>> fields;
		for (auto &arg : args) {
			// JsonTuple: every argument must be a string (json_tuple_arg checks the bound type)
			arg = SparkCall("json_tuple_arg", std::move(arg));
		}
		for (idx_t i = 1; i < args.size(); i++) {
			fields.emplace_back("c" + to_string(i - 1),
			                    SparkCall("json_tuple_field", args[0]->Copy(), std::move(args[i])));
		}
		vector<ExprPtr> rows;
		rows.push_back(StructPack(std::move(fields)));
		return GeneratorUnnest(DuckCall("list_value", std::move(rows)));
	}
	if (name == "inline" || name == "inline_outer") {
		auto args = TakeArguments(func);
		if (args.size() != 1) {
			throw BinderException("%s expects one argument", name);
		}
		return GeneratorUnnest(SparkCall(name == "inline" ? "inline_rows" : "inline_outer_rows", std::move(args)));
	}
	if (name == "explode" || name == "explode_outer" || name == "posexplode" || name == "posexplode_outer") {
		auto args = TakeArguments(func);
		if (args.size() != 1) {
			throw BinderException("%s expects one argument", name);
		}
		if (ContainsWindow(*args[0])) {
			// Spark rejects a generator over a window function (spark_strict raises it, see generator_over_window)
			args[0] = SparkCall("generator_over_window", std::move(args[0]));
		}
		return GeneratorUnnest(SparkCall(name + "_rows", std::move(args)));
	}
	// ---- aliases and default arguments ----
	if (name == "str_to_map") {
		auto &args = func.GetArgumentsMutable();
		if (args.size() == 1) {
			args.emplace_back(ConstantExpression::String(","));
		}
		if (args.size() == 2) {
			args.emplace_back(ConstantExpression::String(":"));
		}
	}
	if (name == "reflect" || name == "java_method" || name == "try_reflect") {
		auto args = TakeArguments(func);
		if (args.size() < 2 || args[0]->GetExpressionClass() != ExpressionClass::CONSTANT ||
		    args[1]->GetExpressionClass() != ExpressionClass::CONSTANT) {
			throw BinderException("%s: class and method must be string literals", name);
		}
		auto unquote = [](const string &s) {
			return s.size() >= 2 ? s.substr(1, s.size() - 2) : s;
		};
		auto cls = unquote(args[0]->ToString());
		auto method = unquote(args[1]->ToString());
		vector<ExprPtr> rest;
		for (idx_t i = 2; i < args.size(); i++) {
			rest.push_back(std::move(args[i]));
		}
		ExprPtr result;
		if (cls == "java.util.UUID" && method == "randomUUID" && rest.empty()) {
			result = DuckCall("uuid", vector<ExprPtr>());
		} else if (cls == "java.util.UUID" && method == "fromString" && rest.size() == 1) {
			result = make_uniq<CastExpression>(LogicalType::UUID, std::move(rest[0]));
		} else if (cls == "java.lang.Math" || cls == "java.lang.StrictMath") {
			static const unordered_map<string, string> math = {
			    {"abs", "abs"},   {"sqrt", "sqrt"}, {"cbrt", "cbrt"}, {"exp", "exp"},     {"log", "ln"},
			    {"log10", "log10"}, {"sin", "sin"}, {"cos", "cos"},   {"tan", "tan"},     {"asin", "asin"},
			    {"acos", "acos"}, {"atan", "atan"}, {"atan2", "atan2"}, {"pow", "pow"},   {"max", "greatest"},
			    {"min", "least"}, {"floor", "floor"}, {"ceil", "ceil"}, {"signum", "sign"}, {"toRadians", "radians"},
			    {"toDegrees", "degrees"}};
			auto entry = math.find(method);
			if (entry == math.end()) {
				throw BinderException("%s: unsupported method %s.%s", name, cls, method);
			}
			result = DuckCall(entry->second, std::move(rest));
		} else if (cls == "java.lang.String" && method == "valueOf" && rest.size() == 1) {
			result = SparkCall("as_string", std::move(rest[0]));
		} else if (name == "try_reflect") {
			return ConstantExpression::Null();
		} else {
			throw BinderException("%s: unsupported method %s.%s", name, cls, method);
		}
		// CallMethodViaReflection is Nondeterministic: never folded (spark_nondeterministic_value)
		auto text = SparkCall("as_string", std::move(result));
		if (func.HasQueryLocation()) {
			// (named as written, WrittenReflectName; the marker is a naming wrapper too)
			text->SetQueryLocation(func.GetQueryLocation());
		}
		return SparkCall("spark_nondeterministic_nullable", std::move(text));
	}
	if (name == "count" && func.GetArguments().size() > 1 && !func.ExportState()) {
		// count(a, b, ...) counts the rows where all of the expressions are not NULL; with DISTINCT, distinct tuples
		auto args = TakeArguments(func);
		ExprPtr any_null;
		vector<ExprPtr> row_fields;
		for (auto &arg : args) {
			ExprPtr is_null = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL, arg->Copy());
			any_null = any_null ? make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(any_null),
			                                                       std::move(is_null))
			                    : std::move(is_null);
			row_fields.push_back(std::move(arg));
		}
		if (func.Distinct()) {
			// (count(DISTINCT a, b): the Expand / the grouping keys evaluate every argument, which may raise)
			vector<ExprPtr> all;
			for (auto &field : row_fields) {
				all.push_back(field->Copy());
			}
			// (first: a disjunction stops at the first true operand; the others keep a constant that raises in sight)
			any_null = make_uniq<ConjunctionExpression>(
			    ExpressionType::CONJUNCTION_OR,
			    make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL, SparkCall("all_not_null", std::move(all))),
			    std::move(any_null));
		}
		auto row = make_uniq<FunctionExpression>(Identifier("row"), std::move(row_fields));
		auto guarded = make_uniq<CaseExpression>();
		CaseCheck check;
		check.when_expr = std::move(any_null);
		check.then_expr = ConstantExpression::Null();
		guarded->CaseChecksMutable().push_back(std::move(check));
		guarded->ElseMutable() = std::move(row);
		func.GetArgumentsMutable().clear();
		func.GetArgumentsMutable().emplace_back(ExprPtr(std::move(guarded)));
		return expr;
	}
	if ((name == "sum" || name == "avg" || name == "mean") && func.GetArguments().size() == 1 && !func.ExportState()) {
		// Spark's result types (sum(decimal(p, s)) is decimal(p + 10, s), integer sums are BIGINT, ...) come from
		// the dialect's own aggregates; DISTINCT, FILTER and ORDER BY stay on the call
		func.SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA),
		                      Identifier(name == "sum" ? "spark_sum" : name == "mean" ? "spark_mean" : "spark_avg"));
		return expr;
	}
	if ((name == "try_sum" || name == "try_avg") && func.GetArguments().size() == 1 && !func.ExportState()) {
		// the aggregate itself, so DISTINCT and FILTER stay on the call (the macro would reject them)
		auto operand = SparkCall("as_sum_operand", func.GetArguments()[0].GetExpression().Copy());
		func.GetArgumentsMutable().clear();
		func.GetArgumentsMutable().emplace_back(std::move(operand));
		func.SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA),
		                      Identifier(name == "try_sum" ? "spark_try_sum" : "spark_try_avg"));
		return expr;
	}
	if (name == "coalesce" && func.GetArguments().size() >= 2) {
		// the operands are brought to Spark's common type first (a string with a number is a string)
		auto args = TakeArguments(func);
		return SparkCall("coalesce_value", std::move(args));
	}
	if (name == "if") {
		auto args = TakeArguments(func);
		if (args.size() != 3) {
			throw BinderException("if expects three arguments");
		}
		return SparkCall("if_value", std::move(args));
	}
	if (name == "format_string" || name == "printf") {
		auto args = TakeArguments(func);
		for (idx_t i = 1; i < args.size(); i++) {
			// a timestamp is formatted as its internal value (format_arg)
			args[i] = SparkCall("format_arg", std::move(args[i]));
		}
		return SparkCall(name == "printf" ? "printf_impl" : "format_string_impl", std::move(args));
	}
	if (name == "elt") {
		auto args = TakeArguments(func);
		if (args.size() < 2) {
			throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `elt` requires > 1 parameters but the "
			                      "actual number is %d. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' "
			                      "for a fix.",
			                      NumericCast<int32_t>(args.size()));
		}
		return SparkCall("elt_value", std::move(args));
	}
	if (name == "decode" && func.GetArguments().size() > 2) {
		// decode(expr, search1, result1, ..., default): null-safe equality
		auto args = TakeArguments(func);
		// (a CaseWhen of Spark's: its values are pushed into and simplified as a written CASE's)
		vector<ExprPtr> choice;
		idx_t i = 1;
		for (; i + 1 < args.size(); i += 2) {
			// (EqualNullSafe with Spark's coercion: a string column next to a number is read as one)
			auto equal = SparkCall("cmp_nsafe", args[0]->Copy(), std::move(args[i]));
			equal->SetAlias(DECODE_CONDITION);
			choice.push_back(std::move(equal));
			choice.push_back(std::move(args[i + 1]));
		}
		if (i < args.size()) {
			choice.push_back(std::move(args[i]));
		} else {
			// Decode.createExpr: a missing default is a NULL of type STRING, so decode(i, 1, 2) is a string
			choice.push_back(make_uniq<CastExpression>(LogicalType::VARCHAR, ConstantExpression::Null()));
			choice.back()->SetAlias(DECODE_CONDITION);
		}
		return SparkCall("case_when", std::move(choice));
	}
	if (name == "concat_ws") {
		auto args = TakeArguments(func);
		if (args.empty()) {
			throw BinderException("concat_ws requires at least one argument");
		}
		vector<ExprPtr> parts;
		parts.push_back(args[0]->Copy());
		for (idx_t i = 1; i < args.size(); i++) {
			parts.push_back(SparkCall("concat_ws_arg", std::move(args[i]), args[0]->Copy()));
		}
		if (parts.size() == 1) {
			parts.push_back(ConstantExpression::Null());
		}
		return SparkCall("concat_ws_impl", std::move(parts));
	}
	if ((name == "rlike" || name == "regexp" || name == "regexp_like") && func.GetArguments().size() == 2 &&
	    ContainsLambda(func.GetArguments()[1].GetExpression())) {
		// Spark evaluates a pattern with a lambda function interpreted (CodegenFallback), where a pattern that does
		// not compile is the bare PatternSyntaxException; the binder may fold the lambda away, so the call carries
		// the flag
		auto args = TakeArguments(func);
		auto subject = SparkCall("as_string", std::move(args[0]));
		vector<ExprPtr> call;
		call.push_back(std::move(subject));
		call.push_back(std::move(args[1]));
		call.push_back(make_uniq<ConstantExpression>(Literal::String(name == "rlike" ? "rlike" : "regexp_like")));
		call.push_back(make_uniq<ConstantExpression>(Literal::Boolean(true)));
		return SparkCall("regexp_like_value", std::move(call));
	}
	// ---- higher-order functions ----
	if ((name == "exists" || name == "forall") && func.GetArguments().size() == 2) {
		// exists(a, expr): an expression without a lambda, as in transform(a, expr) below
		auto &function = func.GetArgumentsMutable()[1].GetExpressionMutable();
		if (function->GetExpressionClass() != ExpressionClass::LAMBDA) {
			function = MakeLambda({"__spark_x"}, std::move(function));
		}
	}
	if (name == "transform" || name == "filter") {
		auto args = TakeArguments(func);
		if (args.size() != 2) {
			throw BinderException("%s expects two arguments", name);
		}
		vector<string> params;
		ExprPtr body;
		if (!LambdaParts(*args[1], params, body)) {
			// transform(a, expr), filter(a, expr): Spark takes an expression without a lambda as a function of no argument
			params = {"__spark_x"};
			body = std::move(args[1]);
			args[0] = SparkCall("collection_arg", std::move(args[0]));
		}
		if (params.size() == 2) {
			// DuckDB's lambda index parameter is 0-based like Spark's, but a BIGINT: Spark's is an INT
			auto index = params[1];
			params[1] = "__spark_index";
			std::function<void(unique_ptr<ParsedExpression> &)> retype = [&](unique_ptr<ParsedExpression> &e) {
				if (e->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
					auto &ref = e->Cast<ColumnRefExpression>();
					if (!ref.IsQualified() && StringUtil::CIEquals(ref.GetColumnName().GetIdentifierName(), index)) {
						auto alias = e->GetAlias();
						e = make_uniq<CastExpression>(LogicalType::INTEGER,
						                              make_uniq<ColumnRefExpression>(Identifier("__spark_index")));
						e->SetAlias(alias);
					}
					return;
				}
				ParsedExpressionIterator::EnumerateChildren(*e, retype);
			};
			retype(body);
		}
		if (name == "filter") {
			// spark_strict: a predicate that is not a boolean is Spark's analysis error (spark.filter_predicate)
			body = SparkCall("filter_predicate", std::move(body));
		}
		auto lambda = MakeLambda(params, std::move(body));
		return DuckCall(name == "transform" ? "list_transform" : "list_filter", std::move(args[0]), std::move(lambda));
	}
	if (name == "array_sort" && func.GetArguments().size() == 2) {
		auto args = TakeArguments(func);
		// a comparator of a recognized shape sorts by key with list_sort (O(n log n)); others rank each element by
		// how many elements the comparator puts before it (O(n^2))
		bool descending = false;
		ExprPtr key;
		string key_param;
		bool recognized = MatchSortComparator(*args[1], descending, key, key_param);
		// the comparator's result for every pair (results[i][j] = comparator(a[i], a[j])), then Java's TimSort over
		// them (spark.comparator_sort): the pairs it compares and its NULL results decide like Spark's ArraySort
		vector<ExprPtr> replacements;
		replacements.push_back(ColRef("__spark_left"));
		replacements.push_back(ColRef("__spark_right"));
		auto result = InlineLambda(args, 1, "array_sort", std::move(replacements));
		auto comparison = SparkCall("comparator_result", std::move(result));
		// (TimSort never compares an element with itself: the diagonal is not evaluated, so a comparator whose equal
		// branch fails sorts distinct elements like Spark (array_sort(ai, (a, b) -> if(a < b, -1, if(a > b, 1,
		// <failing>))) over rows, live 3.5.10). spark_call_mark: no conditional of Spark's, the lambda body's
		// foldable parts are still folded (RaiseFoldErrorsInLambdaBody)
		auto diagonal = make_uniq<CaseExpression>();
		{
			CaseCheck check;
			check.when_expr = make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL, ColRef("__spark_left_index"),
			                                                  ColRef("__spark_right_index"));
			check.then_expr = ConstantExpression::Integer(0);
			diagonal->CaseChecksMutable().push_back(std::move(check));
		}
		diagonal->ElseMutable() = std::move(comparison);
		auto pair_result = SparkCall("spark_call_mark", std::move(diagonal));
		auto row = DuckCall("list_transform", args[0]->Copy(),
		                    MakeLambda({"__spark_right", "__spark_right_index"}, std::move(pair_result)));
		auto results = DuckCall("list_transform", args[0]->Copy(),
		                        MakeLambda({"__spark_left", "__spark_left_index"}, std::move(row)));
		ExprPtr slow = SparkCall("comparator_sort", args[0]->Copy(), std::move(results));
		if (!recognized) {
			return slow;
		}
		// the fast path: sort (key, +-index, element); the index keeps equal keys in input order like TimSort
		auto key_of = [&]() {
			auto copy = key->Copy();
			Substitute(copy, key_param, *ColRef("__spark_elem"));
			return copy;
		};
		vector<pair<string, ExprPtr>> sort_fields;
		sort_fields.emplace_back("k", key_of());
		sort_fields.emplace_back("i", descending ? Operator("-", ConstantExpression::Integer(0), ColRef("__spark_idx"))
		                                         : ColRef("__spark_idx"));
		sort_fields.emplace_back("v", ColRef("__spark_elem"));
		auto sort_keyed = DuckCall("list_transform", args[0]->Copy(),
		                           MakeLambda({"__spark_elem", "__spark_idx"}, StructPack(std::move(sort_fields))));
		ExprPtr fast_sorted = descending ? DuckCall("list_sort", std::move(sort_keyed), ConstantExpression::String("DESC"))
		                                 : DuckCall("list_sort", std::move(sort_keyed));
		auto fast = DuckCall("list_transform", std::move(fast_sorted),
		                     MakeLambda({"__spark_e"}, StructField("__spark_e", "v")));
		auto keys = DuckCall("list_transform", args[0]->Copy(), MakeLambda({"__spark_elem"}, key_of()));
		// only keys that DuckDB orders like Spark's comparison does (no nested NULLs), and no NULL keys
		auto keys_simple = SparkCall("simple_sort_key", keys->Copy());
		auto keys_counted = DuckCall("list_count", keys->Copy());
		auto keys_length = DuckCall("len", std::move(keys));
		ExprPtr usable = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(keys_simple),
		                                                  Operator("=", std::move(keys_counted), std::move(keys_length)));
		vector<ExprPtr> choice;
		if (key->GetExpressionClass() == ExpressionClass::COLUMN_REF && key->ToString() == key_param) {
			// the elements themselves are the keys: equal elements are indistinguishable (except the zeros of floating
			// point numbers, which take the general path), so a plain sort does it
			ExprPtr direct = descending ? DuckCall("list_sort", args[0]->Copy(), ConstantExpression::String("DESC"))
			                            : DuckCall("list_sort", args[0]->Copy());
			auto exact = SparkCall("simple_sort_key", args[0]->Copy(), ConstantExpression::Boolean(true));
			auto counted = DuckCall("list_count", args[0]->Copy());
			auto length = DuckCall("len", args[0]->Copy());
			choice.push_back(make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(exact),
			                                                  Operator("=", std::move(counted), std::move(length))));
			choice.push_back(std::move(direct));
		}
		choice.push_back(std::move(usable));
		choice.push_back(std::move(fast));
		choice.push_back(std::move(slow));
		return SparkCall("case_when", std::move(choice));
	}
	if (name == "zip_with") {
		auto args = TakeArguments(func);
		vector<ExprPtr> replacements;
		replacements.push_back(DuckCall("struct_extract_at", ColRef("__spark_pair"), ConstantExpression::Integer(1)));
		replacements.push_back(DuckCall("struct_extract_at", ColRef("__spark_pair"), ConstantExpression::Integer(2)));
		auto body = InlineLambda(args, 2, "zip_with", std::move(replacements));
		vector<ExprPtr> inputs;
		inputs.push_back(args[0]->Copy());
		inputs.push_back(args[1]->Copy());
		return NullIfAnyNull(inputs, DuckCall("list_transform", DuckCall("list_zip", std::move(args[0]), std::move(args[1])),
		                                      MakeLambda({"__spark_pair"}, std::move(body))));
	}
	if (name == "map_filter") {
		auto args = TakeArguments(func);
		vector<ExprPtr> replacements;
		replacements.push_back(StructField("__spark_entry", "key"));
		replacements.push_back(StructField("__spark_entry", "value"));
		auto body = SparkCall("filter_predicate", InlineLambda(args, 1, "map_filter", std::move(replacements)));
		return SparkCall("map_from_entries_value",
		                DuckCall("list_filter", DuckCall("map_entries", std::move(args[0])),
		                         MakeLambda({"__spark_entry"}, std::move(body))));
	}
	if (name == "transform_keys" || name == "transform_values") {
		auto args = TakeArguments(func);
		vector<ExprPtr> replacements;
		replacements.push_back(StructField("__spark_entry", "key"));
		replacements.push_back(StructField("__spark_entry", "value"));
		auto body = InlineLambda(args, 1, name.c_str(), std::move(replacements));
		vector<pair<string, ExprPtr>> fields;
		if (name == "transform_keys") {
			fields.emplace_back("key", std::move(body));
			fields.emplace_back("value", StructField("__spark_entry", "value"));
		} else {
			fields.emplace_back("key", StructField("__spark_entry", "key"));
			fields.emplace_back("value", std::move(body));
		}
		return SparkCall("map_from_entries_value",
		                DuckCall("list_transform", DuckCall("map_entries", std::move(args[0])),
		                         MakeLambda({"__spark_entry"}, StructPack(std::move(fields)))));
	}
	if (name == "map_zip_with") {
		auto args = TakeArguments(func);
		vector<ExprPtr> replacements;
		replacements.push_back(ColRef("__spark_key"));
		replacements.push_back(DuckCall("map_extract_value", args[0]->Copy(), ColRef("__spark_key")));
		replacements.push_back(DuckCall("map_extract_value", args[1]->Copy(), ColRef("__spark_key")));
		auto body = InlineLambda(args, 2, "map_zip_with", std::move(replacements));
		vector<pair<string, ExprPtr>> fields;
		fields.emplace_back("key", ColRef("__spark_key"));
		fields.emplace_back("value", std::move(body));
		vector<ExprPtr> inputs;
		inputs.push_back(args[0]->Copy());
		inputs.push_back(args[1]->Copy());
		auto keys = SparkCall("array_distinct", SparkCall("map_zip_keys", DuckCall("map_keys", std::move(args[0])),
		                                                     DuckCall("map_keys", std::move(args[1]))));
		return NullIfAnyNull(inputs, SparkCall("map_from_entries_value", DuckCall("list_transform", std::move(keys),
		                                                                   MakeLambda({"__spark_key"}, StructPack(std::move(fields))))));
	}
	if ((name == "schema_of_json" || name == "schema_of_csv") && !func.GetArguments().empty() &&
	    !func.GetArguments()[0].HasName()) {
		// the value's checks once its type is known (schema_of_input: Spark's foldable / null / string rules)
		auto &value = func.GetArgumentsMutable()[0].GetExpressionMutable();
		value = SparkCall("schema_of_input", std::move(value), ConstantExpression::String(name.substr(10)));
	}
	if (name == "arrays_zip") {
		auto args = TakeArguments(func);
		vector<string> field_names;
		for (idx_t i = 0; i < args.size(); i++) {
			auto &arg = WithoutNullTypeMark(WithoutArgumentCheck(*args[i]));
			field_names.push_back(arg.GetExpressionClass() == ExpressionClass::COLUMN_REF ? DefaultFieldName(arg, i)
			                                                                               : to_string(i));
		}
		SparkStructFieldNames(field_names);
		// a subquery cannot be used inside the lambda: the arguments are passed in through invoke()
		bool has_subquery = false;
		for (auto &arg : args) {
			has_subquery = has_subquery || ContainsSubquery(*arg);
		}
		vector<ExprPtr> sources;
		vector<string> source_names;
		if (has_subquery) {
			for (idx_t i = 0; i < args.size(); i++) {
				source_names.push_back("__spark_zip" + to_string(i));
				sources.push_back(std::move(args[i]));
				args[i] = ColRef(source_names.back());
			}
		}
		vector<ExprPtr> lengths;
		vector<pair<string, ExprPtr>> fields;
		for (idx_t i = 0; i < args.size(); i++) {
			string field_name = field_names[i];
			lengths.push_back(DuckCall("len", args[i]->Copy()));
			fields.emplace_back(field_name, DuckCall("list_extract", args[i]->Copy(),
			                                         Operator("+", ColRef("__spark_idx"), ConstantExpression::Integer(1))));
		}
		if (args.empty()) {
			// (not "array": ArraysZip is no CreateArray, so arrays_zip()[5] IS NULL is evaluated)
			return SparkCall("arrays_zip_empty", vector<ExprPtr>());
		}
		auto longest = lengths.size() == 1 ? std::move(lengths[0]) : DuckCall("greatest", std::move(lengths));
		auto zipped = NullIfAnyNull(args, DuckCall("list_transform", DuckCall("range", std::move(longest)),
		                                           MakeLambda({"__spark_idx"}, StructPack(std::move(fields)))));
		if (has_subquery) {
			sources.insert(sources.begin(), MakeLambda(source_names, std::move(zipped)));
			return DuckCall("invoke", std::move(sources));
		}
		return zipped;
	}
	// macros that use an argument inside a lambda take a subquery argument through their `__sq` variant
	if (func.GetQualifiedName().Schema().empty() && IsSparkOverride(name) && IsSparkFunction(name)) {
		bool has_subquery = false;
		for (auto &arg : func.GetArguments()) {
			has_subquery = has_subquery || ContainsSubquery(arg.GetExpression());
		}
		if (has_subquery && IsSubqueryMacro(name)) {
			func.SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA),
			                      Identifier(name + SUBQUERY_MACRO_SUFFIX));
			return expr;
		}
	}
	// helpers such as add / cast_value / concat_ws_impl are only reachable through qualified internal calls
	if (IsSparkOverride(name) && IsSparkFunction(name)) {
		func.SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA), Identifier(name));
	}
	return expr;
}

bool SparkWindowNameText(const WindowExpression &window, string &out);

ExprPtr FinalizeFunctionHookResult(ExprPtr expr) {
	if (expr->GetExpressionClass() == ExpressionClass::OPERATOR && expr->GetExpressionType() == ExpressionType::OPERATOR_COALESCE &&
	    expr->Cast<OperatorExpression>().GetChildren().size() >= 2) {
		// COALESCE(a, b, ...): the operands are brought to Spark's common type first (a string with a number is a string)
		// (no alias here: an aliased argument reads as a named argument to a macro, see CoalesceColumnName)
		vector<ExprPtr> operands;
		for (auto &child : expr->Cast<OperatorExpression>().GetChildrenMutable()) {
			operands.push_back(std::move(child));
		}
		return SparkCall("coalesce_value", std::move(operands));
	}
	if (expr->GetExpressionClass() == ExpressionClass::WINDOW) {
		auto &window = expr->Cast<WindowExpression>();
		auto name = StringUtil::Lower(window.FunctionName().GetIdentifierName());
		if (name == "percentile_disc" || name == "percentile_cont") {
			return RewritePercentileDiscWindow(std::move(expr));
		}
		if (name == "percentile_cont") {
			return RewritePercentileContWindow(std::move(expr));
		}
		auto &window_args = window.GetArgumentsMutable();
		if ((name == "collect_list" || name == "array_agg") && window_args.size() == 1 && !window.Filter() &&
		    !window.Distinct() && window.GetQualifiedName().Schema().empty() && window_args[0].GetName().empty() &&
		    window_args[0].GetExpression().GetExpressionClass() != ExpressionClass::STAR) {
			// the macro coalesce(list(x) FILTER (WHERE x IS NOT NULL), []) over the window: DuckDB applies no OVER to
			// a macro, so the window is list(x) FILTER (WHERE x IS NOT NULL) OVER (...)
			string spark_name;
			bool named = expr->GetAlias().empty() && SparkWindowNameText(window, spark_name);
			auto location = expr->GetQueryLocation();
			auto value = window_args[0].GetExpression().Copy();
			window.FilterMutable() = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, std::move(value));
			window.SetQualifiedName(Identifier(), Identifier(), Identifier("list"));
			vector<ExprPtr> operands;
			auto alias = expr->GetAlias();
			operands.push_back(std::move(expr));
			operands.push_back(make_uniq<FunctionExpression>(Identifier("list_value"), vector<ExprPtr>()));
			ExprPtr result = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_COALESCE, std::move(operands));
			result->SetQueryLocation(location);
			if (named) {
				// the name also inside another expression (an alias would name only a select-list item)
				result = SparkCall("name_as", std::move(result), ConstantExpression::String(spark_name));
				result->SetQueryLocation(location);
			} else if (!alias.empty()) {
				result->SetAlias(alias);
			}
			return result;
		}
		if ((name == "row_number" || name == "cume_dist") && !window_args.empty()) {
			// RowNumber / CumeDist take no argument (FunctionRegistry: WRONG_NUM_ARGS)
			throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `%s` requires 0 parameters but the actual "
			                      "number is %llu.",
			                      name, (unsigned long long)window_args.size());
		}
		if (name == "rank" || name == "dense_rank" || name == "percent_rank") {
			// Spark accepts (and ignores) arguments here (RankLike's children are the window's order)
			window_args.clear();
		}
		if (name == "nth_value" && window_args.size() != 2) {
			// NthValue(input, offset): IGNORE NULLS only as the postfix clause
			throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `nth_value` requires 2 parameters but the "
			                      "actual number is %llu.",
			                      (unsigned long long)window_args.size());
		}
		if (name == "ntile" && window_args.empty()) {
			// NTile() is NTile(1)
			window_args.emplace_back(ConstantExpression::Integer(1));
		}
		if ((name == "lag" || name == "lead") && window_args.empty()) {
			// Lag() / Lead() is Lag(NULL) / Lead(NULL)
			window_args.emplace_back(ConstantExpression::Null());
		}
		if ((name == "lag" || name == "lead") && window_args.size() >= 2) {
			// the offset's type check (check_arg's lag_offset / lead_offset rule, spark_strict)
			auto &offset = window_args[1].GetExpressionMutable();
			vector<ExprPtr> check;
			check.push_back(std::move(offset));
			check.push_back(ConstantExpression::String(name + "_offset:1:" + to_string(window_args.size())));
			offset = SparkCall("check_arg", std::move(check));
		}
		if (name == "rank" || name == "dense_rank" || name == "row_number" || name == "ntile") {
			// Spark's ranking functions return INT (DuckDB: BIGINT)
			return make_uniq<CastExpression>(LogicalType::INTEGER, std::move(expr));
		}
		if (name == "count_if" || name == "regr_count") {
			// the macros' BIGINT (CountIf and RegrCount are Count); over a window DuckDB's own aggregates run, whose
			// count_if is HUGEINT and regr_count UINTEGER
			string spark_name;
			bool named = expr->GetAlias().empty() && SparkWindowNameText(window, spark_name);
			auto alias = expr->GetAlias();
			auto location = expr->GetQueryLocation();
			// unnamed (a `?` parameter): DuckDB's text of the window, as before the cast
			auto written = expr->ToString();
			ExprPtr result = make_uniq<CastExpression>(LogicalType::BIGINT, std::move(expr));
			result->SetQueryLocation(location);
			if (named) {
				result = SparkCall("name_as", std::move(result), ConstantExpression::String(spark_name));
				result->SetQueryLocation(location);
				return result;
			}
			result->SetAlias(alias.empty() ? Identifier(written) : alias);
			return result;
		}
		if ((name == "first_value" || name == "last_value" || name == "first" || name == "last" ||
		     name == "any_value") &&
		    window_args.size() >= 2) {
			auto &flag = window_args.back().GetExpression();
			auto text = StringUtil::Lower(flag.ToString());
			if (flag.GetExpressionClass() == ExpressionClass::CONSTANT && (text == "true" || text == "false")) {
				window.IgnoreNullsMutable() = text == "true";
				window.HasIgnoreNullsMutable() = true;
				window_args.pop_back();
			}
		}
		if (name == "first" || name == "last") {
			window.SetFunctionName(name + "_value");
		}
		if (name == "any_value") {
			// Spark's AnyValue is First (respecting NULLs unless told otherwise); DuckDB's any_value skips NULLs
			window.SetFunctionName("first_value");
		}
		if (name == "count" && window_args.size() > 1) {
			// count(a, b) OVER (...): rows where all of the expressions are not NULL
			ExprPtr any_null;
			vector<ExprPtr> row_fields;
			for (auto &arg : window_args) {
				ExprPtr is_null =
				    make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL, arg.GetExpression().Copy());
				any_null = any_null ? make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_OR,
				                                                       std::move(any_null), std::move(is_null))
				                    : std::move(is_null);
				row_fields.push_back(arg.GetExpression().Copy());
			}
			// (the Project below the Window evaluates every argument, which may raise)
			vector<ExprPtr> all;
			for (auto &field : row_fields) {
				all.push_back(field->Copy());
			}
			// (first: a disjunction stops at the first true operand; the others keep a constant that raises in sight)
			any_null = make_uniq<ConjunctionExpression>(
			    ExpressionType::CONJUNCTION_OR,
			    make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL, SparkCall("all_not_null", std::move(all))),
			    std::move(any_null));
			auto guarded = make_uniq<CaseExpression>();
			CaseCheck check;
			check.when_expr = std::move(any_null);
			check.then_expr = ConstantExpression::Null();
			guarded->CaseChecksMutable().push_back(std::move(check));
			guarded->ElseMutable() = make_uniq<FunctionExpression>(Identifier("row"), std::move(row_fields));
			window_args.clear();
			window_args.emplace_back(ExprPtr(std::move(guarded)));
		}
		if ((name == "try_sum" || name == "try_avg") && window_args.size() == 1 && window.GetQualifiedName().Schema().empty()) {
			window.SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA),
			                        Identifier(name == "try_sum" ? "spark_try_sum" : "spark_try_avg"));
			auto operand = SparkCall("as_sum_operand", window_args[0].GetExpression().Copy());
			window.GetArgumentsMutable().clear();
			window.GetArgumentsMutable().emplace_back(std::move(operand));
			return expr;
		}
		if ((name == "sum" || name == "avg" || name == "mean") && window_args.size() == 1) {
			// like the plain aggregates: Spark's result types, and BIGINT sums wrap on overflow
			window.SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA),
			                        Identifier(name == "sum" ? "spark_sum" : name == "mean" ? "spark_mean" : "spark_avg"));
			return expr;
		}
		if (window.GetQualifiedName().Schema().empty() && IsSparkOverride("aggregate_" + name)) {
			// an aggregate of the dialect (var_pop, regr_*, ...) used as a window function
			window.SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA), Identifier(name));
			return expr;
		}
		if (window.GetQualifiedName().Schema().empty() && IsSparkOverride("window_" + name) && IsSparkFunction(name)) {
			window.SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA),
			                        Identifier("window_" + name));
		}
		return expr;
	}
	return RewriteFunction(std::move(expr));
}

//! The list json_tuple becomes: list_value(struct_pack(c0 := json_tuple_field(...), ...))
bool IsJsonTupleRow(const FunctionExpression &list) {
	const ParsedExpression *expr = &list;
	for (auto name : {"list_value", "struct_pack", "json_tuple_field"}) {
		if (expr->GetExpressionClass() != ExpressionClass::FUNCTION) {
			return false;
		}
		auto &function = expr->Cast<FunctionExpression>();
		if (!StringUtil::StartsWith(StringUtil::Lower(function.FunctionName().GetIdentifierName()), name)) {
			return false;
		}
		if (function.GetArguments().empty()) {
			return false;
		}
		expr = &function.GetArguments()[0].GetExpression();
	}
	return true;
}

//! Names the output columns of a Spark generator (explode / posexplode, ...) after the aliases of the select item
//! (comma separated). DuckDB's unnest of a struct names its columns by the struct fields and ignores the alias.
bool RenameGeneratorColumns(ParsedExpression &expr, const string &aliases) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &unnest = expr.Cast<FunctionExpression>();
	if (StringUtil::Lower(unnest.FunctionName().GetIdentifierName()) != "unnest" || unnest.GetArguments().empty() ||
	    unnest.GetArguments()[0].GetExpression().GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &generator = unnest.GetArgumentsMutable()[0].GetExpressionMutable()->Cast<FunctionExpression>();
	auto generator_name = StringUtil::Lower(generator.FunctionName().GetIdentifierName());
	if (IsJsonTupleRow(generator)) {
		vector<ExprPtr> inline_args;
		inline_args.push_back(std::move(unnest.GetArgumentsMutable()[0].GetExpressionMutable()));
		inline_args.push_back(ConstantExpression::String(aliases));
		unnest.GetArgumentsMutable()[0].GetExpressionMutable() = SparkCall("inline_as_rows", std::move(inline_args));
		return true;
	}
	if (generator_name != "explode_rows" && generator_name != "explode_outer_rows" &&
	    generator_name != "posexplode_rows" && generator_name != "posexplode_outer_rows" &&
	    generator_name != "inline_rows" && generator_name != "inline_outer_rows") {
		return false;
	}
	auto args = TakeArguments(generator);
	args.push_back(ConstantExpression::String(aliases));
	auto renamed = SparkCall(generator_name.substr(0, generator_name.size() - 5) + "_as_rows", std::move(args));
	unnest.GetArgumentsMutable()[0].GetExpressionMutable() = std::move(renamed);
	return true;
}

bool SparkNameText(const ParsedExpression &expr, string &out);

//! A select-list item that is COALESCE(a, b) (rewritten to system.spark.coalesce_value) gets the column name Spark
//! gives it. Set on the select-list item only: an alias on a function argument would read as a named argument.
void SetCoalesceColumnName(ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return;
	}
	auto &func = expr.Cast<FunctionExpression>();
	auto function = StringUtil::Lower(func.FunctionName().GetIdentifierName());
	if (func.GetQualifiedName().Schema().empty() || (function != "coalesce_value" && function != "ifnull_value")) {
		return;
	}
	// (a.b is a field of a or a column of relation a: known with the FROM clause, which names the item then)
	bool qualified = false;
	std::function<void(const ParsedExpression &)> find = [&](const ParsedExpression &e) {
		qualified = qualified ||
		            (e.GetExpressionClass() == ExpressionClass::COLUMN_REF && e.Cast<ColumnRefExpression>().IsQualified());
		ParsedExpressionIterator::EnumerateChildren(e, find);
	};
	find(expr);
	string text;
	if (!qualified && SparkNameText(expr, text) && !text.empty()) {
		expr.SetAlias(Identifier(text));
	}
}

//! A Spark function whose generated column name is `name(arguments)`: its pretty name is the name it is called by and
//! it fills in no default arguments (checked against Spark's column names in the case files)
string WrittenToken(const ParsedExpression &expr, idx_t ahead = 0);

bool SparkFunctionNamedAsCalled(const string &name) {
	static const unordered_set<string> excluded = {
	    // named otherwise, or rewritten to a form that no longer shows how they were called (named elsewhere, or not
	    // yet): the trim forms, window-only and generator functions, constructors, the datetime field forms
	    "nth_value", "lag", "lead", "ntile", "named_struct", "struct", "map", "if",
	    "grouping", "grouping_id", "cast", "try_cast", "json_tuple", "explode", "explode_outer", "posexplode",
	    "posexplode_outer", "inline", "inline_outer", "stack", "window", "session_window", "map_filter", "map_zip_with",
	    "transform_keys", "transform_values", "array_sort", "sum", "avg", "try_sum", "try_avg", "listagg",
	    "string_agg", "timestampadd", "timestampdiff", "session_user"};
	return IsSparkFunction(name) && !excluded.count(name);
}

bool SparkNameText(const ParsedExpression &expr, string &out);

//! A number literal as the transformer builds it: a constant, a typed literal (1L), a decimal (cast_value('0.5', ...))
bool IsNumericLiteralExpr(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
		auto value = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
		return value.type().IsNumeric();
	}
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &func = expr.Cast<FunctionExpression>();
	auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
	auto &args = func.GetArguments();
	if ((name == "typed_literal" || name == "floating_literal") && args.size() == 1) {
		return IsNumericLiteralExpr(args[0].GetExpression());
	}
	return name == "cast_value" && args.size() == 2 &&
	       args[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT;
}

bool WrittenSourceIsBinaryLiteral(const ParsedExpression &expr);
bool WrittenReflectName(const ParsedExpression &expr, string &out);
ClientContext *&NamingContext();
bool WrittenSourceStartsWith(const ParsedExpression &expr, const char *word);
bool WrittenIsUnknown(const ParsedExpression &expr);
bool UnknownOperandKept(const ParsedExpression &expr, idx_t depth);
string WrittenLikeQuantifier(const ParsedExpression &expr, idx_t patterns);

//! A value the parser knows is BINARY: a binary literal, a cast to BINARY, or a call that returns BINARY (a column's
//! type is known only when binding: names-binary-pad-type)
bool IsBinaryValueExpr(const ParsedExpression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::CONSTANT:
		return expr.Cast<ConstantExpression>().GetLiteral().ToValue().type().id() == LogicalTypeId::BLOB;
	case ExpressionClass::CAST:
		return expr.Cast<CastExpression>().TargetType().ToString() == "BLOB";
	case ExpressionClass::FUNCTION: {
		auto &func = expr.Cast<FunctionExpression>();
		auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		auto &args = func.GetArguments();
		if (name == "cast_value" && args.size() == 2 && args[1].GetExpression().GetExpressionClass() == ExpressionClass::CAST) {
			return args[1].GetExpression().Cast<CastExpression>().TargetType().ToString() == "BLOB";
		}
		if ((name == "check_arg" || name == "as_text_or_binary" || name == "binary_collated") && !args.empty()) {
			return IsBinaryValueExpr(args[0].GetExpression()); // an argument check: the argument's type
		}
		static const unordered_set<string> BINARY = {"unhex", "encode", "to_binary", "try_to_binary", "aes_encrypt",
		                                             "unbase64", "as_binary"};
		return BINARY.count(name) > 0;
	}
	default:
		return false;
	}
}

//! Spark functions named `name(arguments)` (their pretty name is the name they are called by) with the arguments as
//! written; functions whose name Spark spells otherwise or completes with default arguments are not NamedAsCalled
//! Spark's column name of a function call (Spark expert's live table of 3.5.10 names): the pretty name, the
//! arguments as written, and the default arguments the analyzer fills in. Defaults are {first optional position,
//! values}; a call with fewer arguments gets the values from its own arity on.
const FunctionExpression *NamedCall(const ParsedExpression &expr, const char *name, idx_t arguments);

//! decode(x, k1, v1, ..., [default]), from the case_when it is rewritten to
bool DecodeName(const vector<FunctionArgument> &args, string &out) {
	string value, text;
	for (idx_t i = 0; i + 1 < args.size(); i += 2) {
		auto &when = args[i].GetExpression();
		if (when.GetExpressionClass() != ExpressionClass::FUNCTION || when.GetAlias() != DECODE_CONDITION) {
			return false;
		}
		auto &comparison = when.Cast<FunctionExpression>().GetArguments();
		string key, result;
		if (!SparkNameText(comparison[0].GetExpression(), value) || !SparkNameText(comparison[1].GetExpression(), key) ||
		    !SparkNameText(args[i + 1].GetExpression(), result)) {
			return false;
		}
		text += ", " + key + ", " + result;
	}
	auto &otherwise = args.back().GetExpression();
	if (otherwise.GetAlias() != DECODE_CONDITION) { // (a default that was written)
		string part;
		if (!SparkNameText(otherwise, part)) {
			return false;
		}
		text += ", " + part;
	}
	out = "decode(" + value + text + ")";
	return true;
}

bool SparkFunctionNameText(const FunctionExpression &func, const string &name_p, string &out) {
	auto name = name_p;
	if (name == "ntz_to_timestamp" || name == "ntz_try_to_timestamp" || name == "ntz_make_timestamp") {
		// spark.sql.timestampType=TIMESTAMP_NTZ (ApplyTimestampTypeToCall): named as the function called
		name = name.substr(4);
	}
	auto &args = func.GetArguments();
	if (name == "count" && args.size() == 1 && WrittenToken(func, 2) == ")" &&
	    args[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT &&
	    args[0].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().IsNull()) {
		// count() (spark.sql.legacy.allowParameterlessCount), which the dialect counts as count(NULL)
		out = "count()";
		return true;
	}
	if (name == "unhex" && args.size() == 1 && WrittenSourceIsBinaryLiteral(func)) {
		// X 'hex' written with a space, which the tokenizer makes unhex('hex'): the binary literal X'HEX'
		string hex;
		if (SparkNameText(args[0].GetExpression(), hex) && !hex.empty() &&
		    hex.find_first_not_of("0123456789abcdefABCDEF") == string::npos) {
			out = "X'" + StringUtil::Upper(hex) + "'";
			return true;
		}
	}
	if (name == "array_sort" && args.size() == 1 && args[0].GetName().empty()) {
		// array_sort(a): ArraySort's default comparator, a lambda the analyzer adds, is in Spark's name
		string array;
		if (!SparkNameText(args[0].GetExpression(), array)) {
			return false;
		}
		static const string V = "namedlambdavariable()";
		out = "array_sort(" + array + ", lambdafunction((IF(((" + V + " IS NULL) AND (" + V + " IS NULL)), 0, (IF((" + V +
		      " IS NULL), 1, (IF((" + V + " IS NULL), -1, (IF((" + V + " < " + V + "), -1, (IF((" + V + " > " + V +
		      "), 1, 0)))))))))), " + V + ", " + V + "))";
		return true;
	}
	if (!SparkFunctionNamedAsCalled(name)) {
		return false;
	}
	vector<string> parts;
	for (auto &arg : args) {
		string part;
		if (!arg.GetName().empty() || !SparkNameText(arg.GetExpression(), part)) {
			return false;
		}
		parts.push_back(part);
	}
	if ((name == "isnull" || name == "isnotnull") && parts.size() == 1) {
		// IsNull / IsNotNull print as the predicate
		out = "(" + parts[0] + (name == "isnull" ? " IS NULL)" : " IS NOT NULL)");
		return true;
	}
	static const string FORMAT = "yyyy-MM-dd HH:mm:ss";
	static const unordered_map<string, pair<idx_t, vector<string>>> DEFAULTS = {
	    {"round", {1, {"0"}}},
	    {"bround", {1, {"0"}}},
	    {"substr", {2, {"2147483647"}}},
	    {"substring", {2, {"2147483647"}}},
	    {"split", {2, {"-1"}}},
	    {"overlay", {3, {"-1"}}},
	    {"locate", {2, {"1"}}},
	    {"position", {2, {"1"}}},
	    {"sort_array", {1, {"true"}}},
	    {"months_between", {2, {"true"}}},
	    {"regexp_replace", {3, {"1"}}},
	    {"mask", {1, {"X", "x", "n", "NULL"}}},
	    {"lpad", {2, {" "}}},
	    {"rpad", {2, {" "}}},
	    {"unix_timestamp", {0, {"current_timestamp()", FORMAT}}},
	    {"to_unix_timestamp", {1, {FORMAT}}},
	    {"from_unixtime", {1, {FORMAT}}},
	    {"regexp_extract", {2, {"1"}}},
	    {"regexp_extract_all", {2, {"1"}}},
	    {"regexp_instr", {2, {"0"}}},
	    {"aes_encrypt", {2, {"GCM", "DEFAULT", "", ""}}},
	    {"aes_decrypt", {2, {"GCM", "DEFAULT", ""}}},
	    {"try_aes_decrypt", {2, {"GCM", "DEFAULT", ""}}},
	    {"make_interval", {0, {"0", "0", "0", "0", "0", "0", "0.000000"}}},
	    {"make_dt_interval", {0, {"0", "0", "0", "0.000000"}}},
	    {"make_ym_interval", {0, {"0", "0"}}},
	    {"str_to_map", {1, {",", ":"}}},
	    {"hll_sketch_agg", {1, {"12"}}},
	    {"hll_union", {2, {"false"}}},
	    {"hll_union_agg", {1, {"false"}}},
	    {"percentile", {2, {"1"}}},
	    {"percentile_approx", {2, {"10000"}}},
	    {"approx_percentile", {2, {"10000"}}},
	    {"replace", {2, {""}}},
	    {"sentences", {1, {"", ""}}},
	    {"aggregate", {3, {"lambdafunction(namedlambdavariable(), namedlambdavariable())"}}},
	    {"reduce", {3, {"lambdafunction(namedlambdavariable(), namedlambdavariable())"}}}};
	if ((name == "aggregate" || name == "reduce") && parts.size() >= 3 && StringUtil::StartsWith(parts[1], "DATE '") &&
	    StringUtil::StartsWith(parts[0], "array(")) {
		// a DATE start value and an array of integer literals: the merge lambda's acc + x / acc - x is DateAdd /
		// DateSub of the accumulator (the analyzer types the variables from the start value and the elements)
		auto elements = parts[0].substr(6, parts[0].size() - 7);
		bool integers = !elements.empty() && elements.find_first_not_of("0123456789-, ") == string::npos;
		static const string V = "namedlambdavariable()";
		static const string TAIL = ", " + V + ", " + V + ")";
		for (auto op : {string(" + "), string(" - ")}) {
			auto body = "lambdafunction((" + V + op + V + ")" + TAIL;
			if (integers && parts[2] == body) {
				parts[2] = "lambdafunction(" + string(op == " + " ? "date_add(" : "date_sub(") + V + ", " + V + ")" + TAIL;
			}
		}
	}
	if (name == "assert_true" && parts.size() == 1) {
		// the default message: '<condition>' is not true!, with the condition's toString: a cast of a literal is
		// cast(v as type) in lower case (a column's toString carries its expression id: not told here)
		auto message = parts[0];
		auto condition = &func.GetArguments()[0].GetExpression();
		if (auto check = NamedCall(*condition, "check_arg", 2)) {
			condition = &check->GetArguments()[0].GetExpression();
		}
		if (auto cast = NamedCall(*condition, "cast_value", 2)) {
			auto &source = cast->GetArguments()[0].GetExpression();
			auto &target = cast->GetArguments()[1].GetExpression();
			string literal;
			if (source.GetExpressionClass() == ExpressionClass::CONSTANT && target.GetExpressionClass() == ExpressionClass::CAST &&
			    SparkNameText(source, literal)) {
				static const unordered_map<string, string> TYPES = {
				    {"BOOLEAN", "boolean"}, {"INTEGER", "int"},   {"BIGINT", "bigint"}, {"SMALLINT", "smallint"},
				    {"TINYINT", "tinyint"}, {"DOUBLE", "double"}, {"FLOAT", "float"},   {"VARCHAR", "string"}};
				auto type = TYPES.find(StringUtil::Upper(target.Cast<CastExpression>().TargetType().ToString()));
				if (type != TYPES.end()) {
					message = "cast(" + literal + " as " + type->second + ")";
				}
			}
		}
		parts.push_back("'" + message + "' is not true!");
	}
	if ((name == "lpad" || name == "rpad") && parts.size() == 2 && IsBinaryValueExpr(args[0].GetExpression()) &&
	    !(NamingContext() && SparkConfBool(*NamingContext(), "spark.sql.legacy.lpadRpadAlwaysReturnString"))) {
		// a binary value is padded with zero bytes: the default pad is X'00'
		parts.push_back("X'00'");
	}
	auto defaults = DEFAULTS.find(name);
	if (defaults != DEFAULTS.end()) {
		auto first = defaults->second.first;
		auto &values = defaults->second.second;
		if (parts.size() < first) {
			return false;
		}
		for (idx_t i = parts.size(); i < first + values.size(); i++) {
			parts.push_back(values[i - first]);
		}
	}
	// arguments Spark's name never shows: schemas and options, the rsd, the ignore-nulls flag
	static const unordered_set<string> FIRST_ONLY = {"from_json", "from_csv", "to_json", "to_csv", "schema_of_json",
	                                                 "schema_of_csv", "approx_count_distinct", "first", "last",
	                                                 "first_value", "last_value", "any_value"};
	if (FIRST_ONLY.count(name) && parts.size() > 1) {
		parts.resize(1);
	}
	if (name == "convert_timezone" && parts.size() == 2) {
		parts.insert(parts.begin(), "current_timezone()");
	}
	// pretty names other than the name called
	static const unordered_map<string, string> RENAMED = {
	    {"to_varchar", "to_char"},       {"random", "rand"},        {"current_schema", "current_database"},
	    {"user", "current_user"},        {"curdate", "current_date"},        {"spark_partition_id", "SPARK_PARTITION_ID"},
	    {"rlike", "RLIKE"},              {"regexp", "REGEXP"},      {"regexp_like", "REGEXP_LIKE"},
	    {"power", "POWER"}};
	auto renamed = RENAMED.find(name);
	if (renamed != RENAMED.end()) {
		name = renamed->second;
	}
	if (parts.size() == 2 &&
	    (name == "extract" || (name == "date_part" && StringUtil::CIEquals(WrittenToken(func), "extract")))) {
		// extract(field FROM source), which DuckDB transforms to date_part: Extract's sql, with the field as written
		auto field = WrittenToken(func, 2);
		if (name == "date_part" && WrittenToken(func, 1) == "(" && !field.empty() &&
		    StringUtil::CIEquals(WrittenToken(func, 3), "FROM")) {
			out = "extract(" + field + " FROM " + parts[1] + ")";
			return true;
		}
		// extract(expr, source), the function form (SpExtractCall, or `extract`(expr, source) through the macro):
		// Extract's sql spells the field expression
		out = "extract(" + parts[0] + " FROM " + parts[1] + ")";
		return true;
	}
	if (name == "datepart" && parts.size() == 2) {
		// DatePart's sql: datepart(field FROM source)
		out = "datepart(" + parts[0] + " FROM " + parts[1] + ")";
		return true;
	}
	if (name == "dateadd" && parts.size() == 2) {
		name = "date_add";
	}
	if ((name == "date_add" || name == "date_sub") && parts.size() == 2 && func.GetArguments().size() == 2) {
		// StringLiteralCoercion (not under ANSI) replaces a string day count with its INT before the column is named
		// (the literal as the transformer hands it: check_arg('+3', ...), a NULL string as cast_value(NULL, CAST(...)))
		const ParsedExpression *day = &func.GetArguments()[1].GetExpression();
		auto spark_call = [](const ParsedExpression &e, const char *call) {
			return e.GetExpressionClass() == ExpressionClass::FUNCTION &&
			       e.Cast<FunctionExpression>().FunctionName().GetIdentifierName() == call &&
			       e.Cast<FunctionExpression>().GetQualifiedName().Schema().GetIdentifierName() == SPARK_SCHEMA &&
			       !e.Cast<FunctionExpression>().GetArguments().empty();
		};
		if (spark_call(*day, "check_arg")) {
			day = &day->Cast<FunctionExpression>().GetArguments()[0].GetExpression();
		}
		auto context = NamingContext();
		if (context && !SparkAnsiEnabled(*context)) {
			int32_t days;
			if (day->GetExpressionClass() == ExpressionClass::CONSTANT &&
			    day->Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::STRING &&
			    SparkIntStringValue(day->Cast<ConstantExpression>().GetLiteral().text, days)) {
				parts[1] = std::to_string(days);
			} else if (spark_call(*day, "cast_value") && day->Cast<FunctionExpression>().GetArguments().size() == 2) {
				// a NULL string: the cast's NULL unboxed to an Int is 0
				auto &arguments = day->Cast<FunctionExpression>().GetArguments();
				auto &value = arguments[0].GetExpression();
				auto &target = arguments[1].GetExpression();
				if (value.GetExpressionClass() == ExpressionClass::CONSTANT &&
				    value.Cast<ConstantExpression>().GetLiteral().ToValue().IsNull() &&
				    target.GetExpressionClass() == ExpressionClass::CAST &&
				    StringUtil::CIEquals(target.Cast<CastExpression>().TargetType().ToString(), "VARCHAR")) {
					parts[1] = "0";
				}
			}
		}
	}
	if (name == "log") {
		if (parts.size() == 1) {
			parts.insert(parts.begin(), "E()");
		}
		name = "LOG";
	}
	// UnaryMathExpression / BinaryMathExpression carry an upper-case name (ceil / floor only without a scale)
	static const unordered_set<string> upper = {"sqrt",  "exp",   "log10", "log2",    "log1p",   "expm1",
	                                            "cbrt",  "sin",   "cos",   "tan",   "asin",    "acos",    "atan",
	                                            "sinh",  "cosh",  "tanh",  "asinh", "acosh",   "atanh",   "signum",
	                                            "degrees", "radians", "cot", "sec", "csc", "atan2", "hypot",
	                                            "e",    "pi"};
	if (upper.count(name) || ((name == "ceil" || name == "floor") && parts.size() == 1)) {
		name = StringUtil::Upper(name);
	}
	// an aggregate's DISTINCT (AggregateExpression.sql)
	out = name + "(" + (func.Distinct() ? "DISTINCT " : "") + StringUtil::Join(parts, ", ") + ")";
	return true;
}

bool SparkNameTextLevel(const ParsedExpression &expr, string &out);

//! The text Spark's column name shows for an aggregate's argument or FILTER condition: unqualified columns,
//! unquoted string literals, `(a + 1)` for operators, `CAST(a AS TINYINT)`. False for a construct without a known
//! spelling (the column then keeps its internal name). It recurses once per level of nesting, also from statement
//! hooks that run after the expression hooks, so it runs under the same stack guard (coalesce(...) nested 300 deep
//! overflowed a 512 KB main thread stack here); without a large stack for a deeply nested name, there is no name.
//! The lambda parameters in scope while a name is built (they print as namedlambdavariable())
vector<string> &LambdaNameScope() {
	static thread_local vector<string> scope;
	return scope;
}

//! The tokens of the statement whose select list is being named (SimpleSelectPost), or null: they tell how a call the
//! transformer has rewritten was written (negative(x) or -x, extract(f FROM x) or date_part(f, x)) without a marker
//! on the expression (which would change its ToString, and so view definitions and labels)
const TokenIterator *&NamingTokens() {
	static thread_local const TokenIterator *tokens = nullptr;
	return tokens;
}

//! The client context of the statement being named, or null (TIMESTAMP literals are named in the session time zone)
ClientContext *&NamingContext() {
	static thread_local ClientContext *context = nullptr;
	return context;
}

struct NamingTokensScope {
	explicit NamingTokensScope(const TokenIterator *tokens, ClientContext *context = nullptr)
	    : previous(NamingTokens()), previous_context(NamingContext()) {
		NamingTokens() = tokens;
		NamingContext() = context ? context : previous_context;
	}
	~NamingTokensScope() {
		NamingTokens() = previous;
		NamingContext() = previous_context;
	}
	const TokenIterator *previous;
	ClientContext *previous_context;
};

//! Spark's name of TIMESTAMP '<text>': Literal.sql prints the instant in the session time zone, so a literal with an
//! offset or a zone (12:30:00+05:30, 10:00:00 UTC) is the instant's local time. Worked out for a UTC session only: the
//! wall time of a region zone needs its rules (ICU), not reachable while parsing. False otherwise: the caller keeps
//! its name.
bool SparkTimestampLiteralText(const string &written, string &out) {
	auto context = NamingContext();
	auto text = written;
	StringUtil::Trim(text); // Spark trims the literal's text
	if (StringUtil::StartsWith(text, "+")) {
		text = text.substr(1);
	}
	// the partial forms Spark completes: yyyy, yyyy-[m]m, yyyy-[m]m-[d]d[ T]hh
	auto digits = [&](idx_t from, idx_t to) {
		return to <= text.size() && from < to && text.substr(from, to - from).find_first_not_of("0123456789") == string::npos;
	};
	if (text.size() >= 5 && text.size() <= 7 && text[0] == '-' && digits(1, text.size())) {
		// a negative year alone ('-000001', year -1; Spark takes 4 to 6 digits): Spark prints it with four digits,
		// -0001-01-01 00:00:00, year 0 without a sign (DuckDB parses no signed year; a name only, the value is the
		// dialect's timestamp_literal)
		auto year = std::stoi(text.substr(1));
		auto padded = to_string(year);
		while (padded.size() < 4) {
			padded = "0" + padded;
		}
		out = string("TIMESTAMP '") + (year == 0 ? "" : "-") + padded + "-01-01 00:00:00'";
		return true;
	}
	if (text.size() == 4 && digits(0, 4)) {
		text += "-01-01";
	} else if (digits(0, 4) && text.size() >= 6 && text.size() <= 7 && text[4] == '-' && digits(5, text.size())) {
		text += "-01";
	} else {
		auto sep = text.find_first_of(" T");
		if (sep != string::npos && sep >= 8 && text.size() - sep - 1 >= 1 && text.size() - sep - 1 <= 2 &&
		    digits(sep + 1, text.size())) {
			text = text.substr(0, sep) + " " + text.substr(sep + 1) + ":00";
		}
	}
	timestamp_t parsed;
	bool has_offset = false;
	string_t tz("", 0); // TryConvertTimestampTZ leaves it unset when the text has no zone
	if (Timestamp::TryConvertTimestampTZ(text.c_str(), text.size(), parsed, true, has_offset, tz) !=
	    TimestampCastResult::SUCCESS) {
		return false;
	}
	string zone = "UTC";
	if (context) {
		Value setting;
		if (context->TryGetCurrentSetting("TimeZone", setting) && !setting.IsNull()) {
			zone = setting.ToString();
		}
	}
	bool utc = zone == "UTC" || zone == "Etc/UTC" || zone == "GMT" || zone == "Z";
	auto written_zone = tz.GetString();
	int64_t wall = parsed.value;
	bool zoned_text = has_offset || !written_zone.empty();
	bool utc_text = !written_zone.empty() ? (written_zone == "UTC" || written_zone == "GMT" || written_zone == "Z") : true;
	if (!utc || (zoned_text && !utc_text)) {
		// the instant of a zone or offset, or a wall time of another session zone (out of a DST gap): Spark's name is
		// worked out with the zone's rules (ICU), not reachable while parsing; post-bind resolves the noted text
		auto shown = zoned_text ? text : SparkScalarString(Value::TIMESTAMP(timestamp_t(wall)));
		if (!context) {
			return false;
		}
		SparkNoteZonedTimestampLiteral(*context, shown);
		out = "TIMESTAMP '" + shown + "'";
		return true;
	}
	out = "TIMESTAMP '" + SparkScalarString(Value::TIMESTAMP(timestamp_t(wall))) + "'";
	return true;
}

//! The index of the token at `expr`'s query location (the start of what it was transformed from), or invalid
optional_idx WrittenTokenIndex(const ParsedExpression &expr) {
	auto tokens = NamingTokens();
	if (!tokens || !expr.HasQueryLocation()) {
		return optional_idx();
	}
	auto offset = expr.GetQueryLocation().offset;
	// the first token at each offset, indexed once per statement (a scan per lookup was quadratic in the select list)
	static thread_local const TokenIterator *indexed = nullptr;
	static thread_local idx_t indexed_size = 0;
	static thread_local unordered_map<idx_t, idx_t> first_at;
	if (indexed != tokens || indexed_size != tokens->Size() ||
	    (!first_at.empty() && tokens->GetToken(first_at.begin()->second).offset != first_at.begin()->first)) {
		// another statement's tokens: index them
		indexed = tokens;
		indexed_size = tokens->Size();
		first_at.clear();
		for (idx_t i = 0; i < tokens->Size(); i++) {
			first_at.emplace(tokens->GetToken(i).offset, i);
		}
	}
	auto entry = first_at.find(offset);
	if (entry == first_at.end() || tokens->GetToken(entry->second).offset != offset) {
		return optional_idx();
	}
	return entry->second;
}

//! The text of the token at `expr`'s query location ("negative", "-", "extract", "("), or empty
string WrittenToken(const ParsedExpression &expr, idx_t ahead) {
	auto index = WrittenTokenIndex(expr);
	if (!index.IsValid() || index.GetIndex() + ahead >= NamingTokens()->Size()) {
		return string();
	}
	return NamingTokens()->GetToken(index.GetIndex() + ahead).text;
}

//! Whether the statement's text at `expr`'s query location is the word `word` (what the user wrote, also where the
//! tokenizer rewrote the tokens)
bool WrittenSourceStartsWith(const ParsedExpression &expr, const char *word) {
	auto tokens = NamingTokens();
	if (!tokens || !tokens->Source() || !expr.HasQueryLocation()) {
		return false;
	}
	auto &source = *tokens->Source();
	auto offset = expr.GetQueryLocation().offset;
	auto length = strlen(word);
	return offset + length <= source.size() && StringUtil::CIEquals(source.c_str() + offset, length, word, length) &&
	       (offset + length == source.size() || !(StringUtil::CharacterIsAlphaNumeric(source[offset + length]) ||
	                                              source[offset + length] == '_'));
}

//! Whether the minus written at `expr`'s query location is directly followed by a number token (Spark's grammar
//! folds the sign into it: number: MINUS? INTEGER_VALUE / DECIMAL_VALUE / ...); true when the source is not known
bool WrittenMinusBeforeNumber(const ParsedExpression &expr) {
	auto tokens = NamingTokens();
	if (!tokens || !tokens->Source() || !expr.HasQueryLocation()) {
		return true;
	}
	auto &source = *tokens->Source();
	auto offset = expr.GetQueryLocation().offset;
	if (offset >= source.size() || source[offset] != '-') {
		return true;
	}
	offset++;
	// (whitespace and comments between the sign and the number: -/* c */1 is -1)
	while (offset < source.size()) {
		if (StringUtil::CharacterIsSpace(source[offset])) {
			offset++;
		} else if (source.compare(offset, 2, "/*") == 0) {
			// a bracketed comment nests in Spark's lexer: /* a /* b */ c */
			idx_t depth = 0;
			do {
				if (source.compare(offset, 2, "/*") == 0) {
					depth++;
					offset += 2;
				} else if (source.compare(offset, 2, "*/") == 0) {
					depth--;
					offset += 2;
				} else {
					offset++;
				}
			} while (depth > 0 && offset < source.size());
		} else if (source.compare(offset, 2, "--") == 0) {
			// a line comment ends at \n or \r
			while (offset < source.size() && source[offset] != '\n' && source[offset] != '\r') {
				offset++;
			}
		} else {
			break;
		}
	}
	return offset < source.size() && (StringUtil::CharacterIsDigit(source[offset]) || source[offset] == '.');
}

//! Whether the tokens from `expr`'s query location are `value IS [NOT] UNKNOWN` (the first IS of the value's level)
bool WrittenIsUnknown(const ParsedExpression &expr) {
	auto start = WrittenTokenIndex(expr);
	if (!start.IsValid()) {
		return false;
	}
	auto tokens = NamingTokens();
	idx_t depth = 0;
	for (idx_t i = start.GetIndex(); i < tokens->Size(); i++) {
		auto &text = tokens->GetToken(i).text;
		if (text == "(" || StringUtil::CIEquals(text, "CASE")) {
			depth++;
		} else if (text == ")" || text == "," || StringUtil::CIEquals(text, "END")) {
			if (depth == 0) {
				return false;
			}
			depth -= text != ",";
		} else if (depth == 0 && StringUtil::CIEquals(text, "IS")) {
			auto next = i + 1 < tokens->Size() && StringUtil::CIEquals(tokens->GetToken(i + 1).text, "NOT") ? i + 2 : i + 1;
			return next < tokens->Size() && StringUtil::CIEquals(tokens->GetToken(next).text, "UNKNOWN");
		}
	}
	return false;
}

//! An operand Spark's analyzer leaves as written, so that IsUnknown / IsNotUnknown keep their own sql: boolean,
//! binary and date literals under AND / OR / NOT and comparisons of literals of one type (a column, a call, a cast,
//! a number, string or NULL literal is rewritten, and the rebuilt node is a plain IsNull / IsNotNull)
bool UnknownOperandKept(const ParsedExpression &expr, idx_t depth) {
	if (depth > 64) {
		return false;
	}
	auto literal_kind = [](const ParsedExpression &e) -> string {
		if (e.GetExpressionClass() == ExpressionClass::CONSTANT) {
			auto type = e.Cast<ConstantExpression>().GetLiteral().ToValue().type().id();
			return type == LogicalTypeId::BOOLEAN ? "bool" : type == LogicalTypeId::BLOB ? "blob" : "";
		}
		if (e.GetExpressionClass() == ExpressionClass::CAST && e.Cast<CastExpression>().Child().GetExpressionClass() ==
		                                                           ExpressionClass::CONSTANT) {
			auto target = StringUtil::Upper(e.Cast<CastExpression>().TargetType().GetTypeName().GetIdentifierName());
			return target == "DATE" ? "date" : "";
		}
		return "";
	};
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::CONSTANT:
		return literal_kind(expr) == "bool";
	case ExpressionClass::CONJUNCTION:
		for (auto &child : expr.Cast<ConjunctionExpression>().GetChildren()) {
			if (!UnknownOperandKept(*child, depth + 1)) {
				return false;
			}
		}
		return true;
	case ExpressionClass::OPERATOR: {
		auto &op = expr.Cast<OperatorExpression>();
		return op.GetExpressionType() == ExpressionType::OPERATOR_NOT && op.GetChildren().size() == 1 &&
		       UnknownOperandKept(*op.GetChildren()[0], depth + 1);
	}
	case ExpressionClass::COMPARISON: {
		auto &comparison = expr.Cast<ComparisonExpression>();
		auto left = literal_kind(comparison.Left());
		return !left.empty() && left == literal_kind(comparison.Right());
	}
	case ExpressionClass::FUNCTION: {
		// the dialect's comparison calls (cmp_eq(a, b)) of two literals of one type
		auto &func = expr.Cast<FunctionExpression>();
		auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		if (!StringUtil::StartsWith(name, "cmp_") || func.GetArguments().size() != 2) {
			return false;
		}
		auto left = literal_kind(func.GetArguments()[0].GetExpression());
		return !left.empty() && left == literal_kind(func.GetArguments()[1].GetExpression());
	}
	default:
		return false;
	}
}

//! `likeall` / `likeany` / `notlikeall` / `notlikeany` when the tokens from `expr`'s query location are
//! `value [NOT] LIKE ALL|ANY|SOME (p1, ..., pn)` with n = `patterns` (the dialect expands it to LIKEs), else empty
string WrittenLikeQuantifier(const ParsedExpression &expr, idx_t patterns) {
	auto start = WrittenTokenIndex(expr);
	if (!start.IsValid()) {
		return string();
	}
	auto tokens = NamingTokens();
	idx_t depth = 0;
	for (idx_t i = start.GetIndex(); i < tokens->Size(); i++) {
		auto &text = tokens->GetToken(i).text;
		// CASE ... END nests like parentheses (a LIKE inside a CASE of the value is not the value's)
		if (text == "(" || StringUtil::CIEquals(text, "CASE")) {
			depth++;
			continue;
		}
		if (text == ")" || text == "," || StringUtil::CIEquals(text, "END")) {
			if (depth == 0) {
				return string();
			}
			if (text != ",") {
				depth--;
			}
			continue;
		}
		if (depth > 0 || !(StringUtil::CIEquals(text, "LIKE") || StringUtil::CIEquals(text, "ILIKE"))) {
			continue;
		}
		// the first LIKE of the value's level
		if (i + 2 >= tokens->Size() || tokens->GetToken(i + 2).text != "(") {
			return string();
		}
		auto quantifier = StringUtil::Upper(tokens->GetToken(i + 1).text);
		if (quantifier != "ALL" && quantifier != "ANY" && quantifier != "SOME") {
			return string();
		}
		idx_t count = 1, inner = 0;
		for (idx_t k = i + 3; k < tokens->Size(); k++) {
			auto &item = tokens->GetToken(k).text;
			if (item == "(") {
				inner++;
			} else if (item == ")") {
				if (inner == 0) {
					break;
				}
				inner--;
			} else if (item == "," && inner == 0) {
				count++;
			}
		}
		if (count != patterns) {
			return string();
		}
		bool negated = i > start.GetIndex() && StringUtil::CIEquals(tokens->GetToken(i - 1).text, "NOT");
		return string(negated ? "not" : "") + "like" + (quantifier == "ALL" ? "all" : "any");
	}
	return string();
}

//! reflect / java_method / try_reflect('class', 'method', 'arg', ...) as written (the dialect runs the call it
//! names): Spark's name shows the string arguments unquoted. Only string-literal arguments are named here.
bool WrittenReflectName(const ParsedExpression &expr, string &out) {
	auto tokens = NamingTokens();
	if (!tokens || !tokens->Source() || !expr.HasQueryLocation()) {
		return false;
	}
	string function;
	for (auto name : {"java_method", "try_reflect", "reflect"}) {
		if (WrittenSourceStartsWith(expr, name)) {
			function = name;
			break;
		}
	}
	if (function.empty()) {
		return false;
	}
	auto &source = *tokens->Source();
	idx_t pos = expr.GetQueryLocation().offset + function.size();
	while (pos < source.size() && StringUtil::CharacterIsSpace(source[pos])) {
		pos++;
	}
	if (pos >= source.size() || source[pos] != '(') {
		return false;
	}
	pos++;
	vector<string> parts;
	while (true) {
		while (pos < source.size() && StringUtil::CharacterIsSpace(source[pos])) {
			pos++;
		}
		if (pos < source.size() && (StringUtil::CharacterIsDigit(source[pos]) || source[pos] == '-')) {
			// a number argument (reflect('java.lang.Math', 'abs', -1)) as written
			auto end = pos + 1;
			while (end < source.size() && (StringUtil::CharacterIsDigit(source[end]) || source[end] == '.')) {
				end++;
			}
			parts.push_back(source.substr(pos, end - pos));
			pos = end;
			while (pos < source.size() && StringUtil::CharacterIsSpace(source[pos])) {
				pos++;
			}
			if (pos < source.size() && source[pos] == ',') {
				pos++;
				continue;
			}
			if (pos < source.size() && source[pos] == ')') {
				break;
			}
			return false;
		}
		if (pos >= source.size() || source[pos] != '\'') {
			return false;
		}
		auto close = source.find('\'', pos + 1);
		if (close == string::npos) {
			return false;
		}
		auto value = source.substr(pos + 1, close - pos - 1);
		if (value.find('\\') != string::npos) {
			return false;
		}
		parts.push_back(value);
		pos = close + 1;
		while (pos < source.size() && StringUtil::CharacterIsSpace(source[pos])) {
			pos++;
		}
		if (pos < source.size() && source[pos] == ',') {
			pos++;
			continue;
		}
		if (pos < source.size() && source[pos] == ')') {
			break;
		}
		return false;
	}
	out = function + "(" + StringUtil::Join(parts, ", ") + ")";
	return true;
}

//! Whether the text at `expr`'s query location is a binary literal `X '..'` (the tokenizer makes it unhex('..'))
bool WrittenSourceIsBinaryLiteral(const ParsedExpression &expr) {
	auto tokens = NamingTokens();
	if (!tokens || !tokens->Source() || !expr.HasQueryLocation()) {
		return false;
	}
	auto &source = *tokens->Source();
	auto offset = expr.GetQueryLocation().offset;
	return offset + 1 < source.size() && (source[offset] == 'X' || source[offset] == 'x') &&
	       (source[offset + 1] == ' ' || source[offset + 1] == '\t' || source[offset + 1] == '\n' ||
	        source[offset + 1] == '\'');
}

//! The names a query block's FROM binds (table names and aliases, lower case), for SubqueryOuterReferences
void FromQualifiers(const TableRef &ref, unordered_set<string> &names) {
	if (!ref.alias.empty()) {
		names.insert(StringUtil::Lower(ref.alias.GetIdentifierName()));
	}
	switch (ref.type) {
	case TableReferenceType::BASE_TABLE:
		if (ref.alias.empty()) { // (an alias hides the table's name)
			names.insert(StringUtil::Lower(ref.Cast<BaseTableRef>().Table().GetIdentifierName()));
		}
		break;
	case TableReferenceType::JOIN: {
		auto &join = ref.Cast<JoinRef>();
		if (join.left) {
			FromQualifiers(*join.left, names);
		}
		if (join.right) {
			FromQualifiers(*join.right, names);
		}
		break;
	}
	case TableReferenceType::PIVOT: {
		auto &pivot = ref.Cast<PivotRef>();
		if (pivot.source) {
			FromQualifiers(*pivot.source, names);
		}
		break;
	}
	default:
		break;
	}
}

void CollectOuterReferences(const QueryNode &node, vector<unordered_set<string>> &scopes, vector<string> &outer,
                            idx_t depth);

//! The relation names of the query block whose select list is being named (OuterQualifiersScope): a qualified column
//! of a subquery is an outer reference only when its qualifier is one of these (s.f of a struct column s is not)
unordered_set<string> *&EnclosingQualifiers() {
	static thread_local unordered_set<string> *qualifiers = nullptr;
	return qualifiers;
}

struct EnclosingQualifiersScope {
	explicit EnclosingQualifiersScope(unordered_set<string> *qualifiers) : previous(EnclosingQualifiers()) {
		EnclosingQualifiers() = qualifiers;
	}
	~EnclosingQualifiersScope() {
		EnclosingQualifiers() = previous;
	}
	unordered_set<string> *previous;
};

//! A qualified column reference that is a struct field access (s.f of a struct column s, t.s.f): the index of its
//! column part (s), the parts after it being fields; INVALID_INDEX for a column (a, t.a, db.t.a) or when the query
//! block's relations are not known. The relation qualifier is one of the block's FROM names (EnclosingQualifiers);
//! db.t.a takes its relation name t from the second part.
idx_t ColumnFieldAccessStart(const ColumnRefExpression &column) {
	auto &names = column.ColumnNames();
	auto qualifiers = EnclosingQualifiers();
	if (names.size() < 2 || !qualifiers || qualifiers->empty()) {
		return DConstants::INVALID_INDEX;
	}
	auto is_relation = [&](idx_t i) {
		return qualifiers->count(StringUtil::Lower(names[i].GetIdentifierName())) > 0;
	};
	idx_t start = 0;
	if (is_relation(0)) {
		start = 1;
	} else if (names.size() >= 3 && is_relation(1)) {
		start = 2;
	}
	return names.size() - start > 1 ? start : DConstants::INVALID_INDEX;
}


//! Binding-time knowledge for bare columns of a subquery (names-subquery-outer-references): set only by
//! SparkSubqueryNameWithColumns (pre-bind), which knows the columns a FROM clause exposes (lower case)
using ColumnSet = shared_ptr<unordered_set<string>>;
struct OuterColumnResolver {
	//! the columns of a FROM clause (null: they cannot be told)
	std::function<ColumnSet(const TableRef &)> columns;
	//! the enclosing block's columns
	ColumnSet enclosing;
	//! the columns of each subquery block entered (null for a block without FROM)
	vector<ColumnSet> own;
	//! the CTE definitions in scope, innermost last
	vector<const CommonTableExpressionMap *> ctes;
	//! the aliases of earlier items of the block's select list (lower case): a bare name among them that is no
	//! column of the block is Spark's lateral column alias reference, printed lateralAliasReference(name)
	unordered_set<string> lateral_aliases;
	//! a LATERAL subquery's outer relations, in FROM order: the name a qualified reference uses (lower case), the
	//! qualifier Spark prints for an outer attribute (outer(qualifier.column)) and the relation's columns
	struct LateralRelation {
		string name;
		string printed;
		ColumnSet columns;
	};
	vector<LateralRelation> lateral_outer;
	//! the subquery's own FROM: its relations' names and columns (a reference to them is no outer reference)
	unordered_set<string> lateral_own_names;
	ColumnSet lateral_own_columns;
	bool failed = false;
};

OuterColumnResolver *&ActiveOuterColumnResolver() {
	static thread_local OuterColumnResolver *resolver = nullptr;
	return resolver;
}

bool HasColumn(const ColumnSet &columns, const string &name) {
	return columns && columns->count(StringUtil::Lower(name)) > 0;
}

ColumnSet ResolverColumns(OuterColumnResolver &resolver, const TableRef &ref, idx_t depth = 0);

//! The output columns of a query node from its text: aliases and column names of the (first) select list, a bare star
//! through its FROM clause; null when an item has no known name
ColumnSet NodeColumns(OuterColumnResolver &resolver, const QueryNode &node, idx_t depth) {
	const QueryNode *current = &node;
	while (current->type == QueryNodeType::SET_OPERATION_NODE && !current->Cast<SetOperationNode>().children.empty()) {
		current = current->Cast<SetOperationNode>().children[0].get();
	}
	if (current->type != QueryNodeType::SELECT_NODE) {
		return nullptr;
	}
	auto &select = current->Cast<SelectNode>();
	resolver.ctes.push_back(&current->cte_map);
	auto result = make_shared_ptr<unordered_set<string>>();
	bool known = true;
	for (auto &item : select.select_list) {
		if (!item->GetAlias().empty()) {
			result->insert(StringUtil::Lower(item->GetAlias().GetIdentifierName()));
		} else if (item->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			result->insert(StringUtil::Lower(item->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName()));
		} else if (item->GetExpressionClass() == ExpressionClass::STAR &&
		           item->Cast<StarExpression>().RelationName().empty() && select.from_table) {
			auto from = ResolverColumns(resolver, *select.from_table, depth + 1);
			if (!from) {
				known = false;
				break;
			}
			result->insert(from->begin(), from->end());
		} else {
			known = false;
			break;
		}
	}
	resolver.ctes.pop_back();
	return known ? result : nullptr;
}

//! The columns a FROM item exposes: a CTE in scope from its definition, a join from both sides, anything else from
//! the pre-bind hook (a side bind, or a derived table's text)
ColumnSet ResolverColumns(OuterColumnResolver &resolver, const TableRef &ref, idx_t depth) {
	if (depth > 16) {
		return nullptr;
	}
	if (ref.type == TableReferenceType::BASE_TABLE) {
		auto &base = ref.Cast<BaseTableRef>();
		auto &qualified = base.GetQualifiedName();
		if (qualified.Catalog().empty() && qualified.Schema().empty()) {
			for (auto scope = resolver.ctes.rbegin(); scope != resolver.ctes.rend(); ++scope) {
				for (auto &entry : (*scope)->map) {
					if (!StringUtil::CIEquals(entry.first.GetIdentifierName(), base.Table().GetIdentifierName()) ||
					    !entry.second) {
						continue;
					}
					auto aliases = !ref.column_name_alias.empty() ? &ref.column_name_alias : &entry.second->aliases;
					if (!aliases->empty()) {
						auto result = make_shared_ptr<unordered_set<string>>();
						for (auto &name : *aliases) {
							result->insert(StringUtil::Lower(name.GetIdentifierName()));
						}
						return result;
					}
					return entry.second->query_node ? NodeColumns(resolver, *entry.second->query_node, depth + 1)
					                                : nullptr;
				}
			}
		}
	}
	if (ref.type == TableReferenceType::JOIN) {
		auto left = ResolverColumns(resolver, *ref.Cast<JoinRef>().left, depth + 1);
		auto right = ResolverColumns(resolver, *ref.Cast<JoinRef>().right, depth + 1);
		if (!left || !right) {
			return nullptr;
		}
		auto result = make_shared_ptr<unordered_set<string>>(*left);
		result->insert(right->begin(), right->end());
		return result;
	}
	if (!resolver.columns) {
		resolver.failed = true; // no binder here: a subquery's columns cannot be told
		return nullptr;
	}
	return resolver.columns(ref);
}

void CollectOuterReferences(const ParsedExpression &expr, vector<unordered_set<string>> &scopes, vector<string> &outer,
                            idx_t depth) {
	if (depth > 128) {
		return;
	}
	if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &names = expr.Cast<ColumnRefExpression>().ColumnNames();
		auto resolver = ActiveOuterColumnResolver();
		if (names.size() == 1 && resolver) {
			// a bare column: the subquery's own when one of its blocks binds it, else an outer reference when the
			// enclosing block binds it
			auto name = names[0].GetIdentifierName();
			for (auto &own : resolver->own) {
				if (HasColumn(own, name)) {
					return;
				}
			}
			if (HasColumn(resolver->enclosing, name)) {
				outer.push_back(name);
			}
			return;
		}
		if (resolver && names.size() >= 2) {
			// st.a, t.st.a: a field of a struct column st, the outer reference is the column
			auto first = StringUtil::Lower(names[0].GetIdentifierName());
			bool own_relation = false;
			for (auto &scope : scopes) {
				own_relation = own_relation || scope.count(first);
			}
			if (own_relation) {
				return;
			}
			bool relation = EnclosingQualifiers() && EnclosingQualifiers()->count(first);
			if (relation && names.size() >= 3 && HasColumn(resolver->enclosing, names[1].GetIdentifierName())) {
				outer.push_back(names[1].GetIdentifierName());
				return;
			}
			if (!relation) {
				for (auto &own : resolver->own) {
					if (HasColumn(own, first)) {
						return;
					}
				}
				if (HasColumn(resolver->enclosing, first)) {
					outer.push_back(names[0].GetIdentifierName());
					return;
				}
			}
		}
		if (names.size() != 2) {
			return; // a bare column (taken as the subquery's own) or a longer path
		}
		auto qualifier = StringUtil::Lower(names[0].GetIdentifierName());
		for (auto &scope : scopes) {
			if (scope.count(qualifier)) {
				return;
			}
		}
		if (!EnclosingQualifiers() || !EnclosingQualifiers()->count(qualifier)) {
			return; // not a relation of the enclosing block either (a struct field, or not known here)
		}
		outer.push_back(names[1].GetIdentifierName()); // duplicates are kept (getOuterReferences)
		return;
	}
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		auto &subquery = expr.Cast<SubqueryExpression>();
		if (subquery.GetChild()) {
			CollectOuterReferences(*subquery.GetChild(), scopes, outer, depth + 1);
		}
		if (subquery.Subquery() && subquery.Subquery()->node) {
			CollectOuterReferences(*subquery.Subquery()->node, scopes, outer, depth + 1);
		}
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { CollectOuterReferences(child, scopes, outer, depth + 1); });
}

void CollectOuterReferences(const QueryNode &node, vector<unordered_set<string>> &scopes, vector<string> &outer,
                            idx_t depth) {
	if (depth > 128) {
		return;
	}
	// the node's CTEs are in scope for its FROM clauses (binding-time knowledge only)
	struct CteScope {
		explicit CteScope(const QueryNode &node) : resolver(ActiveOuterColumnResolver()) {
			if (resolver) {
				resolver->ctes.push_back(&node.cte_map);
			}
		}
		~CteScope() {
			if (resolver) {
				resolver->ctes.pop_back();
			}
		}
		OuterColumnResolver *resolver;
	} cte_scope(node);
	unordered_set<string> names;
	for (auto &cte : node.cte_map.map) {
		names.insert(StringUtil::Lower(cte.first.GetIdentifierName()));
	}
	if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		scopes.push_back(std::move(names));
		for (auto &child : node.Cast<SetOperationNode>().children) {
			CollectOuterReferences(*child, scopes, outer, depth + 1);
		}
		scopes.pop_back();
		return;
	}
	if (node.type != QueryNodeType::SELECT_NODE) {
		return;
	}
	auto &select = node.Cast<SelectNode>();
	if (select.from_table) {
		FromQualifiers(*select.from_table, names);
	}
	auto resolver = ActiveOuterColumnResolver();
	if (resolver) {
		ColumnSet own;
		if (select.from_table && select.from_table->type != TableReferenceType::EMPTY_FROM) {
			own = ResolverColumns(*resolver, *select.from_table);
			if (!own) {
				resolver->failed = true;
			}
		}
		resolver->own.push_back(std::move(own));
	}
	scopes.push_back(std::move(names));
	auto visit = [&](const unique_ptr<ParsedExpression> &expr) {
		if (expr) {
			CollectOuterReferences(*expr, scopes, outer, depth + 1);
		}
	};
	// in the order of the plan Spark collects them from (SubExprUtils.getOuterReferences, top-down): the projection,
	// the HAVING filter, the aggregate, the WHERE filter, the join condition
	for (auto &item : select.select_list) {
		visit(item);
	}
	visit(select.qualify);
	visit(select.having);
	for (auto &group : select.groups.group_expressions) {
		visit(group);
	}
	visit(select.where_clause);
	if (select.from_table && select.from_table->type == TableReferenceType::JOIN) {
		visit(select.from_table->Cast<JoinRef>().condition);
	}
	if (resolver && select.from_table) {
		// the FROM clause's derived tables come below in the plan (getOuterReferences is top-down); with binding-time
		// knowledge their bare outer references are told apart too
		std::function<void(const TableRef &)> derived = [&](const TableRef &ref) {
			if (ref.type == TableReferenceType::SUBQUERY) {
				auto &subquery = ref.Cast<SubqueryRef>();
				if (subquery.subquery && subquery.subquery->node) {
					CollectOuterReferences(*subquery.subquery->node, scopes, outer, depth + 1);
				}
			} else if (ref.type == TableReferenceType::JOIN) {
				derived(*ref.Cast<JoinRef>().left);
				derived(*ref.Cast<JoinRef>().right);
			}
		};
		derived(*select.from_table);
	}
	if (resolver) {
		// the CTE bodies of the block come below its FROM clause in the plan
		for (auto &entry : node.cte_map.map) {
			if (entry.second && entry.second->query_node) {
				CollectOuterReferences(*entry.second->query_node, scopes, outer, depth + 1);
			}
		}
	}
	scopes.pop_back();
	if (resolver) {
		resolver->own.pop_back();
	}
}

//! Spark names a correlated subquery by its outer references (`scalarsubquery(dept)`): the columns of a qualifier
//! the subquery does not bind itself. A bare column is taken as the subquery's own (which one it is is known only
//! when binding: names-subquery-outer-refs)
string SubqueryOuterReferences(const SubqueryExpression &subquery) {
	vector<unordered_set<string>> scopes;
	vector<string> outer;
	if (subquery.Subquery() && subquery.Subquery()->node) {
		CollectOuterReferences(*subquery.Subquery()->node, scopes, outer, 0);
	}
	return StringUtil::Join(outer, ", ");
}

//! Spark's WindowExpression.sql: `f(args) OVER (PARTITION BY .. ORDER BY .. <frame>)` with the frame Spark resolves:
//! the frame a ranking or offset function requires, else the user's, else the default (RANGE BETWEEN UNBOUNDED
//! PRECEDING AND CURRENT ROW with an ORDER BY, ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING without)

//! IGNORE NULLS written with the call (`f(x) IGNORE NULLS`, or `first(x IGNORE NULLS)`), not an ignoreNulls argument,
//! which the grammar turns into the same flag
bool IgnoreNullsWrittenAfterCall(const ParsedExpression &call) {
	auto start = WrittenTokenIndex(call);
	auto tokens = NamingTokens();
	if (!start.IsValid() || !tokens) {
		return false;
	}
	idx_t depth = 0;
	for (idx_t i = start.GetIndex() + 1; i < tokens->Size(); i++) {
		auto &text = tokens->GetToken(i).text;
		if (text == "(") {
			depth++;
		} else if (text == ")") {
			if (depth <= 1) {
				// the tokenizer moves `f(x) IGNORE NULLS` into the call: `f(x IGNORE NULLS)`
				return depth == 1 && i >= start.GetIndex() + 3 &&
				       StringUtil::CIEquals(tokens->GetToken(i - 2).text, "ignore") &&
				       StringUtil::CIEquals(tokens->GetToken(i - 1).text, "nulls");
			}
			depth--;
		}
	}
	return false;
}

bool SparkWindowNameText(const WindowExpression &window, string &out) {
	// nth_value(x, n) IGNORE NULLS: NthValue's toString suffix (`nth_value(x, 1) ignore nulls`); First / Last name
	// their ignoreNulls flag nowhere, and Spark's Lag / Lead print without it (ignoreNulls is no child)
	auto lower_name = StringUtil::Lower(window.FunctionName().GetIdentifierName());
	bool ignore_nulls = window.IgnoreNulls() && lower_name == "nth_value";
	bool named_ignore_nulls = lower_name == "nth_value" || lower_name == "first_value" || lower_name == "last_value" ||
	                          lower_name == "lag" || lower_name == "lead" || lower_name == "postfix_lag" ||
	                          lower_name == "postfix_lead";
	if (window.Filter() || window.Distinct() || (window.IgnoreNulls() && !named_ignore_nulls) ||
	    !window.ArgOrders().empty() || window.WindowExclude() != WindowExcludeMode::NO_OTHER) {
		return false;
	}
	auto &schema = window.GetQualifiedName().Schema();
	if (!schema.empty() && !StringUtil::CIEquals(schema.GetIdentifierName(), SPARK_SCHEMA)) {
		return false;
	}
	auto name = StringUtil::Lower(window.FunctionName().GetIdentifierName());
	static const unordered_map<string, string> RENAMED = {
	    {"spark_sum", "sum"},       {"spark_avg", "avg"},         {"spark_mean", "mean"},
	    {"spark_try_sum", "try_sum"}, {"spark_try_avg", "try_avg"}, {"postfix_lag", "lag"},
	    {"postfix_lead", "lead"},   {"rank", "RANK"},             {"dense_rank", "DENSE_RANK"},
	    {"percent_rank", "PERCENT_RANK"}, {"count_star", "count"}, {"array_agg", "collect_list"}};
	auto renamed = RENAMED.find(name);
	string function = renamed == RENAMED.end() ? name : renamed->second;
	if (name == "first_value" || name == "last_value") {
		// first(x) / last(x) OVER (...), which the dialect runs as first_value / last_value, keep the written name
		auto written = StringUtil::Lower(WrittenToken(window));
		if (written == "first" || written == "last" || (name == "first_value" && written == "any_value")) {
			function = written;
		}
		if (window.IgnoreNulls() && written != "any_value" && IgnoreNullsWrittenAfterCall(window)) {
			// `first_value(x) IGNORE NULLS`: Spark's analyzer sets ignoreNulls with First.copy / Last.copy, which
			// drops the alias the function was called by (prettyName is then first / last)
			function = name == "first_value" ? "first" : "last";
		}
	}
	vector<string> args;
	bool counted_row = false;
	if (name == "count" && window.GetArguments().size() == 1 &&
	    window.GetArguments()[0].GetExpression().GetExpressionClass() == ExpressionClass::CASE) {
		// count(a, b) OVER (...) is count(CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE row(a, b) END) OVER (...)
		auto &otherwise = window.GetArguments()[0].GetExpression().Cast<CaseExpression>().Else();
		if (otherwise.GetExpressionClass() == ExpressionClass::FUNCTION &&
		    (StringUtil::CIEquals(otherwise.Cast<FunctionExpression>().FunctionName().GetIdentifierName(), "row") ||
		     StringUtil::CIEquals(otherwise.Cast<FunctionExpression>().FunctionName().GetIdentifierName(), "struct_pack"))) {
			args.clear();
			counted_row = true;
			for (auto &arg : otherwise.Cast<FunctionExpression>().GetArguments()) {
				string part;
				if (!SparkNameText(arg.GetExpression(), part)) {
					return false;
				}
				args.push_back(part);
			}
		}
	}
	for (auto &arg : window.GetArguments()) {
		string part;
		if (counted_row) {
			break;
		}
		if (!arg.GetName().empty() || !SparkNameText(arg.GetExpression(), part)) {
			return false;
		}
		args.push_back(part);
	}
	bool parameterless = name == "count" && window.GetArguments().size() == 1 &&
	                     window.GetArguments()[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT &&
	                     window.GetArguments()[0].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().IsNull() &&
	                     !window.GetArguments()[0].GetExpression().HasQueryLocation();
	if (parameterless) {
		// count() (spark.sql.legacy.allowParameterlessCount): the NULL the parser adds is no argument of Spark's
		args.clear();
	} else if ((name == "count_star" || name == "count") && args.empty()) {
		args.push_back("1");
	}
	if (args.size() == 2 && (function == "percentile" || function == "percentile_approx" || function == "approx_percentile")) {
		// the frequency / accuracy the analyzer fills in, as in the aggregate's name
		args.push_back(function == "percentile" ? "1" : "10000");
	}
	string frame;
	bool lag = function == "lag", lead = function == "lead";
	if (lag || lead) {
		if (args.empty() || args.size() > 3) {
			return false;
		}
		if (args.size() < 2) {
			args.push_back("1");
		}
		if (args.size() < 3) {
			args.push_back("NULL");
		}
		auto offset = (lag ? (StringUtil::StartsWith(args[1], "-") ? args[1].substr(1) : "-" + args[1]) : args[1]);
		int64_t folded;
		if (lag && FoldIntegerText(args[1], folded)) {
			// UnaryMinus(offset) is folded when foldable: lag(b, 0) is 0 FOLLOWING, lag(b, 1 + 1) -2 FOLLOWING
			offset = std::to_string(-folded);
		}
		if (lag && window.GetArguments().size() >= 2) {
			// Lag's frame offset is UnaryMinus(offset), folded to a literal when foldable: a cast of a constant is
			// its value (NULL when it does not cast)
			if (auto cast = NamedCall(WithoutArgumentCheck(window.GetArguments()[1].GetExpression()), "cast_value", 2)) {
				auto &source = cast->GetArguments()[0].GetExpression();
				auto &target = cast->GetArguments()[1].GetExpression();
				if (source.GetExpressionClass() == ExpressionClass::CONSTANT &&
				    target.GetExpressionClass() == ExpressionClass::CAST) {
					auto value = source.Cast<ConstantExpression>().GetLiteral().ToValue();
					string error;
					auto number = value.IsNull() ? optional<Value>() : value.DefaultTryCastAs(LogicalType::INTEGER, &error);
					if (!number || number->IsNull()) {
						offset = "NULL";
					} else {
						offset = std::to_string(-int64_t(number->GetValue<int32_t>()));
					}
				}
			}
		}
		frame = "ROWS BETWEEN " + offset + " FOLLOWING AND " + offset + " FOLLOWING";
	} else if (function == "RANK" || function == "DENSE_RANK" || function == "PERCENT_RANK" || function == "row_number" ||
	           function == "ntile") {
		frame = "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
	} else if (function == "cume_dist") {
		frame = "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
	} else if (window.WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING &&
	           window.WindowEnd() == WindowBoundary::CURRENT_ROW_RANGE) {
		frame = window.OrderBy().empty() ? "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
		                                 : "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
	} else {
		bool rows = false, range = false;
		std::function<bool(WindowBoundary, const unique_ptr<ParsedExpression> &, string &)> bound =
		    [&](WindowBoundary boundary, const unique_ptr<ParsedExpression> &value, string &text) {
			string part;
			if (value && (value->GetAlias() == SPARK_NEGATED_BOUND || value->GetAlias() == SPARK_MINUS_BOUND)) {
				// named as written: the offset negated again, on the other side
				bool minus = value->GetAlias() == SPARK_MINUS_BOUND;
				auto written = value->Copy();
				written->SetAlias(Identifier());
				if (minus) {
					written = SparkCall("negative", std::move(written));
				} else if (written->GetExpressionClass() == ExpressionClass::CONSTANT) {
					written = ConstantExpression::Number("-" + written->ToString());
				} else {
					written = written->Cast<FunctionExpression>().GetArguments()[0].GetExpression().Copy();
				}
				switch (boundary) {
				case WindowBoundary::EXPR_PRECEDING_ROWS:
					return bound(WindowBoundary::EXPR_FOLLOWING_ROWS, written, text);
				case WindowBoundary::EXPR_FOLLOWING_ROWS:
					return bound(WindowBoundary::EXPR_PRECEDING_ROWS, written, text);
				case WindowBoundary::EXPR_PRECEDING_RANGE:
					return bound(WindowBoundary::EXPR_FOLLOWING_RANGE, written, text);
				default:
					return bound(WindowBoundary::EXPR_PRECEDING_RANGE, written, text);
				}
			}
			switch (boundary) {
			case WindowBoundary::UNBOUNDED_PRECEDING:
				text = "UNBOUNDED PRECEDING";
				return true;
			case WindowBoundary::UNBOUNDED_FOLLOWING:
				text = "UNBOUNDED FOLLOWING";
				return true;
			case WindowBoundary::CURRENT_ROW_ROWS:
				rows = true;
				text = "CURRENT ROW";
				return true;
			case WindowBoundary::CURRENT_ROW_RANGE:
				range = true;
				text = "CURRENT ROW";
				return true;
			case WindowBoundary::EXPR_PRECEDING_ROWS:
			case WindowBoundary::EXPR_FOLLOWING_ROWS:
				rows = true;
				if (value && value->GetAlias() == SPARK_CURRENT_ROW_BOUND) {
					text = "CURRENT ROW";
					return true;
				}
				if (!value || !SparkNameText(*value, part)) {
					return false;
				}
				text = part + (boundary == WindowBoundary::EXPR_PRECEDING_ROWS ? " PRECEDING" : " FOLLOWING");
				return true;
			case WindowBoundary::EXPR_PRECEDING_RANGE:
			case WindowBoundary::EXPR_FOLLOWING_RANGE:
				range = true;
				if (value && value->GetAlias() == SPARK_CURRENT_ROW_BOUND) {
					text = "CURRENT ROW";
					return true;
				}
				if (!value || !SparkNameText(*value, part)) {
					return false;
				}
				// Spark coerces a RANGE offset to the ORDER BY key's type: `1 PRECEDING` stays when the offset already
				// has that type, a cast offset prints as the signed value, `(- 1) FOLLOWING`. The key's type is known
				// only when binding; an INT literal is taken to match (an INT key), any other offset not
				// (names-range-frame-type)
				if (boundary == WindowBoundary::EXPR_PRECEDING_RANGE) {
					bool int_literal = value->GetExpressionClass() == ExpressionClass::CONSTANT &&
					                   value->Cast<ConstantExpression>().GetLiteral().ToValue().type().id() ==
					                       LogicalTypeId::INTEGER;
					text = int_literal ? part + " PRECEDING" : "(- " + part + ") FOLLOWING";
				} else {
					text = part + " FOLLOWING";
				}
				return true;
			default:
				return false;
			}
		};
		string lower, upper;
		if (!bound(window.WindowStart(), window.StartExpr(), lower) || !bound(window.WindowEnd(), window.EndExpr(), upper) ||
		    (rows && range)) {
			return false;
		}
		frame = string(range ? "RANGE" : "ROWS") + " BETWEEN " + lower + " AND " + upper;
	}
	vector<string> spec;
	if (!window.Partitions().empty()) {
		string text;
		for (auto &partition : window.Partitions()) {
			string part;
			if (!SparkNameText(*partition, part)) {
				return false;
			}
			text += (text.empty() ? "" : ", ") + part;
		}
		spec.push_back("PARTITION BY " + text);
	}
	if (!window.OrderBy().empty()) {
		string text;
		for (auto &order : window.OrderBy()) {
			string part;
			if (!SparkNameText(*order.expression, part)) {
				return false;
			}
			bool descending = order.type == OrderType::DESCENDING;
			bool nulls_first = order.null_order == OrderByNullType::NULLS_FIRST ||
			                   (order.null_order == OrderByNullType::ORDER_DEFAULT && !descending);
			text += (text.empty() ? "" : ", ") + part + (descending ? " DESC" : " ASC") +
			        (nulls_first ? " NULLS FIRST" : " NULLS LAST");
		}
		spec.push_back("ORDER BY " + text);
	}
	spec.push_back(frame);
	auto call = function + "(" + StringUtil::Join(args, ", ") + ")" + (ignore_nulls ? " ignore nulls" : "");
	if (function == "quantile_cont" && args.size() == 2) {
		// percentile_cont(p) WITHIN GROUP (ORDER BY x) OVER (...), which the dialect runs as quantile_cont(x, p);
		// ORDER BY x DESC is quantile_cont(x, 1 - p)
		auto fraction = args[1];
		bool descending = false;
		auto &fraction_expr = window.GetArguments()[1].GetExpression();
		if (fraction_expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
			auto &minus = fraction_expr.Cast<FunctionExpression>();
			auto minus_name = minus.FunctionName().GetIdentifierName();
			if ((minus_name == "-" || minus_name == "subtract") && minus.GetArguments().size() == 2 &&
			    minus.GetArguments()[0].GetExpression().ToString() == "1" &&
			    SparkNameText(minus.GetArguments()[1].GetExpression(), fraction)) {
				descending = true;
			}
		}
		call = "percentile_cont(" + fraction + ") WITHIN GROUP (ORDER BY " + args[0] + (descending ? " DESC" : "") + ")";
	}
	out = call + " OVER (" + StringUtil::Join(spec, " ") + ")";
	return true;
}

//! Whether `target` (a DECIMAL type expression) is the type of the decimal literal `text` itself (BigDecimal's
//! precision and scale, at least the scale): the dialect writes the literal 1.5 as cast_value('1.5', DECIMAL(2, 1))
//! A plain decimal literal's text (`-0.00000010`, `01.5`, `.5`) as Java's BigDecimal.toString prints the value Spark
//! parses it to: no leading zeros, no sign on zero, and scientific notation when the adjusted exponent is below -6
//! (`1E-10`, `1.0E-7`). Empty when `text` is not a plain decimal.
string JavaDecimalText(const string &text) {
	if (text.empty()) {
		return string();
	}
	bool negative = text[0] == '-';
	auto body = negative || text[0] == '+' ? text.substr(1) : text;
	if (body.empty() || body.find_first_not_of("0123456789.") != string::npos ||
	    std::count(body.begin(), body.end(), '.') > 1 || body == ".") {
		return string();
	}
	auto point = body.find('.');
	auto int_part = point == string::npos ? body : body.substr(0, point);
	auto frac_part = point == string::npos ? string() : body.substr(point + 1);
	int64_t scale = int64_t(frac_part.size());
	auto unscaled = int_part + frac_part;
	auto start = unscaled.find_first_not_of('0');
	unscaled = start == string::npos ? "0" : unscaled.substr(start);
	bool zero = unscaled == "0";
	string sign = negative && !zero ? "-" : "";
	int64_t adjusted = int64_t(unscaled.size()) - 1 - scale;
	if (scale == 0) {
		return sign + unscaled;
	}
	if (adjusted >= -6) {
		// plain notation with exactly `scale` digits after the point
		if (int64_t(unscaled.size()) > scale) {
			return sign + unscaled.substr(0, unscaled.size() - scale) + "." + unscaled.substr(unscaled.size() - scale);
		}
		return sign + "0." + string(scale - unscaled.size(), '0') + unscaled;
	}
	auto mantissa = unscaled.substr(0, 1) + (unscaled.size() > 1 ? "." + unscaled.substr(1) : "");
	return sign + mantissa + "E" + (adjusted > 0 ? "+" : "") + to_string(adjusted);
}

//! A BigDecimal literal written with an exponent (0E5BD, 1e-2BD): the tokenizer expands its digits, so its type is
//! not the natural one of the text; Spark names it by its value
bool WrittenExponentDecimalLiteral(const ParsedExpression &expr) {
	auto tokens = NamingTokens();
	if (!tokens || !tokens->Source() || !expr.HasQueryLocation()) {
		return false;
	}
	auto &source = *tokens->Source();
	idx_t start = expr.GetQueryLocation().offset, end = start;
	bool exponent = false;
	while (end < source.size() && (StringUtil::CharacterIsDigit(source[end]) || source[end] == '.' ||
	                               ((source[end] == 'e' || source[end] == 'E') && end > start) ||
	                               ((source[end] == '-' || source[end] == '+') && end > start &&
	                                (source[end - 1] == 'e' || source[end - 1] == 'E')))) {
		exponent = exponent || source[end] == 'e' || source[end] == 'E';
		end++;
	}
	return exponent && end > start && end + 2 <= source.size() && StringUtil::CIEquals(source.substr(end, 2), "BD") &&
	       (end + 2 == source.size() || !StringUtil::CharacterIsAlphaNumeric(source[end + 2]));
}

bool IsNaturalDecimalLiteral(const ParsedExpression &literal, const ParsedExpression &target) {
	auto value = literal.Cast<ConstantExpression>().GetLiteral().ToValue();
	if (value.type().id() != LogicalTypeId::VARCHAR || value.IsNull()) {
		return false;
	}
	auto text = value.ToString();
	if (!text.empty() && (text[0] == '-' || text[0] == '+')) {
		text = text.substr(1);
	}
	auto dot = text.find('.');
	idx_t scale = dot == string::npos ? 0 : text.size() - dot - 1;
	string unscaled = dot == string::npos ? text : text.substr(0, dot) + text.substr(dot + 1);
	auto start = unscaled.find_first_not_of('0');
	idx_t digits = start == string::npos ? 1 : unscaled.size() - start;
	idx_t precision = MaxValue<idx_t>(digits, scale);
	LogicalType type;
	try {
		type = UnboundType::TryDefaultBind(target);
	} catch (std::exception &) {
		return false;
	}
	return type.id() == LogicalTypeId::DECIMAL && DecimalType::GetWidth(type) == precision &&
	       DecimalType::GetScale(type) == scale;
}

bool SparkNameText(const ParsedExpression &expr, string &out) {
	bool named = false;
	try {
		auto tokens = NamingTokens();
		auto naming_context = NamingContext();
		auto resolver = ActiveOuterColumnResolver();
		RunWithStackGuard([&]() {
			NamingTokensScope scope(tokens, naming_context); // the guard may run this on another thread
			auto previous = ActiveOuterColumnResolver();
			ActiveOuterColumnResolver() = resolver;
			try {
				named = SparkNameTextLevel(expr, out);
				if (named && out.size() > 1 && out[0] == '-' &&
				    (expr.GetExpressionClass() == ExpressionClass::CONSTANT || IsNumericLiteralExpr(expr)) &&
				    WrittenToken(expr) == "-" && WrittenToken(expr, 1) == "(") {
					// -(1): a sign before parentheses is UnaryMinus of the literal (the parser folded it); Spark's
					// literal takes only a sign written on the number
					out = "(- " + out.substr(1) + ")";
				}
			} catch (...) {
				ActiveOuterColumnResolver() = previous;
				throw;
			}
			ActiveOuterColumnResolver() = previous;
		});
	} catch (ParserException &e) {
		if (string(e.what()).find(NESTED_TOO_DEEPLY) == string::npos || HookDepthGuard::Get().depth > 0 ||
		    HookDepthGuard::Get().large_stack) {
			throw;
		}
		return false;
	}
	return named;
}

//! The call `expr` is when it calls `name` (any schema), else null
const FunctionExpression *NamedCall(const ParsedExpression &expr, const char *name, idx_t arguments) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return nullptr;
	}
	auto &func = expr.Cast<FunctionExpression>();
	if (!StringUtil::CIEquals(func.FunctionName().GetIdentifierName(), name) || func.GetArguments().size() != arguments) {
		return nullptr;
	}
	return &func;
}

//! A one-parameter lambda of the dialect's higher-order rewrites (`lambda __spark_entry: ...`)
bool InternalLambda(const ParsedExpression &expr, string &param, const ParsedExpression *&body) {
	if (expr.GetExpressionClass() != ExpressionClass::LAMBDA) {
		return false;
	}
	auto &lambda = expr.Cast<LambdaExpression>();
	string error;
	auto params = lambda.ExtractColumnRefExpressions(error);
	// (array_sort's comparator matrix takes the element's index too, as a second variable of the dialect's own)
	if (!error.empty() || params.empty() || params.size() > 2 ||
	    (params.size() == 2 &&
	     !StringUtil::EndsWith(params[1].get().Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName(),
	                           "_index"))) {
		return false;
	}
	param = params[0].get().Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
	if (!StringUtil::StartsWith(param, "__spark_")) {
		return false;
	}
	body = &lambda.Right();
	return true;
}

//! `lambdafunction(body, namedlambdavariable() x n)`: the body of a rewritten higher-order function, where the
//! dialect's own variables (and their struct_extract / map_extract_value accessors) are Spark's lambda variables
bool InternalLambdaName(const ParsedExpression &body, const vector<string> &params, idx_t variables, string &out) {
	auto &scope = LambdaNameScope();
	struct ScopeRestore {
		vector<string> &scope;
		idx_t depth;
		~ScopeRestore() {
			scope.resize(depth);
		}
	} restore {scope, scope.size()};
	for (auto &param : params) {
		scope.push_back(param);
	}
	string text;
	if (!SparkNameText(body, text)) {
		return false;
	}
	out = "lambdafunction(" + text;
	for (idx_t i = 0; i < variables; i++) {
		out += ", namedlambdavariable()";
	}
	out += ")";
	return true;
}

bool InLambdaScope(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF || expr.Cast<ColumnRefExpression>().IsQualified()) {
		return false;
	}
	auto name = expr.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
	for (auto &param : LambdaNameScope()) {
		if (StringUtil::CIEquals(param, name)) {
			return true;
		}
	}
	return false;
}

//! The dialect's rewrites of Spark's higher-order functions, named as Spark names the function it was written as:
//! transform_keys / transform_values / map_filter (map_from_entries_value over map_entries), array_sort with a
//! comparator (comparator_sort)
bool HigherOrderRewriteName(const FunctionExpression &func, const string &name, string &out) {
	auto &args = func.GetArguments();
	if (name == "map_from_entries_value" && args.size() == 1) {
		auto &inner = args[0].GetExpression();
		auto transform = NamedCall(inner, "list_transform", 2);
		auto filter = NamedCall(inner, "list_filter", 2);
		auto call = transform ? transform : filter;
		if (!call) {
			return false;
		}
		auto entries = NamedCall(call->GetArguments()[0].GetExpression(), "map_entries", 1);
		string param;
		const ParsedExpression *body = nullptr;
		if (!entries || !InternalLambda(call->GetArguments()[1].GetExpression(), param, body)) {
			return false;
		}
		string map, lambda;
		if (!SparkNameText(entries->GetArguments()[0].GetExpression(), map)) {
			return false;
		}
		if (filter) {
			if (!InternalLambdaName(*body, {param}, 2, lambda)) {
				return false;
			}
			out = "map_filter(" + map + ", " + lambda + ")";
			return true;
		}
		auto pack = NamedCall(*body, "struct_pack", 2);
		if (!pack || pack->GetArguments()[0].GetName().GetIdentifierName() != "key" ||
		    pack->GetArguments()[1].GetName().GetIdentifierName() != "value") {
			return false;
		}
		auto accessor = [&](const ParsedExpression &expr, const char *field) {
			auto extract = NamedCall(expr, "struct_extract", 2);
			if (!extract || !InLambdaScope(extract->GetArguments()[0].GetExpression())) {
				return false;
			}
			auto &key = extract->GetArguments()[1].GetExpression();
			return key.GetExpressionClass() == ExpressionClass::CONSTANT &&
			       key.Cast<ConstantExpression>().GetLiteral().ToValue().ToString() == field;
		};
		auto &key = pack->GetArguments()[0].GetExpression();
		auto &value = pack->GetArguments()[1].GetExpression();
		auto &scope = LambdaNameScope();
		scope.push_back(param);
		bool key_kept = accessor(key, "key"), value_kept = accessor(value, "value");
		scope.pop_back();
		if (key_kept == value_kept) {
			return false; // both kept or both changed: not one of the two functions
		}
		if (!InternalLambdaName(value_kept ? key : value, {param}, 2, lambda)) {
			return false;
		}
		out = string(value_kept ? "transform_keys(" : "transform_values(") + map + ", " + lambda + ")";
		return true;
	}
	if (name == "comparator_sort" && args.size() == 2) {
		// comparator_sort(a, list_transform(a, lambda left: list_transform(a, lambda right: comparator_result(f))))
		string left, right, array, lambda;
		const ParsedExpression *outer_body = nullptr, *inner_body = nullptr;
		auto outer = NamedCall(args[1].GetExpression(), "list_transform", 2);
		if (!outer || !InternalLambda(outer->GetArguments()[1].GetExpression(), left, outer_body)) {
			return false;
		}
		auto inner = NamedCall(*outer_body, "list_transform", 2);
		if (!inner || !InternalLambda(inner->GetArguments()[1].GetExpression(), right, inner_body)) {
			return false;
		}
		// (spark_call_mark(CASE WHEN <same index> THEN 0 ELSE comparator_result(f) END): the diagonal is skipped)
		if (auto mark = NamedCall(*inner_body, "spark_call_mark", 1)) {
			auto &marked = mark->GetArguments()[0].GetExpression();
			if (marked.GetExpressionClass() == ExpressionClass::CASE) {
				inner_body = &marked.Cast<CaseExpression>().Else();
			}
		}
		auto result = NamedCall(*inner_body, "comparator_result", 1);
		if (!result || !SparkNameText(args[0].GetExpression(), array) ||
		    !InternalLambdaName(result->GetArguments()[0].GetExpression(), {left, right}, 2, lambda)) {
			return false;
		}
		out = "array_sort(" + array + ", " + lambda + ")";
		return true;
	}
	if (name == "case_when" && !args.empty() && (args.size() % 2) == 1 &&
	    NamedCall(args.back().GetExpression(), "comparator_sort", 2)) {
		// array_sort with a comparator Spark's simple orders shortcut: the comparator branch names the call
		return SparkNameText(args.back().GetExpression(), out);
	}
	if ((name == "struct_extract" || name == "struct_extract_at") && args.size() == 2 &&
	    InLambdaScope(args[0].GetExpression())) {
		out = "namedlambdavariable()";
		// a field of the user's own lambda variable (l.col1) is GetStructField of it, printed .col1 (the dialect's
		// rewrites name their variables __spark_*, whose fields are no field of Spark's)
		auto &variable = args[0].GetExpression();
		auto &field = args[1].GetExpression();
		// (array_sort's comparator runs the user's two variables as __spark_left / __spark_right)
		auto variable_name = variable.GetExpressionClass() == ExpressionClass::COLUMN_REF
		                         ? variable.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName()
		                         : string();
		if (name == "struct_extract" && variable.GetExpressionClass() == ExpressionClass::COLUMN_REF &&
		    (!StringUtil::StartsWith(variable_name, "__spark") || variable_name == "__spark_left" ||
		     variable_name == "__spark_right") &&
		    field.GetExpressionClass() == ExpressionClass::CONSTANT) {
			auto value = field.Cast<ConstantExpression>().GetLiteral().ToValue();
			if (value.type().id() == LogicalTypeId::VARCHAR && !value.IsNull()) {
				out += "." + value.ToString();
			}
		}
		return true;
	}
	if (name == "struct_extract" && args.size() == 2 && !LambdaNameScope().empty() &&
	    args[0].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION &&
	    args[1].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
		// x.k of a variable x that the rewrite replaced by its own accessor (InlineLambda): a field of that variable
		auto &operand = args[0].GetExpression().Cast<FunctionExpression>();
		auto field = args[1].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue();
		string variable;
		if (!field.IsNull() && field.type().id() == LogicalTypeId::VARCHAR &&
		    HigherOrderRewriteName(operand, StringUtil::Lower(operand.FunctionName().GetIdentifierName()), variable) &&
		    StringUtil::StartsWith(variable, "namedlambdavariable()")) {
			out = variable + "." + field.ToString();
			return true;
		}
	}
	if (name == "map_extract_value" && args.size() == 2 && InLambdaScope(args[1].GetExpression())) {
		out = "namedlambdavariable()";
		return true;
	}
	return false;
}

//! map_zip_with / zip_with: CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE <rewrite> END
bool NullGuardedZipName(const CaseExpression &case_expr, string &out) {
	if (case_expr.CaseChecks().size() != 1) {
		return false;
	}
	auto &otherwise = case_expr.Else();
	string first, second, lambda, param;
	const ParsedExpression *body = nullptr;
	if (auto transform = NamedCall(otherwise, "list_transform", 2)) {
		// zip_with(a, b, f): list_transform(list_zip(a, b), lambda pair: f[struct_extract_at(pair, i)])
		auto zip = NamedCall(transform->GetArguments()[0].GetExpression(), "list_zip", 2);
		if (!zip || !InternalLambda(transform->GetArguments()[1].GetExpression(), param, body) ||
		    !SparkNameText(zip->GetArguments()[0].GetExpression(), first) ||
		    !SparkNameText(zip->GetArguments()[1].GetExpression(), second) ||
		    !InternalLambdaName(*body, {param}, 2, lambda)) {
			return false;
		}
		out = "zip_with(" + first + ", " + second + ", " + lambda + ")";
		return true;
	}
	// map_zip_with(m1, m2, f): map_from_entries_value(list_transform(array_distinct(map_zip_keys(map_keys(m1),
	// map_keys(m2))), lambda key: struct_pack(key := key, value := f[key, m1[key], m2[key]])))
	auto entries = NamedCall(otherwise, "map_from_entries_value", 1);
	auto transform = entries ? NamedCall(entries->GetArguments()[0].GetExpression(), "list_transform", 2) : nullptr;
	auto distinct = transform ? NamedCall(transform->GetArguments()[0].GetExpression(), "array_distinct", 1) : nullptr;
	auto concat = distinct ? NamedCall(distinct->GetArguments()[0].GetExpression(), "map_zip_keys", 2) : nullptr;
	if (!concat || !InternalLambda(transform->GetArguments()[1].GetExpression(), param, body)) {
		return false;
	}
	auto keys1 = NamedCall(concat->GetArguments()[0].GetExpression(), "map_keys", 1);
	auto keys2 = NamedCall(concat->GetArguments()[1].GetExpression(), "map_keys", 1);
	auto pack = NamedCall(*body, "struct_pack", 2);
	if (!keys1 || !keys2 || !pack || pack->GetArguments()[1].GetName().GetIdentifierName() != "value" ||
	    !SparkNameText(keys1->GetArguments()[0].GetExpression(), first) ||
	    !SparkNameText(keys2->GetArguments()[0].GetExpression(), second) ||
	    !InternalLambdaName(pack->GetArguments()[1].GetExpression(), {param}, 3, lambda)) {
		return false;
	}
	out = "map_zip_with(" + first + ", " + second + ", " + lambda + ")";
	return true;
}

//! check_arg(x, 'arrays_zip:i:n') calls under `expr`, by i
void CollectZipArguments(const ParsedExpression &expr, map<idx_t, const ParsedExpression *> &found, idx_t &count,
                         idx_t depth = 0) {
	if (depth > 32) {
		return;
	}
	if (auto check = NamedCall(expr, "check_arg", 2)) {
		auto &label = check->GetArguments()[1].GetExpression();
		if (label.GetExpressionClass() == ExpressionClass::CONSTANT) {
			auto text = label.Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
			auto parts = StringUtil::Split(text, ':');
			if (parts.size() == 3 && parts[0] == "arrays_zip") {
				idx_t index = std::stoull(parts[1]);
				count = std::stoull(parts[2]);
				found.emplace(index, &WithoutNullTypeMark(check->GetArguments()[0].GetExpression()));
				return;
			}
		}
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { CollectZipArguments(child, found, count, depth + 1); });
}

//! arrays_zip(a, b), which the dialect builds as CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE list_transform(...)
bool ArraysZipName(const CaseExpression &expr, string &out) {
	if (expr.CaseChecks().size() != 1) {
		return false;
	}
	map<idx_t, const ParsedExpression *> found;
	idx_t count = 0;
	CollectZipArguments(*expr.CaseChecks()[0].when_expr, found, count);
	if (found.empty()) {
		return false;
	}
	// the arguments in order: the operands of the WHEN's `a IS NULL OR b IS NULL ...` (an argument the dialect does
	// not check, such as the last one, has no check_arg label)
	vector<const ParsedExpression *> operands;
	std::function<bool(const ParsedExpression &)> collect = [&](const ParsedExpression &node) {
		if (node.GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
			for (auto &child : node.Cast<ConjunctionExpression>().GetChildren()) {
				if (!collect(*child)) {
					return false;
				}
			}
			return true;
		}
		if (node.GetExpressionType() != ExpressionType::OPERATOR_IS_NULL ||
		    node.Cast<OperatorExpression>().GetChildren().size() != 1) {
			return false;
		}
		const ParsedExpression *operand = node.Cast<OperatorExpression>().GetChildren()[0].get();
		if (auto check = NamedCall(*operand, "check_arg", 2)) {
			operand = &WithoutNullTypeMark(check->GetArguments()[0].GetExpression());
		}
		operands.push_back(operand);
		return true;
	};
	// (the WHEN is tagged hof_null_guard(...): NullIfAnyNull)
	auto guard = NamedCall(*expr.CaseChecks()[0].when_expr, "hof_null_guard", 1);
	if (!guard || !collect(guard->GetArguments()[0].GetExpression()) || operands.size() != count) {
		return false;
	}
	// the labels come from these operands themselves (not an arrays_zip nested in one): each labelled operand is the
	// argument at its own position, and the CASE is THEN NULL ELSE <zip>
	for (auto &entry : found) {
		if (entry.first >= operands.size() || operands[entry.first] != entry.second) {
			return false;
		}
	}
	auto &then = *expr.CaseChecks()[0].then_expr;
	if (then.GetExpressionClass() != ExpressionClass::CONSTANT ||
	    !then.Cast<ConstantExpression>().GetLiteral().ToValue().IsNull()) {
		return false;
	}
	string text;
	for (auto operand : operands) {
		string part;
		if (!SparkNameText(*operand, part)) {
			return false;
		}
		text += (text.empty() ? "" : ", ") + part;
	}
	out = "arrays_zip(" + text + ")";
	return true;
}

//! The LIKE call (or NOT of one) `expr` is, else null
const FunctionExpression *LikeCall(const ParsedExpression &expr) {
	auto *inner = &expr;
	if (expr.GetExpressionType() == ExpressionType::OPERATOR_NOT && expr.GetExpressionClass() == ExpressionClass::OPERATOR &&
	    expr.Cast<OperatorExpression>().GetChildren().size() == 1) {
		inner = expr.Cast<OperatorExpression>().GetChildren()[0].get();
	}
	if (inner->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return nullptr;
	}
	auto &func = inner->Cast<FunctionExpression>();
	auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
	return (name == "like" || name == "ilike" || name == "like_op" || name == "not_like_op") &&
	               func.GetArguments().size() == 2
	           ? &func
	           : nullptr;
}

void CollectConjunctionLeaves(const ParsedExpression &expr, ExpressionType type, vector<const ParsedExpression *> &leaves) {
	if (leaves.size() > 100000) {
		return;
	}
	if (expr.GetExpressionClass() == ExpressionClass::CONJUNCTION && expr.GetExpressionType() == type) {
		for (auto &child : expr.Cast<ConjunctionExpression>().GetChildren()) {
			CollectConjunctionLeaves(*child, type, leaves);
		}
		return;
	}
	leaves.push_back(&expr);
}

//! x [NOT] LIKE ALL / ANY (p, ...), which the dialect expands to LIKEs of x: Spark's LikeAll / NotLikeAny / ... are
//! named `likeall(x)` (the patterns are not in the name)
bool LikeQuantifiedName(const ParsedExpression &expr, string &out) {
	vector<const ParsedExpression *> leaves;
	if (expr.GetExpressionClass() == ExpressionClass::CONJUNCTION) {
		CollectConjunctionLeaves(expr, expr.GetExpressionType(), leaves);
	} else {
		leaves.push_back(&expr);
	}
	// the cheap checks first (the shape, then the tokens), so that an ordinary LIKE is not named twice
	for (auto leaf : leaves) {
		if (!LikeCall(*leaf)) {
			return false;
		}
	}
	auto quantifier = WrittenLikeQuantifier(expr, leaves.size());
	if (quantifier.empty()) {
		return false;
	}
	string value;
	bool ilike = false;
	for (auto leaf : leaves) {
		auto like = LikeCall(*leaf);
		// Spark builds LikeAny / LikeAll only when every pattern is a string literal; otherwise the LIKEs stay
		auto &pattern = like->GetArguments()[1].GetExpression();
		if (pattern.GetExpressionClass() != ExpressionClass::CONSTANT ||
		    pattern.Cast<ConstantExpression>().GetLiteral().ToValue().IsNull()) {
			return false;
		}
		ilike = StringUtil::CIEquals(like->FunctionName().GetIdentifierName(), "ilike");
		string part;
		if (!SparkNameText(like->GetArguments()[0].GetExpression(), part) || (!value.empty() && part != value)) {
			return false;
		}
		value = part;
	}
	if (ilike) {
		value = "lower(" + value + ")"; // ILIKE ANY is LikeAny over lower(x)
	}
	bool all = StringUtil::EndsWith(quantifier, "all");
	if (leaves.size() > 1 && all != (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND)) {
		return false;
	}
	out = quantifier + "(" + value + ")";
	return true;
}

//! The grammar's FILTER of a percentile rewrite: `x IS NOT NULL`, or a user's condition before it, which DuckDB keeps
//! as the leading children of one flattened AND (`a AND b AND x IS NOT NULL`). `filter` is the user's condition's
//! text, empty for none; false for another shape.
bool PercentileUserFilter(const ParsedExpression &condition, string &filter) {
	filter.clear();
	if (condition.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL) {
		return true;
	}
	if (condition.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
		return false;
	}
	auto &children = condition.Cast<ConjunctionExpression>().GetChildren();
	if (children.size() < 2 || children.back()->GetExpressionType() != ExpressionType::OPERATOR_IS_NOT_NULL) {
		return false;
	}
	if (children.size() == 2) {
		return SparkNameText(*children[0], filter);
	}
	vector<unique_ptr<ParsedExpression>> user;
	for (idx_t i = 0; i + 1 < children.size(); i++) {
		user.push_back(children[i]->Copy());
	}
	ConjunctionExpression conjunction(ExpressionType::CONJUNCTION_AND, std::move(user));
	return SparkNameText(conjunction, filter);
}

bool SparkNameTextLevel(const ParsedExpression &expr, string &out) {
	if (LikeCall(expr) && LikeQuantifiedName(expr, out)) {
		return true; // x LIKE ALL ('p'): one pattern, a single LIKE
	}
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		// the merge lambda's positional wrapper (WrapArgTypeChecks) is not part of Spark's text
		auto &func = expr.Cast<FunctionExpression>();
		if (StringUtil::CIEquals(func.FunctionName().GetIdentifierName(), "unname_struct") &&
		    func.GetArguments().size() == 1) {
			return SparkNameTextLevel(func.GetArguments()[0].GetExpression(), out);
		}
	}
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::CAST: {
		// DATE '...' uses DuckDB's type-literal node; an explicit CAST is a cast_value call.
		auto &cast = expr.Cast<CastExpression>();
		if (cast.Child().GetExpressionClass() == ExpressionClass::CONSTANT &&
		    cast.Child().Cast<ConstantExpression>().GetLiteral().ToValue().IsNull()) {
			// a NULL the dialect types for a function (size(NULL)); a CAST the user wrote is cast_value
			out = "NULL";
			return true;
		}
		if (cast.Child().GetExpressionClass() == ExpressionClass::WINDOW ||
		    cast.Child().GetExpressionType() == ExpressionType::GROUPING_FUNCTION ||
		    (cast.Child().GetExpressionClass() == ExpressionClass::COLUMN_REF && !LambdaNameScope().empty() &&
		     StringUtil::StartsWith(cast.Child().Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName(),
		                            "__spark_"))) {
			// the dialect's result-type casts (rank() is INT, grouping() TINYINT): named by the function
			return SparkNameText(cast.Child(), out);
		}
		auto target = StringUtil::Upper(cast.TargetType().GetTypeName().GetIdentifierName());
		if ((target != "DATE" && target != "TIMESTAMP") || cast.Child().GetExpressionClass() != ExpressionClass::CONSTANT) {
			return false;
		}
		auto value = cast.Child().Cast<ConstantExpression>().GetLiteral().ToValue();
		if (!value.IsNull() && value.type().id() == LogicalTypeId::VARCHAR) {
			// Spark trims the literal; a DATE takes the date before a ' ' or 'T' and completes 'yyyy' / 'yyyy-m'
			auto text = value.ToString();
			StringUtil::Trim(text);
			if (target == "DATE") {
				if (StringUtil::StartsWith(text, "+")) {
					text = text.substr(1);
				}
				text = text.substr(0, MinValue(text.find(' '), text.find('T')));
				auto dash = text.find('-');
				bool year_only = text.size() == 4 && text.find_first_not_of("0123456789") == string::npos;
				bool year_month = dash == 4 && text.size() > 5 && text.size() <= 7 &&
				                  text.find_first_not_of("0123456789-") == string::npos && text.find('-', 5) == string::npos;
				text += year_only ? "-01-01" : year_month ? "-01" : "";
			}
			value = Value(text);
		}
		if (target == "TIMESTAMP" && !value.IsNull() && SparkTimestampLiteralText(value.ToString(), out)) {
			return true;
		}
		auto typed = value.DefaultTryCastAs(target == "DATE" ? LogicalType::DATE : LogicalType::TIMESTAMP);
		if (!typed || typed->IsNull()) {
			return false;
		}
		out = target + " '" + SparkScalarString(*typed) + "'";
		return true;
	}
	case ExpressionClass::CONSTANT: {
		auto value = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
		out = value.type().id() == LogicalTypeId::VARCHAR ? value.ToString() : expr.ToString();
		if (value.type().id() == LogicalTypeId::DOUBLE && !value.IsNull()) {
			// a DOUBLE literal (1e-3, 1E2) prints as Java's Double.toString (0.001, 100.0)
			out = SparkScalarString(value);
		}
		if (value.type().id() == LogicalTypeId::BLOB && StringUtil::StartsWith(out, "X'")) {
			// a binary literal prints its bytes as upper-case hex
			out = StringUtil::Upper(out);
		}
		if (value.type().IsIntegral() && !value.IsNull() && !out.empty()) {
			// -0 is the literal 0, 07 is 7
			auto integer = JavaDecimalText(out);
			if (!integer.empty()) {
				out = integer;
			}
		}
		if (value.type().id() == LogicalTypeId::DECIMAL && !out.empty()) {
			// a decimal literal prints as BigDecimal (01.5 -> 1.5, .5 -> 0.5, 0.0000000001 -> 1E-10)
			auto decimal = JavaDecimalText(out);
			if (!decimal.empty()) {
				out = decimal;
			}
		}
		return true;
	}
	case ExpressionClass::COLUMN_REF: {
		auto &column = expr.Cast<ColumnRefExpression>();
		if (column.IsQualified() && column.GetColumnName().GetIdentifierName() == "*") {
			return false;
		}
		{
			// an outer reference of a LATERAL subquery: outer(qualifier.column) (pre-bind only, from the side-bound
			// relations to its left)
			auto resolver = ActiveOuterColumnResolver();
			if (resolver && resolver->own.empty() && !resolver->lateral_outer.empty() && LambdaNameScope().empty()) {
				auto &names = column.ColumnNames();
				auto name = column.GetColumnName().GetIdentifierName();
				if (names.size() == 2) {
					auto qualifier = StringUtil::Lower(names[0].GetIdentifierName());
					if (!resolver->lateral_own_names.count(qualifier)) {
						for (auto &relation : resolver->lateral_outer) {
							if (relation.name == qualifier) {
								if (relation.printed.empty()) {
									resolver->failed = true;
								}
								out = "outer(" + relation.printed + "." + name + ")";
								return true;
							}
						}
					}
				} else if (names.size() == 1 && !HasColumn(resolver->lateral_own_columns, name)) {
					for (auto &relation : resolver->lateral_outer) {
						if (HasColumn(relation.columns, name)) {
							if (relation.printed.empty()) {
								resolver->failed = true;
							}
							out = "outer(" + relation.printed + "." + name + ")";
							return true;
						}
					}
				}
			}
		}
		if (!column.IsQualified()) {
			for (auto &param : LambdaNameScope()) {
				if (StringUtil::CIEquals(param, column.GetColumnName().GetIdentifierName())) {
					out = "namedlambdavariable()";
					return true;
				}
			}
		} else {
			// l.col1.f of a lambda variable l: GetStructFields of it, printed namedlambdavariable().col1.f
			for (auto &param : LambdaNameScope()) {
				if (StringUtil::CIEquals(param, column.ColumnNames()[0].GetIdentifierName())) {
					out = "namedlambdavariable()";
					for (idx_t i = 1; i < column.ColumnNames().size(); i++) {
						out += "." + column.ColumnNames()[i].GetIdentifierName();
					}
					return true;
				}
			}
		}
		// the attribute's name as written, unquoted and without its qualifier; s.f of a struct column s (s is no
		// relation of the query block) is the field access, named s.f (t.s.f too: the qualifier is not printed)
		out = SparkVisibleName(column.GetColumnName().GetIdentifierName());
		auto field_start = ColumnFieldAccessStart(column);
		for (idx_t i = column.ColumnNames().size() - 1; field_start != DConstants::INVALID_INDEX && i > field_start; i--) {
			out = column.ColumnNames()[i - 1].GetIdentifierName() + "." + out;
		}
		if (!column.IsQualified()) {
			// CURRENT_DATE / CURRENT_TIMESTAMP / CURRENT_USER / USER without parentheses are the functions, unless a
			// column of the query block has the name (Spark resolves the attribute first): known only at pre-bind,
			// where the block's FROM columns are given (the item's own block; a subquery's is left as it was)
			auto lower = StringUtil::Lower(out);
			auto resolver = ActiveOuterColumnResolver();
			if (resolver && resolver->own.empty() && resolver->lateral_aliases.count(lower) &&
			    !HasColumn(resolver->enclosing, lower)) {
				out = "lateralAliasReference(" + out + ")";
				return true;
			}
			bool shadowed = resolver && resolver->own.empty() && HasColumn(resolver->enclosing, lower);
			if (!shadowed &&
			    (lower == "current_date" || lower == "current_timestamp" || lower == "current_user" || lower == "user")) {
				out = (lower == "user" ? string("current_user") : lower) + "()";
			}
		}
		return true;
	}
	case ExpressionClass::LAMBDA: {
		// lambdafunction(body, namedlambdavariable(), ...): Spark prints each variable as namedlambdavariable()
		auto &lambda = expr.Cast<LambdaExpression>();
		string error;
		auto params = lambda.ExtractColumnRefExpressions(error);
		if (!error.empty() || params.empty()) {
			return false;
		}
		auto &scope = LambdaNameScope();
		// restored on every exit: a too-deep body throws here and is named again on a large stack, and the
		// parameters must not stay in scope for this thread's later statements
		struct ScopeRestore {
			vector<string> &scope;
			idx_t depth;
			~ScopeRestore() {
				scope.resize(depth);
			}
		} restore {scope, scope.size()};
		for (auto &param : params) {
			scope.push_back(param.get().Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
		}
		string body;
		bool named = SparkNameText(lambda.Right(), body);
		if (!named) {
			return false;
		}
		out = "lambdafunction(" + body;
		for (idx_t i = 0; i < params.size(); i++) {
			out += ", namedlambdavariable()";
		}
		out += ")";
		return true;
	}
	case ExpressionClass::CONJUNCTION: {
		auto &conjunction = expr.Cast<ConjunctionExpression>();
		string quantified;
		if (LikeQuantifiedName(conjunction, quantified)) {
			out = quantified;
			return true;
		}
		string keyword = conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_AND ? " AND " : " OR ";
		vector<string> parts;
		for (auto &child : conjunction.GetChildren()) {
			string part;
			if (!SparkNameText(*child, part)) {
				return false;
			}
			parts.push_back(part);
		}
		if (parts.empty()) {
			return false;
		}
		// Spark's parser makes a chain of one operator a balanced tree (AstBuilder.visitLogicalBinary) and keeps a
		// parenthesized group as one operand; DuckDB flattens both, so the tree is rebuilt from the written operators:
		// an operator deeper in parentheses than its neighbours belongs to a group (depths[k]: of the one after child k)
		vector<int64_t> depths;
		if (auto tokens = NamingTokens()) {
			auto word = StringUtil::Upper(keyword);
			StringUtil::Trim(word);
			auto &children = conjunction.GetChildren();
			auto last = WrittenTokenIndex(*children[0]);
			int64_t depth = 0;
			for (idx_t k = 1; k < children.size(); k++) {
				auto to = WrittenTokenIndex(*children[k]);
				if (!last.IsValid() || !to.IsValid() || last.GetIndex() >= to.GetIndex()) {
					break;
				}
				bool found = false;
				int64_t lowest = 0;
				for (idx_t i = last.GetIndex(); i < to.GetIndex(); i++) {
					auto &token = tokens->GetToken(i).text;
					depth += token == "(" ? 1 : token == ")" ? -1 : 0;
					if (StringUtil::CIEquals(token, word) && (!found || depth < lowest)) {
						found = true;
						lowest = depth;
					}
				}
				if (!found) {
					break;
				}
				depths.push_back(lowest);
				last = to;
			}
		}
		std::function<string(const vector<string> &, idx_t, idx_t)> balanced = [&](const vector<string> &operands, idx_t low,
		                                                                          idx_t high) -> string {
			if (low == high) {
				return operands[low];
			}
			auto mid = low + (high - low) / 2;
			return "(" + balanced(operands, low, mid) + keyword + balanced(operands, mid + 1, high) + ")";
		};
		std::function<string(idx_t, idx_t)> grouped = [&](idx_t low, idx_t high) -> string {
			if (low == high) {
				return parts[low];
			}
			auto lowest = *std::min_element(depths.begin() + NumericCast<int64_t>(low),
			                                depths.begin() + NumericCast<int64_t>(high));
			vector<string> operands;
			auto start = low;
			for (idx_t k = low; k < high; k++) {
				if (depths[k] == lowest) {
					operands.push_back(grouped(start, k));
					start = k + 1;
				}
			}
			operands.push_back(grouped(start, high));
			return balanced(operands, 0, operands.size() - 1);
		};
		if (depths.size() + 1 == parts.size()) {
			out = grouped(0, parts.size() - 1);
			return true;
		}
		string text;
		for (auto &part : parts) {
			text = text.empty() ? part : "(" + text + keyword + part + ")";
		}
		out = text;
		return true;
	}
	case ExpressionClass::FUNCTION: {
		auto &func = expr.Cast<FunctionExpression>();
		auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		auto &args = func.GetArguments();
		if (name == "__named_struct" && args.size() % 3 == 0 && !args.empty()) {
			// named_struct(name, value, ...) with names that are not literals: (check, name, value) triples
			string text;
			for (idx_t i = 0; i < args.size(); i += 3) {
				string field, value;
				if (!SparkNameText(args[i + 1].GetExpression(), field) || !SparkNameText(args[i + 2].GetExpression(), value)) {
					return false;
				}
				text += (i ? ", " : "") + field + ", " + value;
			}
			out = "named_struct(" + text + ")";
			return true;
		}
		if (name == "__spark_window" && func.GetQualifiedName().Schema() == Identifier(SPARK_SCHEMA)) {
			out = "window"; // window(ts, ...) is the column `window` (TimeWindow's alias)
			return true;
		}
		if (name == "from_json" && args.size() >= 2 &&
		    args[1].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
			// from_json with a MAP schema: JsonToStructs is aliased `entries`
			auto schema = args[1].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
			StringUtil::Trim(schema);
			if (StringUtil::StartsWith(StringUtil::Lower(schema), "map<")) {
				out = "entries";
				return true;
			}
		}
		if (StringUtil::EndsWith(name, SUBQUERY_MACRO_SUFFIX) && func.GetQualifiedName().Schema() == Identifier(SPARK_SCHEMA)) {
			// a macro's variant for a subquery argument: named as the function called
			name = name.substr(0, name.size() - strlen(SUBQUERY_MACRO_SUFFIX));
		}
		if (name == "mode_pick" && args.size() == 1 &&
		    args[0].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION &&
		    StringUtil::CIEquals(args[0].GetExpression().Cast<FunctionExpression>().FunctionName().GetIdentifierName(),
		                         "histogram") &&
		    args[0].GetExpression().Cast<FunctionExpression>().GetArguments().size() == 1) {
			// mode(x) as the grammar rewrites it: mode_pick(histogram(zero_mark(x)))
			string value;
			auto &counted = args[0].GetExpression().Cast<FunctionExpression>().GetArguments()[0].GetExpression();
			auto marked = NamedCall(counted, "zero_mark", 1);
			if (!SparkNameText(marked ? marked->GetArguments()[0].GetExpression() : counted, value)) {
				return false;
			}
			out = "mode(" + value + ")";
			return true;
		}
		if ((name == "macro_aggregate" || name == "name_as") && args.size() == 2 &&
		    args[1].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
			// a macro aggregate with DISTINCT / FILTER (RewriteFunction): the name of the call as written
			auto value = args[1].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue();
			if (value.IsNull() || StringValue::Get(value).empty()) {
				return false;
			}
			out = StringValue::Get(value);
			return true;
		}
		if (name == "ignore_args" && args.size() == 2 &&
		    args[0].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION &&
		    args[1].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION) {
			// percentile_approx / approx_percentile(DISTINCT x, p[, accuracy]) as RewriteFunction builds it:
			// ignore_args(quantile_disc(DISTINCT x, percentile_accuracy(p, a)), as_long(strict_no_interval(a, name,
			// ...)))
			auto &quantile = args[0].GetExpression().Cast<FunctionExpression>();
			auto &check = args[1].GetExpression().Cast<FunctionExpression>();
			auto &q_args = quantile.GetArguments();
			if (StringUtil::CIEquals(quantile.FunctionName().GetIdentifierName(), "quantile_disc") &&
			    quantile.Distinct() && q_args.size() == 2 &&
			    q_args[1].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION &&
			    check.GetArguments().size() == 1 &&
			    check.GetArguments()[0].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION) {
				auto &accuracy = q_args[1].GetExpression().Cast<FunctionExpression>().GetArguments();
				auto &interval_check =
				    check.GetArguments()[0].GetExpression().Cast<FunctionExpression>().GetArguments();
				string value, fraction, limit;
				if (accuracy.size() == 2 && interval_check.size() == 4 &&
				    interval_check[1].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT &&
				    SparkNameText(q_args[0].GetExpression(), value) &&
				    SparkNameText(accuracy[0].GetExpression(), fraction) &&
				    SparkNameText(accuracy[1].GetExpression(), limit)) {
					auto written = interval_check[1].GetExpression().Cast<ConstantExpression>().GetLiteral().text;
					out = written + "(DISTINCT " + value + ", " + fraction + ", " + limit + ")";
					return true;
				}
			}
		}
		if (name == "percentile_result" && args.size() == 1 &&
		    args[0].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION) {
			// percentile_disc / percentile_cont(p) WITHIN GROUP (ORDER BY x [DESC]) as the grammar rewrites it:
			// percentile_result(percentile_*_pick(list(x ORDER BY x [DESC]) FILTER (WHERE x IS NOT NULL), p))
			auto &pick = args[0].GetExpression().Cast<FunctionExpression>();
			auto pick_name = StringUtil::Lower(pick.FunctionName().GetIdentifierName());
			auto &pick_args = pick.GetArguments();
			if ((pick_name == "percentile_disc_pick" || pick_name == "percentile_cont_pick") && pick_args.size() == 2 &&
			    pick_args[0].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION) {
				auto &values = pick_args[0].GetExpression().Cast<FunctionExpression>();
				string fraction, key, user_filter;
				// the grammar's own filter (x IS NOT NULL), after a user's FILTER condition
				bool own_filter = values.Filter() && PercentileUserFilter(*values.Filter(), user_filter);
				if (own_filter && values.OrderBy() && values.OrderBy()->orders.size() == 1 &&
				    SparkNameText(pick_args[1].GetExpression(), fraction) &&
				    SparkNameText(*values.OrderBy()->orders[0].expression, key)) {
					out = pick_name.substr(0, pick_name.size() - 5) + "(" + fraction + ") WITHIN GROUP (ORDER BY " +
					      key + (values.OrderBy()->orders[0].type == OrderType::DESCENDING ? " DESC" : "") + ")" +
					      (user_filter.empty() ? "" : " FILTER (WHERE " + user_filter + ")");
					return true;
				}
			}
		}
		if (func.GetQualifiedName().Schema().empty() && !func.Distinct() && name == "quantile_cont" &&
		    args.size() == 1 && func.OrderBy() && func.OrderBy()->orders.size() == 1) {
			// percentile_cont(p) WITHIN GROUP (ORDER BY x [DESC]) [FILTER (WHERE c)]
			string fraction, key, filter;
			auto &order = func.OrderBy()->orders[0];
			if (!SparkNameText(args[0].GetExpression(), fraction) || !SparkNameText(*order.expression, key) ||
			    (func.Filter() && !SparkNameText(*func.Filter(), filter))) {
				return false;
			}
			out = "percentile_cont(" + fraction + ") WITHIN GROUP (ORDER BY " + key +
			      (order.type == OrderType::DESCENDING ? " DESC" : "") + ")" +
			      (func.Filter() ? " FILTER (WHERE " + filter + ")" : "");
			return true;
		}
		if (HigherOrderRewriteName(func, name, out)) {
			return true;
		}
		if (name == "percentile_result" && args.size() == 1 &&
		    args[0].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION &&
		    (args[0].GetExpression().Cast<FunctionExpression>().FunctionName() == Identifier("percentile_disc_pick") ||
		     args[0].GetExpression().Cast<FunctionExpression>().FunctionName() == Identifier("percentile_cont_pick"))) {
			// percentile_disc(p) WITHIN GROUP (ORDER BY x [DESC]) [FILTER (WHERE c)]: rewritten to
			// percentile_result(percentile_disc_pick(list(x ORDER BY x) FILTER (WHERE [c AND] x IS NOT NULL), p))
			auto &pick = args[0].GetExpression().Cast<FunctionExpression>();
			if (pick.GetArguments().size() == 2 &&
			    pick.GetArguments()[0].GetExpression().GetExpressionClass() == ExpressionClass::WINDOW) {
				// the window form (RewritePercentileDiscWindow): list(x) ... OVER (PARTITION BY ...); Spark spells the
				// frame it requires (no ORDER BY): ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
				auto &window = pick.GetArguments()[0].GetExpression().Cast<WindowExpression>();
				if (window.ArgOrders().size() != 1 || !window.Filter() ||
				    window.Filter()->GetExpressionType() != ExpressionType::OPERATOR_IS_NOT_NULL) {
					return false;
				}
				auto &order = window.ArgOrders()[0];
				string fraction, key, partitions;
				if (!SparkNameText(pick.GetArguments()[1].GetExpression(), fraction) ||
				    !SparkNameText(*order.expression, key)) {
					return false;
				}
				for (auto &partition : window.Partitions()) {
					string part;
					if (!SparkNameText(*partition, part)) {
						return false;
					}
					partitions += (partitions.empty() ? "PARTITION BY " : ", ") + part;
				}
				auto pick_name = StringUtil::Lower(pick.FunctionName().GetIdentifierName());
				out = pick_name.substr(0, pick_name.size() - 5) + "(" + fraction + ") WITHIN GROUP (ORDER BY " + key +
				      (order.type == OrderType::DESCENDING ? " DESC" : "") + ") OVER (" + partitions +
				      (partitions.empty() ? "" : " ") + "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)";
				return true;
			}
			if (pick.GetArguments().size() != 2 ||
			    pick.GetArguments()[0].GetExpression().GetExpressionClass() != ExpressionClass::FUNCTION) {
				return false;
			}
			auto &values = pick.GetArguments()[0].GetExpression().Cast<FunctionExpression>();
			if (!values.OrderBy() || values.OrderBy()->orders.size() != 1 || !values.Filter()) {
				return false;
			}
			auto &order = values.OrderBy()->orders[0];
			string fraction, key, filter;
			if (!SparkNameText(pick.GetArguments()[1].GetExpression(), fraction) ||
			    !SparkNameText(*order.expression, key)) {
				return false;
			}
			if (!PercentileUserFilter(*values.Filter(), filter)) {
				return false;
			}
			if (!filter.empty()) {
				filter = " FILTER (WHERE " + filter + ")";
			}
			auto pick_text = StringUtil::Lower(pick.FunctionName().GetIdentifierName());
			out = pick_text.substr(0, pick_text.size() - 5) + "(" + fraction + ") WITHIN GROUP (ORDER BY " + key +
			      (order.type == OrderType::DESCENDING ? " DESC" : "") + ")" + filter;
			return true;
		}
		if (func.ExportState() || (func.OrderBy() && !func.OrderBy()->orders.empty())) {
			return false;
		}
		if (func.Filter()) {
			// AggregateExpression.sql: the call's own name, then ` FILTER (WHERE cond)`
			string condition, call;
			auto unfiltered = func.Copy();
			unfiltered->Cast<FunctionExpression>().FilterMutable() = nullptr;
			unfiltered->ClearAlias();
			if (!SparkNameText(*func.Filter(), condition) || !SparkNameText(*unfiltered, call)) {
				return false;
			}
			out = call + " FILTER (WHERE " + condition + ")";
			return true;
		}
		if (name == "invoke" && args.size() >= 2 && args[0].GetExpression().GetExpressionClass() == ExpressionClass::LAMBDA) {
			// arrays_zip with a subquery argument: invoke((lambda __spark_zip0, ...: zip), arg0, ...) (the arguments
			// are passed in): named arrays_zip(arg0, ...)
			string error;
			auto params = args[0].GetExpression().Cast<LambdaExpression>().ExtractColumnRefExpressions(error);
			bool zip = error.empty() && params.size() == args.size() - 1;
			for (auto &param : params) {
				zip = zip && StringUtil::StartsWith(param.get().Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName(),
				                                    "__spark_zip");
			}
			if (zip) {
				string text;
				for (idx_t a = 1; a < args.size(); a++) {
					string part;
					if (!SparkNameText(args[a].GetExpression(), part)) {
						return false;
					}
					text += (a > 1 ? ", " : "") + part;
				}
				out = "arrays_zip(" + text + ")";
				return true;
			}
		}
		if (func.GetQualifiedName().Schema().empty() && name == "count_star" && args.empty() && !func.Filter() &&
		    !func.Distinct()) {
			// count(*) inside an expression: Spark's Count(Literal(1))
			out = "count(1)";
			return true;
		}
		if (func.GetQualifiedName().Schema().empty() && name == "count" && args.size() == 1 &&
		    args[0].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION &&
		    StringUtil::CIEquals(args[0].GetExpression().Cast<FunctionExpression>().FunctionName().GetIdentifierName(),
		                         "all_not_null")) {
			// count(t.*) (spark.sql.legacy.allowStarWithSingleTableIdentifierInCount): count(a, b)
			vector<string> parts;
			for (auto &arg : args[0].GetExpression().Cast<FunctionExpression>().GetArguments()) {
				string part;
				if (!SparkNameText(arg.GetExpression(), part)) {
					return false;
				}
				parts.push_back(part);
			}
			out = string("count(") + (func.Distinct() ? "DISTINCT " : "") + StringUtil::Join(parts, ", ") + ")";
			return true;
		}
		if (func.GetQualifiedName().Schema().empty() && name == "count" && args.size() == 1 &&
		    args[0].GetExpression().GetExpressionClass() == ExpressionClass::CASE) {
			// count([DISTINCT] a, b) is count([DISTINCT] CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE row(a, b) END)
			auto &otherwise = args[0].GetExpression().Cast<CaseExpression>().Else();
			auto otherwise_name = otherwise.GetExpressionClass() == ExpressionClass::FUNCTION
			                          ? StringUtil::Lower(otherwise.Cast<FunctionExpression>().FunctionName().GetIdentifierName())
			                          : string();
			if (otherwise_name == "row" || otherwise_name == "struct_pack") {
				vector<string> parts;
				for (auto &arg : otherwise.Cast<FunctionExpression>().GetArguments()) {
					string part;
					if (!SparkNameText(arg.GetExpression(), part)) {
						return false;
					}
					parts.push_back(part);
				}
				out = string("count(") + (func.Distinct() ? "DISTINCT " : "") + StringUtil::Join(parts, ", ") + ")";
				return true;
			}
		}
		if ((func.GetQualifiedName().Schema().empty() ||
		     func.GetQualifiedName().Schema() == Identifier(SPARK_SCHEMA)) &&
		    (name == "like" || name == "ilike") && (args.size() == 2 || args.size() == 3)) {
			// like(a, b) / a LIKE b ESCAPE c: Like's sql is `a LIKE b`; ILike is named ilike(a, b) (ESCAPE not shown)
			string value, pattern;
			if (!SparkNameText(args[0].GetExpression(), value) || !SparkNameText(args[1].GetExpression(), pattern)) {
				return false;
			}
			out = name == "like" ? value + " LIKE " + pattern : "ilike(" + value + ", " + pattern + ")";
			return true;
		}
		if (func.GetQualifiedName().Schema().empty() && (name == "trim" || name == "ltrim" || name == "rtrim") &&
		    (args.size() == 1 || args.size() == 2)) {
			// trim(s) / ltrim(s) / rtrim(s); with characters, StringTrim's sql: TRIM(BOTH|LEADING|TRAILING c FROM s)
			vector<string> parts;
			for (auto &arg : args) {
				string part;
				if (!arg.GetName().empty() || !SparkNameText(arg.GetExpression(), part)) {
					return false;
				}
				parts.push_back(part);
			}
			if (parts.size() == 1) {
				out = name + "(" + parts[0] + ")";
			} else {
				out = string("TRIM(") + (name == "trim" ? "BOTH" : name == "ltrim" ? "LEADING" : "TRAILING") + " " +
				      parts[1] + " FROM " + parts[0] + ")";
			}
			return true;
		}
		if (!func.GetQualifiedName().Schema().empty()) {
			if (!StringUtil::CIEquals(func.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA)) {
				return false;
			}
			// argument conversions the grammar wraps around an argument: named by the argument
			static const unordered_set<string> wrappers = {"as_sum_operand", "check_arg",   "as_string",
			                                               "as_text_or_binary", "as_int", "as_double_param",
			                                               "as_binary",      "narrow_int",  "binary_collated",
			                                               "concat_ws_arg", "schema_of_input", "by_filter", "invalid_literal_days", "format_arg", "filter_predicate", "collection_arg", "typed_collection", "null_test_operand", "hof_null_guard",
			                                               "json_tuple_arg", "spark_nondeterministic_value",
			                                               "spark_nondeterministic_nullable", "null_type_literal"};
			if (name == "decided_conjunction" && args.size() >= 2) {
				// (DecidedConjunction: named as the conjunction written)
				vector<ExprPtr> operands;
				for (auto &arg : args) {
					operands.push_back(arg.GetExpression().Copy());
				}
				bool decided = operands[0]->Cast<ConstantExpression>().GetLiteral().ToValue().GetValue<bool>();
				ConjunctionExpression written(
				    decided ? ExpressionType::CONJUNCTION_OR : ExpressionType::CONJUNCTION_AND, std::move(operands));
				return SparkNameText(written, out);
			}
			if (name == "as_string" && WrittenReflectName(func, out)) {
				return true;
			}
			if (name == "null_type_literal" && NamedCall(WithoutArgumentCheck(args[0].GetExpression()), "void_subscript", 2)) {
				out = "NULL"; // (BindNullTypeLiteral: array()[2] became a NULL literal)
				return true;
			}
			if (wrappers.count(name) && !args.empty()) {
				return SparkNameText(args[0].GetExpression(), out);
			}
			if (name == "timestamp_literal" && args.size() == 1 &&
			    args[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
				// TIMESTAMP '...' (TypeLiteralPost): named like DuckDB's type-literal node above
				auto value = args[0].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue();
				if (!value.IsNull() && SparkTimestampLiteralText(value.ToString(), out)) {
					return true;
				}
				auto typed = value.DefaultTryCastAs(LogicalType::TIMESTAMP);
				if (!typed || typed->IsNull()) {
					return false;
				}
				out = "TIMESTAMP '" + SparkScalarString(*typed) + "'";
				return true;
			}
			if (name == "interval_typed" && args.size() == 2 &&
			    args[1].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
				// an interval literal (the tokenizer's WrapIntervalLiteral)
				auto range = args[1].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
				return SparkIntervalLiteralName(args[0].GetExpression(), range, out);
			}
			if (name == "case_when" && args.size() >= 3 && DecodeName(args, out)) {
				return true;
			}
			if (name == "case_when" && args.size() >= 3 && args.size() % 2 == 1) {
				// CASE WHEN c THEN v ... [ELSE e] END (CasePost; a missing ELSE is a NULL literal)
				string text = "CASE";
				for (idx_t i = 0; i + 1 < args.size(); i += 2) {
					string when, then;
					if (!SparkNameText(args[i].GetExpression(), when) || !SparkNameText(args[i + 1].GetExpression(), then)) {
						return false;
					}
					text += " WHEN " + when + " THEN " + then;
				}
				auto &otherwise = args.back().GetExpression();
				// a written ELSE NULL is CaseWhen's elseValue (printed); the NULL CasePost adds has no location
				if (!(otherwise.GetExpressionClass() == ExpressionClass::CONSTANT &&
				      otherwise.Cast<ConstantExpression>().GetLiteral().ToValue().IsNull() &&
				      !(otherwise.HasQueryLocation() && WrittenToken(otherwise) != "" &&
				        StringUtil::CIEquals(WrittenToken(otherwise), "NULL")))) {
					string part;
					if (!SparkNameText(otherwise, part)) {
						return false;
					}
					text += " ELSE " + part;
				}
				out = text + " END";
				return true;
			}
			if (name == "elt" && args.size() == 2 &&
			    args[1].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION &&
			    args[1].GetExpression().Cast<FunctionExpression>().FunctionName() == Identifier("elt_list")) {
				// elt(n, a, b) is elt(n, elt_list(a, b))
				string text;
				if (!SparkNameText(args[0].GetExpression(), text)) {
					return false;
				}
				for (auto &value : args[1].GetExpression().Cast<FunctionExpression>().GetArguments()) {
					string part;
					if (!SparkNameText(value.GetExpression(), part)) {
						return false;
					}
					text += ", " + part;
				}
				out = "elt(" + text + ")";
				return true;
			}
			static const unordered_map<string, string> INFIX = {
			    {"like_op", "%s LIKE %s"}, {"not_like_op", "(NOT %s LIKE %s)"}, {"ilike_op", "ilike(%s, %s)"},
			    {"not_ilike_op", "(NOT ilike(%s, %s))"}, {"timestampadd_impl", ""}, {"timestampdiff_impl", ""}};
			auto infix = INFIX.find(name);
			if (infix != INFIX.end()) {
				vector<string> parts;
				for (auto &arg : args) {
					string part;
					if (!arg.GetName().empty() || !SparkNameText(arg.GetExpression(), part)) {
						return false;
					}
					parts.push_back(part);
				}
				if (infix->second.empty()) {
					// timestampadd(unit, n, ts) / timestampdiff(unit, a, b), also written dateadd / date_diff
					out = name.substr(0, name.size() - 5) + "(" + StringUtil::Join(parts, ", ") + ")";
					return true;
				}
				if (parts.size() != 2) {
					return false;
				}
				out = StringUtil::Format(infix->second, parts[0], parts[1]);
				return true;
			}
			if (name == "identifier_field" && args.size() == 2 &&
			    args[0].GetExpression().GetExpressionClass() == ExpressionClass::COLUMN_REF &&
			    args[1].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
				// IDENTIFIER('t.s').f: `s.f` (the field of an expression)
				auto field = args[1].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
				out = args[0].GetExpression().Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName() + "." +
				      field;
				return true;
			}
			if (name == "get_field" && args.size() == 2 &&
			    args[1].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
				// a field of a column is named by the field; of another expression, `expr.field`
				auto field = args[1].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
				if (args[0].GetExpression().GetExpressionClass() == ExpressionClass::COLUMN_REF) {
					out = field;
					return true;
				}
				string base;
				if (!SparkNameText(args[0].GetExpression(), base)) {
					return false;
				}
				out = base + "." + field;
				return true;
			}
			if (name == "grouping_id_result" && args.size() == 1 &&
			    args[0].GetExpression().GetExpressionType() == ExpressionType::GROUPING_FUNCTION) {
				string text;
				if (!SparkNameText(args[0].GetExpression(), text)) {
					return false;
				}
				out = "grouping_id" + text.substr(8); // grouping(a, b) -> grouping_id(a, b)
				return true;
			}
			if ((name == "subscript" || name == "void_subscript") && args.size() == 2) {
				// a[i], m[k]: GetArrayItem / GetMapValue
				string base, index;
				if (!SparkNameText(args[0].GetExpression(), base) || !SparkNameText(args[1].GetExpression(), index)) {
					return false;
				}
				out = base + "[" + index + "]";
				return true;
			}
			if (name == "map_ctor" && args.size() == 2) {
				// map(k1, v1, ...) is map_ctor(array(k...), array(v...)) (TransformMapCtor)
				auto &keys = args[0].GetExpression();
				auto &values = args[1].GetExpression();
				if (keys.GetExpressionClass() != ExpressionClass::FUNCTION ||
				    values.GetExpressionClass() != ExpressionClass::FUNCTION) {
					return false;
				}
				auto &key_args = keys.Cast<FunctionExpression>().GetArguments();
				auto &value_args = values.Cast<FunctionExpression>().GetArguments();
				if (key_args.size() != value_args.size()) {
					return false;
				}
				string text;
				for (idx_t i = 0; i < key_args.size(); i++) {
					string key, value;
					if (!SparkNameText(key_args[i].GetExpression(), key) || !SparkNameText(value_args[i].GetExpression(), value)) {
						return false;
					}
					text += (i ? ", " : "") + key + ", " + value;
				}
				out = "map(" + text + ")";
				return true;
			}
			static const unordered_map<string, string> RENAMED = {
			    {"if_value", "IF"}, {"elt_value", "elt"},         {"coalesce_value", "coalesce"}, {"greatest_value", "greatest"}, {"ifnull_value", "ifnull"},
			    {"array_agg", "collect_list"},
			    {"least_value", "least"},    {"spark_sum", "sum"},           {"spark_avg", "avg"},
			    {"spark_mean", "mean"},      {"spark_try_sum", "try_sum"},   {"spark_try_avg", "try_avg"}};
			auto renamed = RENAMED.find(name);
			// the dialect's aggregates print as Spark's AggregateExpression.sql: `sum(DISTINCT v) FILTER (WHERE c)`
			bool aggregate = StringUtil::StartsWith(name, "spark_") || name == "array_agg";
			if (renamed != RENAMED.end() && (aggregate || (!func.Distinct() && !func.Filter()))) {
				string text;
				for (auto &arg : args) {
					string part;
					if (!arg.GetName().empty() || !SparkNameText(arg.GetExpression(), part)) {
						return false;
					}
					text += (text.empty() ? "" : ", ") + part;
				}
				string filter;
				if (func.Filter()) {
					if (!SparkNameText(*func.Filter(), filter)) {
						return false;
					}
					filter = " FILTER (WHERE " + filter + ")";
				}
				if (func.OrderBy() && !func.OrderBy()->orders.empty()) {
					return false;
				}
				// If is an expression whose sql is `(IF(...))`
				out = renamed->second == "IF" ? "(IF(" + text + "))"
				                              : renamed->second + "(" + (func.Distinct() ? "DISTINCT " : "") + text + ")" +
				                                    filter;
				return true;
			}
			if (name == "arrays_zip_empty" && args.empty()) {
				out = "arrays_zip()"; // the empty arrays_zip() (its own name so it is not array()'s CreateArray)
				return true;
			}
			if (name == "concat_ws_impl") {
				name = "concat_ws";
				if (args.size() == 2 && args[1].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
					// concat_ws(sep) alone: the rewrite's own NULL (a written argument is wrapped in concat_ws_arg)
					string separator;
					if (!SparkNameText(args[0].GetExpression(), separator)) {
						return false;
					}
					out = "concat_ws(" + separator + ")";
					return true;
				}
			}
			if (name == "format_string_impl" || name == "printf_impl") {
				// format_arg(x) around each value argument: named by the argument
				name = name == "printf_impl" ? "printf" : "format_string";
			}
			if (name == "in_list_value" && args.size() >= 2) {
				// x IN (a, b) is in_list_value(x, a, b)
				string value, list;
				if (!SparkNameText(args[0].GetExpression(), value)) {
					return false;
				}
				for (idx_t i = 1; i < args.size(); i++) {
					string part;
					if (!SparkNameText(args[i].GetExpression(), part)) {
						return false;
					}
					list += (i > 1 ? ", " : "") + part;
				}
				out = "(" + value + " IN (" + list + "))";
				return true;
			}
			// 1L / 1S / 1Y: typed_literal(cast_value(1, CAST(NULL AS BIGINT))) is the literal 1
			if ((name == "typed_literal" || name == "floating_literal") && args.size() == 1 &&
			    args[0].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION) {
				auto &cast = args[0].GetExpression().Cast<FunctionExpression>();
				// (spark.sql.legacy.exponentLiteralAsDecimal: 1E2D is the decimal literal's text cast to a double,
				// cast_value(cast_value('100', DECIMAL), DOUBLE): the innermost constant is the value)
				const ParsedExpression *source = cast.GetArguments().empty() ? nullptr : &cast.GetArguments()[0].GetExpression();
				if (name == "floating_literal" && source) {
					if (auto inner = NamedCall(*source, "cast_value", 2)) {
						source = &inner->GetArguments()[0].GetExpression();
					}
				}
				if (StringUtil::CIEquals(cast.FunctionName().GetIdentifierName(), "cast_value") && source &&
				    source->GetExpressionClass() == ExpressionClass::CONSTANT) {
					auto &child = *source;
					if (name == "typed_literal") {
						return SparkNameText(child, out);
					}
					if (cast.GetArguments().size() != 2 ||
					    cast.GetArguments()[1].GetExpression().GetExpressionClass() != ExpressionClass::CAST) {
						return false;
					}
					auto &type = cast.GetArguments()[1].GetExpression().Cast<CastExpression>().TargetType();
					auto value = child.Cast<ConstantExpression>().GetLiteral().ToValue();
					auto fp = value.DefaultTryCastAs(type.ToString() == "DOUBLE" ? LogicalType::DOUBLE : LogicalType::FLOAT);
					if (!fp || fp->IsNull()) {
						return false;
					}
					out = SparkScalarString(*fp);
					return true;
				}
				return false;
			}
			// a decimal literal is cast_value('0.5', CAST(NULL AS DECIMAL(1, 1))): Spark names it by its digits. Its type is
			// the literal's own precision and scale; CAST(1.5 AS DECIMAL(5,2)) has the same form with another type
			if (name == "cast_value" && args.size() == 2 &&
			    args[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT &&
			    args[1].GetExpression().GetExpressionClass() == ExpressionClass::CAST &&
			    args[1].GetExpression().Cast<CastExpression>().TargetType().GetTypeName().GetIdentifierName() == "DECIMAL" &&
			    (IsNaturalDecimalLiteral(args[0].GetExpression(), args[1].GetExpression().Cast<CastExpression>().TargetType()) ||
			     WrittenExponentDecimalLiteral(expr)) &&
			    !WrittenSourceStartsWith(expr, "CAST")) {
				// (CAST('23.45' AS DECIMAL(4,2)) builds the same tree: the user's cast keeps its CAST)
				auto value = args[0].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue();
				if (value.type().id() == LogicalTypeId::VARCHAR && !value.IsNull()) {
					auto text = value.ToString();
					auto digits = text[0] == '-' ? text.substr(1) : text;
					auto decimal = JavaDecimalText(text);
					if (!decimal.empty()) {
						// the literal's value, as BigDecimal prints it (01.5 -> 1.5, 0.0000000001 -> 1E-10)
						out = decimal;
						return true;
					}
				}
			}
			if (name == "size_of_constructor" && args.size() == 4 &&
			    args[2].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
				string child;
				if (!SparkNameText(args[0].GetExpression(), child)) {
					return false;
				}
				out = args[2].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().ToString() + "(" + child +
				      ")";
				return true;
			}
			if (name == "array") {
				string text;
				for (auto &arg : args) {
					string part;
					if (!arg.GetName().empty() || !SparkNameText(arg.GetExpression(), part)) {
						return false;
					}
					text += (text.empty() ? "" : ", ") + part;
				}
				out = "array(" + text + ")";
				return true;
			}
			if (name == "cast_value" && args.size() == 3 &&
			    args[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT &&
			    args[2].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT &&
			    args[2].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().ToString() == "literal") {
				// TIMESTAMP_NTZ '...' is printed with its value (Literal.sql); Spark trims the text's white space
				auto value = args[0].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue();
				if (!value.IsNull() && value.type().id() == LogicalTypeId::VARCHAR) {
					auto text = value.ToString();
					StringUtil::Trim(text);
					value = Value(text);
				}
				if (!value.IsNull() && StringUtil::StartsWith(value.ToString(), "-") &&
				    value.ToString().find_first_not_of("0123456789", 1) == string::npos &&
				    SparkTimestampLiteralText(value.ToString(), out)) {
					// a negative year alone (no zone applies to its name)
					out = "TIMESTAMP_NTZ" + out.substr(9);
					return true;
				}
				auto typed = value.DefaultTryCastAs(LogicalType::TIMESTAMP);
				if (!typed || typed->IsNull()) {
					return false;
				}
				out = "TIMESTAMP_NTZ '" + SparkScalarString(*typed) + "'";
				return true;
			}
			if (name == "cast_value" && IsShorthandCast(func)) {
				// int(x), string(x), ...: Spark's cast functions carry no USER_SPECIFIED_CAST tag, the name is x's
				return SparkNameText(args[0].GetExpression(), out);
			}
			auto written_index = name == "cast_value" && args.size() == 2 &&
			                             args[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT
			                         ? WrittenTokenIndex(expr)
			                         : optional_idx();
			bool synthetic_cast =
			    written_index.IsValid() && written_index.GetIndex() + 1 < NamingTokens()->Size() &&
			    StringUtil::CIEquals(NamingTokens()->GetToken(written_index.GetIndex()).text, "CAST") &&
			    NamingTokens()->GetToken(written_index.GetIndex() + 1).offset ==
			        NamingTokens()->GetToken(written_index.GetIndex()).offset;
			if (name == "cast_value" && args.size() == 2 && synthetic_cast &&
			    args[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
				// TIMESTAMP '<text with an offset or zone>', which the tokenizer writes as CAST('...' AS TIMESTAMP) with
				// every token at the literal's offset (RewriteLiterals): a literal, in the session zone
				auto value = args[0].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue();
				if (!value.IsNull() && SparkTimestampLiteralText(value.ToString(), out)) {
					return true;
				}
			}
			if ((name == "cast_value" || name == "try_cast_value") && (args.size() == 2 || args.size() == 3) &&
			    args[1].GetExpression().GetExpressionClass() == ExpressionClass::CAST) {
				// CAST / TRY_CAST written by the user: Spark's name shows the type as DataType.sql
				string child;
				if (!SparkNameText(args[0].GetExpression(), child)) {
					return false;
				}
				auto &target = args[1].GetExpression().Cast<CastExpression>().TargetType();
				if (target.GetExpressionType() == ExpressionType::TYPE) {
					// a CAST / TRY_CAST to ARRAY / MAP / STRUCT is named by its argument (array(1), named_struct(a, 1),
					// NULL; live Spark 3.5.10), and so is CAST(NULL AS CHAR(n) / VARCHAR(n)) (Spark's goldens)
					auto &type_expr = target.Cast<TypeExpression>();
					auto type_name = StringUtil::Upper(type_expr.GetTypeName().GetIdentifierName());
					bool sized_string = (type_name == "VARCHAR" || type_name == "CHAR" || type_name == "BPCHAR") &&
					                    !type_expr.GetChildren().empty();
					bool null_value = args[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT &&
					                  args[0].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().IsNull();
					LogicalType bound;
					try {
						bound = UnboundType::TryDefaultBind(target);
					} catch (std::exception &) {
					}
					if ((sized_string && null_value) || bound.id() == LogicalTypeId::LIST ||
					    bound.id() == LogicalTypeId::MAP || bound.id() == LogicalTypeId::STRUCT ||
					    bound.id() == LogicalTypeId::ARRAY) {
						out = null_value ? "NULL" : child;
						return true;
					}
				}
				string type;
				if (args.size() == 3) {
					// the `ntz` argument: TIMESTAMP_NTZ was written
					type = "TIMESTAMP_NTZ";
				} else {
					try {
						type = SparkTypeSQL(
						    UnboundType::TryDefaultBind(args[1].GetExpression().Cast<CastExpression>().TargetType()));
					} catch (std::exception &) {
						return false;
					}
				}
				out = string(name == "cast_value" ? "CAST(" : "TRY_CAST(") + child + " AS " + type + ")";
				return true;
			}
			if ((name == "interval_range_cast" && args.size() == 3) || (name == "calendar_interval_cast" && args.size() == 1)) {
				// CAST(x AS INTERVAL <range>) / CAST(x AS INTERVAL)
				string child;
				if (!SparkNameText(args[0].GetExpression(), child)) {
					return false;
				}
				string type = "INTERVAL";
				bool try_cast = StringUtil::CIEquals(WrittenToken(func), "TRY_CAST");
				if (args.size() == 3) {
					auto &range = args[1].GetExpression();
					auto &is_try = args[2].GetExpression();
					if (range.GetExpressionClass() != ExpressionClass::CONSTANT ||
					    is_try.GetExpressionClass() != ExpressionClass::CONSTANT) {
						return false;
					}
					type += " " + range.Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
					try_cast = BooleanValue::Get(is_try.Cast<ConstantExpression>().GetLiteral().ToValue());
				}
				out = string(try_cast ? "TRY_CAST(" : "CAST(") + child + " AS " + type + ")";
				return true;
			}
			// unary operators: Spark's UnaryMinus / UnaryPositive / BitwiseNot
			if (args.size() == 1 && (name == "negative" || name == "positive" || name == "op_bit_not")) {
				string child;
				if (!SparkNameText(args[0].GetExpression(), child)) {
					return false;
				}
				auto &operand = args[0].GetExpression();
				bool user_cast = operand.GetExpressionClass() == ExpressionClass::FUNCTION &&
				                 StringUtil::CIEquals(operand.Cast<FunctionExpression>().FunctionName().GetIdentifierName(),
				                                      "cast_value") &&
				                 !operand.Cast<FunctionExpression>().GetArguments().empty() &&
				                 operand.Cast<FunctionExpression>().GetArguments()[0].GetExpression().GetExpressionClass() ==
				                     ExpressionClass::CONSTANT &&
				                 operand.Cast<FunctionExpression>()
				                         .GetArguments()[0]
				                         .GetExpression()
				                         .Cast<ConstantExpression>()
				                         .GetLiteral()
				                         .ToValue()
				                         .type()
				                         .id() != LogicalTypeId::VARCHAR;
				auto written = StringUtil::Lower(WrittenToken(expr));
				if (name == "negative" && written == name) {
					// negative(x) written as a function keeps its name (UnaryMinus.sql otherwise; positive(x) is (+ x))
					out = name + "(" + child + ")";
					return true;
				}
				// -(127Y): a parenthesized literal is not folded into the sign, (- 127)
				bool parenthesized = written == "-" && WrittenToken(expr, 1) == "(";
				// Spark's grammar folds the sign only into a number token right after it (number: MINUS? INTEGER_VALUE
				// ...); a cast or a function form (- CAST('NaN' AS DOUBLE), - DOUBLE('NaN')) is UnaryMinus: (- ...)
				bool number_token = written != "-" || WrittenMinusBeforeNumber(expr);
				if (name == "negative" && IsNumericLiteralExpr(operand) && !user_cast && !parenthesized && number_token) {
					// -0.9: Spark folds the sign into the literal (an integer or decimal zero has no sign: -0.0 is 0.0)
					// only an integer or decimal literal: a DOUBLE (-0.0D, floating_literal) keeps Java's -0.0
					bool exact = false;
					if (operand.GetExpressionClass() == ExpressionClass::CONSTANT) {
						auto id = operand.Cast<ConstantExpression>().GetLiteral().ToValue().type().id();
						exact = id != LogicalTypeId::DOUBLE && id != LogicalTypeId::FLOAT;
					} else if (operand.GetExpressionClass() == ExpressionClass::FUNCTION) {
						auto &call = operand.Cast<FunctionExpression>();
						exact = StringUtil::CIEquals(call.FunctionName().GetIdentifierName(), "cast_value") &&
						        call.GetArguments().size() == 2 &&
						        call.GetArguments()[1].GetExpression().GetExpressionClass() == ExpressionClass::CAST &&
						        call.GetArguments()[1].GetExpression().Cast<CastExpression>().TargetType().GetTypeName() ==
						            Identifier("DECIMAL");
					}
					if (!StringUtil::StartsWith(child, "-")) {
						auto decimal = exact ? JavaDecimalText("-" + child) : string();
						out = decimal.empty() ? "-" + child : decimal;
						return true;
					}
					// - -1: a negative literal under a minus stays UnaryMinus: (- -1)
				}
				out = name == "negative" ? "(- " + child + ")" : name == "positive" ? "(+ " + child + ")"
				      : NamedCall(args[0].GetExpression(), "void_subscript", 2) ? "~NULL" : "~" + child;
				return true;
			}
			static const unordered_map<string, string> operators = {
			    {"add", "+"},        {"subtract", "-"},   {"multiply", "*"},   {"divide", "/"},
			    {"remainder", "%"},  {"div", "div"},      {"op_bit_and", "&"}, {"op_bit_or", "|"},
			    {"op_bit_xor", "^"}, {"cmp_eq", "="},     {"cmp_ne", "!="},    {"cmp_lt", "<"},
			    {"cmp_le", "<="},    {"cmp_gt", ">"},     {"cmp_ge", ">="},    {"cmp_nsafe", "<=>"},
			    {"concat_op", ""}};
			auto entry = operators.find(name);
			if (entry == operators.end() || args.size() != 2) {
				return SparkFunctionNameText(func, name, out);
			}
			string left;
			string right;
			if (!SparkNameText(args[0].GetExpression(), left) || !SparkNameText(args[1].GetExpression(), right)) {
				return false;
			}
			if (name == "multiply" || name == "divide") {
				// a CalendarInterval times / divided by a number is MultiplyInterval / DivideInterval, the interval
				// first: a CalendarInterval literal (spark.sql.legacy.interval.enabled) or make_interval
				auto calendar = [](const string &text) {
					return (StringUtil::StartsWith(text, "INTERVAL '") && StringUtil::EndsWith(text, "'")) ||
					       (StringUtil::StartsWith(text, "(- INTERVAL '") && StringUtil::EndsWith(text, "')")) ||
					       StringUtil::StartsWith(text, "make_interval(");
				};
				if (calendar(left)) {
					out = (name == "multiply" ? "multiply_interval(" : "divide_interval(") + left + ", " + right + ")";
					return true;
				}
				if (name == "multiply" && calendar(right)) {
					out = "multiply_interval(" + right + ", " + left + ")";
					return true;
				}
			}
			if (name == "add" || name == "subtract") {
				// a DATE (literal or cast) and an integer literal or NULL: the analyzer makes it DateAdd / DateSub,
				// the date first (n + date is date_add(date, n))
				auto is_date = [](const string &text) {
					return StringUtil::StartsWith(text, "DATE '") || StringUtil::EndsWith(text, " AS DATE)");
				};
				auto is_interval_text = [](const string &text) {
					return StringUtil::StartsWith(text, "INTERVAL '") || StringUtil::StartsWith(text, "(- INTERVAL '") ||
					       StringUtil::StartsWith(text, "make_interval(") ||
					       StringUtil::StartsWith(text, "make_dt_interval(") ||
					       StringUtil::StartsWith(text, "make_ym_interval(");
				};
				// the other operand of a DATE in + / -: an integer literal, NULL, a cast to an integer type or a
				// lambda variable (anything but a date, a timestamp or an interval is DateAdd's int)
				auto is_count = [&](const ParsedExpression &operand, const string &text) {
					if (operand.GetExpressionClass() == ExpressionClass::CONSTANT) {
						auto value = operand.Cast<ConstantExpression>().GetLiteral().ToValue();
						return value.IsNull() || value.type().IsIntegral();
					}
					if (auto typed = NamedCall(operand, "typed_literal", 1)) {
						// 7S / 7Y: a typed integral literal (7L is a BIGINT, which DateAdd does not take)
						auto &inner = typed->GetArguments()[0].GetExpression();
						if (inner.GetExpressionClass() == ExpressionClass::FUNCTION) {
							auto &cast = inner.Cast<FunctionExpression>();
							if (cast.GetArguments().size() == 2 &&
							    cast.GetArguments()[1].GetExpression().GetExpressionClass() == ExpressionClass::CAST) {
								auto type = cast.GetArguments()[1].GetExpression().Cast<CastExpression>().TargetType().ToString();
								return type == "SMALLINT" || type == "TINYINT";
							}
						}
					}
					return text == "namedlambdavariable()" ||
					       (StringUtil::StartsWith(text, "CAST(") &&
					        (StringUtil::EndsWith(text, " AS TINYINT)") || StringUtil::EndsWith(text, " AS SMALLINT)") ||
					         StringUtil::EndsWith(text, " AS INT)")));
				};
				// a DATE and a day interval (DayTimeIntervalType(DAY, DAY)): DateAdd(date, ExtractANSIIntervalDays(i)),
				// the date first; a subtracted one is negated
				auto is_day_interval = [](const string &text) {
					return StringUtil::StartsWith(text, "INTERVAL '") && StringUtil::EndsWith(text, "' DAY");
				};
				if (is_date(left) && is_day_interval(right)) {
					out = "date_add(" + left + ", " + (name == "add" ? "" : "(- ") + "extractansiintervaldays(" + right +
					      ")" + (name == "add" ? "" : ")") + ")";
					return true;
				}
				if (name == "add" && is_date(right) && is_day_interval(left)) {
					out = "date_add(" + right + ", extractansiintervaldays(" + left + "))";
					return true;
				}
				if (is_date(left) && is_count(args[1].GetExpression(), right)) {
					out = string(name == "add" ? "date_add(" : "date_sub(") + left + ", " + right + ")";
					return true;
				}
				if (name == "add" && is_date(right) && is_count(args[0].GetExpression(), left)) {
					out = "date_add(" + right + ", " + left + ")";
					return true;
				}
				// a datetime and an interval literal: Spark's DateAddInterval / TimeAdd / DatetimeSub print
				// `datetime + interval` without parentheses, the datetime first
				bool left_interval = is_interval_text(left);
				bool right_interval = is_interval_text(right);
				// NULL or a number with an interval is not a datetime: (NULL + INTERVAL ...), as written (a string is:
				// Spark casts it to a timestamp; so is CAST(NULL AS DATE))
				auto plain_value = [&](const ParsedExpression &operand, const string &text) {
					if (operand.GetExpressionClass() == ExpressionClass::CONSTANT) {
						auto value = operand.Cast<ConstantExpression>().GetLiteral().ToValue();
						return value.IsNull() || value.type().IsNumeric();
					}
					if (auto cast = NamedCall(operand, "cast_value", 2)) {
						// a literal cast to a string is no plain value: next to an interval Spark casts it to a
						// timestamp (Cast(TimeAdd(Cast(str AS TIMESTAMP), interval) AS STRING), printed str + interval)
						auto &target = cast->GetArguments()[1].GetExpression();
						if (target.GetExpressionClass() == ExpressionClass::CAST) {
							auto type = StringUtil::Upper(target.Cast<CastExpression>().TargetType().ToString());
							if (type == "VARCHAR" || type == "STRING" || StringUtil::StartsWith(type, "VARCHAR(") ||
							    StringUtil::StartsWith(type, "CHAR(")) {
								return false;
							}
						}
					}
					return IsNumericLiteralExpr(operand) && !is_date(text) && !StringUtil::EndsWith(text, " AS TIMESTAMP)");
				};
				if (plain_value(args[0].GetExpression(), left) || plain_value(args[1].GetExpression(), right)) {
					left_interval = right_interval = false;
				}
				if (right_interval && !left_interval) {
					out = left + " " + entry->second + " " + right;
					return true;
				}
				if (name == "add" && left_interval && !right_interval) {
					out = right + " + " + left;
					return true;
				}
			}
			// a difference of datetime literals is a day-time interval: (TIMESTAMP '...' - DATE '...')
			auto datetime_difference = [](const string &text) {
				auto datetime = [](const string &part, idx_t at) {
					return part.compare(at, 6, "DATE '") == 0 || part.compare(at, 11, "TIMESTAMP '") == 0 ||
					       part.compare(at, 15, "TIMESTAMP_NTZ '") == 0;
				};
				return text.size() > 2 && text.front() == '(' && text.back() == ')' && datetime(text, 1) &&
				       (text.find("' - DATE '") != string::npos || text.find("' - TIMESTAMP '") != string::npos ||
				        text.find("' - TIMESTAMP_NTZ '") != string::npos) &&
				       text.find(" + ") == string::npos && text.find("(", 1) == string::npos;
			};
			if (name == "multiply" && (StringUtil::StartsWith(right, "INTERVAL '") || datetime_difference(right)) &&
			    !StringUtil::StartsWith(left, "INTERVAL '") && !datetime_difference(left)) {
				// number * interval: Spark's MultiplyYMInterval / MultiplyDTInterval take the interval first
				std::swap(left, right);
			}
			auto &left_expr = args[0].GetExpression();
			auto &right_expr = args[1].GetExpression();
			// the digits of a decimal literal (1.1 is cast_value('1.1', DECIMAL(2,1)); a written CAST is no literal)
			auto decimal_literal = [&](const ParsedExpression &operand, string &digits) {
				if (operand.GetExpressionClass() == ExpressionClass::CONSTANT) {
					auto value = operand.Cast<ConstantExpression>().GetLiteral().ToValue();
					if (value.IsNull() || value.type().id() != LogicalTypeId::DECIMAL) {
						return false;
					}
					digits = value.ToString();
					return true;
				}
				auto cast = NamedCall(operand, "cast_value", 2);
				if (!cast || cast->GetArguments()[0].GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT ||
				    cast->GetArguments()[1].GetExpression().GetExpressionClass() != ExpressionClass::CAST ||
				    cast->GetArguments()[1].GetExpression().Cast<CastExpression>().TargetType().GetTypeName().GetIdentifierName() !=
				        "DECIMAL" ||
				    !IsNaturalDecimalLiteral(cast->GetArguments()[0].GetExpression(),
				                             cast->GetArguments()[1].GetExpression().Cast<CastExpression>().TargetType()) ||
				    WrittenSourceStartsWith(operand, "CAST")) {
					return false;
				}
				digits = cast->GetArguments()[0].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
				return true;
			};
			// an integer literal: INT / BIGINT (1, 1L), or a TINYINT / SMALLINT typed literal (1Y, 1S)
			auto integral_literal = [&](const ParsedExpression &operand, const string &text) {
				if (operand.GetExpressionClass() == ExpressionClass::CONSTANT) {
					auto value = operand.Cast<ConstantExpression>().GetLiteral().ToValue();
					return !value.IsNull() && value.type().IsIntegral();
				}
				return NamedCall(operand, "typed_literal", 1) && IsNumericLiteralExpr(operand) &&
				       !text.empty() && text.find_first_not_of("-0123456789") == string::npos;
			};
			// DecimalPrecision.integralAndDecimalLiteral: an integral operand compared (<, <=, >, >=) with a decimal
			// literal compares with the literal's floor or ceiling as a BIGINT (the same result); only literals are
			// told here (a column's type is known when binding)
			if (name == "cmp_lt" || name == "cmp_le" || name == "cmp_gt" || name == "cmp_ge") {
				string digits;
				bool decimal_right = decimal_literal(right_expr, digits) && integral_literal(left_expr, left);
				bool decimal_left = !decimal_right && decimal_literal(left_expr, digits) && integral_literal(right_expr, right);
				if (decimal_left || decimal_right) {
					bool negative = !digits.empty() && digits[0] == '-';
					auto magnitude = negative || (!digits.empty() && digits[0] == '+') ? digits.substr(1) : digits;
					auto dot = magnitude.find('.');
					auto whole = dot == string::npos ? magnitude : magnitude.substr(0, dot);
					bool fraction = dot != string::npos && magnitude.find_first_not_of('0', dot + 1) != string::npos;
					auto start = whole.find_first_not_of('0');
					whole = start == string::npos ? "0" : whole.substr(start);
					if (whole.size() <= 17) {
						// floor for i > d, i <= d, d >= i, d < i; ceiling for the others
						bool floor = decimal_right ? (name == "cmp_gt" || name == "cmp_le")
						                           : (name == "cmp_ge" || name == "cmp_lt");
						int64_t value = std::stoll(whole);
						if (fraction && floor == negative) {
							value++; // away from zero: the ceiling of a positive, the floor of a negative
						}
						auto text = value == 0 ? string("0") : (negative ? "-" : "") + std::to_string(value);
						(decimal_right ? right : left) = text;
					}
				}
			}
			// TypeCoercion.BooleanEquality (ANSI mode has none, and rejects a BOOLEAN = number): a BOOLEAN literal
			// equal (=, <=>) to a numeric literal 1 or 0 (any numeric type, compared by value) is the boolean, or its
			// negation
			if (name == "cmp_eq" || name == "cmp_nsafe") {
				auto boolean_literal = [](const ParsedExpression &operand) {
					if (operand.GetExpressionClass() != ExpressionClass::CONSTANT) {
						return false;
					}
					auto value = operand.Cast<ConstantExpression>().GetLiteral().ToValue();
					return !value.IsNull() && value.type().id() == LogicalTypeId::BOOLEAN;
				};
				// 1 for a literal one, 0 for a literal zero, -1 otherwise
				auto one_or_zero = [&](const ParsedExpression &operand, const string &text) {
					string digits;
					bool literal = decimal_literal(operand, digits) ||
					               (operand.GetExpressionClass() == ExpressionClass::CONSTANT &&
					                operand.Cast<ConstantExpression>().GetLiteral().ToValue().type().IsNumeric()) ||
					               ((NamedCall(operand, "typed_literal", 1) || NamedCall(operand, "floating_literal", 1)) &&
					                IsNumericLiteralExpr(operand));
					if (!literal || text.empty() || text.find_first_not_of("+-0123456789.") != string::npos) {
						return -1;
					}
					bool zero = text.find_first_not_of("+-0.") == string::npos;
					auto dot = text.find('.');
					auto whole = dot == string::npos ? text : text.substr(0, dot);
					bool fraction = dot != string::npos && text.find_first_not_of('0', dot + 1) != string::npos;
					auto start = whole.find_first_not_of("+0");
					if (zero) {
						return 0;
					}
					return !fraction && start != string::npos && whole.substr(start) == "1" ? 1 : -1;
				};
				const string *boolean = nullptr;
				int number = -1;
				if (boolean_literal(left_expr)) {
					boolean = &left;
					number = one_or_zero(right_expr, right);
				} else if (boolean_literal(right_expr)) {
					boolean = &right;
					number = one_or_zero(left_expr, left);
				}
				if (boolean && number >= 0) {
					auto value = number == 1 ? *boolean : "(NOT " + *boolean + ")";
					out = name == "cmp_eq" ? value : "((" + *boolean + " IS NOT NULL) AND " + value + ")";
					return true;
				}
			}
			if (name == "cmp_ne") {
				// a != b / a <> b is Not(EqualTo(a, b))
				out = "(NOT (" + left + " = " + right + "))";
				return true;
			}
			// a || b is Spark's Concat
			out = entry->second.empty() ? "concat(" + left + ", " + right + ")"
			                            : "(" + left + " " + entry->second + " " + right + ")";
			return true;
		}
		if (name == "row" && func.GetQualifiedName().Schema().empty() && args.size() >= 2) {
			// Spark's row constructor (a, 2) is CreateStruct without the `struct` alias: named_struct(a, a, col2, 2)
			string text;
			for (idx_t i = 0; i < args.size(); i++) {
				string part;
				if (!args[i].GetName().empty() || !SparkNameText(args[i].GetExpression(), part)) {
					return false;
				}
				text += (i ? ", " : "") + DefaultFieldName(args[i].GetExpression(), i) + ", " + part;
			}
			out = "named_struct(" + text + ")";
			return true;
		}
		if (name == "struct_pack" && !args.empty()) {
			// struct(a, b) packs fields col1, col2, ... (or the names of column arguments); named_struct('x', v) its
			// own names
			string plain, named, aliased, tuple_named;
			bool generated = true;
			idx_t place = 0; // among the arguments as written, where a star is one
			for (idx_t i = 0; i < args.size(); i++) {
				auto location = args[i].GetExpression().GetQueryLocation();
				place += location.IsValid() && ExpandedStarColumns().count(location.offset) ? 0 : 1;
				string part;
				if (!SparkNameText(args[i].GetExpression(), part)) {
					return false;
				}
				// (a repeated field's placeholder, struct(x, x): named as Spark names it)
				auto raw_field = args[i].GetName().GetIdentifierName();
				auto field = raw_field;
				if (StringUtil::StartsWith(raw_field, SPARK_DUP_FIELD_PREFIX)) {
					// (a repeated empty name's visible name is "": its own placeholder again, printed ``)
					field = SparkVisibleName(raw_field);
					if (field.empty()) {
						field = SPARK_EMPTY_NAME;
					}
				}
				auto &value = args[i].GetExpression();
				bool column = value.GetExpressionClass() == ExpressionClass::COLUMN_REF &&
				              StringUtil::CIEquals(value.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName(), field);
				// a field named as CreateStruct names it by itself (colN, a column's or an extracted field's name)
				bool own = field == "col" + to_string(place) || column ||
				           (value.GetAlias().empty() && field == DefaultFieldName(value, place - 1));
				generated = generated && own;
				plain += (i ? ", " : "") + part;
				aliased += (i ? ", " : "") + part + (own ? "" : " AS " + (field == SPARK_EMPTY_NAME ? string("``") : field));
				named += (i ? ", " : "") + SparkVisibleName(field) + ", " + part;
				// a row constructor's aliased value keeps its Alias in the sql: (1 AS x) is named_struct(x, 1 AS x)
				tuple_named += (i ? ", " : "") + field + ", " + part +
				               (column || field == DefaultFieldName(value, i) ||
				                        StringUtil::StartsWith(part, "namedlambdavariable()") // a NamedLambdaVariable: its name
				                    ? ""
				                    : " AS " + field);
			}
			// a row constructor (a, 2) written as such (its token is the parenthesis) is CreateStruct without the
			// `struct` alias: named_struct(a, a, col2, 2) like the top-level row
			auto written = WrittenToken(expr);
			// a row constructor with an alias, (1 AS x, k), is named_struct('x', 1, 'k', k) from the tokenizer, whose
			// head token stands where the source has the parenthesis
			bool tuple = written == "(" || (StringUtil::CIEquals(written, "named_struct") &&
			                                !WrittenSourceStartsWith(expr, "named_struct"));
			if (StringUtil::CIEquals(written, "struct")) {
				// struct(v AS x, w): CreateStruct keeps the written aliases in its sql
				out = "struct(" + aliased + ")";
				return true;
			}
			if (tuple) {
				out = "named_struct(" + tuple_named + ")";
				return true;
			}
			// named_struct('s', s, ...) written as such keeps its form, even when each name is its column's
			out = generated && !StringUtil::CIEquals(written, "named_struct") ? "struct(" + plain + ")"
			                                                                  : "named_struct(" + named + ")";
			return true;
		}
		if (name == "list_transform" || name == "list_filter") {
			// transform / filter with a lambda bind to DuckDB's list functions
			name = name.substr(5);
		}
		return SparkFunctionNameText(func, name, out);
	}
	case ExpressionClass::CASE: {
		if (ArraysZipName(expr.Cast<CaseExpression>(), out)) {
			return true;
		}
		auto &case_expr = expr.Cast<CaseExpression>();
		auto &checks = case_expr.CaseChecks();
		if (checks.empty()) {
			return false;
		}
		if (NullGuardedZipName(case_expr, out)) {
			return true;
		}
		return false;
	}
	case ExpressionClass::SUBQUERY: {
		// Spark names a subquery by its expression class: scalarsubquery(), exists(), x IN (listquery())
		auto &subquery = expr.Cast<SubqueryExpression>();
		switch (subquery.GetSubqueryType()) {
		case SubqueryType::SCALAR:
			out = "scalarsubquery(" + SubqueryOuterReferences(subquery) + ")";
			return true;
		case SubqueryType::EXISTS:
			out = "exists(" + SubqueryOuterReferences(subquery) + ")";
			return true;
		case SubqueryType::NOT_EXISTS:
			out = "(NOT exists(" + SubqueryOuterReferences(subquery) + "))";
			return true;
		case SubqueryType::ANY: {
			string child;
			if (!subquery.GetChild() || subquery.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
			    !SparkNameText(*subquery.GetChild(), child)) {
				return false;
			}
			if (auto row = subquery.GetChild()->GetExpressionClass() == ExpressionClass::FUNCTION
			                   ? &subquery.GetChild()->Cast<FunctionExpression>()
			                   : nullptr) {
				// (a, b) IN (SELECT ...): the values' struct names each field by the value's text, quoted
				auto row_name = StringUtil::Lower(row->FunctionName().GetIdentifierName());
				if ((row_name == "row" || row_name == "struct_pack") && row->GetArguments().size() >= 2) {
					string fields;
					for (auto &arg : row->GetArguments()) {
						string part;
						if (!SparkNameText(arg.GetExpression(), part)) {
							return false;
						}
						fields += (fields.empty() ? "" : ", ") + string("'") + part + "', " + part;
					}
					child = "named_struct(" + fields + ")";
				}
			}
			// x IN ((SELECT ...)): a parenthesized query alone in the list is In(x, [ScalarSubquery]) in Spark's
			// grammar (IN '(' query ')' takes the query without its own parentheses)
			auto start = WrittenTokenIndex(expr);
			auto tokens = NamingTokens();
			if (start.IsValid() && tokens) {
				idx_t i = start.GetIndex();
				idx_t limit = MinValue<idx_t>(tokens->Size(), i + 8);
				while (i < limit && !StringUtil::CIEquals(tokens->GetToken(i).text, "IN")) {
					i++;
				}
				if (i + 3 < tokens->Size() && tokens->GetToken(i + 1).text == "(" && tokens->GetToken(i + 2).text == "(" &&
				    (StringUtil::CIEquals(tokens->GetToken(i + 3).text, "SELECT") ||
				     StringUtil::CIEquals(tokens->GetToken(i + 3).text, "WITH"))) {
					idx_t depth = 0, k = i + 2;
					for (; k < tokens->Size(); k++) {
						auto &text = tokens->GetToken(k).text;
						depth += text == "(";
						if (text == ")" && --depth == 0) {
							break;
						}
					}
					if (k + 1 < tokens->Size() && tokens->GetToken(k + 1).text == ")") {
						out = "(" + child + " IN (scalarsubquery(" + SubqueryOuterReferences(subquery) + ")))";
						return true;
					}
				}
			}
			out = "(" + child + " IN (listquery(" + SubqueryOuterReferences(subquery) + ")))";
			return true;
		}
		default:
			return false;
		}
	}
	case ExpressionClass::COMPARISON: {
		// DuckDB's comparison node (CASE x WHEN v: Spark names the arm `(x = v)`)
		auto &comparison = expr.Cast<ComparisonExpression>();
		static const unordered_map<uint8_t, string> SYMBOLS = {
		    {uint8_t(ExpressionType::COMPARE_EQUAL), "="},       {uint8_t(ExpressionType::COMPARE_NOTEQUAL), "!="},
		    {uint8_t(ExpressionType::COMPARE_LESSTHAN), "<"},    {uint8_t(ExpressionType::COMPARE_GREATERTHAN), ">"},
		    {uint8_t(ExpressionType::COMPARE_LESSTHANOREQUALTO), "<="},
		    {uint8_t(ExpressionType::COMPARE_GREATERTHANOREQUALTO), ">="},
		    {uint8_t(ExpressionType::COMPARE_NOT_DISTINCT_FROM), "<=>"}};
		auto symbol = SYMBOLS.find(uint8_t(comparison.GetExpressionType()));
		string left, right;
		if (comparison.GetExpressionType() == ExpressionType::COMPARE_DISTINCT_FROM) {
			// a IS DISTINCT FROM b (also IS NOT TRUE / IS NOT FALSE) is Not(EqualNullSafe(a, b))
			if (!SparkNameText(comparison.Left(), left) || !SparkNameText(comparison.Right(), right)) {
				return false;
			}
			out = "(NOT (" + left + " <=> " + right + "))";
			return true;
		}
		if (symbol == SYMBOLS.end() || !SparkNameText(comparison.Left(), left) ||
		    !SparkNameText(comparison.Right(), right)) {
			return false;
		}
		out = "(" + left + " " + symbol->second + " " + right + ")";
		return true;
	}
	case ExpressionClass::WINDOW:
		return SparkWindowNameText(expr.Cast<WindowExpression>(), out);
	case ExpressionClass::OPERATOR: {
		auto &op = expr.Cast<OperatorExpression>();
		if (op.GetExpressionType() == ExpressionType::GROUPING_FUNCTION) {
			string text;
			for (auto &child : op.GetChildren()) {
				string part;
				if (!SparkNameText(*child, part)) {
					return false;
				}
				text += (text.empty() ? "" : ", ") + part;
			}
			out = "grouping(" + text + ")";
			return true;
		}
		if (op.GetChildren().size() != 1) {
			return false;
		}
		string child;
		if (!SparkNameText(*op.GetChildren()[0], child)) {
			return false;
		}
		bool null_test = op.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL ||
		                 op.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL;
		if (null_test && UnknownOperandKept(*op.GetChildren()[0], 0) && WrittenIsUnknown(op)) {
			// x IS [NOT] UNKNOWN keeps IsUnknown's sql while the analyzer rewrites nothing under it
			out = "(" + child + (op.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL ? " IS UNKNOWN)"
			                                                                                : " IS NOT UNKNOWN)");
			return true;
		}
		switch (op.GetExpressionType()) {
		case ExpressionType::OPERATOR_IS_NULL:
			out = "(" + child + " IS NULL)";
			return true;
		case ExpressionType::OPERATOR_IS_NOT_NULL:
			out = "(" + child + " IS NOT NULL)";
			return true;
		case ExpressionType::OPERATOR_NOT:
			out = "(NOT " + child + ")";
			return true;
		default:
			return false;
		}
	}
	default:
		return false;
	}
}

//! Aggregates the dialect binds under the name they were written with (Spark names the column `name(argument)`)
const unordered_set<string> &WrittenAggregateNames() {
	static const unordered_set<string> names = {"first",       "last",     "collect_list", "collect_set", "stddev",
	                                            "std",         "stddev_samp", "stddev_pop", "variance",    "var_samp",
	                                            "var_pop",     "every",    "some",        "any"};
	return names;
}

//! median / mode / corr / skewness / kurtosis / percentile / approx_percentile / regr_* / covar_* in the select list:
//! Spark's column name lists the arguments with the defaults it fills in (`percentile(b, 0.5, 1)`,
//! `approx_percentile(b, 0.5, 10000)`)
void SetStatAggregateColumnName(ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return;
	}
	auto &func = expr.Cast<FunctionExpression>();
	if (func.Distinct() || func.ExportState() || (func.OrderBy() && !func.OrderBy()->orders.empty())) {
		return;
	}
	// Spark's AggregateExpression.sql appends ` FILTER (WHERE <condition>)`
	string filter;
	if (func.Filter()) {
		if (!SparkNameText(*func.Filter(), filter)) {
			return;
		}
		filter = " FILTER (WHERE " + filter + ")";
	}
	auto function = StringUtil::Lower(func.FunctionName().GetIdentifierName());
	auto &schema = func.GetQualifiedName().Schema();
	if (schema.empty() ? function != "mode"
	                   : !StringUtil::CIEquals(schema.GetIdentifierName(), SPARK_SCHEMA)) {
		return;
	}
	static const unordered_map<string, std::pair<idx_t, string>> aggregates = {
	    {"median", {1, ""}},          {"mode", {1, ""}},           {"skewness", {1, ""}},
	    {"kurtosis", {1, ""}},        {"corr", {2, ""}},           {"covar_pop", {2, ""}},
	    {"covar_samp", {2, ""}},      {"regr_slope", {2, ""}},     {"regr_intercept", {2, ""}},
	    {"regr_r2", {2, ""}},         {"regr_count", {2, ""}},     {"regr_avgx", {2, ""}},
	    {"regr_avgy", {2, ""}},       {"regr_sxx", {2, ""}},       {"regr_syy", {2, ""}},
	    {"regr_sxy", {2, ""}},        {"percentile", {2, "1"}},    {"approx_percentile", {2, "10000"}},
	    {"percentile_approx", {2, "10000"}}, {"approx_count_distinct", {1, ""}}};
	auto entry = aggregates.find(function);
	if (entry == aggregates.end()) {
		return;
	}
	auto &args = func.GetArguments();
	bool with_default = !entry->second.second.empty();
	// approx_count_distinct's relativeSD is a parameter, not a child: Spark leaves it out of the name
	idx_t named_args = function == "approx_count_distinct" && args.size() == 2 ? 1 : args.size();
	if (named_args != entry->second.first && !(with_default && args.size() == entry->second.first + 1)) {
		return;
	}
	string text;
	for (idx_t i = 0; i < named_args; i++) {
		auto &arg = args[i];
		string part;
		if (!arg.GetName().empty() || !SparkNameText(arg.GetExpression(), part)) {
			return;
		}
		text += (text.empty() ? "" : ", ") + part;
	}
	if (with_default && args.size() == entry->second.first) {
		text += ", " + entry->second.second;
	}
	if (text.find("\"system\".") != string::npos) {
		return;
	}
	expr.SetAlias(Identifier(function + "(" + text + ")" + filter));
}

//! A select-list item that is sum / avg / mean / try_sum / try_avg / count / min / max (the first four rewritten to
//! the dialect's aggregates, also as a window function) gets the column name Spark gives it: `sum(x)`,
//! `try_avg(x) FILTER (WHERE (x > 1))`, `mean(x) OVER (...)`, `count(1)`
void SetSumColumnName(ParsedExpression &expr) {
	string function;
	string argument;
	string suffix;
	string distinct;
	string filter;
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = expr.Cast<FunctionExpression>();
		if (func.ExportState() || (func.OrderBy() && !func.OrderBy()->orders.empty())) {
			return;
		}
		function = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		bool dialect_function = !func.GetQualifiedName().Schema().empty();
		if ((function == "min_by" || function == "max_by") && func.Filter() &&
		    func.GetQualifiedName().Schema() == Identifier(SPARK_SCHEMA) && func.GetArguments().size() == 2) {
			string key;
			if (!SparkNameText(func.GetArguments()[0].GetExpression(), argument) ||
			    !SparkNameText(func.GetArguments()[1].GetExpression(), key)) {
				return;
			}
			argument += ", " + key;
		} else if (function == "count_star" && func.GetArguments().empty() && !dialect_function) {
			argument = "1";
			function = "count";
		} else if (func.GetArguments().size() != 1 ||
		           (dialect_function && !StringUtil::StartsWith(function, "spark_") && !WrittenAggregateNames().count(function)) ||
		           (!dialect_function && function != "count" && function != "min" && function != "max")) {
			return;
		} else if (!SparkNameText(func.GetArguments()[0].GetExpression(), argument)) {
			return;
		}
		if (function == "count" && argument == "NULL" && WrittenToken(func, 2) == ")") {
			argument = ""; // count() (spark.sql.legacy.allowParameterlessCount), counted as count(NULL)
		}
		distinct = func.Distinct() ? "DISTINCT " : "";
		if (func.Filter()) {
			string condition;
			if (!SparkNameText(*func.Filter(), condition)) {
				return;
			}
			filter = " FILTER (WHERE " + condition + ")";
		}
	} else if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		auto &window = expr.Cast<WindowExpression>();
		string full;
		if (!window.GetQualifiedName().Schema().empty() && SparkWindowNameText(window, full)) {
			// the frame spelled as Spark does (typed and RANGE offsets)
			if (full.find("\"system\".") == string::npos) {
				expr.SetAlias(Identifier(full));
			}
			return;
		}
		if (window.GetQualifiedName().Schema().empty() || window.GetArguments().size() != 1 ||
		    !SparkNameText(window.GetArguments()[0].GetExpression(), argument)) {
			return;
		}
		function = StringUtil::Lower(window.FunctionName().GetIdentifierName());
		// the window spec as Spark prints it (SparkWindowNameText), else DuckDB's rendering
		// (a written frame keeps DuckDB's rendering: Spark spells an INT RANGE offset `1 PRECEDING`, a BIGINT one
		// `(- 1) FOLLOWING`)
		string text;
		bool default_frame = window.WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING &&
		                     (window.WindowEnd() == WindowBoundary::CURRENT_ROW_RANGE ||
		                      window.WindowEnd() == WindowBoundary::UNBOUNDED_FOLLOWING);
		if (!default_frame || !SparkWindowNameText(window, text)) {
			text = window.ToString();
		}
		auto over = text.find(" OVER (");
		if (over == string::npos) {
			return;
		}
		suffix = text.substr(over);
		// Spark spells out the default frame
		// a written frame (also right after `OVER (`) is kept
		if (suffix.find("ROWS BETWEEN") == string::npos && suffix.find("RANGE BETWEEN") == string::npos &&
		    suffix.find("GROUPS BETWEEN") == string::npos && suffix.back() == ')') {
			suffix.pop_back();
			bool ordered = suffix.find("ORDER BY") != string::npos;
			suffix += (suffix.back() == '(' ? "" : " ") +
			          string(ordered ? "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"
			                         : "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING") + ")";
		}
	} else {
		return;
	}
	static const unordered_set<string> names = {"spark_sum", "spark_avg",  "spark_mean", "spark_try_sum", "spark_try_avg",
	                                            "try_sum",   "try_avg",    "sum",        "avg",           "mean",
	                                            "count",     "min",        "max",        "min_by",        "max_by"};
	// collect_set is an aggregate of the dialect, also over a window (`collect_set(v) OVER (...)`)
	bool written = (expr.GetExpressionClass() == ExpressionClass::FUNCTION && WrittenAggregateNames().count(function)) ||
	               (expr.GetExpressionClass() == ExpressionClass::WINDOW &&
	                (function == "collect_set" || function == "every" || function == "some" || function == "any"));
	if (!names.count(function) && !written) {
		return;
	}
	if (StringUtil::StartsWith(function, "spark_")) {
		function = function.substr(6);
	}
	if (argument.find("\"system\".") != string::npos) {
		return;
	}
	expr.SetAlias(Identifier(function + "(" + distinct + argument + ")" + filter + suffix));
}

//===----------------------------------------------------------------------===//
// Window functions inside window definitions (rank() OVER (ORDER BY sum(x) OVER (...))): Spark evaluates the inner
// window first. DuckDB cannot nest window calls, so a query block with one is split: the inner windows are computed
// in a derived table, and the outer query reads them as columns.
//===----------------------------------------------------------------------===//
//! Replace window calls found inside another window call by column references, collecting them (with their alias)
void LiftInnerWindows(unique_ptr<ParsedExpression> &expr, bool inside_window, vector<unique_ptr<ParsedExpression>> &lifted,
                      idx_t &counter) {
	if (!expr) {
		return;
	}
	auto cls = expr->GetExpressionClass();
	if (cls == ExpressionClass::SUBQUERY) {
		return; // its own query block
	}
	if (cls == ExpressionClass::WINDOW) {
		if (inside_window) {
			auto name = "__spark_w" + to_string(counter++);
			expr->SetAlias(Identifier(name));
			lifted.push_back(std::move(expr));
			expr = make_uniq<ColumnRefExpression>(Identifier(name));
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<ParsedExpression> &child) {
			LiftInnerWindows(child, true, lifted, counter);
		});
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<ParsedExpression> &child) {
		LiftInnerWindows(child, inside_window, lifted, counter);
	});
}

//! A source without a single alias (a join): the outer query's qualified references (t.c, t.*) cannot name the
//! derived table, so each one is computed in the derived table as a helper column and the outer query reads that
struct QualifiedReferenceLift {
	SelectNode &inner;
	vector<Identifier> &names;
	idx_t &counter;
	unordered_map<string, Identifier> helpers;
	vector<identifier_set_t> lambda_params;

	static string ColumnKey(const ColumnRefExpression &column) {
		string key;
		for (auto &part : column.ColumnNames()) {
			key += StringUtil::Lower(part.GetIdentifierName()) + ".";
		}
		return key;
	}

	static string StarKey(const Identifier &relation) {
		return "*" + StringUtil::Lower(relation.GetIdentifierName());
	}

	//! Reuse the helper columns of a derived table made earlier (ORDER BY is transformed after the query block)
	void Seed() {
		for (auto &item : inner.select_list) {
			if (!StringUtil::StartsWith(item->GetAlias().GetIdentifierName(), "__spark_w")) {
				continue;
			}
			if (item->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
				helpers.emplace(ColumnKey(item->Cast<ColumnRefExpression>()), item->GetAlias());
			} else if (item->GetExpressionClass() == ExpressionClass::FUNCTION) {
				// struct_pack(*COLUMNS(t.*))
				auto &arguments = item->Cast<FunctionExpression>().GetArguments();
				if (arguments.size() == 1 && StarExpression::IsColumnsUnpacked(arguments[0].GetExpression())) {
					auto &unpack = arguments[0].GetExpression().Cast<OperatorExpression>();
					auto &star = unpack.GetChildren()[0]->Cast<StarExpression>();
					helpers.emplace(StarKey(star.RelationName()), item->GetAlias());
				}
			}
		}
	}

	Identifier Helper(const string &key, unique_ptr<ParsedExpression> source) {
		auto entry = helpers.find(key);
		if (entry != helpers.end()) {
			return entry->second;
		}
		Identifier name("__spark_w" + to_string(counter++));
		source->SetAlias(name);
		inner.select_list.push_back(std::move(source));
		names.push_back(name);
		helpers.emplace(key, name);
		return name;
	}

	void Rewrite(unique_ptr<ParsedExpression> &expr) {
		if (!expr) {
			return;
		}
		switch (expr->GetExpressionClass()) {
		case ExpressionClass::SUBQUERY:
			return; // its own query block
		case ExpressionClass::COLUMN_REF: {
			auto &column = expr->Cast<ColumnRefExpression>();
			if (!column.IsQualified() || LambdaExpression::IsLambdaParameter(lambda_params, column.ColumnNames()[0])) {
				return;
			}
			auto key = ColumnKey(column);
			auto alias = expr->GetAlias();
			auto source = expr->Copy();
			source->ClearAlias();
			expr = make_uniq<ColumnRefExpression>(Helper(key, std::move(source)));
			expr->SetAlias(alias);
			return;
		}
		case ExpressionClass::STAR: {
			auto &star = expr->Cast<StarExpression>();
			if (star.RelationName().empty()) {
				return;
			}
			if (!star.ExcludeList().empty() || !star.ReplaceList().empty() || !star.RenameList().empty() ||
			    star.Expression() || star.IsColumns()) {
				throw ParserException("[UNSUPPORTED_FEATURE] spark_dialect does not support a window function inside a "
				                      "window definition over a join with a modified qualified star (t.* EXCLUDE ...); "
				                      "compute the inner window in a subquery");
			}
			// t.* reads the row of t as a struct (struct_pack(*COLUMNS(t.*)): a bare t could be a column of the same
			// name), which the outer query expands again
			auto relation = star.RelationName();
			auto row_star = make_uniq<StarExpression>(relation);
			row_star->IsColumnsMutable() = true;
			vector<ExprPtr> unpacked;
			unpacked.push_back(std::move(row_star));
			vector<ExprPtr> fields;
			fields.push_back(make_uniq<OperatorExpression>(ExpressionType::OPERATOR_UNPACK, std::move(unpacked)));
			auto name = Helper(StarKey(relation), make_uniq<FunctionExpression>(Identifier("struct_pack"), std::move(fields)));
			expr = make_uniq<StarExpression>(name);
			return;
		}
		case ExpressionClass::LAMBDA: {
			auto &lambda = expr->Cast<LambdaExpression>();
			string error;
			auto params = lambda.ExtractColumnRefExpressions(error);
			if (!error.empty()) {
				break; // the JSON -> operator
			}
			identifier_set_t names_set;
			for (auto &param : params) {
				names_set.insert(param.get().Cast<ColumnRefExpression>().GetColumnName());
			}
			lambda_params.push_back(std::move(names_set));
			Rewrite(lambda.RightMutable());
			lambda_params.pop_back();
			return;
		}
		default:
			break;
		}
		ParsedExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<ParsedExpression> &child) { Rewrite(child); });
	}
};

//! Each split takes its own range of helper column names (__spark_w<n>)
idx_t NextHelperRange() {
	static std::atomic<idx_t> counter {0};
	return counter.fetch_add(1000);
}

//! SELECT * of the outer query does not show the helper columns (t.* of a helper struct shows its fields only)
void ExcludeHelperColumns(SelectNode &node, const vector<Identifier> &names) {
	for (auto &item : node.select_list) {
		if (item->GetExpressionClass() != ExpressionClass::STAR) {
			continue;
		}
		auto &star = item->Cast<StarExpression>();
		if (StringUtil::StartsWith(star.RelationName().GetIdentifierName(), "__spark_w")) {
			continue;
		}
		for (auto &name : names) {
			star.ExcludeListMutable().insert(QualifiedColumnName(name));
		}
	}
}

//! The USING columns of each relation that is a side of a USING join (by its alias or table name, lower case)
void CollectUsingSides(TableRef &ref, unordered_map<string, vector<Identifier>> &sides) {
	if (ref.type != TableReferenceType::JOIN) {
		return;
	}
	auto &join = ref.Cast<JoinRef>();
	if (!join.using_columns.empty()) {
		for (auto *side : {join.left.get(), join.right.get()}) {
			if (!side || side->type == TableReferenceType::JOIN) {
				continue;
			}
			string name;
			if (!side->alias.empty()) {
				name = side->alias.GetIdentifierName();
			} else if (side->type == TableReferenceType::BASE_TABLE) {
				name = side->Cast<BaseTableRef>().Table().GetIdentifierName();
			}
			if (!name.empty()) {
				sides[StringUtil::Lower(name)] = join.using_columns;
			}
		}
	}
	for (auto *side : {join.left.get(), join.right.get()}) {
		if (side) {
			CollectUsingSides(*side, sides);
		}
	}
}

//! Spark expands x.* of a side of a USING join as that side's USING columns (in the USING list's order), then its
//! other columns: x.k1, x.k2, x.* EXCLUDE (k1, k2)
bool ContainsNestedWindow(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return false;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		found = found || (expr.GetExpressionClass() == ExpressionClass::WINDOW ? ContainsWindow(child)
		                                                                        : ContainsNestedWindow(child));
	});
	return found;
}

void OrderUsingSideStars(SelectNode &select) {
	if (select.from_table && select.from_table->type == TableReferenceType::JOIN && select.from_table->Cast<JoinRef>().right &&
	    select.from_table->Cast<JoinRef>().right->alias == Identifier("__spark_w")) {
		// the column RewriteSelectWindow adds for window(...) / session_window(...) is none of the source's
		for (auto &item : select.select_list) {
			if (item->GetExpressionClass() == ExpressionClass::STAR && item->Cast<StarExpression>().RelationName().empty() &&
			    !item->Cast<StarExpression>().IsColumns()) {
				auto &helper = select.from_table->Cast<JoinRef>().right->Cast<SubqueryRef>();
				auto &column = helper.subquery->node->Cast<SelectNode>().select_list[0]->GetAlias();
				item->Cast<StarExpression>().ExcludeListMutable().insert(QualifiedColumnName(Identifier("__spark_w"), column));
			}
		}
	}
	// (not where LiftNestedWindows reads t.* as a struct: it takes an unmodified star only)
	for (auto &item : select.select_list) {
		if (ContainsNestedWindow(*item)) {
			return;
		}
	}
	if (select.qualify && ContainsNestedWindow(*select.qualify)) {
		return;
	}
	bool any = false;
	for (auto &item : select.select_list) {
		if (item->GetExpressionClass() == ExpressionClass::STAR &&
		    !item->Cast<StarExpression>().RelationName().GetIdentifierName().empty()) {
			any = true;
		}
	}
	if (!any || !select.from_table) {
		return;
	}
	unordered_map<string, vector<Identifier>> sides;
	CollectUsingSides(*select.from_table, sides);
	if (sides.empty()) {
		return;
	}
	vector<ExprPtr> list;
	for (auto &item : select.select_list) {
		if (item->GetExpressionClass() == ExpressionClass::STAR) {
			auto &star = item->Cast<StarExpression>();
			auto relation = star.RelationName().GetIdentifierName();
			auto entry = relation.empty() ? sides.end() : sides.find(StringUtil::Lower(relation));
			if (entry != sides.end() && !star.IsColumns() && star.ExcludeList().empty() && star.ReplaceList().empty() &&
			    star.RenameList().empty() && !star.Expression() && item->GetAlias().empty()) {
				for (auto &key : entry->second) {
					list.push_back(make_uniq<ColumnRefExpression>(key, star.RelationName()));
				}
				for (auto &key : entry->second) {
					star.ExcludeListMutable().insert(QualifiedColumnName(key));
				}
			}
		}
		list.push_back(std::move(item));
	}
	select.select_list = std::move(list);
}

bool IsSparkAggregateName(const string &name);

bool ContainsGroupingFunction(const ParsedExpression &expr);

//! The grouping columns and aggregates of a query block whose grouping moved into a derived table (`below`, the
//! relation __spark_grouped): Read replaces them, in an expression above it, by the derived table's columns
struct GroupedColumns {
	GroupedColumns(SelectNode &below_p, const TableRef *from, idx_t &counter_p) : below(below_p), counter(counter_p) {
		if (from) {
			FromQualifiers(*from, relations);
		}
		for (auto &item : below.select_list) {
			auto key = item->Copy();
			key->ClearAlias();
			known.emplace_back(std::move(key), item->GetAlias());
		}
	}

	SelectNode &below;
	idx_t &counter;
	unordered_set<string> relations;
	vector<pair<ExprPtr, Identifier>> known;

	//! g and t.g, where t is a relation of the FROM clause
	static bool SameColumn(const ParsedExpression &a, const ParsedExpression &b, const unordered_set<string> &relations) {
		if (a.GetExpressionClass() != ExpressionClass::COLUMN_REF || b.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
			return false;
		}
		auto &left = a.Cast<ColumnRefExpression>();
		auto &right = b.Cast<ColumnRefExpression>();
		if (left.IsQualified() == right.IsQualified() || !(left.GetColumnName() == right.GetColumnName())) {
			return false;
		}
		auto &names = (left.IsQualified() ? left : right).ColumnNames();
		return relations.count(StringUtil::Lower(names[names.size() - 2].GetIdentifierName())) > 0;
	}

	bool Same(const ParsedExpression &a, const ParsedExpression &b) const {
		return a.Equals(b) || SameColumn(a, b, relations);
	}

	Identifier Add(ExprPtr expr) {
		// (a grouping column keeps its name, which ORDER BY may read)
		bool plain = expr->GetExpressionClass() == ExpressionClass::COLUMN_REF;
		auto name = plain ? expr->Cast<ColumnRefExpression>().GetColumnName()
		                  : Identifier("__spark_g" + to_string(counter++));
		for (auto &entry : known) {
			if (entry.second == name) {
				name = Identifier("__spark_g" + to_string(counter++));
				break;
			}
		}
		auto key = expr->Copy();
		key->ClearAlias();
		expr->SetAlias(name);
		below.select_list.push_back(std::move(expr));
		known.emplace_back(std::move(key), name);
		return name;
	}

	void Read(ExprPtr &expr) {
		auto alias = expr->GetAlias();
		expr->ClearAlias();
		for (auto &entry : known) {
			if (Same(*entry.first, *expr)) {
				expr = make_uniq<ColumnRefExpression>(entry.second);
				expr->SetAlias(alias);
				return;
			}
		}
		if (expr->GetExpressionType() == ExpressionType::GROUPING_FUNCTION ||
		    (expr->GetExpressionClass() == ExpressionClass::FUNCTION &&
		     IsSparkAggregateName(expr->Cast<FunctionExpression>().FunctionName().GetIdentifierName()))) {
			auto name = Add(std::move(expr));
			expr = make_uniq<ColumnRefExpression>(name);
			expr->SetAlias(alias);
			return;
		}
		expr->SetAlias(alias);
		ParsedExpressionIterator::EnumerateChildren(*expr, [&](ExprPtr &child) { Read(child); });
	}

	//! ORDER BY of the block: qualified grouping columns and grouping() (an unqualified name is the select list's or
	//! the derived table's column; another aggregate stays unresolved, as in Spark)
	void ReadOrder(ExprPtr &expr) {
		bool qualified = expr->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
		                 expr->Cast<ColumnRefExpression>().IsQualified();
		if (qualified || expr->GetExpressionType() == ExpressionType::GROUPING_FUNCTION) {
			Read(expr);
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(*expr, [&](ExprPtr &child) { ReadOrder(child); });
	}
};

//! What a HAVING condition reads (PlaceHaving)
struct HavingReferences {
	bool grouping_column = false;    //! a grouping column, by its own name
	bool select_alias = false;       //! the alias of a select item without an aggregate or grouping()
	bool aggregate = false;          //! an aggregate call, the alias of an aggregate, grouping_id()
	bool aggregate_call = false;     //! an aggregate call
	bool unresolved_argument = false; //! ... that reads a column the aggregated rows do not have
	bool grouping_call = false;      //! grouping(g)
	bool window_alias = false;       //! the alias of a window function
	bool window_call = false;
	bool unresolved = false; //! a column that is none of these
	bool unknown = false;    //! something this analysis does not read (a lambda, an ambiguous alias)
	string unresolved_name;
};

bool ContainsAggregateCall(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return false;
	}
	bool found = expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
	             IsSparkAggregateName(expr.Cast<FunctionExpression>().FunctionName().GetIdentifierName());
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { found = found || ContainsAggregateCall(child); });
	return found;
}

//! Collect what a HAVING condition reads, and replace the aliases of select items by their expressions
void ReadHaving(SelectNode &node, ExprPtr &expr, const unordered_set<string> &relations, HavingReferences &refs,
                bool in_aggregate = false) {
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::WINDOW:
		refs.window_call = true;
		return;
	case ExpressionClass::LAMBDA:
		refs.unknown = true;
		return;
	case ExpressionClass::COLUMN_REF: {
		auto &column = expr->Cast<ColumnRefExpression>();
		if (!column.IsQualified()) {
			optional_ptr<ParsedExpression> found;
			for (auto &item : node.select_list) {
				if (item->GetAlias().empty() || !(item->GetAlias() == column.GetColumnName())) {
					continue;
				}
				if (found) {
					refs.unknown = true;
					return;
				}
				found = item.get();
			}
			bool itself = found && found->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
			              found->Cast<ColumnRefExpression>().GetColumnName() == column.GetColumnName();
			if (found && !itself) {
				if (ContainsWindow(*found)) {
					refs.window_alias = true;
					refs.unresolved_name = column.GetColumnName().GetIdentifierName();
					return;
				}
				if (ContainsAggregateCall(*found) || ContainsGroupingFunction(*found)) {
					refs.aggregate = true;
				} else {
					refs.select_alias = true;
				}
				if (!in_aggregate) {
					expr = found->Copy();
					expr->ClearAlias();
				}
				return;
			}
		}
		for (auto &group : node.groups.group_expressions) {
			if (group->Equals(*expr) || GroupedColumns::SameColumn(*group, *expr, relations)) {
				refs.grouping_column = true;
				return;
			}
		}
		auto &names = column.ColumnNames();
		if (!column.IsQualified() || relations.count(StringUtil::Lower(names[0].GetIdentifierName()))) {
			refs.unresolved = true;
			refs.unresolved_name = column.GetColumnName().GetIdentifierName();
		} else {
			refs.unknown = true; // a struct field, a column of an enclosing query
		}
		return;
	}
	default:
		break;
	}
	if (expr->GetExpressionType() == ExpressionType::GROUPING_FUNCTION) {
		refs.aggregate = true;
		refs.grouping_call = true;
		return;
	}
	if (expr->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto name = expr->Cast<FunctionExpression>().FunctionName().GetIdentifierName();
		if (StringUtil::CIEquals(name, "grouping_id_result")) {
			refs.aggregate = true;
			return;
		}
		if (IsSparkAggregateName(name)) {
			refs.aggregate = true;
			refs.aggregate_call = true;
			HavingReferences argument;
			ParsedExpressionIterator::EnumerateChildren(
			    *expr, [&](ExprPtr &child) { ReadHaving(node, child, relations, argument, true); });
			refs.grouping_column = refs.grouping_column || argument.grouping_column;
			refs.unknown = refs.unknown || argument.unknown;
			if (argument.unresolved) {
				refs.unresolved_argument = true;
				refs.unresolved_name = argument.unresolved_name;
			}
			return;
		}
	}
	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](ExprPtr &child) { ReadHaving(node, child, relations, refs, in_aggregate); });
}

//! HAVING of a query block with window functions. Spark filters the aggregated rows below the windows, except over
//! GROUPING SETS, ROLLUP or CUBE: a condition without an aggregate or grouping_id() is resolved after the windows are
//! extracted and filters their result (live 3.5.10: SELECT g, sum(sum(x)) OVER (ORDER BY g) FROM t GROUP BY ROLLUP(g)
//! HAVING g > 1 counts the removed rows). It becomes a QUALIFY here. With nested windows the condition is resolved
//! against the aggregated columns only: an aggregate call in it is an error.
void PlaceHaving(SelectNode &node, bool grouping_sets, bool nested) {
	if (!node.having || (!nested && !grouping_sets)) {
		return;
	}
	unordered_set<string> relations;
	if (node.from_table) {
		FromQualifiers(*node.from_table, relations);
	}
	HavingReferences refs;
	auto condition = node.having->Copy();
	ReadHaving(node, condition, relations, refs);
	if (nested) {
		if (refs.window_call) {
			throw BinderException("[_LEGACY_ERROR_TEMP_1034] It is not allowed to use window functions inside HAVING clause.");
		}
		if (refs.unknown) {
			throw ParserException("[UNSUPPORTED_FEATURE] spark_dialect does not support this HAVING condition in a query "
			                      "with a window function inside a window definition; compute the inner window in a "
			                      "subquery");
		}
		if (refs.unresolved && node.groups.group_expressions.empty()) {
			throw BinderException("[MISSING_GROUP_BY] The query does not include a GROUP BY clause. Add GROUP BY or turn "
			                      "it into the window functions using OVER clauses.");
		}
		if (refs.unresolved || (!grouping_sets && (refs.unresolved_argument || refs.window_alias))) {
			throw BinderException("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column or function parameter with name `%s` "
			                      "cannot be resolved.",
			                      refs.unresolved_name);
		}
		if (refs.grouping_call) {
			throw BinderException("[GROUPING_COLUMN_MISMATCH] Column of grouping can't be found in grouping columns.");
		}
		if (grouping_sets && refs.grouping_column && refs.aggregate) {
			throw BinderException("[MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION] The HAVING condition reads "
			                      "a grouping column and an aggregate, in a query with a window function inside a window "
			                      "definition over GROUPING SETS, ROLLUP or CUBE.");
		}
		if (refs.window_alias || refs.unresolved_argument) {
			throw BinderException("[MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT] Resolved attribute(s) \"%s\" "
			                      "missing from the input of the HAVING condition.",
			                      refs.unresolved_name);
		}
		if (refs.aggregate_call) {
			throw BinderException("[INVALID_WHERE_CONDITION] The WHERE condition \"%s\" contains invalid expressions.",
			                      node.having->ToString());
		}
		node.having = condition->Copy();
	}
	bool above = grouping_sets && !refs.aggregate && !refs.window_alias && !refs.window_call && !refs.unresolved &&
	             !refs.unknown && (refs.grouping_column || refs.select_alias);
	if (!above) {
		return;
	}
	node.having.reset();
	node.qualify = node.qualify ? make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
	                                                               std::move(node.qualify), std::move(condition))
	                            : std::move(condition);
}

//! PlaceHaving for a query block whose select list has window functions
void PlaceWindowHaving(SelectNode &node, bool grouping_sets) {
	if (!node.having) {
		return;
	}
	bool window = false, nested = false;
	for (auto &item : node.select_list) {
		window = window || ContainsWindow(*item);
		nested = nested || ContainsNestedWindow(*item);
	}
	if (window) {
		PlaceHaving(node, grouping_sets, nested);
	}
}

//! GROUP BY of a query block with nested windows (LiftNestedWindows): the grouping, its HAVING and the aggregates move
//! into a derived table below the windows, SELECT <group> AS __spark_gN, <aggregate> AS __spark_gM FROM ... GROUP BY
//! <group>. False, and nothing changed, where the block needs more than its grouping expressions as written (a select
//! alias or ALL as a group)
bool GroupBelowWindows(SelectNode &node, vector<ExprPtr> &lifted, idx_t &local) {
	auto &groups = node.groups.group_expressions;
	// GROUP BY 1: the select item, where no window is in it
	for (auto &group : groups) {
		if (group->GetExpressionClass() != ExpressionClass::CONSTANT) {
			continue;
		}
		auto value = group->Cast<ConstantExpression>().GetLiteral().ToValue();
		auto position = value.type().IsIntegral() && !value.IsNull() ? value.GetValue<int64_t>() : 0;
		if (position < 1 || position > NumericCast<int64_t>(node.select_list.size())) {
			return false;
		}
		auto &item = node.select_list[NumericCast<idx_t>(position - 1)];
		if (item->GetExpressionClass() == ExpressionClass::STAR || item->IsWindow()) {
			return false;
		}
		group = item->Copy();
		group->ClearAlias();
	}
	if (!node.from_table || node.aggregate_handling == AggregateHandling::FORCE_AGGREGATES) {
		return false;
	}
	for (idx_t i = 0; i < groups.size(); i++) {
		auto &group = groups[i];
		if (group->GetExpressionClass() == ExpressionClass::CONSTANT || group->HasSubquery()) {
			return false;
		}
		for (idx_t k = 0; k < i && node.groups.grouping_sets.size() > 1; k++) {
			if (groups[k]->Equals(*group)) {
				return false; // (the sets name two columns: ROLLUP(1, g))
			}
		}
		if (group->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
		    !group->Cast<ColumnRefExpression>().IsQualified()) {
			auto &name = group->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
			if (StringUtil::CIEquals(name, "all")) {
				return false;
			}
			for (auto &item : node.select_list) {
				bool itself = item->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
				              item->Cast<ColumnRefExpression>().GetColumnName() == name;
				if (!itself && StringUtil::CIEquals(item->GetAlias().GetIdentifierName(), name)) {
					return false;
				}
			}
		}
	}
	for (auto &item : node.select_list) {
		if (item->GetExpressionClass() == ExpressionClass::STAR || item->HasSubquery()) {
			return false;
		}
	}
	auto below = make_uniq<SelectNode>();
	GroupedColumns columns(*below, node.from_table.get(), local);
	for (auto &group : groups) {
		columns.Add(group->Copy());
	}
	for (auto &item : node.select_list) {
		auto name = item->GetName();
		columns.Read(item);
		if (item->GetAlias().empty()) {
			item->SetAlias(Identifier(name));
		}
	}
	for (auto &window : lifted) {
		columns.Read(window);
	}
	if (node.qualify) {
		columns.Read(node.qualify);
	}
	if (groups.empty()) {
		// an aggregate without GROUP BY: every column is inside an aggregate
		std::function<void(const ParsedExpression &)> check = [&](const ParsedExpression &expr) {
			if (expr.GetExpressionClass() == ExpressionClass::LAMBDA) {
				return;
			}
			if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF &&
			    !StringUtil::StartsWith(expr.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName(), "__spark_")) {
				throw BinderException("[MISSING_GROUP_BY] The query does not include a GROUP BY clause. Add GROUP BY or turn "
				                      "it into the window functions using OVER clauses.");
			}
			ParsedExpressionIterator::EnumerateChildren(expr, check);
		};
		for (auto &item : node.select_list) {
			check(*item);
		}
		for (auto &window : lifted) {
			check(*window);
		}
		if (below->select_list.empty()) {
			columns.Add(make_uniq<FunctionExpression>(Identifier("count_star"), vector<ExprPtr>())); // (HAVING alone)
		}
	}
	below->from_table = std::move(node.from_table);
	below->where_clause = std::move(node.where_clause);
	below->groups = std::move(node.groups);
	below->having = std::move(node.having);
	node.groups = GroupByNode();
	auto statement = make_uniq<SelectStatement>();
	statement->node = std::move(below);
	node.from_table = make_uniq<SubqueryRef>(std::move(statement), Identifier("__spark_grouped"));
	return true;
}

void LiftNestedWindows(SelectNode &node) {
	idx_t local = NextHelperRange();
	vector<unique_ptr<ParsedExpression>> lifted;
	for (auto &item : node.select_list) {
		LiftInnerWindows(item, false, lifted, local);
	}
	LiftInnerWindows(node.qualify, false, lifted, local);
	if (lifted.empty()) {
		return;
	}
	bool grouped = !node.groups.group_expressions.empty() || !node.groups.grouping_sets.empty() || node.having;
	for (auto &item : node.select_list) {
		grouped = grouped || ContainsAggregateCall(*item);
	}
	for (auto &window : lifted) {
		grouped = grouped || ContainsAggregateCall(*window);
	}
	if (grouped && !GroupBelowWindows(node, lifted, local)) {
		throw ParserException("[UNSUPPORTED_FEATURE] spark_dialect does not support a window function inside a window "
		                      "definition with this GROUP BY; compute the inner window in a subquery");
	}
	// the outer query reads the source's columns through the derived table: it keeps the source's alias
	Identifier alias;
	if (node.from_table) {
		alias = node.from_table->alias;
		if (alias.empty() && node.from_table->type == TableReferenceType::BASE_TABLE) {
			alias = node.from_table->Cast<BaseTableRef>().GetQualifiedName().Name();
		}
	}
	auto inner = make_uniq<SelectNode>();
	inner->select_list.push_back(make_uniq<StarExpression>());
	vector<Identifier> names;
	for (auto &window : lifted) {
		names.push_back(window->GetAlias());
		inner->select_list.push_back(std::move(window));
	}
	if (alias.empty() && node.from_table && node.from_table->type != TableReferenceType::EMPTY_FROM) {
		// a join: qualified references go through helper columns (ORDER BY: LiftOrderByReferences)
		QualifiedReferenceLift lift {*inner, names, local, {}, {}};
		for (auto &item : node.select_list) {
			auto before = item->ToString();
			auto name = item->GetName();
			lift.Rewrite(item);
			if (item->GetAlias().empty() && item->GetExpressionClass() != ExpressionClass::STAR &&
			    item->ToString() != before) {
				// the column keeps the name it had before the rewrite (t.c is named c)
				item->SetAlias(Identifier(name));
			}
		}
		lift.Rewrite(node.qualify);
		for (auto &modifier : node.modifiers) {
			if (modifier->type == ResultModifierType::DISTINCT_MODIFIER) {
				for (auto &target : modifier->Cast<DistinctModifier>().distinct_on_targets) {
					lift.Rewrite(target);
				}
			}
		}
	}
	inner->from_table = std::move(node.from_table);
	inner->where_clause = std::move(node.where_clause);
	LiftNestedWindows(*inner); // windows nested deeper
	auto statement = make_uniq<SelectStatement>();
	statement->node = std::move(inner);
	node.from_table = make_uniq<SubqueryRef>(std::move(statement), alias);
	ExcludeHelperColumns(node, names);
}

//! The list of rows of a select item that is a generator (GeneratorUnnest), or null. DuckDB's own unnest(list) has no
//! options and keeps its pairing: the relation API's describe() selects one per column
ExprPtr *GeneratorRows(ParsedExpression &item) {
	if (item.GetExpressionClass() != ExpressionClass::FUNCTION ||
	    !StringUtil::CIEquals(item.Cast<FunctionExpression>().FunctionName().GetIdentifierName(), "unnest") ||
	    item.Cast<FunctionExpression>().GetArguments().size() < 2) {
		return nullptr;
	}
	auto &rows = item.Cast<FunctionExpression>().GetArgumentsMutable()[0].GetExpressionMutable();
	if (rows->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return nullptr;
	}
	auto name = StringUtil::Lower(rows->Cast<FunctionExpression>().FunctionName().GetIdentifierName());
	return StringUtil::EndsWith(name, "_rows") || name == "list_value" || name == "generator_cross" ? &rows : nullptr;
}

//! The generators of a select list. Spark's ExtractGenerator makes one Generate of each, one over the other, below the
//! rest of the select list:
//! - SELECT explode(a), explode(b): every row of a with every row of b (DuckDB pairs them): the lists become
//!   generator_cross(i, a, b), the i-th list repeated to the rows of the product
//! - SELECT explode(a), rank() OVER (...): the window function sees the generated rows (DuckDB computes it first):
//!   the generators move into a LATERAL subquery
void CombineGenerators(SelectNode &node) {
	vector<ExprPtr *> generators;
	bool window = false, aggregate = node.having || !node.groups.group_expressions.empty() ||
	                                 !node.groups.grouping_sets.empty() ||
	                                 node.aggregate_handling != AggregateHandling::STANDARD_HANDLING;
	for (auto &item : node.select_list) {
		if (auto rows = GeneratorRows(*item)) {
			generators.push_back(rows);
		} else {
			window = window || ContainsWindow(*item);
		}
		aggregate = aggregate || ContainsAggregateCall(*item);
	}
	if (generators.size() > 1) {
		vector<ExprPtr> crossed;
		for (idx_t i = 0; i < generators.size(); i++) {
			vector<ExprPtr> args;
			args.push_back(ConstantExpression::Integer(NumericCast<int32_t>(i)));
			for (auto rows : generators) {
				args.push_back((*rows)->Copy());
			}
			crossed.push_back(SparkCall("generator_cross", std::move(args)));
		}
		for (idx_t i = 0; i < generators.size(); i++) {
			*generators[i] = std::move(crossed[i]);
		}
	}
	if (generators.empty() || !window || aggregate) {
		return;
	}
	idx_t local = NextHelperRange();
	vector<Identifier> names;
	auto below = make_uniq<SelectNode>();
	for (auto &item : node.select_list) {
		auto rows = GeneratorRows(*item);
		if (!rows) {
			if (!(item->GetExpressionClass() == ExpressionClass::FUNCTION &&
			      StringUtil::CIEquals(item->Cast<FunctionExpression>().FunctionName().GetIdentifierName(), "unnest") &&
			      std::find(generators.begin(), generators.end(),
			                &item->Cast<FunctionExpression>().GetArgumentsMutable()[0].GetExpressionMutable()) !=
			          generators.end())) {
				continue;
			}
			rows = &item->Cast<FunctionExpression>().GetArgumentsMutable()[0].GetExpressionMutable();
		}
		names.emplace_back("__spark_generated" + to_string(local + names.size()));
		// (a row as one struct column)
		vector<ExprPtr> list;
		list.push_back(std::move(*rows));
		below->select_list.push_back(make_uniq<FunctionExpression>(Identifier("unnest"), std::move(list)));
		below->select_list.back()->SetAlias(names.back());
		vector<ExprPtr> row;
		row.push_back(make_uniq<ColumnRefExpression>(names.back()));
		auto alias = item->GetAlias();
		item = make_uniq<FunctionExpression>(Identifier("unnest"), std::move(row));
		item->SetAlias(alias);
	}
	auto statement = make_uniq<SelectStatement>();
	below->from_table = make_uniq<EmptyTableRef>();
	statement->node = std::move(below);
	unique_ptr<TableRef> generated = make_uniq<SubqueryRef>(std::move(statement), Identifier("__spark_generated"));
	SparkMarkWrittenLateral(*generated);
	ExcludeHelperColumns(node, names);
	if (!node.from_table || node.from_table->type == TableReferenceType::EMPTY_FROM) {
		node.from_table = std::move(generated);
		return;
	}
	auto join = make_uniq<JoinRef>(JoinRefType::CROSS);
	join->left = std::move(node.from_table);
	join->right = std::move(generated);
	node.from_table = std::move(join);
}

//! ORDER BY of a query block whose grouping moved below its nested windows (GroupBelowWindows)
void LiftGroupedOrderBy(SelectNode &node) {
	if (node.modifiers.empty()) {
		return;
	}
	auto *source = node.from_table.get();
	SelectNode *below = nullptr;
	while (source && source->type == TableReferenceType::SUBQUERY && source->alias == Identifier("__spark_grouped")) {
		auto &query = source->Cast<SubqueryRef>().subquery;
		if (!query || !query->node || query->node->type != QueryNodeType::SELECT_NODE) {
			return;
		}
		below = &query->node->Cast<SelectNode>();
		source = below->from_table.get();
	}
	if (!below) {
		return;
	}
	idx_t local = NextHelperRange();
	GroupedColumns columns(*below, below->from_table.get(), local);
	for (auto &modifier : node.modifiers) {
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			for (auto &order : modifier->Cast<OrderModifier>().orders) {
				columns.ReadOrder(order.expression);
			}
		}
	}
}

//! ORDER BY of a query block that LiftNestedWindows split over a join: its qualified references go through helper
//! columns too (ORDER BY is attached to the query block after the block itself is transformed)
void LiftOrderByReferences(SelectNode &node) {
	LiftGroupedOrderBy(node);
	if (node.modifiers.empty() || !node.from_table || node.from_table->type != TableReferenceType::SUBQUERY ||
	    !node.from_table->alias.empty()) {
		return;
	}
	auto &subquery = node.from_table->Cast<SubqueryRef>().subquery;
	if (!subquery || !subquery->node || subquery->node->type != QueryNodeType::SELECT_NODE) {
		return;
	}
	auto &inner = subquery->node->Cast<SelectNode>();
	bool split = false;
	for (auto &item : inner.select_list) {
		split = split || StringUtil::StartsWith(item->GetAlias().GetIdentifierName(), "__spark_w");
	}
	if (!split) {
		return;
	}
	idx_t local = NextHelperRange();
	vector<Identifier> names;
	QualifiedReferenceLift lift {inner, names, local, {}, {}};
	lift.Seed();
	for (auto &modifier : node.modifiers) {
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			for (auto &order : modifier->Cast<OrderModifier>().orders) {
				lift.Rewrite(order.expression);
			}
		}
	}
	ExcludeHelperColumns(node, names);
}

//! ValuesExpressions <- Parens(List(Expression)) / SpValuesBareRow: a row of VALUES is also a single expression
//! without parentheses (Spark's inline table: VALUES 1, 2 is two rows of one column; VALUES (1, 2) one row of two)
arena_ptr<TransformResultValue> FinalizeValuesExpressions(PEGTransformer &t, ParseResult &pr) {
	auto &row = Alt(pr).Cast<ListParseResult>();
	vector<unique_ptr<ParsedExpression>> values;
	if (StringUtil::Lower(row.Name()) == "spvaluesbarerow") {
		values.push_back(Expr(t, row.GetChild(0)));
	} else {
		// Parens(List(Expression)): '(' List ')'
		for (auto &item : ListItems(row.GetChild(1))) {
			values.push_back(Expr(t, item.get()));
		}
	}
	return t.MakeResult<vector<unique_ptr<ParsedExpression>>>(std::move(values));
}

arena_ptr<TransformProcess> ValuesExpressionsProcess(PEGTransformer &t, ParseResult &pr) {
	return t.MakeProcess<FinalizeTransformProcess>(t, pr, FinalizeValuesExpressions);
}

//===----------------------------------------------------------------------===//
// Hooks on DuckDB's rules. The rule keeps DuckDB's recipe and transform: HookRule wraps the original transform
// process, runs PRE when the rule's transform starts (before its children) and POST on the result it returns. No
// DuckDB grammar text is copied, the rule keeps its collapsible / suppress_suggestions / expression depth
// properties, and the original transform stays on the transformer's heap stack (no recursive t.Transform).
//===----------------------------------------------------------------------===//
template <class T>
using hook_post_t = T (*)(PEGTransformer &t, ParseResult &pr, T result, idx_t state);
using hook_pre_t = idx_t (*)(PEGTransformer &t, ParseResult &pr);

idx_t NoPre(PEGTransformer &, ParseResult &) {
	return 0;
}

template <class T, hook_post_t<T> POST>
class HookProcess final : public TransformProcess {
public:
	HookProcess(PEGTransformer &t_p, ParseResult &pr_p, arena_ptr<TransformProcess> inner_p, idx_t state_p)
	    : t(t_p), pr(pr_p), inner(std::move(inner_p)), state(state_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		auto step = inner->Resume(std::move(child_result));
		auto child = step.GetChild();
		if (child) {
			return TransformStep::Child(*child);
		}
		auto result = step.TakeResult();
		auto value = TryGetTransformResult<T>(*result);
		if (!value) {
			throw InternalException("spark dialect: unexpected transform result of rule %s", pr.Name());
		}
		return TransformStep::Complete(t.MakeResult<T>(POST(t, pr, std::move(*value), state)));
	}

private:
	PEGTransformer &t;
	ParseResult &pr;
	arena_ptr<TransformProcess> inner;
	idx_t state;
};

template <class T, hook_post_t<T> POST, hook_pre_t PRE = NoPre>
void HookRule(ParsedGrammar &g, const char *name) {
	auto rule = g.GetRule(name);
	if (!rule || !rule->transform_process) {
		throw InternalException("spark dialect: cannot hook rule %s", name);
	}
	auto original = rule->transform_process;
	g.SetTransformProcess(
	    name,
	    [original](PEGTransformer &t, ParseResult &pr) -> arena_ptr<TransformProcess> {
		    auto state = PRE(t, pr);
		    return t.MakeProcess<HookProcess<T, POST>>(t, pr, original(t, pr), state);
	    },
	    rule->collapsible, rule->suppress_suggestions);
}

//! The offset with the opposite sign; its alias tells how it was written (SPARK_NEGATED_BOUND, SPARK_MINUS_BOUND)
static void NegateOffset(ExprPtr &offset) {
	if (offset->GetExpressionClass() == ExpressionClass::CONSTANT) {
		auto text = offset->ToString();
		offset = ConstantExpression::Number(StringUtil::StartsWith(text, "-") ? text.substr(1) : "-" + text);
	} else if (NamedCall(*offset, "negative", 1)) {
		offset = offset->Cast<FunctionExpression>().GetArguments()[0].GetExpression().Copy();
		offset->SetAlias(SPARK_MINUS_BOUND);
		return;
	} else {
		offset = SparkCall("negative", std::move(offset));
	}
	offset->SetAlias(SPARK_NEGATED_BOUND);
}

//! An interval offset written negative: INTERVAL '-1' DAY, -INTERVAL '1' DAY (the literal's text is the first constant
//! of its rewritten form)
static bool NegativeInterval(const ParsedExpression &offset) {
	if (auto minus = NamedCall(offset, "negative", 1)) {
		auto &inner = minus->GetArguments()[0].GetExpression();
		return NamedCall(inner, "interval_typed", 2) && !NegativeInterval(inner);
	}
	if (!NamedCall(offset, "interval_typed", 2)) {
		return false;
	}
	string text;
	std::function<void(const ParsedExpression &)> find = [&](const ParsedExpression &expr) {
		if (!text.empty()) {
			return;
		}
		if (expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
			text = expr.Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(expr, find);
	};
	find(offset);
	StringUtil::Trim(text);
	return StringUtil::StartsWith(text, "-");
}

//! The value of a frame offset that is a number (a literal, or integer arithmetic on literals)
static bool FrameOffsetValue(const ParsedExpression &offset, double &out) {
	if (offset.GetExpressionClass() == ExpressionClass::CONSTANT) {
		auto value = offset.Cast<ConstantExpression>().GetLiteral().ToValue();
		string error;
		if (value.IsNull() || !value.type().IsNumeric()) {
			return false;
		}
		auto number = value.DefaultTryCastAs(LogicalType::DOUBLE, &error);
		if (!number || number->IsNull()) {
			return false;
		}
		out = number->GetValue<double>();
		return true;
	}
	string text;
	int64_t folded;
	if (offset.GetExpressionClass() != ExpressionClass::FUNCTION || !SparkNameText(offset, text) ||
	    !FoldIntegerText(text, folded)) {
		return false;
	}
	out = double(folded);
	return true;
}

//! The two bounds of a frame, as DuckDB takes them. Spark's bounds are signed offsets (n PRECEDING is -n) compared only
//! when both are numbers: -1 PRECEDING is 1 FOLLOWING, and a frame such as 1 FOLLOWING AND CURRENT ROW or CURRENT ROW
//! AND 1 PRECEDING is empty. DuckDB refuses a negative offset and those frames.
static void NormalizeFrame(vector<WindowBoundaryExpression> &bounds) {
	bool known[2] = {false, false};
	double value[2] = {0, 0};
	for (idx_t i = 0; i < 2; i++) {
		auto &bound = bounds[i];
		bool preceding = bound.boundary == WindowBoundary::EXPR_PRECEDING_RANGE;
		if ((!preceding && bound.boundary != WindowBoundary::EXPR_FOLLOWING_RANGE) || !bound.expr) {
			continue;
		}
		known[i] = FrameOffsetValue(*bound.expr, value[i]);
		if (known[i] ? value[i] < 0 : NegativeInterval(*bound.expr)) {
			NegateOffset(bound.expr);
			bound.boundary = preceding ? WindowBoundary::EXPR_FOLLOWING_RANGE : WindowBoundary::EXPR_PRECEDING_RANGE;
		}
		if (preceding) {
			value[i] = -value[i]; // (the signed offset: a negative one written PRECEDING lies ahead)
		}
	}
	if (known[0] && known[1]) {
		// (fractions are compared once they have the ORDER BY key's type: range_frame_bounds)
		if (value[0] > value[1] && std::trunc(value[0]) == value[0] && std::trunc(value[1]) == value[1]) {
			throw BinderException("[DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON] Cannot resolve the "
			                      "window frame due to data type mismatch: The lower bound of a window frame must be "
			                      "less than or equal to the upper bound.");
		}
		if (value[0] == 0 && value[1] == 0) {
			bounds[0].boundary = WindowBoundary::EXPR_PRECEDING_RANGE;
			bounds[1].boundary = WindowBoundary::EXPR_FOLLOWING_RANGE;
		}
		return;
	}
	auto current_row = [](const WindowBoundaryExpression &bound) {
		return bound.boundary == WindowBoundary::CURRENT_ROW_RANGE || bound.boundary == WindowBoundary::INVALID;
	};
	for (idx_t i = 0; i < 2; i++) {
		// a bound past the current row on the wrong side: the current row as an offset of 0 on that side
		auto &bound = bounds[i];
		auto side = i == 0 ? WindowBoundary::EXPR_FOLLOWING_RANGE : WindowBoundary::EXPR_PRECEDING_RANGE;
		if (bound.boundary == side && bound.expr && current_row(bounds[1 - i])) {
			bounds[1 - i].boundary = side;
			bounds[1 - i].expr = DuckCall("*", bound.expr->Copy(), make_uniq<ConstantExpression>(Literal::Integer(0)));
			bounds[1 - i].expr->SetAlias(SPARK_CURRENT_ROW_BOUND);
		}
	}
}

vector<WindowBoundaryExpression> BetweenFramePost(PEGTransformer &, ParseResult &pr,
                                                  vector<WindowBoundaryExpression> bounds, idx_t) {
	if (bounds.size() == 2) {
		try {
			NormalizeFrame(bounds);
		} catch (BinderException &e) {
			throw BinderException(pr.GetLocation(), "%s", ErrorData(e).RawMessage());
		}
	}
	return bounds;
}

//! OVER w, OVER (w): the window w as it is, its frame included (DuckDB refuses to copy a window that has a frame)
class NamedWindowProcess final : public TransformProcess {
public:
	NamedWindowProcess(PEGTransformer &t_p, ParseResult &pr_p) : t(t_p), pr(pr_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue>) override {
		// Parens(Identifier) / Identifier
		auto &child = AsList(pr).GetChild(0);
		auto &name = (pr.Name() == "ParensIdentifier" ? Unwrap(AsList(child).GetChild(1)) : Unwrap(child))
		                 .Cast<IdentifierParseResult>()
		                 .identifier;
		unique_ptr<WindowExpression> window;
		try {
			window = t.GetWindowClause(name);
		} catch (ParserException &) {
			throw ParserException(pr.GetLocation(),
			                      "[_LEGACY_ERROR_TEMP_1004] Window specification %s is not defined in the WINDOW clause.",
			                      name.GetIdentifierName());
		}
		return TransformStep::Complete(t.MakeResult<unique_ptr<WindowExpression>>(std::move(window)));
	}

private:
	PEGTransformer &t;
	ParseResult &pr;
};

//! spark_strict: a written frame that is the one DuckDB gives a window without one is marked (StrictWindowFrame)
unique_ptr<WindowExpression> StrictWindowContentsPost(PEGTransformer &, ParseResult &pr,
                                                      unique_ptr<WindowExpression> window, idx_t) {
	if (HasOptional(AsList(pr).GetChild(2)) && window->WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING &&
	    window->WindowEnd() == WindowBoundary::CURRENT_ROW_RANGE) {
		window->SetAlias(SPARK_WRITTEN_FRAME);
	}
	return window;
}

//! spark_strict: ResolveWindowFrame's check of a ranking function's frame, which must be the function's own when the
//! query writes one (_LEGACY_ERROR_TEMP_1036), and lag / lead with DuckDB's default frame written out (1035, the other
//! frames: OffsetWindowFrame). Without ORDER BY the error is another one.
void StrictWindowFrame(WindowExpression &window) {
	bool written = window.GetAlias() == SPARK_WRITTEN_FRAME;
	if (written) {
		window.SetAlias(Identifier());
	}
	if (!window.GetQualifiedName().Schema().empty() || window.OrderBy().empty()) {
		return;
	}
	auto name = StringUtil::Lower(window.FunctionName().GetIdentifierName());
	if (written && (name == "lag" || name == "lead")) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1035] Cannot specify window frame for %s function.", name);
	}
	bool cumulative = name == "cume_dist";
	if (!cumulative && name != "row_number" && name != "rank" && name != "dense_rank" && name != "percent_rank" &&
	    name != "ntile") {
		return;
	}
	bool starts = window.WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING;
	if (starts && window.WindowEnd() == WindowBoundary::CURRENT_ROW_RANGE && (!written || cumulative)) {
		return;
	}
	if (starts && window.WindowEnd() == WindowBoundary::CURRENT_ROW_ROWS && !cumulative) {
		return;
	}
	throw BinderException("[_LEGACY_ERROR_TEMP_1036] Window Frame of the function %s must match the required frame "
	                      "%s BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW.",
	                      name, cumulative ? "RANGE" : "ROWS");
}

//! SingleFrameExtent <- FrameBound: Spark's ROWS / RANGE n FOLLOWING is BETWEEN n FOLLOWING AND CURRENT ROW, empty for
//! n > 0 (count 0, NULL values); DuckDB's TransformSingleFrameExtent rejects it. The end bound becomes `n * 0
//! FOLLOWING` (0, or a zero INTERVAL for an interval offset): empty for n > 0, the current row (or its peers) for
//! n = 0, and the frame re-parses from a view's text. Otherwise DuckDB's result: the bound and CURRENT ROW.
class SingleFrameExtentProcess final : public TransformProcess {
public:
	SingleFrameExtentProcess(PEGTransformer &t_p, ParseResult &pr_p) : t(t_p), pr(pr_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		if (!started) {
			started = true;
			auto &list = AsList(pr);
			if (list.GetChildren().size() != 1 || Unwrap(list.GetChild(0)).Name() != "FrameBound") {
				throw InternalException("spark dialect: unexpected SingleFrameExtent shape");
			}
			return TransformStep::Child(TransformInput(list.GetChild(0)));
		}
		auto bound = TryGetTransformResult<WindowBoundaryExpression>(*child_result);
		if (!bound) {
			throw InternalException("spark dialect: unexpected transform result of rule FrameBound");
		}
		WindowBoundaryExpression end;
		end.boundary = WindowBoundary::INVALID; // CURRENT ROW once TransformFrameClause knows the framing
		vector<WindowBoundaryExpression> result;
		result.push_back(std::move(*bound));
		result.push_back(std::move(end));
		NormalizeFrame(result);
		return TransformStep::Complete(t.MakeResult<vector<WindowBoundaryExpression>>(std::move(result)));
	}

private:
	PEGTransformer &t;
	ParseResult &pr;
	bool started = false;
};

//! The rule a FrameBound matched (FrameUnbounded, FrameCurrentRow or FrameExpression)
ParseResult *FrameBoundRule(ParseResult &pr) {
	ParseResult *node = &Unwrap(pr);
	for (int depth = 0; depth < 4; depth++) {
		auto name = node->Name();
		if (name == "FrameUnbounded" || name == "FrameCurrentRow" || name == "FrameExpression") {
			return node;
		}
		if (node->type != ParseResultType::LIST || node->Cast<ListParseResult>().GetChildren().size() != 1) {
			return nullptr;
		}
		node = &Unwrap(node->Cast<ListParseResult>().GetChild(0));
	}
	return nullptr;
}

//! FrameClause <- Framing FrameExtent WindowExcludeClause?: a lower bound UNBOUNDED FOLLOWING (ROWS UNBOUNDED
//! FOLLOWING is BETWEEN UNBOUNDED FOLLOWING AND CURRENT ROW) is Spark's analysis error
//! DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_INVALID_BOUND (DuckDB's transformer raises a Parser Error)
void CheckFrameLowerBound(ParseResult &pr) {
	auto &clause = AsList(pr);
	if (clause.GetChildren().size() < 2) {
		return;
	}
	auto &extent = Alt(clause.GetChild(1));
	ParseResult *lower = nullptr, *upper = nullptr;
	if (extent.Name() == "BetweenFrameExtent" && AsList(extent).GetChildren().size() == 4) {
		lower = FrameBoundRule(AsList(extent).GetChild(1));
		upper = FrameBoundRule(AsList(extent).GetChild(3));
	} else if (extent.Name() == "SingleFrameExtent" && AsList(extent).GetChildren().size() == 1) {
		lower = FrameBoundRule(AsList(extent).GetChild(0));
	}
	if (!lower || lower->Name() != "FrameUnbounded" || AsList(*lower).GetChildren().size() != 2 ||
	    StringUtil::Upper(Literal(AsList(*lower).GetChild(1))) != "FOLLOWING") {
		return;
	}
	string upper_text = "CURRENT ROW", upper_bound = "CURRENT ROW";
	if (upper && upper->Name() == "FrameUnbounded" && AsList(*upper).GetChildren().size() == 2) {
		upper_text = upper_bound = "UNBOUNDED " + StringUtil::Upper(Literal(AsList(*upper).GetChild(1)));
	} else if (upper && upper->Name() == "FrameExpression" && AsList(*upper).GetChildren().size() == 2) {
		vector<string> tokens;
		CollectTokens(AsList(*upper).GetChild(0), tokens, nullptr, true);
		upper_bound = StringUtil::Join(tokens, " ");
		upper_text = upper_bound + " " + StringUtil::Upper(Literal(AsList(*upper).GetChild(1)));
	}
	vector<string> framing;
	CollectTokens(clause.GetChild(0), framing);
	throw BinderException("[DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_INVALID_BOUND] Cannot resolve \"%s BETWEEN "
	                      "UNBOUNDED FOLLOWING AND %s\" due to data type mismatch: Window frame upper bound \"%s\" "
	                      "does not follow the lower bound \"UNBOUNDED FOLLOWING\".",
	                      framing.empty() ? string("ROWS") : StringUtil::Upper(framing[0]), upper_text, upper_bound);
}

//! FrameExpression <- Expression PrecedingOrFollowing: Spark's parser (AstBuilder.visitFrameBound) requires a
//! foldable offset, _LEGACY_ERROR_TEMP_0064 (DuckDB evaluates an offset per row)
WindowBoundaryExpression FrameExpressionPost(PEGTransformer &, ParseResult &pr, WindowBoundaryExpression result,
                                             idx_t) {
	if (result.expr && !IsFoldable(*result.expr)) {
		throw ParserException(pr.GetLocation(), "[_LEGACY_ERROR_TEMP_0064] Frame bound value must be a literal.");
	}
	return result;
}

//! ValuesClause: Spark names an inline table's columns col1, col2, ... (DuckDB: col0, col1, ...) wherever no column
//! list names them: VALUES ... AS t without one, rows without parentheses, a VALUES query. A table alias's column list
//! still renames them when the reference is bound.
unique_ptr<SelectStatement> ValuesClausePost(PEGTransformer &, ParseResult &, unique_ptr<SelectStatement> result,
                                             idx_t) {
	if (result && result->node && result->node->type == QueryNodeType::SELECT_NODE) {
		auto &from = result->node->Cast<SelectNode>().from_table;
		if (from && from->type == TableReferenceType::EXPRESSION_LIST) {
			auto &list = from->Cast<ExpressionListRef>();
			if (list.expected_names.empty() && !list.values.empty()) {
				for (idx_t i = 0; i < list.values[0].size(); i++) {
					list.expected_names.push_back(Identifier("col" + to_string(i + 1)));
				}
			}
		}
	}
	return result;
}

//! FrameClause: DuckDB's transform rejects a lower bound UNBOUNDED FOLLOWING once the bounds are transformed (after
//! Spark's own parser checks of the bounds); the error becomes Spark's analysis error (CheckFrameLowerBound)
class FrameClauseProcess final : public TransformProcess {
public:
	FrameClauseProcess(ParseResult &pr_p, arena_ptr<TransformProcess> inner_p) : pr(pr_p), inner(std::move(inner_p)) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		try {
			return inner->Resume(std::move(child_result));
		} catch (ParserException &e) {
			if (StringUtil::Contains(e.what(), "Frame start cannot be UNBOUNDED FOLLOWING")) {
				try {
					CheckFrameLowerBound(pr);
				} catch (BinderException &spark) {
					throw BinderException(pr.GetLocation(), "%s", ErrorData(spark).RawMessage());
				}
			}
			throw;
		}
	}

private:
	ParseResult &pr;
	arena_ptr<TransformProcess> inner;
};

//! A rule whose own transform DuckDB ends with a plain ParserException: the message is given Spark's class. The
//! exception is raised inside the rule's Resume (its finalize step), so it is caught here; children run as frames of
//! their own and are not affected. No cost when nothing is thrown.
class CatchProcess final : public TransformProcess {
public:
	explicit CatchProcess(arena_ptr<TransformProcess> inner_p) : inner(std::move(inner_p)) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		try {
			return inner->Resume(std::move(child_result));
		} catch (ParserException &e) {
			ErrorData error(e);
			auto &message = error.RawMessage();
			if (StringUtil::StartsWith(message, "[")) {
				throw;
			}
			static const string DUPLICATE_CTE = "Duplicate CTE name ";
			if (StringUtil::StartsWith(message, DUPLICATE_CTE)) {
				// Spark's AstBuilder.withCTE: the name quoted
				auto name = message.substr(DUPLICATE_CTE.size());
				if (name.size() >= 2 && name.front() == '"' && name.back() == '"') {
					name = name.substr(1, name.size() - 2);
				}
				throw ParserException(error.ExtraInfo(),
				                      "[_LEGACY_ERROR_TEMP_0038] CTE definition can't have duplicate names: '" + name +
				                          "'.");
			}
			// Spark's classes for the same statements: its parser's (ROLLUP, sample) and its analyzer's window frame
			// checks (SpecifiedWindowFrame.checkInputDataTypes)
			static const vector<pair<const char *, const char *>> CLASSES = {
			    {"CUBE or ROLLUP column list cannot be empty", "[PARSE_SYNTAX_ERROR] "},
			    {"SELECT clause without selection list", "[PARSE_SYNTAX_ERROR] "},
			    {"Frame start cannot be UNBOUNDED FOLLOWING",
			     "[DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_INVALID_BOUND] "},
			    {"Frame end cannot be UNBOUNDED PRECEDING", "[DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_INVALID_BOUND] "},
			    {"Frame starting from", "[DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_WRONG_COMPARISON] "},
			    {"Sample sample_size", "[_LEGACY_ERROR_TEMP_0064] "},
			    {"VALUES lists must all be the same length", "[INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH] "}};
			for (auto &entry : CLASSES) {
				if (StringUtil::StartsWith(message, entry.first)) {
					throw ParserException(error.ExtraInfo(), string(entry.second) + message);
				}
			}
			throw;
		}
	}

private:
	arena_ptr<TransformProcess> inner;
};

void CatchRule(ParsedGrammar &g, const char *name) {
	auto rule = g.GetRule(name);
	if (!rule || !rule->transform_process) {
		throw InternalException("spark dialect: cannot hook rule %s", name);
	}
	auto original = rule->transform_process;
	g.SetTransformProcess(
	    name,
	    [original](PEGTransformer &t, ParseResult &pr) -> arena_ptr<TransformProcess> {
		    return t.MakeProcess<CatchProcess>(original(t, pr));
	    },
	    rule->collapsible, rule->suppress_suggestions);
}

//! LIMIT n: limit_value checks while binding that n can be a count (see BindLimitValue); a parameter stays as it is
LimitPercentResult LimitExpressionPost(PEGTransformer &, ParseResult &, LimitPercentResult result, idx_t) {
	if (result.expression && result.expression->GetExpressionClass() != ExpressionClass::PARAMETER &&
	    !result.is_percent) {
		// (LIMIT n%: DuckDB's own syntax, unchecked) Spark's foldability of the count (CheckAnalysis reports an unfoldable LIMIT before its type): a second
		// argument false when the parsed count is not foldable in Spark (nvl, a scalar subquery, a lambda function)
		bool foldable = IsFoldable(*result.expression);
		result.expression =
		    foldable ? SparkCall("limit_value", std::move(result.expression))
		             : SparkCall("limit_value", std::move(result.expression), ConstantExpression::Boolean(false));
	}
	return result;
}

//! spark_strict: OFFSET n is checked like LIMIT n (CheckAnalysis.checkLimitLikeClause: foldable, INT, not negative,
//! not NULL)
LimitPercentResult OffsetValuePost(PEGTransformer &t, ParseResult &pr, LimitPercentResult result, idx_t state) {
	return LimitExpressionPost(t, pr, std::move(result), state);
}

//! Spark names a plain column reference in a select list as written (SELECT A FROM t(a) is column `A`, t.A and
//! st.XY are `A` and `XY`); DuckDB uses the catalog's spelling. The written name becomes the item's alias (it refers
//! to the same column, so name resolution in GROUP BY / ORDER BY / HAVING is unchanged).
bool HasSubquery(ParsedExpression &expr);

//! With GROUPING SETS, ROLLUP or CUBE Spark names a select-list column that is a grouping column as the grouping
//! column is written in GROUP BY (its Expand output: SELECT A ... GROUP BY ROLLUP (a) is column `a`)
bool KeepWrittenColumnNames(SelectNode &node, bool grouping_sets) {
	bool added = false;
	// a reference to another item's alias (Spark's lateral column alias: SELECT a + 1 AS total, total) must not get
	// an alias of its own name: DuckDB would resolve it to itself
	unordered_set<string> aliases;
	for (auto &item : node.select_list) {
		if (!item->GetAlias().empty()) {
			aliases.insert(StringUtil::Lower(item->GetAlias().GetIdentifierName()));
		}
	}
	// a colliding alias the parser generated (a literal 'a' is named a) is no lateral alias the user can reference:
	// told only on a collision (the name builder runs for those items alone)
	auto user_alias = [&](const string &lower) {
		for (auto &item : node.select_list) {
			if (!StringUtil::CIEquals(item->GetAlias().GetIdentifierName(), lower)) {
				continue;
			}
			if (item->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
				// a AS X is the user's; a column's own name as its alias is not
				if (item->GetAlias() != item->Cast<ColumnRefExpression>().GetColumnName()) {
					return true;
				}
				continue;
			}
			string generated;
			if (!(SparkNameText(*item, generated) && generated == item->GetAlias().GetIdentifierName())) {
				return true;
			}
		}
		return false;
	};
	for (auto &item : node.select_list) {
		if (item->GetExpressionClass() != ExpressionClass::COLUMN_REF || !item->GetAlias().empty()) {
			continue;
		}
		auto &ref = item->Cast<ColumnRefExpression>();
		auto name = ref.GetColumnName().GetIdentifierName();
		if (!ref.IsQualified() && aliases.count(StringUtil::Lower(name)) && user_alias(StringUtil::Lower(name))) {
			continue;
		}
		// DuckDB binds these unqualified names as functions when no column has the name (Binder::GetSQLValueFunction);
		// an alias of the same name would make them refer to themselves
		static const unordered_set<string> VALUE_FUNCTIONS = {
		    "current_catalog", "current_date", "current_schema", "current_role",   "current_time", "current_timestamp",
		    "current_user",    "localtime",    "localtimestamp", "session_user", "user"};
		if (!ref.IsQualified() && VALUE_FUNCTIONS.count(StringUtil::Lower(name))) {
			continue;
		}
		if (grouping_sets) {
			for (auto &group : node.groups.group_expressions) {
				if (group->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
				    StringUtil::CIEquals(group->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName(), name)) {
					name = group->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
					break;
				}
			}
		}
		if (!name.empty()) {
			item->SetAlias(Identifier(name));
			added = true;
		}
	}
	return added;
}

//! The GROUP BY clause of a SimpleSelect has GROUPING SETS, ROLLUP or CUBE (also from WITH ROLLUP / WITH CUBE)
bool HasGroupingSetsSyntax(ParseResult &simple_select) {
	std::function<bool(ParseResult &, idx_t)> find = [&](ParseResult &pr, idx_t depth) -> bool {
		auto &name = pr.Name();
		if (name == "CubeOrRollupClause" || name == "GroupingSetsClause") {
			return true;
		}
		if (depth > 12 || name == "GroupByBaseExpression" || name == "Expression") {
			return false;
		}
		switch (pr.type) {
		case ParseResultType::CHOICE:
			return find(pr.Cast<ChoiceParseResult>().GetResult(), depth + 1);
		case ParseResultType::OPTIONAL:
			return HasOptional(pr) && find(OptionalValue(pr), depth + 1);
		case ParseResultType::LIST:
			for (auto &child : pr.Cast<ListParseResult>().GetChildren()) {
				if (find(child.get(), depth + 1)) {
					return true;
				}
			}
			return false;
		case ParseResultType::REPEAT:
			for (auto &child : pr.Cast<RepeatParseResult>().GetChildren()) {
				if (find(child.get(), depth + 1)) {
					return true;
				}
			}
			return false;
		default:
			return false;
		}
	};
	auto &unwrapped = Unwrap(simple_select);
	if (unwrapped.type != ParseResultType::LIST) {
		return false;
	}
	for (auto &child : unwrapped.Cast<ListParseResult>().GetChildren()) {
		if (child.get().Name() == "GroupByClause") {
			return find(child.get(), 0);
		}
	}
	return false;
}

void StripWrittenColumnNames(QueryNode &node);

//! the FROM subqueries of `ref` that can refer to the query around them (the right side of a join: DuckDB binds a
//! LATERAL subquery, written or implied, there)
void StripLateralSubqueries(TableRef &ref, bool right_of_join) {
	if (ref.type == TableReferenceType::SUBQUERY && right_of_join) {
		auto &subquery = ref.Cast<SubqueryRef>();
		if (subquery.subquery && subquery.subquery->node) {
			StripWrittenColumnNames(*subquery.subquery->node);
		}
	} else if (ref.type == TableReferenceType::JOIN) {
		auto &join = ref.Cast<JoinRef>();
		if (join.left) {
			StripLateralSubqueries(*join.left, false);
		}
		if (join.right) {
			StripLateralSubqueries(*join.right, true);
		}
	}
}

//! Undo KeepWrittenColumnNames in a query whose column names are not visible (an expression subquery, a LATERAL
//! subquery). There the alias would get in the way of outer and lambda references: DuckDB's binder resolves a name it
//! does not find in the subquery's FROM against the subquery's own select-list aliases before the outer scope, and
//! raises "cannot be referenced before it is defined" for `WHERE b IN (SELECT b FROM u)` with b from the outer query.
void StripWrittenColumnNames(QueryNode &node) {
	for (auto &entry : node.cte_map.map) {
		if (entry.second && entry.second->query_node) {
			StripWrittenColumnNames(*entry.second->query_node);
		}
	}
	if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		for (auto &child : node.Cast<SetOperationNode>().children) {
			if (child) {
				StripWrittenColumnNames(*child);
			}
		}
		return;
	}
	if (node.type != QueryNodeType::SELECT_NODE) {
		return;
	}
	auto &select = node.Cast<SelectNode>();
	for (auto &item : select.select_list) {
		if (item->GetExpressionClass() == ExpressionClass::COLUMN_REF && !item->GetAlias().empty() &&
		    item->GetAlias().GetIdentifierName() ==
		        item->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName()) {
			item->SetAlias(Identifier());
		}
	}
	if (select.from_table) {
		std::function<void(TableRef &)> strip_from = [&](TableRef &ref) {
			if (ref.type == TableReferenceType::SUBQUERY) {
				auto &subquery = ref.Cast<SubqueryRef>();
				if (subquery.subquery && subquery.subquery->node) {
					StripWrittenColumnNames(*subquery.subquery->node);
				}
			} else if (ref.type == TableReferenceType::JOIN) {
				auto &join = ref.Cast<JoinRef>();
				if (join.left) {
					strip_from(*join.left);
				}
				if (join.right) {
					strip_from(*join.right);
				}
			}
		};
		strip_from(*select.from_table);
	}
}

//! StripWrittenColumnNames for every expression subquery in `expr`
void StripSubqueryColumnNames(ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		auto &subquery = expr.Cast<SubqueryExpression>();
		if (subquery.Subquery() && subquery.Subquery()->node) {
			StripWrittenColumnNames(*subquery.Subquery()->node);
		}
	}
	ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { StripSubqueryColumnNames(child); });
}

bool HasSubquery(ParsedExpression &expr) {
	bool found = expr.GetExpressionClass() == ExpressionClass::SUBQUERY;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { found = found || HasSubquery(child); });
	return found;
}

//! The expression subqueries in a select block's own expressions (select list, WHERE, HAVING, QUALIFY, GROUP BY, join
//! conditions, ...) and its LATERAL subqueries: their column names are not visible (StripWrittenColumnNames)
void StripNestedWrittenColumnNames(SelectNode &node) {
	ParsedExpressionIterator::EnumerateQueryNodeChildren(node, [&](unique_ptr<ParsedExpression> &child) {
		if (child) {
			StripSubqueryColumnNames(*child);
		}
	});
	if (node.from_table) {
		StripLateralSubqueries(*node.from_table, false);
	}
}

//! StripWrittenColumnNames for the query of a SELECT, INSERT ... SELECT, CREATE TABLE / VIEW AS or EXPLAIN
bool StripStatementWrittenNames(SQLStatement &statement) {
	switch (statement.type) {
	case StatementType::SELECT_STATEMENT: {
		auto &select = statement.Cast<SelectStatement>();
		if (select.node) {
			StripWrittenColumnNames(*select.node);
			return true;
		}
		return false;
	}
	case StatementType::INSERT_STATEMENT: {
		auto &insert = statement.Cast<InsertStatement>();
		if (insert.node && insert.node->select_statement) {
			return StripStatementWrittenNames(*insert.node->select_statement);
		}
		return false;
	}
	case StatementType::CREATE_STATEMENT: {
		auto &info = *statement.Cast<CreateStatement>().info;
		if (info.type == CatalogType::TABLE_ENTRY && info.Cast<CreateTableInfo>().query) {
			return StripStatementWrittenNames(*info.Cast<CreateTableInfo>().query);
		}
		if (info.type == CatalogType::VIEW_ENTRY && info.Cast<CreateViewInfo>().query) {
			return StripStatementWrittenNames(*info.Cast<CreateViewInfo>().query);
		}
		return false;
	}
	case StatementType::EXPLAIN_STATEMENT: {
		auto &explain = statement.Cast<ExplainStatement>();
		return explain.stmt && StripStatementWrittenNames(*explain.stmt);
	}
	case StatementType::PREPARE_STATEMENT: {
		auto &prepare = statement.Cast<PrepareStatement>();
		return prepare.statement && StripStatementWrittenNames(*prepare.statement);
	}
	default:
		return false;
	}
}

//! A select-list column that exists nowhere (SELECT nosuch FROM t) has its written name as alias, and DuckDB's binder
//! then reads the name as that alias, referenced before it is defined. The statement is bound again without the
//! written names, so the error is DuckDB's "Referenced column ... not found" (Spark: UNRESOLVED_COLUMN).
class SparkWrittenNamesState final : public ClientContextState {
public:
	//! One entry per top-level statement parsed and not yet run (parsing precedes QueryBegin; an eager parse of
	//! several statements precedes the first one's end): whether the transformer added written-name aliases to it.
	//! A query's end retires the oldest, so a statement without aliases cannot retire a later one's entry, and a
	//! connection that no longer runs such statements is not asked to bind a copy of its statements.
	mutex lock;
	std::deque<bool> pending;
	idx_t with_aliases = 0;
	//! The statement being parsed has written-name aliases (a transform that throws can leave a stale true: one
	//! unneeded rebind request)
	bool current_aliased = false;

	void NoteAliases() {
		lock_guard<mutex> guard(lock);
		current_aliased = true;
	}
	//! A Statement rule was transformed; nothing is kept between its start and end
	void StatementParsed() {
		lock_guard<mutex> guard(lock);
		if (pending.size() >= 4096) {
			// statements parsed but never run (extract_statements only): forget the oldest
			with_aliases -= pending.front() ? 1 : 0;
			pending.pop_front();
		}
		pending.push_back(current_aliased);
		with_aliases += current_aliased ? 1 : 0;
		current_aliased = false;
	}
	//! The rules that hold a nested Statement (CTAS query, CTE body, PREPARE) fold its entry into the statement's
	void NestedStatementParsed() {
		lock_guard<mutex> guard(lock);
		if (pending.empty()) {
			return;
		}
		current_aliased = current_aliased || pending.back();
		with_aliases -= pending.back() ? 1 : 0;
		pending.pop_back();
	}
	void QueryEnd() override {
		lock_guard<mutex> guard(lock);
		if (pending.empty()) {
			return;
		}
		with_aliases -= pending.front() ? 1 : 0;
		pending.pop_front();
	}
	bool CanRequestRebind() override {
		lock_guard<mutex> guard(lock);
		return with_aliases > 0;
	}
	RebindQueryInfo OnPlanningError(ClientContext &, SQLStatement &statement, ErrorData &error) override {
		// DuckDB asks every state once any state can rebind (SparkErrorClassState after a spark_strict statement, also in
		// DuckDB's own dialect later): act only for a statement whose parse added written-name aliases
		if (!CanRequestRebind()) {
			return RebindQueryInfo::DO_NOT_REBIND;
		}
		if (error.Type() != ExceptionType::BINDER ||
		    error.RawMessage().find("cannot be referenced before it is defined") == string::npos) {
			return RebindQueryInfo::DO_NOT_REBIND;
		}
		return StripStatementWrittenNames(statement) ? RebindQueryInfo::ATTEMPT_TO_REBIND
		                                             : RebindQueryInfo::DO_NOT_REBIND;
	}
};

//! The text of a `${...}` string literal (spark_substitute('...')) when `expr` is one
bool IsSubstituteLiteral(const ParsedExpression &expr, string &text) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &func = expr.Cast<FunctionExpression>();
	if (func.FunctionName().GetIdentifierName() != "spark_substitute" || func.GetArguments().size() != 1) {
		return false;
	}
	auto &argument = func.GetArguments()[0].GetExpression();
	if (argument.GetExpressionClass() != ExpressionClass::CONSTANT) {
		return false;
	}
	text = argument.Cast<ConstantExpression>().GetLiteral().text;
	return true;
}

//! The literal with its ${...} references replaced by the session's current values, when the context is known
ExprPtr SubstitutedLiteral(ClientContext &context, const string &text) {
	return ConstantExpression::String(SparkSubstituteVariables(context, text));
}

//! Replace the ${...} literals in `expr` (and its subqueries) by their current values: Spark substitutes when it
//! parses, so a view keeps the text of its creation
void FreezeSubstitutions(ClientContext &context, unique_ptr<ParsedExpression> &expr) {
	string text;
	if (IsSubstituteLiteral(*expr, text)) {
		auto alias = expr->GetAlias();
		expr = SubstitutedLiteral(context, text);
		expr->SetAlias(alias);
		return;
	}
	if (expr->GetExpressionClass() == ExpressionClass::SUBQUERY) {
		auto &subquery = expr->Cast<SubqueryExpression>();
		if (subquery.Subquery() && subquery.Subquery()->node) {
			ParsedExpressionIterator::EnumerateQueryNodeChildren(
			    *subquery.Subquery()->node, [&](unique_ptr<ParsedExpression> &child) {
				    if (child) {
					    FreezeSubstitutions(context, child);
				    }
			    });
		}
	}
	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](unique_ptr<ParsedExpression> &child) { FreezeSubstitutions(context, child); });
}

//! Whether a ${...} literal occurs in `expr` (outside subqueries, which name their own columns)
bool ContainsSubstituteLiteral(const ParsedExpression &expr) {
	string text;
	if (IsSubstituteLiteral(expr, text)) {
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		found = found || ContainsSubstituteLiteral(child);
	});
	return found;
}

//! The default name of a select item with ${...} literals inside: Spark substitutes in the SQL text, so the name
//! shows the substituted text
string SubstitutedItemName(ClientContext &context, const ParsedExpression &item) {
	auto copy = item.Copy();
	FreezeSubstitutions(context, copy);
	string text;
	if (SparkNameText(*copy, text) && !text.empty()) {
		return text;
	}
	return copy->ToString();
}

//! The set operators of a chain (`a UNION b INTERSECT c`), in written order, without those inside its operands
void CollectSetOperators(ParseResult &pr, vector<ParseResult *> &out) {
	auto &name = pr.Name();
	if (name == "SelectAtom") {
		return;
	}
	if (name == "SetopClause" || name == "SetIntersectClause") {
		out.push_back(&pr);
		return;
	}
	switch (pr.type) {
	case ParseResultType::CHOICE:
		CollectSetOperators(pr.Cast<ChoiceParseResult>().GetResult(), out);
		break;
	case ParseResultType::OPTIONAL:
		if (pr.Cast<OptionalParseResult>().HasResult()) {
			CollectSetOperators(OptionalValue(pr), out);
		}
		break;
	case ParseResultType::LIST:
		for (auto &child : pr.Cast<ListParseResult>().GetChildren()) {
			CollectSetOperators(child.get(), out);
		}
		break;
	case ParseResultType::REPEAT:
		for (auto &child : pr.Cast<RepeatParseResult>().GetChildren()) {
			CollectSetOperators(child.get(), out);
		}
		break;
	default:
		break;
	}
}

//! SelectSetOpChain under spark.sql.legacy.setopsPrecedence.enabled = true: Spark gives all set operators the same
//! precedence, left to right (`a UNION b INTERSECT c` is `(a UNION b) INTERSECT c`); DuckDB's chain, like Spark's
//! default, binds INTERSECT first. The chain DuckDB built is taken apart into its operands (in written order) and
//! joined again from the left. Parenthesized operands are operands of the chain and stay as they are.
unique_ptr<SelectStatement> SetOpChainPost(PEGTransformer &t, ParseResult &pr, unique_ptr<SelectStatement> select,
                                           idx_t) {
	if (!t.options.context || !select || !select->node) {
		return select;
	}
	vector<ParseResult *> operators;
	CollectSetOperators(pr, operators);
	idx_t intersects = 0;
	for (auto op : operators) {
		intersects += op->Name() == "SetIntersectClause" ? 1 : 0;
	}
	if (intersects == 0 || intersects == operators.size() ||
	    !SparkConfBool(*t.options.context, "spark.sql.legacy.setopsPrecedence.enabled")) {
		return select;
	}
	// TransformSelectSetOpChain: the UNION / EXCEPT tails join the INTERSECT chains from the left, a UNION of the same
	// kind as the node built so far adds a child to it; TransformIntersectChain: binary, from the left
	struct Op {
		SetOperationType type;
		bool all;
	};
	auto take_apart = [](unique_ptr<QueryNode> node, idx_t count, bool intersect_chain, vector<unique_ptr<QueryNode>> &parts,
	                     vector<Op> &ops) {
		// fills parts / ops back to front
		for (idx_t i = 0; i < count; i++) {
			if (node->type != QueryNodeType::SET_OPERATION_NODE) {
				throw InternalException("spark dialect: unexpected set operation chain");
			}
			auto &setop = node->Cast<SetOperationNode>();
			ops.push_back(Op {setop.setop_type, setop.setop_all});
			if (!intersect_chain && setop.children.size() > 2) {
				parts.push_back(std::move(setop.children.back()));
				setop.children.pop_back();
				continue;
			}
			if (setop.children.size() != 2) {
				throw InternalException("spark dialect: unexpected set operation chain");
			}
			parts.push_back(std::move(setop.children[1]));
			auto left = std::move(setop.children[0]);
			node = std::move(left);
		}
		parts.push_back(std::move(node));
	};
	// the INTERSECT chains, back to front, and the operators between them
	vector<idx_t> chain_sizes(1, 1);
	for (auto op : operators) {
		if (op->Name() == "SetIntersectClause") {
			chain_sizes.back()++;
		} else {
			chain_sizes.push_back(1);
		}
	}
	vector<unique_ptr<QueryNode>> chains;
	vector<Op> outer_ops;
	take_apart(std::move(select->node), chain_sizes.size() - 1, false, chains, outer_ops);
	// operands and operators in written order
	vector<unique_ptr<QueryNode>> operands;
	vector<Op> ops;
	for (idx_t c = 0; c < chains.size(); c++) {
		auto chain_index = chain_sizes.size() - 1 - c;
		vector<unique_ptr<QueryNode>> atoms;
		vector<Op> intersect_ops;
		take_apart(std::move(chains[c]), chain_sizes[chain_index] - 1, true, atoms, intersect_ops);
		// atoms / intersect_ops are back to front; operands / ops are collected back to front too
		for (idx_t a = 0; a < atoms.size(); a++) {
			operands.push_back(std::move(atoms[a]));
			if (a < intersect_ops.size()) {
				ops.push_back(intersect_ops[a]);
			}
		}
		if (c < outer_ops.size()) {
			ops.push_back(outer_ops[c]);
		}
	}
	std::reverse(operands.begin(), operands.end());
	std::reverse(ops.begin(), ops.end());
	if (operands.size() != ops.size() + 1) {
		throw InternalException("spark dialect: unexpected set operation chain");
	}
	auto node = std::move(operands[0]);
	for (idx_t i = 0; i < ops.size(); i++) {
		auto setop = make_uniq<SetOperationNode>();
		setop->setop_type = ops[i].type;
		setop->setop_all = ops[i].all;
		setop->children.push_back(std::move(node));
		setop->children.push_back(std::move(operands[i + 1]));
		node = std::move(setop);
	}
	select->node = std::move(node);
	return select;
}

//! The names a FROM item is visible under (aliases, else table names), lower case
void CollectRelationNames(TableRef &ref, unordered_set<string> &names) {
	if (ref.type == TableReferenceType::JOIN) {
		auto &join = ref.Cast<JoinRef>();
		CollectRelationNames(*join.left, names);
		CollectRelationNames(*join.right, names);
		return;
	}
	if (!ref.alias.empty()) {
		names.insert(StringUtil::Lower(ref.alias.GetIdentifierName()));
	} else if (ref.type == TableReferenceType::BASE_TABLE) {
		names.insert(StringUtil::Lower(ref.Cast<BaseTableRef>().GetQualifiedName().Name().GetIdentifierName()));
	}
}

//! A qualified column of the join conditions inside `ref` whose qualifier is one of `outer` and none of `own`
const ColumnRefExpression *FindOuterReference(TableRef &ref, const unordered_set<string> &outer,
                                              const unordered_set<string> &own) {
	if (ref.type != TableReferenceType::JOIN) {
		return nullptr;
	}
	auto &join = ref.Cast<JoinRef>();
	const ColumnRefExpression *found = nullptr;
	std::function<void(const ParsedExpression &)> visit = [&](const ParsedExpression &expr) {
		if (found) {
			return;
		}
		if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &column = expr.Cast<ColumnRefExpression>();
			auto &parts = column.ColumnNames();
			if (parts.size() >= 2) {
				auto qualifier = StringUtil::Lower(parts[parts.size() - 2].GetIdentifierName());
				if (outer.count(qualifier) && !own.count(qualifier)) {
					found = &column;
				}
			}
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(expr, visit);
	};
	if (join.condition) {
		visit(*join.condition);
	}
	if (!found) {
		found = FindOuterReference(*join.left, outer, own);
	}
	if (!found) {
		found = FindOuterReference(*join.right, outer, own);
	}
	return found;
}

//! The items of a FROM list (not those nested in them): TableRef, or InnerTableRef for an item without joins (the
//! transformer collapses its TableRef)
void CollectFromItems(ParseResult &pr, vector<ParseResult *> &out) {
	if (pr.Name() == "TableRef" || pr.Name() == "InnerTableRef") {
		out.push_back(&pr);
		return;
	}
	switch (pr.type) {
	case ParseResultType::CHOICE:
		CollectFromItems(pr.Cast<ChoiceParseResult>().GetResult(), out);
		break;
	case ParseResultType::OPTIONAL:
		if (pr.Cast<OptionalParseResult>().HasResult()) {
			CollectFromItems(OptionalValue(pr), out);
		}
		break;
	case ParseResultType::LIST:
		for (auto &child : pr.Cast<ListParseResult>().GetChildren()) {
			CollectFromItems(child.get(), out);
		}
		break;
	case ParseResultType::REPEAT:
		for (auto &child : pr.Cast<RepeatParseResult>().GetChildren()) {
			CollectFromItems(child.get(), out);
		}
		break;
	default:
		break;
	}
}

//! The joins written directly after the first relation of a FROM item (`b JOIN c ON ... LEFT JOIN d ...`), not those
//! inside parentheses or nested in a join's right side; -1 when one of them is a PIVOT / UNPIVOT
int64_t CountItemJoins(ParseResult &pr) {
	auto &name = pr.Name();
	if (name == "JoinOrPivot") {
		vector<string> tokens;
		CollectTokens(pr, tokens);
		if (!tokens.empty() && (StringUtil::CIEquals(tokens[0], "PIVOT") || StringUtil::CIEquals(tokens[0], "UNPIVOT"))) {
			return -1;
		}
		return 1;
	}
	if (name == "InnerTableRef") {
		return 0;
	}
	int64_t count = 0;
	auto add = [&](ParseResult &child) {
		auto n = CountItemJoins(child);
		count = (n < 0 || count < 0) ? -1 : count + n;
	};
	switch (pr.type) {
	case ParseResultType::CHOICE:
		add(pr.Cast<ChoiceParseResult>().GetResult());
		break;
	case ParseResultType::OPTIONAL:
		if (pr.Cast<OptionalParseResult>().HasResult()) {
			add(OptionalValue(pr));
		}
		break;
	case ParseResultType::LIST:
		for (auto &child : pr.Cast<ListParseResult>().GetChildren()) {
			add(child.get());
		}
		break;
	case ParseResultType::REPEAT:
		for (auto &child : pr.Cast<RepeatParseResult>().GetChildren()) {
			add(child.get());
		}
		break;
	default:
		break;
	}
	return count;
}

//! FromClause: how a comma and JOIN combine (spark.sql.ansi.relationPrecedence, effective with ANSI mode only).
//! DuckDB builds `FROM a, b JOIN c ON ...` as `a, (b JOIN c)` and lets the condition reach `a` laterally.
//! - Spark's default joins from the left, the comma included: `(a, b) JOIN c`. The tree is rebuilt that way (the
//!   joins written after an item's first relation are moved onto everything before it), so USING / NATURAL columns
//!   and outer joins see the relations before the comma like in Spark.
//! - With the setting on, JOIN binds first, DuckDB's tree; a condition that names an earlier FROM item is Spark's
//!   UNRESOLVED_COLUMN. (An unqualified column of an earlier item is still found laterally; Spark accepts no such
//!   query, so a query Spark accepts gets Spark's result.)
//! A LATERAL (SELECT *) without FROM, its star marked by the tokenizer (SPARK_LATERAL_STAR.*)
bool IsMarkedLateralStar(const TableRef &item) {
	if (item.type != TableReferenceType::SUBQUERY) {
		return false;
	}
	auto &subquery = item.Cast<SubqueryRef>();
	if (!subquery.subquery || !subquery.subquery->node || subquery.subquery->node->type != QueryNodeType::SELECT_NODE) {
		return false;
	}
	auto &select = subquery.subquery->node->Cast<SelectNode>();
	return select.select_list.size() == 1 && select.select_list[0]->GetExpressionClass() == ExpressionClass::STAR &&
	       StringUtil::CIEquals(select.select_list[0]->Cast<StarExpression>().RelationName().GetIdentifierName(),
	                            SPARK_LATERAL_STAR);
}

//! LATERAL (SELECT *) without FROM: Spark's star over its one-row, column-less relation has no columns, so the item
//! adds no column and one row per row: it is dropped from the list of FROM items (DuckDB has no zero-column SELECT)
void DropLateralStars(unique_ptr<TableRef> &ref) {
	auto *current = &ref;
	while ((*current)->type == TableReferenceType::JOIN && (*current)->Cast<JoinRef>().is_implicit &&
	       (*current)->Cast<JoinRef>().ref_type == JoinRefType::CROSS) {
		auto &join = (*current)->Cast<JoinRef>();
		if (join.right && IsMarkedLateralStar(*join.right)) {
			auto left = std::move(join.left);
			*current = std::move(left);
			continue;
		}
		current = &join.left;
	}
}

//! TableSubquery <- TableAliasColon? Lateral? SubqueryReference TableAlias? SampleClause?: DuckDB's transformer drops
//! LATERAL (it binds every FROM subquery laterally); Spark resolves a FROM subquery against the relations before it only
//! when LATERAL is written. The keyword is kept as a mark on the reference (SparkIsWrittenLateral).
unique_ptr<TableRef> TableSubqueryPost(PEGTransformer &, ParseResult &pr, unique_ptr<TableRef> ref, idx_t) {
	auto &list = AsList(pr);
	if (ref && list.GetChildren().size() > 1 && HasOptional(list.GetChild(1))) {
		SparkMarkWrittenLateral(*ref);
	}
	return ref;
}

//! TableFunctionLateralOpt <- Lateral? QualifiedTableFunction ...: the same mark for LATERAL explode(...)
unique_ptr<TableRef> TableFunctionLateralPost(PEGTransformer &, ParseResult &pr, unique_ptr<TableRef> ref, idx_t) {
	auto &list = AsList(pr);
	if (ref && !list.GetChildren().empty() && HasOptional(list.GetChild(0))) {
		SparkMarkWrittenLateral(*ref);
	}
	return ref;
}

unique_ptr<TableRef> FromClausePost(PEGTransformer &t, ParseResult &pr, unique_ptr<TableRef> ref, idx_t) {
	if (ref && ref->type == TableReferenceType::JOIN) {
		DropLateralStars(ref);
	}
	if (!t.options.context || !ref || ref->type != TableReferenceType::JOIN) {
		return ref;
	}
	// TransformFromClause: the items of the list joined from the left by implicit cross products
	vector<unique_ptr<TableRef> *> items;
	unique_ptr<TableRef> *current = &ref;
	while ((*current)->type == TableReferenceType::JOIN && (*current)->Cast<JoinRef>().is_implicit &&
	       (*current)->Cast<JoinRef>().ref_type == JoinRefType::CROSS) {
		items.push_back(&(*current)->Cast<JoinRef>().right);
		current = &(*current)->Cast<JoinRef>().left;
	}
	items.push_back(current);
	std::reverse(items.begin(), items.end());
	if (items.size() < 2) {
		return ref;
	}
	bool any_join = false;
	for (idx_t i = 1; i < items.size(); i++) {
		any_join = any_join || (*items[i])->type == TableReferenceType::JOIN;
	}
	if (!any_join) {
		return ref;
	}
	auto &context = *t.options.context;
	if (SparkAnsiEnabled(context) && SparkConfBool(context, "spark.sql.ansi.relationPrecedence")) {
		unordered_set<string> outer;
		CollectRelationNames(**items[0], outer);
		for (idx_t i = 1; i < items.size(); i++) {
			unordered_set<string> own;
			CollectRelationNames(**items[i], own);
			if (auto column = FindOuterReference(**items[i], outer, own)) {
				string name;
				for (auto &part : column->ColumnNames()) {
					name += (name.empty() ? "`" : ".`") + part.GetIdentifierName() + "`";
				}
				throw BinderException("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column or function parameter with name %s "
				                      "cannot be resolved.",
				                      name);
			}
			outer.insert(own.begin(), own.end());
		}
		return ref;
	}
	// Spark's default: rebuild from the left
	vector<ParseResult *> written;
	CollectFromItems(pr, written);
	if (written.size() != items.size()) {
		return ref;
	}
	vector<int64_t> joins;
	for (idx_t i = 0; i < written.size(); i++) {
		joins.push_back(CountItemJoins(*written[i]));
		if (joins.back() < 0) {
			return ref;
		}
	}
	// each item's spine of written joins, checked before anything is moved
	for (idx_t i = 1; i < items.size(); i++) {
		TableRef *node = items[i]->get();
		for (int64_t j = 0; j < joins[i]; j++) {
			if (node->type != TableReferenceType::JOIN || node->Cast<JoinRef>().is_implicit) {
				return ref;
			}
			node = node->Cast<JoinRef>().left.get();
		}
	}
	vector<unique_ptr<TableRef>> owned;
	for (auto item : items) {
		owned.push_back(std::move(*item));
	}
	auto accumulated = std::move(owned[0]);
	for (idx_t i = 1; i < owned.size(); i++) {
		// the joins of the item, innermost (first written) first
		vector<unique_ptr<TableRef>> spine;
		auto node = std::move(owned[i]);
		for (int64_t j = 0; j < joins[i]; j++) {
			auto left = std::move(node->Cast<JoinRef>().left);
			spine.push_back(std::move(node));
			node = std::move(left);
		}
		auto cross = make_uniq<JoinRef>(JoinRefType::CROSS);
		cross->is_implicit = true;
		cross->left = std::move(accumulated);
		cross->right = std::move(node);
		accumulated = std::move(cross);
		for (idx_t j = spine.size(); j > 0; j--) {
			auto join = std::move(spine[j - 1]);
			join->Cast<JoinRef>().left = std::move(accumulated);
			accumulated = std::move(join);
		}
	}
	return accumulated;
}

//! The base table an output column of a query reads directly (a column reference, possibly renamed, through CTEs
//! and single-table SELECTs; Spark keeps the column's comment through these): appends (table, column) or (table, "*")
//! for a star. False: the source is computed or not a single table.
bool DescribeLineage(const QueryNode &node, const CommonTableExpressionMap *outer, vector<pair<string, string>> &out,
                     vector<pair<string, string>> &star_tables, string *wanted_column, string &table_out,
                     string &column_out, int depth = 0) {
	if (depth > 16 || node.type != QueryNodeType::SELECT_NODE) {
		return false;
	}
	auto &select = node.Cast<SelectNode>();
	if (!select.from_table || select.from_table->type != TableReferenceType::BASE_TABLE) {
		return false;
	}
	auto &base = select.from_table->Cast<BaseTableRef>();
	auto table_name = base.GetQualifiedName().Name().GetIdentifierName();
	const CommonTableExpressionMap *ctes = node.cte_map.map.empty() ? outer : &node.cte_map;
	optional_ptr<const QueryNode> cte_node;
	if (base.GetQualifiedName().Schema().GetIdentifierName().empty()) {
		for (auto map : {&node.cte_map, outer}) {
			if (!map) {
				continue;
			}
			for (auto &entry : map->map) {
				if (StringUtil::CIEquals(entry.first.GetIdentifierName(), table_name) && entry.second->query_node) {
					cte_node = entry.second->query_node.get();
				}
			}
			if (cte_node) {
				break;
			}
		}
	}
	auto resolve = [&](const string &column, string &table_result, string &column_result) {
		if (!cte_node) {
			table_result = base.GetQualifiedName().ToString();
			column_result = column;
			return true;
		}
		string inner_column = column;
		vector<pair<string, string>> unused, unused_star;
		return DescribeLineage(*cte_node, ctes, unused, unused_star, &inner_column, table_result, column_result,
		                       depth + 1);
	};
	if (cte_node.get() == &node) {
		return false; // a CTE that names itself
	}
	bool star_done = false;
	for (auto &item : select.select_list) {
		if (item->GetExpressionClass() == ExpressionClass::STAR) {
			if (wanted_column) {
				return resolve(*wanted_column, table_out, column_out);
			}
			if (star_done) {
				continue; // one star of a level is enough (each one names the same columns)
			}
			star_done = true;
			if (!cte_node) {
				star_tables.emplace_back(base.GetQualifiedName().ToString(), "*");
			} else {
				// a star over a CTE: the CTE's own columns and stars
				string unused_table, unused_column;
				DescribeLineage(*cte_node, ctes, out, star_tables, nullptr, unused_table, unused_column, depth + 1);
			}
			continue;
		}
		if (item->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
			continue;
		}
		auto &ref = item->Cast<ColumnRefExpression>();
		auto column = ref.GetColumnName().GetIdentifierName();
		auto output = item->GetAlias().empty() ? column : item->GetAlias().GetIdentifierName();
		if (wanted_column) {
			if (StringUtil::CIEquals(output, *wanted_column)) {
				return resolve(column, table_out, column_out);
			}
			continue;
		}
		string table_result, column_result;
		if (resolve(column, table_result, column_result)) {
			out.emplace_back(output, table_result + "\x1f" + column_result);
		}
	}
	return false;
}

//! `SELECT * FROM parquet.`path``: a query, not the name of a table
bool ReadsFilesDirectly(const QueryNode &node) {
	if (node.type != QueryNodeType::SELECT_NODE || !node.Cast<SelectNode>().from_table ||
	    node.Cast<SelectNode>().from_table->type != TableReferenceType::BASE_TABLE) {
		return false;
	}
	auto &schema = node.Cast<SelectNode>().from_table->Cast<BaseTableRef>().GetQualifiedName().Schema();
	return StringUtil::CIEquals(schema.GetIdentifierName(), "parquet");
}

unique_ptr<QueryNode> DescribePost(unique_ptr<QueryNode> node, bool query) {
	auto &select = node->Cast<SelectNode>();
	auto &show = select.from_table->Cast<ShowRef>();
	if (show.show_type == ShowType::DESCRIBE && show.query &&
	    !(!(query && ReadsFilesDirectly(*show.query)) && show.query->type == QueryNodeType::SELECT_NODE && show.query->Cast<SelectNode>().from_table &&
	      show.query->Cast<SelectNode>().from_table->type == TableReferenceType::BASE_TABLE &&
	      show.query->Cast<SelectNode>().select_list.size() == 1 &&
	      show.query->Cast<SelectNode>().select_list[0]->GetExpressionClass() == ExpressionClass::STAR &&
	      show.query->cte_map.map.empty())) {
		// DESCRIBE [QUERY] query: Spark's col_name, data_type, comment (DuckDB's DESCRIBE has six columns)
		select.select_list.clear();
		{
			// Spark's empty name: the placeholder is ""
			auto visible = make_uniq<CaseExpression>();
			CaseCheck check;
			check.when_expr = make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL,
			                                                  make_uniq<ColumnRefExpression>(Identifier("column_name")),
			                                                  ConstantExpression::String(SPARK_EMPTY_NAME));
			check.then_expr = ConstantExpression::String("");
			visible->CaseChecksMutable().push_back(std::move(check));
			visible->ElseMutable() = make_uniq<ColumnRefExpression>(Identifier("column_name"));
			select.select_list.push_back(Aliased(std::move(visible), "col_name"));
		}
		select.select_list.push_back(
		    Aliased(SparkCall("spark_type_text", make_uniq<ColumnRefExpression>(Identifier("column_type"))), "data_type"));
		// the comment of a column the query reads directly from a table (Spark keeps it in the column's metadata)
		vector<pair<string, string>> sources, stars;
		string unused_table, unused_column;
		DescribeLineage(*show.query, nullptr, sources, stars, nullptr, unused_table, unused_column);
		ExprPtr comment = make_uniq<CastExpression>(LogicalType::VARCHAR, ConstantExpression::Null());
		if (stars.size() == 1 && sources.empty()) {
			comment = SparkCall("spark_source_comment", ConstantExpression::String(stars[0].first),
			                    make_uniq<ColumnRefExpression>(Identifier("column_name")));
		}
		if (!sources.empty()) {
			auto case_expr = make_uniq<CaseExpression>();
			for (auto &source : sources) {
				auto sep = source.second.find('\x1f');
				CaseCheck check;
				check.when_expr = make_uniq<ComparisonExpression>(
				    ExpressionType::COMPARE_EQUAL, make_uniq<ColumnRefExpression>(Identifier("column_name")),
				    ConstantExpression::String(source.first));
				check.then_expr = SparkCall("spark_source_comment", ConstantExpression::String(source.second.substr(0, sep)),
				                            ConstantExpression::String(source.second.substr(sep + 1)));
				case_expr->CaseChecksMutable().push_back(std::move(check));
			}
			case_expr->ElseMutable() = std::move(comment);
			comment = std::move(case_expr);
		}
		select.select_list.push_back(Aliased(std::move(comment), "comment"));
		return node;
	}
	if (show.show_type == ShowType::DESCRIBE && show.query && show.query->type == QueryNodeType::SELECT_NODE &&
	    show.query->cte_map.map.empty()) {
		auto &relation = show.query->Cast<SelectNode>().from_table;
		if (relation && relation->type == TableReferenceType::BASE_TABLE) {
			auto ref = make_uniq<TableFunctionRef>();
			vector<ExprPtr> args;
			args.push_back(ConstantExpression::String(relation->Cast<BaseTableRef>().GetQualifiedName().ToString()));
			ref->function = SparkCall("describe_relation", std::move(args));
			select.from_table = std::move(ref);
		}
	}
	return node;
}

unique_ptr<QueryNode> DescribeRelationPost(PEGTransformer &, ParseResult &, unique_ptr<QueryNode> node, idx_t) {
	return DescribePost(std::move(node), false);
}

unique_ptr<QueryNode> DescribeSelectPost(PEGTransformer &, ParseResult &, unique_ptr<QueryNode> node, idx_t) {
	return DescribePost(std::move(node), true);
}

const ColumnRefExpression *DirectCastColumn(const ParsedExpression &item) {
	if (item.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return nullptr;
	}
	auto &func = item.Cast<FunctionExpression>();
	auto &name = func.FunctionName().GetIdentifierName();
	auto &args = func.GetArguments();
	if (func.GetQualifiedName().Schema() != Identifier(SPARK_SCHEMA) ||
	    (name != "cast_value" && name != "try_cast_value" && name != "interval_range_cast" &&
	     name != "calendar_interval_cast") ||
	    args.empty() || args[0].GetExpression().GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		return nullptr;
	}
	return &args[0].GetExpression().Cast<ColumnRefExpression>();
}

bool HasWindowOrFilterLabelRewrite(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		auto &window = expr.Cast<WindowExpression>();
		auto name = window.FunctionName();
		return window.GetQualifiedName().Schema() == Identifier(SPARK_SCHEMA) &&
		       (name == "min_by" || name == "max_by" || name == "lag" || name == "lead" ||
		        name == "postfix_lag" || name == "postfix_lead");
	}
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &func = expr.Cast<FunctionExpression>();
	if (func.GetQualifiedName().Schema() != Identifier(SPARK_SCHEMA) ||
	    (func.FunctionName() != "min_by" && func.FunctionName() != "max_by") || !func.Filter() ||
	    func.Filter()->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &guard = func.Filter()->Cast<FunctionExpression>();
	return guard.GetQualifiedName().Catalog() == Identifier(SYSTEM_CATALOG) &&
	       guard.GetQualifiedName().Schema() == Identifier(SPARK_SCHEMA) && guard.FunctionName() == "by_filter" &&
	       guard.GetArguments().size() == 1;
}

bool ContainsWindowOrFilterLabelRewrite(const ParsedExpression &expr) {
	if (HasWindowOrFilterLabelRewrite(expr)) {
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		found = found || ContainsWindowOrFilterLabelRewrite(child);
	});
	return found;
}

//! Undo internal rewrites only on the fallback label's copy, not the expression that gets bound.
void RestoreWindowOrFilterLabel(ParsedExpression &expr) {
	if (HasWindowOrFilterLabelRewrite(expr)) {
		if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
			auto &window = expr.Cast<WindowExpression>();
			auto name = window.FunctionName();
			window.SetQualifiedName(Identifier(), Identifier(), name == "postfix_lag" ? Identifier("lag") :
			                                                    name == "postfix_lead" ? Identifier("lead") : name);
		} else {
			auto &filter = expr.Cast<FunctionExpression>().FilterMutable();
			auto guard = std::move(filter);
			filter = std::move(guard->Cast<FunctionExpression>().GetArgumentsMutable()[0].GetExpressionMutable());
		}
	}
	ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) {
		RestoreWindowOrFilterLabel(child);
	});
}

//! Plan 9.5: a select-list item without an alias gets the name Spark generates for it (`(x + 1)`, `upper(a)`, `a` for
//! the literal 'a'), so that the result and a table or view created from it carry Spark's column names. It is set at
//! parse time, as an alias, because every API reads the names DuckDB's binder gives (the Python relation API binds
//! without the planner extension's hooks). A plain name (`a`, `window`) resolves in DuckDB as it does in Spark: ORDER
//! BY prefers the select-list alias in both, GROUP BY and a lateral reference prefer a column of the FROM clause in
//! both. A column reference keeps the name DuckDB gives it.
void SetGeneratedColumnName(ParsedExpression &item) {
	auto cls = item.GetExpressionClass();
	// a bare CURRENT_DATE / CURRENT_TIMESTAMP / CURRENT_USER / USER is the function only when no column of that name
	// is in scope, which the parser cannot know: an alias here would rename a column `user` (and an outer query's
	// `user` would then read DuckDB's current user), so the item keeps DuckDB's name (names-open)
	if (cls == ExpressionClass::COLUMN_REF || cls == ExpressionClass::STAR) {
		return;
	}
	string name;
	if (!SparkNameText(item, name) || name.find("\"system\".") != string::npos) {
		return;
	}
	// Spark's empty name (SELECT ''): a placeholder that SparkResultNames turns into "" after binding
	item.SetAlias(Identifier(name.empty() ? string(SPARK_EMPTY_NAME) : name));
}

bool IsLiteralDayGuard(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &func = expr.Cast<FunctionExpression>();
	return func.GetQualifiedName().Catalog() == Identifier(SYSTEM_CATALOG) &&
	       func.GetQualifiedName().Schema() == Identifier(SPARK_SCHEMA) &&
	       func.FunctionName() == Identifier("invalid_literal_days") && func.GetArguments().size() == 2;
}

bool ContainsLiteralDayGuard(const ParsedExpression &expr) {
	bool found = IsLiteralDayGuard(expr);
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		found = found || ContainsLiteralDayGuard(child);
	});
	return found;
}

//! Restore the original argument on a naming copy. Never unwrap the expression that gets bound.
void RestoreLiteralDayArguments(ExprPtr &expr) {
	if (IsLiteralDayGuard(*expr)) {
		auto guard = std::move(expr);
		expr = std::move(guard->Cast<FunctionExpression>().GetArgumentsMutable()[0].GetExpressionMutable());
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(*expr, [](ExprPtr &child) { RestoreLiteralDayArguments(child); });
}

//! PIVOT columns: Spark names them `value` for one aggregate (also an aliased one) and `value_name` for several, with
//! the aggregate's alias or its own Spark name; DuckDB appends any alias and names an unaliased aggregate by its
//! A PIVOT value as Spark prints it in the column name: a literal, or a struct of literals as {v1, v2}
bool PivotValueText(const ParsedExpression &value, string &text) {
	if (value.GetExpressionClass() == ExpressionClass::CONSTANT) {
		text = value.Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
		return true;
	}
	if (value.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &func = value.Cast<FunctionExpression>();
	auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
	if (name == "array" || name == "list_value") {
		// an array of literals, as its cast to a string prints it: [v1, v2]
		vector<string> elements;
		for (auto &arg : func.GetArguments()) {
			string element;
			if (!PivotValueText(arg.GetExpression(), element)) {
				return false;
			}
			elements.push_back(element);
		}
		text = "[" + StringUtil::Join(elements, ", ") + "]";
		return true;
	}
	if (name != "struct" && name != "struct_pack" && name != "row") {
		return false;
	}
	vector<string> fields;
	for (auto &arg : func.GetArguments()) {
		string field;
		if (!PivotValueText(arg.GetExpression(), field)) {
			return false;
		}
		fields.push_back(field);
	}
	text = "{" + StringUtil::Join(fields, ", ") + "}";
	return true;
}

//! ToString. Only the PIVOTs of this query block (a subquery's are named with its own block).
void NamePivotAggregates(TableRef &ref) {
	if (ref.type == TableReferenceType::JOIN) {
		auto &join = ref.Cast<JoinRef>();
		if (join.left) {
			NamePivotAggregates(*join.left);
		}
		if (join.right) {
			NamePivotAggregates(*join.right);
		}
		return;
	}
	if (ref.type != TableReferenceType::PIVOT) {
		return;
	}
	auto &pivot = ref.Cast<PivotRef>();
	if (pivot.source) {
		NamePivotAggregates(*pivot.source);
	}
	for (auto &column : pivot.pivots) {
		for (auto &entry : column.entries) {
			if (!entry.alias.empty()) {
				continue;
			}
			// a value of several pivot columns is named as Spark prints the struct: {v1, v2}
			vector<string> parts;
			for (auto &value : entry.values) {
				parts.push_back(value.ToString());
			}
			if (entry.expr && entry.expr->GetExpressionClass() == ExpressionClass::FUNCTION) {
				for (auto &arg : entry.expr->Cast<FunctionExpression>().GetArguments()) {
					// each value is pivot_key(literal) or pivot_key(struct(literal, ...)) (RewritePivotValues)
					auto key = NamedCall(arg.GetExpression(), "pivot_key", 1);
					auto &value = key ? key->GetArguments()[0].GetExpression() : arg.GetExpression();
					string text;
					if (!PivotValueText(value, text)) {
						parts.clear();
						break;
					}
					parts.push_back(text);
				}
			}
			if (parts.size() > 1 && column.pivot_expressions.size() == parts.size()) {
				entry.alias = Identifier("{" + StringUtil::Join(parts, ", ") + "}");
			}
		}
	}
	if (pivot.aggregates.size() == 1) {
		pivot.aggregates[0]->ClearAlias();
		return;
	}
	for (auto &aggregate : pivot.aggregates) {
		if (!aggregate->GetAlias().empty()) {
			continue;
		}
		auto copy = aggregate->Copy();
		SetSumColumnName(*copy);
		if (copy->GetAlias().empty()) {
			SetStatAggregateColumnName(*copy);
		}
		if (copy->GetAlias().empty()) {
			SetGeneratedColumnName(*copy);
		}
		auto name = copy->GetAlias().GetIdentifierName();
		if (!name.empty()) {
			aggregate->SetAlias(Identifier(name));
		}
	}
}

//! SimpleSelect: written column names (KeepWrittenColumnNames, not in the block's expression and LATERAL subqueries);
//! window functions nested in window definitions are lifted into a subquery (LiftNestedWindows)
//! A call of one of Spark's aggregate functions (FunctionRegistry's aggregate section, also the WITHIN GROUP forms)
//! outside a window and a subquery
bool ContainsSparkAggregate(const ParsedExpression &expr) {
	static const unordered_set<string> names = {
	    "any", "any_value", "approx_count_distinct", "approx_percentile", "array_agg", "avg", "bit_and", "bit_or",
	    "bit_xor", "bitmap_construct_agg", "bitmap_or_agg", "bool_and", "bool_or", "collect_list", "collect_set",
	    "corr", "count", "count_if", "count_min_sketch", "covar_pop", "covar_samp", "every", "first", "first_value",
	    "histogram_numeric", "hll_sketch_agg", "hll_union_agg", "kurtosis", "last", "last_value", "max", "max_by",
	    "mean", "median", "min", "min_by", "mode", "percentile", "percentile_approx", "percentile_cont",
	    "percentile_disc", "regr_avgx", "regr_avgy", "regr_count", "regr_intercept", "regr_r2", "regr_slope",
	    "regr_sxx", "regr_sxy", "regr_syy", "skewness", "some", "std", "stddev", "stddev_pop", "stddev_samp", "sum",
	    "try_avg", "try_sum", "var_pop", "var_samp", "variance",
	    // the internal names of rewritten forms (WITHIN GROUP, mode, percentile_approx(DISTINCT ...))
	    "histogram", "list", "quantile_cont", "quantile_disc"};
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::WINDOW:
	case ExpressionClass::SUBQUERY:
		return false;
	case ExpressionClass::FUNCTION: {
		auto &func = expr.Cast<FunctionExpression>();
		auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		if (name == "count_star" || (StringUtil::StartsWith(name, "spark_") && names.count(name.substr(6))) ||
		    name == "macro_aggregate") {
			return true; // count(*), the dialect's own sum / avg / ... (spark_sum), an expanded macro aggregate
		}
		if (names.count(name) &&
		    (func.GetQualifiedName().Schema().empty() ||
		     StringUtil::CIEquals(func.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA))) {
			return true;
		}
		break;
	}
	default:
		break;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		found = found || ContainsSparkAggregate(child);
	});
	return found;
}

//! A name of the select list in a HAVING that is applied after the projection: the item's expression (Spark resolves
//! the name against the projection's output first, so an alias shadows a column of the same name)
void InlineSelectAliases(ExprPtr &expr, const unordered_map<string, const ParsedExpression *> &aliases) {
	if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &ref = expr->Cast<ColumnRefExpression>();
		if (!ref.IsQualified()) {
			auto found = aliases.find(StringUtil::Lower(ref.GetColumnName().GetIdentifierName()));
			if (found != aliases.end()) {
				auto alias = expr->GetAlias();
				expr = found->second->Copy();
				expr->SetAlias(alias);
			}
		}
		return;
	}
	if (expr->GetExpressionClass() == ExpressionClass::SUBQUERY || expr->GetExpressionClass() == ExpressionClass::LAMBDA) {
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<ParsedExpression> &child) {
		InlineSelectAliases(child, aliases);
	});
}

//! spark.sql.legacy.parser.havingWithoutGroupByAsWhere (read when the statement is parsed, like Spark's AstBuilder):
//! HAVING without GROUP BY over a select list without aggregates filters the projected rows (Filter over Project)
//! instead of aggregating the whole input. The condition, with the select list's aliases inlined, becomes part of
//! WHERE, or of QUALIFY when the select list has window functions (it applies after them); a non-boolean condition is
//! cast to BOOLEAN like Spark's. An aggregate in it is INVALID_WHERE_CONDITION.
void HavingWithoutGroupByAsWhere(SelectNode &select) {
	if (!select.having || !select.groups.group_expressions.empty() || !select.groups.grouping_sets.empty() ||
	    select.aggregate_handling != AggregateHandling::STANDARD_HANDLING) {
		return;
	}
	bool windows = false;
	unordered_map<string, const ParsedExpression *> aliases;
	for (auto &item : select.select_list) {
		if (ContainsSparkAggregate(*item)) {
			return; // a global aggregate either way
		}
		windows = windows || ContainsWindow(*item);
		auto alias = item->GetAlias().GetIdentifierName();
		bool written_column = item->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
		                      StringUtil::CIEquals(item->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName(),
		                                           alias);
		if (!alias.empty() && !written_column && item->GetExpressionClass() != ExpressionClass::STAR) {
			aliases.emplace(StringUtil::Lower(alias), item.get());
		}
	}
	auto condition = std::move(select.having);
	if (ContainsSparkAggregate(*condition)) {
		throw BinderException("[INVALID_WHERE_CONDITION] The WHERE condition %s contains invalid expressions. Rewrite "
		                      "the query to avoid window functions, aggregate functions, and generator functions in "
		                      "the WHERE clause.",
		                      condition->ToString());
	}
	InlineSelectAliases(condition, aliases);
	auto null_boolean = make_uniq<CastExpression>(LogicalType::BOOLEAN, ConstantExpression::Null());
	condition = SparkCall("cast_value", std::move(condition), std::move(null_boolean));
	auto &target = windows ? select.qualify : select.where_clause;
	if (target) {
		target = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(target),
		                                          std::move(condition));
	} else {
		target = std::move(condition);
	}
}

//! spark.sql.stableDerivedColumnAlias.enabled: the name of an unaliased select item is ParserUtils.toExprAlias of its
//! parse tree, the terminals concatenated without white space, keywords and number literals upper-cased. Spark keeps
//! the case of a keyword its grammar takes as an identifier or a function name (year + 1 -> year+1, if(...), array(...))
//! and upper-cases the syntax (CASE, IN, IS NULL, OVER, DISTINCT, AS, types, interval and datetime units) and the
//! function forms with a rule of their own (CAST, STRUCT, EXTRACT(... FROM ...), SUBSTRING(... FROM ...), LEFT, FIRST,
//! ...): Spark expert and live pyspark 3.5.10. This is that rule over the item's source text.
string SparkStableAlias(const string &text) {
	static const unordered_set<string> SYNTAX = {
	    "AND", "OR", "NOT", "IS", "NULL", "TRUE", "FALSE", "IN", "LIKE", "ILIKE", "RLIKE", "REGEXP", "BETWEEN",
	    "DISTINCT", "ALL", "AS", "CASE", "WHEN", "THEN", "ELSE", "END", "OVER", "PARTITION", "BY", "ORDER", "ASC",
	    "DESC", "NULLS", "ROWS", "RANGE", "UNBOUNDED", "PRECEDING", "FOLLOWING", "CURRENT", "ROW", "FILTER", "WHERE",
	    "IGNORE", "RESPECT", "FROM", "FOR", "PLACING", "BOTH", "LEADING", "TRAILING", "WITHIN", "GROUP", "DIV",
	    "ESCAPE", "UNKNOWN", "SELECT", "HAVING", "LIMIT", "JOIN", "ON", "UNION", "INTERSECT", "EXCEPT", "MINUS",
	    "USING", "INNER", "OUTER", "CROSS", "SEMI", "ANTI", "NATURAL", "LATERAL", "VALUES", "WITH", "OFFSET", "TO"};
	static const unordered_set<string> UNITS = {
	    "YEAR", "YEARS", "QUARTER", "MONTH", "MONTHS", "WEEK", "WEEKS", "DAY", "DAYS", "DAYOFYEAR", "HOUR", "HOURS",
	    "MINUTE", "MINUTES", "SECOND", "SECONDS", "MILLISECOND", "MILLISECONDS", "MICROSECOND", "MICROSECONDS"};
	static const unordered_set<string> TYPES = {
	    "BOOLEAN", "TINYINT", "BYTE", "SMALLINT", "SHORT", "INT", "INTEGER", "BIGINT", "LONG", "FLOAT", "REAL", "DOUBLE",
	    "DATE", "TIMESTAMP", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "STRING", "CHAR", "CHARACTER", "VARCHAR", "BINARY",
	    "DECIMAL", "DEC", "NUMERIC", "VOID", "INTERVAL", "ARRAY", "MAP", "STRUCT"};
	static const unordered_set<string> OWN_RULE = {"CAST", "TRY_CAST", "STRUCT", "OVERLAY", "LEFT", "RIGHT",
	                                               "PERCENTILE_CONT", "PERCENTILE_DISC"};
	static const unordered_set<string> UNIT_FUNCTIONS = {"TIMESTAMPADD", "DATEADD", "DATE_ADD", "TIMESTAMPDIFF",
	                                                     "DATEDIFF", "DATE_DIFF"};
	struct Token {
		string text;
		char kind; // 'w' word, 's' string, 'q' quoted identifier, 'n' number, 'o' other
	};
	vector<Token> tokens;
	idx_t i = 0, n = text.size();
	while (i < n) {
		char c = text[i];
		if (StringUtil::CharacterIsSpace(c)) {
			i++;
		} else if (c == '-' && i + 1 < n && text[i + 1] == '-') {
			while (i < n && text[i] != '\n') {
				i++;
			}
		} else if (c == '/' && i + 1 < n && text[i + 1] == '*') {
			auto end = text.find("*/", i + 2);
			i = end == string::npos ? n : end + 2;
		} else if (c == '\'' || c == '"' || c == '`') {
			idx_t start = i++;
			while (i < n) {
				if (text[i] == '\\' && c != '`' && i + 1 < n) {
					i += 2;
				} else if (text[i] == c) {
					i++;
					if (i < n && text[i] == c) {
						i++;
						continue;
					}
					break;
				} else {
					i++;
				}
			}
			tokens.push_back({text.substr(start, i - start), c == '`' ? 'q' : 's'});
		} else if (StringUtil::CharacterIsDigit(c) || (c == '.' && i + 1 < n && StringUtil::CharacterIsDigit(text[i + 1]))) {
			idx_t start = i;
			while (i < n && (StringUtil::CharacterIsDigit(text[i]) || text[i] == '.')) {
				i++;
			}
			if (i < n && (text[i] == 'e' || text[i] == 'E')) {
				idx_t j = i + 1;
				if (j < n && (text[j] == '+' || text[j] == '-')) {
					j++;
				}
				if (j < n && StringUtil::CharacterIsDigit(text[j])) {
					i = j;
					while (i < n && StringUtil::CharacterIsDigit(text[i])) {
						i++;
					}
				}
			}
			while (i < n && (StringUtil::CharacterIsAlpha(text[i]) || text[i] == '_')) {
				i++;
			}
			tokens.push_back({StringUtil::Upper(text.substr(start, i - start)), 'n'});
		} else if (StringUtil::CharacterIsAlpha(c) || c == '_' || (uint8_t(c) >= 0x80)) {
			idx_t start = i;
			while (i < n && (StringUtil::CharacterIsAlphaNumeric(text[i]) || text[i] == '_' || uint8_t(text[i]) >= 0x80)) {
				i++;
			}
			tokens.push_back({text.substr(start, i - start), 'w'});
		} else {
			tokens.push_back({string(1, c), 'o'});
			i++;
		}
	}
	auto is_op = [&](idx_t k, const char *op) {
		return k < tokens.size() && tokens[k].kind == 'o' && tokens[k].text == op;
	};
	auto upper = [&](idx_t k) {
		return k < tokens.size() && tokens[k].kind == 'w' ? StringUtil::Upper(tokens[k].text) : string();
	};
	// the matching ')' of the '(' at k
	auto close_of = [&](idx_t k) {
		idx_t depth = 0;
		for (idx_t m = k; m < tokens.size(); m++) {
			if (is_op(m, "(")) {
				depth++;
			} else if (is_op(m, ")") && --depth == 0) {
				return m;
			}
		}
		return idx_t(tokens.size());
	};
	auto has_top_level = [&](idx_t open, const unordered_set<string> &words, bool comma) {
		idx_t depth = 0;
		for (idx_t m = open; m < tokens.size(); m++) {
			if (is_op(m, "(")) {
				depth++;
			} else if (is_op(m, ")")) {
				if (--depth == 0) {
					break;
				}
			} else if (depth == 1 && ((comma && is_op(m, ",")) || words.count(upper(m)))) {
				return true;
			}
		}
		return false;
	};
	vector<bool> up(tokens.size(), false);
	// CAST / TRY_CAST argument lists: the type after AS
	vector<pair<idx_t, idx_t>> cast_spans;
	bool in_interval = false;
	for (idx_t k = 0; k < tokens.size(); k++) {
		if (tokens[k].kind != 'w') {
			if (in_interval && tokens[k].kind != 'n' && tokens[k].kind != 's' && !is_op(k, "-") && !is_op(k, "+")) {
				in_interval = false;
			}
			continue;
		}
		auto word = upper(k);
		bool after_dot = k > 0 && is_op(k - 1, ".");
		bool call = is_op(k + 1, "(");
		if (after_dot) {
			continue;
		}
		if (in_interval && (UNITS.count(word) || word == "TO")) {
			up[k] = true;
			continue;
		}
		in_interval = false;
		if (call) {
			auto close = close_of(k + 1);
			if (OWN_RULE.count(word)) {
				up[k] = true;
				if (word == "CAST" || word == "TRY_CAST") {
					cast_spans.emplace_back(k + 1, close);
				}
			} else if (word == "EXTRACT") {
				// EXTRACT(field FROM source) has a rule of its own, the FROM right after the field; extract(field, source)
				// is a function call, also with a FROM further in (extract('year', CASE WHEN a IS DISTINCT FROM b ...))
				up[k] = k + 3 < tokens.size() && tokens[k + 3].kind == 'w' &&
				        StringUtil::CIEquals(tokens[k + 3].text, "FROM");
			} else if (word == "SUBSTRING" || word == "SUBSTR") {
				// the FROM forms have a rule of their own
				up[k] = has_top_level(k + 1, {"FROM"}, false);
			} else if (word == "POSITION") {
				up[k] = has_top_level(k + 1, {"IN"}, false);
			} else if (word == "TRIM") {
				up[k] = has_top_level(k + 1, {"BOTH", "LEADING", "TRAILING", "FROM"}, false);
			} else if (word == "FIRST" || word == "LAST" || word == "ANY_VALUE") {
				up[k] = !has_top_level(k + 1, {}, true) && upper(close + 1) != "IGNORE" && upper(close + 1) != "RESPECT";
			} else if (UNIT_FUNCTIONS.count(word)) {
				bool unit = (UNITS.count(upper(k + 2)) && is_op(k + 3, ",")) ||
				            (k + 2 < tokens.size() && tokens[k + 2].kind == 's' && is_op(k + 3, ","));
				up[k] = unit;
				if (unit && tokens[k + 2].kind == 'w') {
					up[k + 2] = true;
				}
			} else if (word == "EXISTS" && upper(k + 2) == "SELECT") {
				up[k] = true;
			} else if (word == "FILTER") {
				up[k] = upper(k + 2) == "WHERE"; // an aggregate's FILTER (WHERE ...), else the filter function
			} else if (SYNTAX.count(word) && word != "LIKE" && word != "ILIKE" && word != "RLIKE" && word != "REGEXP") {
				up[k] = true; // OVER (...), WITHIN GROUP (...), IN (...), NOT (...)
			}
			continue;
		}
		if ((word == "DATE" || word == "TIMESTAMP" || word == "TIMESTAMP_NTZ" || word == "TIMESTAMP_LTZ") &&
		    k + 1 < tokens.size() && tokens[k + 1].kind == 's') {
			up[k] = true;
			continue;
		}
		if (word == "INTERVAL") {
			up[k] = true;
			in_interval = true;
			continue;
		}
		if ((word == "FIRST" || word == "LAST") && upper(k - 1) == "NULLS") {
			up[k] = true;
			continue;
		}
		if (SYNTAX.count(word)) {
			up[k] = true;
		}
	}
	for (auto &span : cast_spans) {
		for (idx_t k = span.first; k < span.second; k++) {
			if (upper(k) == "AS") {
				for (idx_t m = k + 1; m < span.second; m++) {
					if (TYPES.count(upper(m))) {
						up[m] = true;
					}
				}
				break;
			}
		}
	}
	string result;
	for (idx_t k = 0; k < tokens.size(); k++) {
		if (tokens[k].kind == 'q' && tokens[k].text.size() >= 2) {
			// a quoted identifier's terminal text is the identifier (`a` -> a, `` -> `)
			result += StringUtil::Replace(tokens[k].text.substr(1, tokens[k].text.size() - 2), "``", "`");
			continue;
		}
		result += up[k] ? StringUtil::Upper(tokens[k].text) : tokens[k].text;
	}
	return result;
}

//! The source text of a select item that starts at `offset`: up to the first ',' or ')' outside parentheses and
//! quotes, or a clause keyword (FROM, WHERE, ...), or the end of the statement. Taken from the source, not from the
//! item's tokens, which the tokenizer may have rewritten into longer or shorter ones (.5, INTERVAL 1 DAY 2 HOURS)
string SelectItemSourceText(const string &source, idx_t offset) {
	static const unordered_set<string> STOPS = {"FROM",  "WHERE",      "GROUP",   "HAVING",  "ORDER",   "LIMIT",
	                                            "WINDOW", "QUALIFY",   "UNION",   "EXCEPT",  "INTERSECT", "MINUS",
	                                            "SORT",  "CLUSTER",    "DISTRIBUTE", "LATERAL", "INTO",  "OFFSET"};
	idx_t i = offset, n = source.size();
	int64_t depth = 0;
	string previous_word;
	while (i < n) {
		char c = source[i];
		if (c == '\'' || c == '"' || c == '`') {
			i++;
			while (i < n) {
				if (source[i] == '\\' && c != '`' && i + 1 < n) {
					i += 2;
				} else if (source[i] == c) {
					i++;
					if (i < n && source[i] == c) {
						i++;
						continue;
					}
					break;
				} else {
					i++;
				}
			}
			continue;
		}
		if (c == '-' && i + 1 < n && source[i + 1] == '-') {
			while (i < n && source[i] != '\n') {
				i++;
			}
			continue;
		}
		if (c == '/' && i + 1 < n && source[i + 1] == '*') {
			auto end = source.find("*/", i + 2);
			i = end == string::npos ? n : end + 2;
			continue;
		}
		if (c == '(' || c == '[') {
			depth++;
		} else if (c == ')' || c == ']') {
			if (depth == 0) {
				break;
			}
			depth--;
		} else if (depth == 0 && (c == ',' || c == ';')) {
			break;
		} else if (depth == 0 && (StringUtil::CharacterIsAlpha(c) || c == '_') &&
		           (i == 0 || !(StringUtil::CharacterIsAlphaNumeric(source[i - 1]) || source[i - 1] == '_'))) {
			idx_t end = i;
			while (end < n && (StringUtil::CharacterIsAlphaNumeric(source[end]) || source[end] == '_')) {
				end++;
			}
			auto word = StringUtil::Upper(source.substr(i, end - i));
			if (i > offset && STOPS.count(word) && !(word == "GROUP" && previous_word == "WITHIN")) {
				break;
			}
			previous_word = word;
			i = end;
			continue;
		}
		i++;
	}
	return source.substr(offset, i - offset);
}

//! The source extents of the select items of a SimpleSelect (TargetList <- List(AliasedExpression)), outside nested
//! queries
void TargetListLocations(ParseResult &pr, vector<QueryLocation> &locations) {
	if (pr.Name() == "AliasedExpression") {
		// an item the user named (expr AS name, expr name, name: expr) has no generated name: an invalid location
		ParseResult *chosen = &pr;
		if (chosen->type == ParseResultType::LIST && chosen->Cast<ListParseResult>().GetChildren().size() == 1) {
			chosen = &chosen->Cast<ListParseResult>().GetChildren()[0].get();
		}
		while (chosen->type == ParseResultType::CHOICE) {
			chosen = &chosen->Cast<ChoiceParseResult>().GetResult();
		}
		bool named = chosen->Name() == "ColIdExpression" || chosen->Name() == "ExpressionAsCollabel";
		if (chosen->Name() == "ExpressionOptIdentifier" && chosen->type == ParseResultType::LIST) {
			auto children = chosen->Cast<ListParseResult>().GetChildren();
			named = children.size() > 1 && children[1].get().type == ParseResultType::OPTIONAL &&
			        children[1].get().Cast<OptionalParseResult>().HasResult();
			if (!named && !children.empty()) {
				locations.push_back(children[0].get().GetLocation());
				return;
			}
		}
		locations.push_back(named ? QueryLocation() : pr.GetLocation());
		return;
	}
	if (pr.Name() == "SubqueryExpression" || pr.Name() == "SelectStatement" || pr.Name() == "FromClause" ||
	    pr.Name() == "WhereClause") {
		return;
	}
	switch (pr.type) {
	case ParseResultType::CHOICE:
		TargetListLocations(pr.Cast<ChoiceParseResult>().GetResult(), locations);
		break;
	case ParseResultType::OPTIONAL:
		if (pr.Cast<OptionalParseResult>().HasResult()) {
			TargetListLocations(OptionalValue(pr), locations);
		}
		break;
	case ParseResultType::LIST:
		for (auto &child : pr.Cast<ListParseResult>().GetChildren()) {
			TargetListLocations(child.get(), locations);
		}
		break;
	case ParseResultType::REPEAT:
		for (auto &child : pr.Cast<RepeatParseResult>().GetChildren()) {
			TargetListLocations(child.get(), locations);
		}
		break;
	default:
		break;
	}
}

//! the stable alias of each unaliased select item, or empty when the name stays Spark's other rule (a column, a field
//! of a column, a CAST of a column, a generator, a star)
void ApplyStableDerivedAliases(PEGTransformer &t, ParseResult &pr, SelectNode &select) {
	auto source = t.token_iterator.Source();
	if (!source) {
		return;
	}
	vector<QueryLocation> locations;
	TargetListLocations(pr, locations);
	if (locations.size() != select.select_list.size()) {
		return;
	}
	static const unordered_set<string> GENERATORS = {"explode", "explode_outer", "posexplode", "posexplode_outer",
	                                                 "inline", "inline_outer", "stack", "json_tuple"};
	for (idx_t i = 0; i < locations.size(); i++) {
		auto &item = select.select_list[i];
		auto &location = locations[i];
		if (!location.IsValid() || location.offset >= source->size()) {
			continue;
		}
		auto cls = item->GetExpressionClass();
		if (cls == ExpressionClass::COLUMN_REF || cls == ExpressionClass::STAR || DirectCastColumn(*item)) {
			continue;
		}
		auto text = SelectItemSourceText(*source, location.offset);
		auto first = StringUtil::Lower(text.substr(0, text.find_first_of(" \t\n\r(")));
		if (GENERATORS.count(first) || StringUtil::CIEquals(first, "current_date") ||
		    StringUtil::CIEquals(first, "current_timestamp")) {
			continue;
		}
		item->SetAlias(Identifier(SparkStableAlias(text)));
	}
}

//===----------------------------------------------------------------------===//
// spark.sql.parser.quotedRegexColumnNames
//===----------------------------------------------------------------------===//
//! Spark's AstBuilder.isRegex: a name with a character that is neither a letter, a digit nor `_`
bool IsRegexColumnName(const string &name) {
	for (auto c : name) {
		auto u = static_cast<unsigned char>(c);
		if (u < 0x80 && !StringUtil::CharacterIsAlphaNumeric(c) && c != '_') {
			return true;
		}
	}
	return false;
}

//! Was the last part of the `parts`-part name written at `offset` a backquoted identifier? (Spark's escapedIdentifier:
//! only a backquoted name is a regex, not a double-quoted one under ansi.doubleQuotedIdentifiers)
bool LastNamePartBackquoted(const string &source, idx_t offset, idx_t parts) {
	idx_t pos = offset;
	bool quoted = false;
	auto skip_space = [&]() {
		while (pos < source.size() && StringUtil::CharacterIsSpace(source[pos])) {
			pos++;
		}
	};
	for (idx_t part = 0; part < parts; part++) {
		skip_space();
		if (pos >= source.size()) {
			return false;
		}
		char open = source[pos];
		if (open == '`' || open == '"') {
			idx_t j = pos + 1;
			while (j < source.size()) {
				if (source[j] == open) {
					if (j + 1 < source.size() && source[j + 1] == open) {
						j += 2;
						continue;
					}
					break;
				}
				j++;
			}
			quoted = open == '`';
			pos = j + 1;
		} else {
			idx_t start = pos;
			while (pos < source.size() &&
			       (StringUtil::CharacterIsAlphaNumeric(source[pos]) || source[pos] == '_' ||
			        static_cast<unsigned char>(source[pos]) >= 0x80)) {
				pos++;
			}
			if (pos == start) {
				return false;
			}
			quoted = false;
		}
		if (part + 1 < parts) {
			skip_space();
			if (pos >= source.size() || source[pos] != '.') {
				return false;
			}
			pos++;
		}
	}
	return quoted;
}

struct RegexColumnContext {
	const string &source;
	bool case_insensitive;
};

//! A column reference that is a quoted regex column name (`(a)?+.+`, t.`(e|f)`)
bool IsRegexColumnRef(const RegexColumnContext &ctx, const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		return false;
	}
	auto &col = expr.Cast<ColumnRefExpression>();
	auto &names = col.ColumnNames();
	if (names.empty() || names.size() > 2 || !IsRegexColumnName(col.GetColumnName().GetIdentifierName())) {
		return false;
	}
	auto location = expr.GetQueryLocation();
	return location.IsValid() && LastNamePartBackquoted(ctx.source, location.offset, names.size());
}

//! The regex's key (SparkRegexColumnKey): the case flag, the pattern, the qualifier and where it was written (its
//! offset in this statement's text and the text's length), so two regexes of one statement (another qualifier, the
//! other branch of a UNION, a CTE) note their matches apart
string RegexColumnKey(const RegexColumnContext &ctx, const ColumnRefExpression &col) {
	string qualifier = col.ColumnNames().size() == 2 ? col.ColumnNames()[0].GetIdentifierName() : string();
	auto written_at = "\x1f" + qualifier + "\x1f" + to_string(col.GetQueryLocation().offset) + "/" +
	                  to_string(ctx.source.size());
	return SparkRegexColumnKey(ctx.case_insensitive, col.GetColumnName().GetIdentifierName(), written_at);
}

//! COLUMNS(list_filter([qualifier.]*, (c, i) -> system.spark.regex_column_match(c, key, i))): the columns of the
//! FROM clause (or of the qualified relation) whose names the regex matches, in their order and case
ExprPtr RegexColumnsStar(const RegexColumnContext &ctx, const ColumnRefExpression &col) {
	Identifier relation;
	if (col.ColumnNames().size() == 2) {
		relation = col.ColumnNames()[0];
	}
	vector<ExprPtr> match_args;
	match_args.push_back(make_uniq<ColumnRefExpression>(Identifier("__regex_column")));
	match_args.push_back(ConstantExpression::FromValue(Value(RegexColumnKey(ctx, col))));
	match_args.push_back(make_uniq<ColumnRefExpression>(Identifier("__regex_index")));
	auto lambda = make_uniq<LambdaExpression>(vector<string> {"__regex_column", "__regex_index"},
	                                          SparkCall("regex_column_match", std::move(match_args)));
	vector<ExprPtr> filter_args;
	filter_args.push_back(make_uniq<StarExpression>(relation));
	filter_args.push_back(std::move(lambda));
	auto star = make_uniq<StarExpression>(relation);
	star->IsColumnsMutable() = true;
	star->ExpressionMutable() = DuckCall("list_filter", std::move(filter_args));
	star->SetQueryLocation(col.GetQueryLocation());
	return std::move(star);
}

//! Spark's INVALID_USAGE_OF_STAR_OR_REGEX for a regex column name the analyzer cannot expand where it stands, raised
//! when the statement is bound
ExprPtr InvalidRegexUsage(const ColumnRefExpression &col, const string &where) {
	return SparkCall("analysis_error",
	                 ConstantExpression::FromValue(Value(StringUtil::Format(
	                     "[INVALID_USAGE_OF_STAR_OR_REGEX] Invalid usage of regular expression '%s' in %s.",
	                     col.GetColumnName().GetIdentifierName(), where))));
}

//! The regex column names inside a select-list item: an argument of a function expands into the matching columns
//! (Spark's expandStarExpression), anywhere else it is an error; subqueries are their own SELECTs
//! `label`: write a column named by the regex's marker instead (the copy the item's generated name is made from).
//! `inherited`: where a regex directly under `expr` would stand if `expr` is a wrapper the parser added (check_arg),
//! empty for a function's argument.
bool ExpandRegexColumnsIn(const RegexColumnContext &ctx, ExprPtr &expr, bool label, const string &inherited) {
	if (expr->GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return false;
	}
	// where a regex directly under expr stands: a function's argument (empty: expanded), or an operator or another
	// expression (an operator DuckDB writes as a function, +, -, *, /, %, is no function call in Spark)
	string where;
	if (expr->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = expr->Cast<FunctionExpression>();
		auto &name = func.FunctionName().GetIdentifierName();
		// argument conversions the parser wraps around an argument (as SparkNameText reads them)
		static const unordered_set<string> WRAPPERS = {
		    "as_sum_operand",   "check_arg",      "as_string",     "as_text_or_binary",   "as_int",
		    "as_double_param",  "as_binary",      "narrow_int",    "binary_collated",     "concat_ws_arg",
		    "by_filter",        "format_arg",     "filter_predicate", "collection_arg", "typed_collection", "json_tuple_arg", "null_test_operand",
		    "hof_null_guard", "spark_nondeterministic_value", "spark_nondeterministic_nullable", "null_type_literal"};
		// the operators the parser writes as functions of the spark schema (BinaryOperator, comparisons, unary minus),
		// by Spark's pretty names: Spark's arithmetic and comparisons are no function calls
		static const unordered_map<string, string> OPERATORS = {
		    {"add", "add"},           {"subtract", "subtract"},   {"multiply", "multiply"}, {"divide", "divide"},
		    {"remainder", "remainder"}, {"div", "div"},           {"concat_op", "concat"},  {"op_bit_and", "bitwiseand"},
		    {"op_bit_or", "bitwiseor"}, {"op_bit_xor", "bitwisexor"}, {"cmp_eq", "equalto"}, {"cmp_ne", "not"},
		    {"cmp_lt", "lessthan"},   {"cmp_le", "lessthanorequal"}, {"cmp_gt", "greaterthan"},
		    {"cmp_ge", "greaterthanorequal"}, {"cmp_nsafe", "equalnullsafe"}, {"negative", "negative"},
		    {"positive", "positive"}};
		bool spark_schema = StringUtil::CIEquals(func.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA);
		auto op = spark_schema ? OPERATORS.find(name) : OPERATORS.end();
		if (WRAPPERS.count(name) && spark_schema) {
			where = inherited;
		} else if (op != OPERATORS.end()) {
			where = "expression `" + op->second + "`";
		} else if (!name.empty() && !StringUtil::CharacterIsAlpha(name[0]) && name[0] != '_') {
			where = "expression `" + name + "`";
		}
	} else if (expr->GetExpressionType() != ExpressionType::OPERATOR_COALESCE) {
		where = "expression `" + StringUtil::Lower(ExpressionTypeToString(expr->GetExpressionType())) + "`";
	}
	bool found = false;
	auto visit = [&](ExprPtr &child, const string &child_where) {
		if (!IsRegexColumnRef(ctx, *child)) {
			found = ExpandRegexColumnsIn(ctx, child, label, child_where) || found;
			return;
		}
		found = true;
		auto &col = child->Cast<ColumnRefExpression>();
		if (!child_where.empty()) {
			if (!label) {
				child = InvalidRegexUsage(col, child_where);
			}
		} else if (label) {
			child = make_uniq<ColumnRefExpression>(Identifier(SparkRegexColumnNameMarker(RegexColumnKey(ctx, col))));
		} else {
			child = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_UNPACK, RegexColumnsStar(ctx, col));
		}
	};
	if (expr->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = expr->Cast<FunctionExpression>();
		for (auto &argument : func.GetArgumentsMutable()) {
			visit(argument.GetExpressionMutable(), where);
		}
		if (func.Filter()) {
			visit(func.FilterMutable(), "expression `filter`");
		}
		auto &arguments = func.GetArgumentsMutable();
		if (!label && arguments.size() == 1 && StringUtil::CIEquals(func.FunctionName().GetIdentifierName(), "count") &&
		    arguments[0].GetExpression().GetExpressionType() == ExpressionType::OPERATOR_UNPACK) {
			// count(`a|b`): count(a, b), the rows where every column has a value (with DISTINCT the distinct ones)
			auto columns = std::move(arguments[0].GetExpressionMutable());
			// (one star: DuckDB expands no second copy of it in an expression)
			ExprPtr counted = SparkCall(func.Distinct() ? "row_if_not_null" : "all_not_null", std::move(columns));
			arguments.clear();
			arguments.emplace_back(std::move(counted));
		}
		return found;
	}
	ParsedExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<ParsedExpression> &child) { visit(child, where); });
	if (label && found && expr->GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
		// (named as the call it was written as)
		expr = make_uniq<FunctionExpression>(Identifier("coalesce"),
		                                     std::move(expr->Cast<OperatorExpression>().GetChildrenMutable()));
	}
	return found;
}

//! spark.sql.parser.quotedRegexColumnNames=true (read when the statement is parsed, which a view captures like Spark's
//! view.sqlConfig): a backquoted name with a character other than a letter, a digit or `_` in the select list is a Java
//! regex over the column names (AstBuilder.visitColumnReference / visitDereference, UnresolvedRegex); elsewhere it is
//! a name. Returns the items it rewrote: a star (named by DuckDB, by the columns), or a call over an expansion with
//! the copy its generated name is made from (the regex's marker standing for the expanded columns, which
//! SparkResultNames writes in after binding).
bool ContainsRegexColumnRef(const RegexColumnContext &ctx, const ParsedExpression &expr) {
	if (IsRegexColumnRef(ctx, expr)) {
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return false;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		found = found || ContainsRegexColumnRef(ctx, child);
	});
	return found;
}

unordered_map<const ParsedExpression *, ExprPtr> ApplyQuotedRegexColumns(PEGTransformer &t, ParseResult &pr,
                                                                          SelectNode &select) {
	unordered_map<const ParsedExpression *, ExprPtr> expanded;
	auto source = t.token_iterator.Source();
	if (!source || !t.options.context) {
		return expanded;
	}
	// a backquote in this SELECT's text first (the setting is off by default; most statements have none)
	auto location = pr.GetLocation();
	idx_t begin = 0, end = source->size();
	if (location.IsValid() && location.length > 0 && location.offset < source->size()) {
		begin = location.offset;
		end = MinValue<idx_t>(source->size(), location.offset + location.length);
	}
	if (std::find(source->begin() + NumericCast<int64_t>(begin), source->begin() + NumericCast<int64_t>(end), '`') ==
	        source->begin() + NumericCast<int64_t>(end) ||
	    !SparkConfBool(*t.options.context, "spark.sql.parser.quotedRegexColumnNames")) {
		return expanded;
	}
	RegexColumnContext ctx {*source, !SparkConfBool(*t.options.context, "spark.sql.caseSensitive")};
	bool any = false;
	for (auto &item : select.select_list) {
		any = any || ContainsRegexColumnRef(ctx, *item);
	}
	if (!any) {
		return expanded;
	}
	for (auto &item : select.select_list) {
		if (!ContainsRegexColumnRef(ctx, *item)) {
			continue;
		}
		if (IsRegexColumnRef(ctx, *item)) {
			auto &col = item->Cast<ColumnRefExpression>();
			if (!item->GetAlias().empty()) {
				item = InvalidRegexUsage(col, "expression `alias`");
				continue;
			}
			item = RegexColumnsStar(ctx, col);
			expanded[item.get()] = nullptr;
			continue;
		}
		auto label = item->Copy();
		if (ExpandRegexColumnsIn(ctx, item, false, "expression `alias`")) {
			ExpandRegexColumnsIn(ctx, label, true, "expression `alias`");
			expanded[item.get()] = std::move(label);
		}
	}
	return expanded;
}

//! grouping() / grouping_id() in `expr`, outside subqueries (they belong to the subquery's own aggregate)
bool ContainsGroupingFunction(const ParsedExpression &expr) {
	if (expr.GetExpressionType() == ExpressionType::GROUPING_FUNCTION) {
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return false;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		found = found || ContainsGroupingFunction(child);
	});
	return found;
}

[[noreturn]] void ThrowGroupingWithoutGroupingSets() {
	throw BinderException("[UNSUPPORTED_GROUPING_EXPRESSION] grouping()/grouping_id() can only be used with "
	                      "GroupingSets/Cube/Rollup.");
}

//! The SELECT nodes with a GROUP BY (SimpleSelectPost), and whether it has GROUPING SETS, ROLLUP or CUBE, for their
//! ORDER BY (attached after the node, SelectStatementInternalPost). A node passes SimpleSelectPost before it reaches
//! SelectStatementInternalPost, which replaces any entry a freed node left at its address.
unordered_map<const SelectNode *, pair<const PEGTransformer *, bool>> &GroupByNodes() {
	static thread_local unordered_map<const SelectNode *, pair<const PEGTransformer *, bool>> nodes;
	return nodes;
}

//! grouping() / grouping_id() calls transformed in the current statement (GroupingPost): without one the GROUP BY
//! checks of SimpleSelectPost have nothing to find
idx_t &GroupingCallsSeen() {
	static thread_local idx_t count = 0;
	return count;
}

//! GROUP BY a, b GROUPING SETS (...): the tokenizer writes GROUP BY GROUPING SETS (...), __spark_grouping_list(a, b).
//! The listed expressions become the grouping columns in their order (grouping__id), and a set does not contain a column
//! it does not name (NULL there, Spark's Expand). A set naming an unlisted expression adds it as a grouping column.
void SparkGroupingList(SelectNode &select, bool group_by_ordinal) {
	auto &groups = select.groups;
	optional_idx marker;
	for (idx_t i = 0; i < groups.group_expressions.size(); i++) {
		auto &expr = *groups.group_expressions[i];
		if (expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
		    expr.Cast<FunctionExpression>().FunctionName().GetIdentifierName() == "__spark_grouping_list") {
			marker = i;
		}
	}
	if (!marker.IsValid()) {
		return;
	}
	auto list = std::move(groups.group_expressions[marker.GetIndex()]->Cast<FunctionExpression>().ChildrenMutable());
	// GROUP BY 1, 2 GROUPING SETS ((1)): an ordinal is the select item it names (SubstituteUnresolvedOrdinals), so that
	// the sets match the list and grouping() reads a grouping column
	auto ordinal = [&](unique_ptr<ParsedExpression> &expr) {
		if (!group_by_ordinal || expr->GetExpressionClass() != ExpressionClass::CONSTANT) {
			return;
		}
		auto value = expr->Cast<ConstantExpression>().GetLiteral().ToValue();
		if (!value.type().IsIntegral() || value.IsNull()) {
			return;
		}
		auto position = value.GetValue<int64_t>();
		if (position < 1 || position > int64_t(select.select_list.size()) ||
		    select.select_list[position - 1]->GetExpressionClass() == ExpressionClass::STAR) {
			return;
		}
		expr = select.select_list[position - 1]->Copy();
		expr->ClearAlias();
	};
	for (auto &item : list) {
		ordinal(item);
	}
	for (idx_t i = 0; i < groups.group_expressions.size(); i++) {
		if (i != marker.GetIndex()) {
			ordinal(groups.group_expressions[i]);
		}
	}
	vector<unique_ptr<ParsedExpression>> expressions;
	vector<idx_t> remap(groups.group_expressions.size(), DConstants::INVALID_INDEX);
	for (auto &item : list) {
		expressions.push_back(std::move(item));
	}
	for (idx_t i = 0; i < groups.group_expressions.size(); i++) {
		if (i == marker.GetIndex()) {
			continue;
		}
		for (idx_t k = 0; k < expressions.size(); k++) {
			if (expressions[k]->Equals(*groups.group_expressions[i])) {
				remap[i] = k;
				break;
			}
		}
		if (remap[i] == DConstants::INVALID_INDEX) {
			// a set that names an expression the list does not have: it is a grouping column of its own
			remap[i] = expressions.size();
			expressions.push_back(std::move(groups.group_expressions[i]));
		}
	}
	for (auto &set : groups.grouping_sets) {
		GroupingSet mapped;
		for (auto index : set) {
			if (index != marker.GetIndex()) {
				mapped.insert(ProjectionIndex(remap[index]));
			}
		}
		set = std::move(mapped);
	}
	groups.group_expressions = std::move(expressions);
	if (groups.grouping_sets.size() == 1 && !groups.grouping_sets[0].empty() &&
	    groups.grouping_sets[0].size() < groups.group_expressions.size()) {
		// DuckDB plans a single grouping set as GROUP BY of every grouping column (the others would not be NULL):
		// GROUPING SETS ((a), ()) without the row of () (where grouping(a) = 1)
		auto first = groups.grouping_sets[0].begin()->GetIndex();
		groups.grouping_sets.emplace_back();
		auto grouping = make_uniq<OperatorExpression>(ExpressionType::GROUPING_FUNCTION);
		grouping->GetChildrenMutable().push_back(groups.group_expressions[first]->Copy());
		ExprPtr keep = make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL, std::move(grouping),
		                                               ConstantExpression::Integer(0));
		if (select.having) {
			keep = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(select.having),
			                                        std::move(keep));
		}
		select.having = std::move(keep);
	}
}

//! Hive's virtual column `grouping__id` (Spark's VirtualColumn.hiveGroupingIdName) in a query with GROUPING SETS,
//! ROLLUP or CUBE: grouping_id() of every GROUP BY expression (outside subqueries)
void ReplaceGroupingIdColumn(ExprPtr &expr, const SelectNode &select, bool select_item = false) {
	if (!expr || expr->GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return;
	}
	if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &column = expr->Cast<ColumnRefExpression>();
		if (column.ColumnNames().size() == 1 && StringUtil::CIEquals(column.GetColumnName().GetIdentifierName(), "grouping__id")) {
			auto grouping = make_uniq<OperatorExpression>(ExpressionType::GROUPING_FUNCTION);
			for (auto &group : select.groups.group_expressions) {
				grouping->GetChildrenMutable().push_back(group->Copy());
			}
			auto alias = expr->GetAlias();
			expr = SparkCall("grouping_id_result", std::move(grouping));
			if (!alias.empty() || select_item) {
				expr->SetAlias(alias.empty() ? Identifier("grouping__id") : alias);
			}
		}
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(*expr, [&](ExprPtr &child) { ReplaceGroupingIdColumn(child, select); });
}

unique_ptr<SelectStatement> SimpleSelectPost(PEGTransformer &t, ParseResult &pr, unique_ptr<SelectStatement> statement,
                                             idx_t) {
	// generated names read how calls were written, and the session time zone
	NamingTokensScope naming_tokens(&t.token_iterator, t.options.context.get());
	shared_ptr<SparkWrittenNamesState> names_state;
	if (t.options.context) {
		names_state = t.options.context->registered_state->GetOrCreate<SparkWrittenNamesState>("spark_written_names");
	}
	bool grouping_sets_syntax = false;
	if (statement->node && statement->node->type == QueryNodeType::SELECT_NODE) {
		auto &select = statement->node->Cast<SelectNode>();
		GroupByNodes().erase(&select);
		SparkGroupingList(select, !t.options.context || SparkConfBool(*t.options.context, "spark.sql.groupByOrdinal"));
		bool grouping_calls = GroupingCallsSeen() > 0;
		if (grouping_calls && select.groups.group_expressions.empty() && select.groups.grouping_sets.empty()) {
			// an aggregate without GROUP BY has no grouping sets either
			for (auto &item : select.select_list) {
				if (ContainsGroupingFunction(*item)) {
					ThrowGroupingWithoutGroupingSets();
				}
			}
			if (select.having && ContainsGroupingFunction(*select.having)) {
				ThrowGroupingWithoutGroupingSets();
			}
		}
		if (!select.groups.group_expressions.empty()) {
			bool grouping_sets = HasGroupingSetsSyntax(pr);
			grouping_sets_syntax = grouping_sets;
			if (grouping_sets) {
				for (auto &item : select.select_list) {
					ReplaceGroupingIdColumn(item, select, true);
				}
				ReplaceGroupingIdColumn(select.having, select);
			} else if (grouping_calls) {
				// Spark's ResolveGroupingAnalytics: grouping() / grouping_id() need GROUPING SETS, ROLLUP or CUBE
				for (auto &item : select.select_list) {
					if (ContainsGroupingFunction(*item)) {
						ThrowGroupingWithoutGroupingSets();
					}
				}
				if (select.having && ContainsGroupingFunction(*select.having)) {
					ThrowGroupingWithoutGroupingSets();
				}
			}
			GroupByNodes()[&select] = make_pair(&t, grouping_sets);
		}
		auto regex_items = ApplyQuotedRegexColumns(t, pr, select);
		if (select.having && t.options.context &&
		    SparkConfBool(*t.options.context, "spark.sql.legacy.parser.havingWithoutGroupByAsWhere")) {
			HavingWithoutGroupByAsWhere(select);
		}
		for (auto &group : select.groups.group_expressions) {
			IntMinAsPosition(group);
		}
		if (select.from_table) {
			NamePivotAggregates(*select.from_table);
			OrderUsingSideStars(select);
		}
		unordered_set<string> enclosing;
		if (select.from_table) {
			FromQualifiers(*select.from_table, enclosing);
		}
		EnclosingQualifiersScope enclosing_scope(&enclosing);
		if (t.options.context && SparkConfBool(*t.options.context, "spark.sql.stableDerivedColumnAlias.enabled")) {
			ApplyStableDerivedAliases(t, pr, select);
		}
		// not in AliasedExpression: a PIVOT aggregate takes its column names from the pivot values only
		for (auto &bound_item : select.select_list) {
			if (!bound_item->GetAlias().empty()) {
				continue;
			}
			ExprPtr caller;
			auto regex_item = regex_items.find(bound_item.get());
			if (regex_item != regex_items.end()) {
				if (!regex_item->second) {
					continue; // a star: DuckDB names the columns
				}
				caller = std::move(regex_item->second);
			}
			if (ContainsLiteralDayGuard(caller ? *caller : *bound_item)) {
				if (!caller) {
					caller = bound_item->Copy();
				}
				RestoreLiteralDayArguments(caller);
			}
			auto &item = caller ? caller : bound_item;
			if (item->GetAlias().empty()) {
				SetSumColumnName(*item);
			}
			if (item->GetAlias().empty()) {
				SetStatAggregateColumnName(*item);
			}
			// Catalyst's ResolveAliases keeps the attribute name for a cast directly on a column; a struct field
			// (s.f) is no attribute, the cast is named by its text (CAST(s.f AS STRING))
			if (item->GetAlias().empty()) {
				auto column = DirectCastColumn(*item);
				if (column && ColumnFieldAccessStart(*column) == DConstants::INVALID_INDEX) {
					item->SetAlias(column->GetColumnName());
				}
			}
			// (window_time(w) is a column by then: ResolveWindowTime computes it below the projection)
			if (item->GetAlias().empty() && item->GetExpressionClass() == ExpressionClass::FUNCTION) {
				auto &cast = item->Cast<FunctionExpression>();
				auto &args = cast.GetArguments();
				if (cast.GetQualifiedName().Schema() == Identifier(SPARK_SCHEMA) &&
				    (cast.FunctionName() == "cast_value" || cast.FunctionName() == "try_cast_value") && !args.empty() &&
				    args[0].GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION &&
				    args[0].GetExpression().Cast<FunctionExpression>().FunctionName() == "window_time") {
					string name;
					if (SparkNameText(args[0].GetExpression(), name)) {
						item->SetAlias(Identifier(name));
					}
				}
			}
			string text;
			if (item->GetAlias().empty() && !(select.having && HasSubquery(*select.having))) {
				SetGeneratedColumnName(*item);
			}
			if (item->GetAlias().empty() && t.options.context && IsSubstituteLiteral(*item, text)) {
				// Spark names the column by the substituted text (an empty one as SELECT '' is: no alias can be empty)
				auto value = SparkSubstituteVariables(*t.options.context, text);
				if (value.empty()) {
					item = ConstantExpression::String(value);
					SetGeneratedColumnName(*item);
				} else {
					item->SetAlias(Identifier(value));
				}
			} else if (item->GetAlias().empty() && t.options.context && ContainsSubstituteLiteral(*item)) {
				item->SetAlias(Identifier(SubstitutedItemName(*t.options.context, *item)));
			}
			if (item->GetAlias().empty() && ContainsWindowOrFilterLabelRewrite(*item)) {
				auto label = item->Copy();
				RestoreWindowOrFilterLabel(*label);
				item->SetAlias(Identifier(label->GetName()));
			}
			if (caller) {
				bound_item->SetAlias(Identifier(caller->GetName()));
			}
		}
		if (KeepWrittenColumnNames(select, !select.groups.group_expressions.empty() && grouping_sets_syntax) &&
		    names_state) {
			names_state->NoteAliases();
		}
		StripNestedWrittenColumnNames(statement->node->Cast<SelectNode>());
		PlaceWindowHaving(select, grouping_sets_syntax);
		LiftNestedWindows(select);
		CombineGenerators(select);
	}
	return statement;
}

//! The lexical Spark settings (spark.sql.parser.escapedStringLiterals, spark.sql.ansi.doubleQuotedIdentifiers) are
//! Spark parser switches, but the tokenizer has no connection to read them from. When one is on and the statement's
//! text has what it changes (a backslash or a raw literal; a double quote), the statement is parsed again with the
//! switch in effect for the tokenizer. Returns the statement parsed again, or nullptr when that is not needed.
unique_ptr<SQLStatement> ReparseWithLexSettings(PEGTransformer &t, ParseResult &pr, const SQLStatement &statement) {
	if (!t.options.context || (SparkCurrentLexFlags() & SPARK_LEX_REPARSE)) {
		return nullptr;
	}
	auto &context = *t.options.context;
	int flags = 0;
	if (SparkConfBool(context, "spark.sql.parser.escapedStringLiterals")) {
		flags |= SPARK_LEX_ESCAPED_STRING_LITERALS;
	}
	if (SparkAnsiEnabled(context) && SparkConfBool(context, "spark.sql.ansi.doubleQuotedIdentifiers")) {
		flags |= SPARK_LEX_DOUBLE_QUOTED_IDENTIFIERS;
	}
	if (SparkConfBool(context, "spark.sql.legacy.fromDayTimeString.enabled")) {
		flags |= SPARK_LEX_LEGACY_DAY_TIME;
	}
	if (SparkConfBool(context, "spark.sql.legacy.keepPartitionSpecAsStringLiteral")) {
		flags |= SPARK_LEX_KEEP_PARTITION_SPEC;
	}
	if (SparkConfBool(context, "spark.sql.legacy.parseNullPartitionSpecAsStringLiteral")) {
		flags |= SPARK_LEX_NULL_PARTITION_SPEC_STRING;
	}
	auto source = t.token_iterator.Source();
	auto location = pr.GetLocation();
	// ${...} outside a string literal (the tokenizer's placeholder): Spark substitutes the text before parsing it
	// (only for the statement that starts its tokenized span: a nested CTAS / PREPARE body is parsed with the outer
	// statement; the span, not the parse result's extent, which rewritten tokens can shrink or stretch)
	idx_t span_end = 0;
	bool own_span = location.IsValid() && SparkStatementSpan(source.get(), location.offset, span_end);
	auto variables = own_span ? SparkPendingVariables(source.get(), location.offset, span_end) : vector<pair<idx_t, idx_t>>();
	bool substitute = !variables.empty() && SparkConfBool(context, "spark.sql.variable.substitute");
	if ((flags == 0 && !substitute) || !source || !location.IsValid() || location.offset > source->size()) {
		return nullptr;
	}
	// a token the tokenizer rewrote can be longer than the text it replaced (an interval literal's converted string),
	// so the statement's extent can reach past the source: the statement then ends with the source (a following
	// statement in the same text is told apart below by its kind)
	auto text = source->substr(location.offset, MinValue<idx_t>(location.length, source->size() - location.offset));
	bool affected = substitute;
	if (substitute && span_end <= source->size() && span_end > location.offset) {
		text = source->substr(location.offset, span_end - location.offset);
	}
	if (substitute) {
		// the references outside string literals only (a literal's are substituted when the statement runs), from the
		// last so that the earlier offsets stay valid
		for (idx_t v = variables.size(); v-- > 0;) {
			auto offset = variables[v].first - location.offset, length = variables[v].second;
			if (offset + length <= text.size()) {
				auto value = SparkSubstituteVariables(context, text.substr(offset, length));
				text.replace(offset, length, value);
			}
		}
	}
	if (flags & SPARK_LEX_ESCAPED_STRING_LITERALS) {
		for (idx_t i = 0; i < text.size() && !affected; i++) {
			affected = text[i] == '\\' || ((text[i] == 'r' || text[i] == 'R') && i + 1 < text.size() &&
			                                (text[i + 1] == '\'' || text[i + 1] == '"'));
		}
	}
	if (flags & SPARK_LEX_DOUBLE_QUOTED_IDENTIFIERS) {
		affected = affected || text.find('"') != string::npos;
	}
	if (flags & SPARK_LEX_LEGACY_DAY_TIME) {
		affected = affected || StringUtil::Lower(text).find("interval") != string::npos;
	}
	if (flags & (SPARK_LEX_KEEP_PARTITION_SPEC | SPARK_LEX_NULL_PARTITION_SPEC_STRING)) {
		affected = affected || StringUtil::Lower(text).find("partition") != string::npos;
	}
	if (!affected) {
		return nullptr;
	}
	auto options = t.options;
	if (!options.compiled_grammar) {
		return nullptr;
	}
	Parser parser(options);
	{
		SparkPendingStateGuard pending;
		SparkLexFlagsGuard guard(flags | SPARK_LEX_REPARSE);
		parser.ParseQuery(text);
		if (substitute && SparkTokenizedStatements() > 1) {
			// a value with a ';' outside its literals: Spark parses the substituted text as one statement
			throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near ';'.");
		}
	}
	// a statement the tokenizer splits into several (INSERT OVERWRITE is an INSERT that is only bound, a DELETE and an
	// INSERT) has the text of the whole: this statement is the one of its kind with the same shape (its text with the
	// string literals, which the lexical settings change, left out)
	auto shape = [](const string &text) {
		string out;
		for (idx_t k = 0; k < text.size(); k++) {
			if (text[k] != '\'') {
				out += text[k];
				continue;
			}
			out += "''";
			for (k++; k < text.size(); k++) {
				if (text[k] == '\'' && k + 1 < text.size() && text[k + 1] == '\'') {
					k++;
				} else if (text[k] == '\'') {
					break;
				}
			}
		}
		return out;
	};
	optional_idx match;
	idx_t same_kind = 0;
	for (idx_t i = 0; i < parser.statements.size(); i++) {
		if (parser.statements[i]->type == statement.type) {
			same_kind++;
			match = i;
		}
	}
	if (same_kind > 1) {
		match = optional_idx();
		auto original = shape(statement.ToString());
		for (idx_t i = 0; i < parser.statements.size() && !match.IsValid(); i++) {
			if (parser.statements[i]->type == statement.type && shape(parser.statements[i]->ToString()) == original) {
				match = i;
			}
		}
	}
	if (!match.IsValid()) {
		throw NotImplementedException("[UNSUPPORTED_FEATURE] spark_dialect cannot apply %s to this statement",
		                              substitute ? "spark.sql.variable.substitute"
		                              : (flags & SPARK_LEX_ESCAPED_STRING_LITERALS) ? "spark.sql.parser.escapedStringLiterals"
		                              : (flags & SPARK_LEX_DOUBLE_QUOTED_IDENTIFIERS)
		                                  ? "spark.sql.ansi.doubleQuotedIdentifiers"
		                              : (flags & SPARK_LEX_LEGACY_DAY_TIME) ? "spark.sql.legacy.fromDayTimeString.enabled"
		                                                                    : "the partition spec settings");
	}
	return std::move(parser.statements[match.GetIndex()]);
}

//! spark.sql.ansi.enforceReservedKeywords (with ANSI mode): Spark's parser takes none of the SQL:2016 reserved words
//! (the keywords outside its ansiNonReserved list, found by asking Spark 3.5 which words it rejects as an alias and as
//! a column name) as an identifier unless it is quoted. The grammar is DuckDB's, compiled once: the parsed statement is
//! checked for a word it took as an identifier (an identifier, or a keyword under a rule that admits keywords as
//! names) that is reserved and was written without quotes.
void CheckReservedIdentifiers(PEGTransformer &t, ParseResult &pr) {
	// reserved words Spark's grammar takes as a function name, and as an expression without parentheses
	static const unordered_set<string> CALLS = {"LEFT", "RIGHT", "FILTER", "PERCENTILE_CONT", "PERCENTILE_DISC", "CAST"};
	static const unordered_set<string> BARE = {"CURRENT_DATE", "CURRENT_TIMESTAMP", "CURRENT_USER", "USER"};
	auto source = t.token_iterator.Source();
	if (!source) {
		return;
	}
	auto check = [&](const string &word, const ParseResult &result) {
		auto upper = StringUtil::Upper(word);
		if (!SparkAnsiReservedKeyword(upper)) {
			return;
		}
		auto location = result.GetLocation();
		if (!location.IsValid() || location.offset + word.size() > source->size() ||
		    !StringUtil::CIEquals(source->substr(location.offset, word.size()), word)) {
			// quoted, or a token a rewrite of the tokenizer added
			return;
		}
		idx_t next = location.offset + word.size();
		while (next < source->size() && StringUtil::CharacterIsSpace((*source)[next])) {
			next++;
		}
		bool call = next < source->size() && (*source)[next] == '(';
		if ((call && CALLS.count(upper)) || (!call && BARE.count(upper))) {
			return;
		}
		throw ParserException(location, "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s': a reserved keyword "
		                                "(spark.sql.ansi.enforceReservedKeywords)",
		                      word);
	};
	std::function<void(ParseResult &, bool)> visit = [&](ParseResult &node, bool keyword_as_name) {
		auto &name = node.Name();
		// the keyword classes the grammar takes as a name (ColLabel, ColId, function and type names); a rule such as
		// AllKeyword or DistinctKeyword is grammar, not a name (UNION ALL, count(DISTINCT x))
		static const unordered_set<string> NAME_KEYWORDS = {"UnreservedKeyword", "ColumnNameKeyword", "FuncNameKeyword",
		                                                    "TypeNameKeyword",   "ReservedKeyword",   "BareLabelKeyword",
		                                                    "DefArgKeyword",     "TypeFuncKeyword"};
		keyword_as_name = keyword_as_name || NAME_KEYWORDS.count(name);
		if (name == "SpKeywordFunction") {
			// any(x) / some(x): function names to Spark, which are reserved words
			vector<string> tokens;
			CollectTokens(node, tokens);
			if (!tokens.empty() && (StringUtil::CIEquals(tokens[0], "ANY") || StringUtil::CIEquals(tokens[0], "SOME"))) {
				throw ParserException(node.GetLocation(), "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s': a reserved "
				                                          "keyword (spark.sql.ansi.enforceReservedKeywords)",
				                      tokens[0]);
			}
		}
		switch (node.type) {
		case ParseResultType::IDENTIFIER:
			check(node.Cast<IdentifierParseResult>().identifier.GetIdentifierName(), node);
			break;
		case ParseResultType::KEYWORD:
			if (keyword_as_name) {
				check(node.Cast<KeywordParseResult>().keyword, node);
			}
			break;
		case ParseResultType::CHOICE:
			visit(node.Cast<ChoiceParseResult>().GetResult(), keyword_as_name);
			break;
		case ParseResultType::OPTIONAL:
			if (node.Cast<OptionalParseResult>().HasResult()) {
				visit(OptionalValue(node), keyword_as_name);
			}
			break;
		case ParseResultType::LIST:
			for (auto &child : node.Cast<ListParseResult>().GetChildren()) {
				visit(child.get(), keyword_as_name);
			}
			break;
		case ParseResultType::REPEAT:
			for (auto &child : node.Cast<RepeatParseResult>().GetChildren()) {
				visit(child.get(), keyword_as_name);
			}
			break;
		default:
			break;
		}
	};
	visit(pr, false);
}

//! Statement: the statement's entry in the written-names state (see SparkWrittenNamesState)
unique_ptr<SQLStatement> StatementPost(PEGTransformer &t, ParseResult &pr, unique_ptr<SQLStatement> statement, idx_t) {
	// (entries of set operation branches, which SelectStatementInternalPost does not see, end with the statement)
	GroupByNodes().clear();
	GroupingCallsSeen() = 0;
	if (auto reparsed = ReparseWithLexSettings(t, pr, *statement)) {
		// parsed again (including this hook, which kept the written-names entry)
		return reparsed;
	}
	{
		// a double-quoted text where Spark wants a name: a string to Spark's lexer (no reparse under
		// spark.sql.ansi.doubleQuotedIdentifiers made it a name)
		auto location = pr.GetLocation();
		string text;
		if (location.IsValid() &&
		    SparkPendingQuotedName(t.token_iterator.Source().get(), location.offset, location.offset + location.length, text)) {
			throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", text);
		}
		idx_t span_end = 0;
		if (location.IsValid() && SparkStatementSpan(t.token_iterator.Source().get(), location.offset, span_end) &&
		    !SparkPendingVariables(t.token_iterator.Source().get(), location.offset, span_end).empty()) {
			// ${...} outside a literal that was not substituted (spark.sql.variable.substitute off, or a reference
			// that does not resolve): Spark's parser sees the `$`
			throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near '$'.");
		}
	}
	if (statement->type == StatementType::CREATE_STATEMENT) {
		// CREATE VIEW v("c1"): a double-quoted column name the tokenizer passed on (it is a string to Spark's lexer
		// unless spark.sql.ansi.doubleQuotedIdentifiers, which parsed the statement again above)
		auto &info = *statement->Cast<CreateStatement>().info;
		if (info.type == CatalogType::VIEW_ENTRY) {
			for (auto &alias : info.Cast<CreateViewInfo>().aliases) {
				auto &name = alias.GetIdentifierName();
				if (StringUtil::StartsWith(name, SPARK_QUOTED_VIEW_COLUMN)) {
					throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near '\"%s\"'",
					                      name.substr(strlen(SPARK_QUOTED_VIEW_COLUMN)));
				}
			}
		}
	}
	if (t.options.context && SparkAnsiEnabled(*t.options.context) &&
	    SparkConfBool(*t.options.context, "spark.sql.ansi.enforceReservedKeywords")) {
		CheckReservedIdentifiers(t, pr);
	}
	if (t.options.context) {
		SparkConfTrackStatements(*t.options.context);
		SparkTrackErrorClasses(*t.options.context);
		t.options.context->registered_state->GetOrCreate<SparkWrittenNamesState>("spark_written_names")
		    ->StatementParsed();
	}
	return statement;
}

template <class T>
T NestedStatementPost(PEGTransformer &t, ParseResult &, T result, idx_t) {
	if (t.options.context) {
		t.options.context->registered_state->GetOrCreate<SparkWrittenNamesState>("spark_written_names")
		    ->NestedStatementParsed();
	}
	return result;
}

//! PrepareStatement: Spark substitutes ${...} when it parses, so a prepared SELECT keeps the values (and, with
//! them, the column names) of its preparation
unique_ptr<SQLStatement> PreparePost(PEGTransformer &t, ParseResult &pr, unique_ptr<SQLStatement> statement, idx_t) {
	if (statement->type == StatementType::PREPARE_STATEMENT && t.options.context) {
		auto &prepare = statement->Cast<PrepareStatement>();
		if (prepare.statement && prepare.statement->type == StatementType::SELECT_STATEMENT) {
			auto &select = prepare.statement->Cast<SelectStatement>();
			if (select.node) {
				auto &context = *t.options.context;
				ParsedExpressionIterator::EnumerateQueryNodeChildren(*select.node,
				                                                     [&](unique_ptr<ParsedExpression> &child) {
					                                                     if (child) {
						                                                     FreezeSubstitutions(context, child);
					                                                     }
				                                                     });
			}
		}
	}
	return NestedStatementPost<unique_ptr<SQLStatement>>(t, pr, std::move(statement), 0);
}

//! SelectStatementInternal: ORDER BY references to qualified columns hidden by the select list (LiftOrderByReferences)
string SingleFromQualifier(SelectNode &select);

//! If several projected attributes are named x, Spark retries ORDER BY x against the input.
//! A single projected cast named x, on the other hand, sorts by the cast value.
void ResolveCastOrderNames(SelectNode &select) {
	if (select.modifiers.empty()) {
		return;
	}
	auto qualifier = SingleFromQualifier(select);
	if (qualifier.empty()) {
		return;
	}
	identifier_map_t<idx_t> counts;
	identifier_set_t cast_names;
	for (auto &item : select.select_list) {
		if (item->GetExpressionClass() == ExpressionClass::COLUMN_REF && !item->HasAlias()) {
			++counts[item->Cast<ColumnRefExpression>().GetColumnName()];
		} else if (item->HasAlias()) {
			++counts[item->GetAlias()];
			auto column = DirectCastColumn(*item);
			if (column && column->GetColumnName() == item->GetAlias()) {
				cast_names.insert(item->GetAlias());
			}
		}
	}
	for (auto &modifier : select.modifiers) {
		if (modifier->type != ResultModifierType::ORDER_MODIFIER) {
			continue;
		}
		for (auto &order : modifier->Cast<OrderModifier>().orders) {
			if (order.expression->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
				continue;
			}
			auto &ref = order.expression->Cast<ColumnRefExpression>();
			auto name = ref.GetColumnName();
			if (!ref.IsQualified() && cast_names.count(name) && counts[name] > 1) {
				order.expression = make_uniq<ColumnRefExpression>(name, Identifier(qualifier));
			}
		}
	}
}

//! ORDER BY all with a select item named `all`: Spark's ResolveReferencesInSort takes the select output first (a
//! column of that name in FROM included). DuckDB's Spark mode reads a lone `all` without a FROM column as ORDER BY
//! ALL, so the item is named here: a copy of its expression, or its position in a set operation.
void OrderByAllAlias(QueryNode &node) {
	OrderModifier *order = nullptr;
	for (auto &modifier : node.modifiers) {
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			order = &modifier->Cast<OrderModifier>();
		}
	}
	if (!order || order->orders.size() != 1 ||
	    order->orders[0].expression->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		return;
	}
	auto &colref = order->orders[0].expression->Cast<ColumnRefExpression>();
	if (colref.IsQualified() || !StringUtil::CIEquals(colref.GetColumnName().GetIdentifierName(), "all")) {
		return;
	}
	QueryNode *first = &node;
	while (first->type == QueryNodeType::SET_OPERATION_NODE && !first->Cast<SetOperationNode>().children.empty()) {
		first = first->Cast<SetOperationNode>().children[0].get();
	}
	if (first->type != QueryNodeType::SELECT_NODE) {
		return;
	}
	auto &select_list = first->Cast<SelectNode>().select_list;
	for (idx_t i = 0; i < select_list.size(); i++) {
		if (!StringUtil::CIEquals(select_list[i]->GetAlias().GetIdentifierName(), "all")) {
			continue;
		}
		if (first == &node) {
			auto copy = select_list[i]->Copy();
			copy->ClearAlias();
			order->orders[0].expression = std::move(copy);
		} else {
			order->orders[0].expression = ConstantExpression::Integer(NumericCast<int32_t>(i + 1));
		}
		return;
	}
}

void StrictJoinConditions(TableRef &ref);
void StrictCheckOrderBy(SelectNode &node);

unique_ptr<SelectStatement> SelectStatementInternalPost(PEGTransformer &t, ParseResult &,
                                                        unique_ptr<SelectStatement> statement, idx_t) {
	if (statement->node) {
		IntMinAsPosition(*statement->node);
		OrderByAllAlias(*statement->node);
	}
	if (statement->node) {
		// both dialects (owner decision D11 for the lenient one): an ON condition that is not a boolean is Spark's
		// JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE (spark.join_condition), also in a branch of a set operation
		std::function<void(QueryNode &)> join_conditions = [&](QueryNode &node) {
			if (node.type == QueryNodeType::SELECT_NODE && node.Cast<SelectNode>().from_table) {
				StrictJoinConditions(*node.Cast<SelectNode>().from_table);
			} else if (node.type == QueryNodeType::SET_OPERATION_NODE) {
				for (auto &child : node.Cast<SetOperationNode>().children) {
					if (child) {
						join_conditions(*child);
					}
				}
			}
		};
		join_conditions(*statement->node);
	}
	if (statement->node && statement->node->type == QueryNodeType::SELECT_NODE) {
		// both dialects (owner decision D11 for the lenient one): ORDER BY a name two FROM tables give the select list
		StrictCheckOrderBy(statement->node->Cast<SelectNode>());
	}
	if (statement->node) {
		// ORDER BY / LIMIT / OFFSET are attached after SimpleSelect: their subqueries' names are not visible either
		ParsedExpressionIterator::EnumerateQueryNodeModifiers(*statement->node, [&](unique_ptr<ParsedExpression> &child) {
			if (child) {
				StripSubqueryColumnNames(*child);
			}
		});
	}
	if (statement->node && statement->node->type == QueryNodeType::SELECT_NODE) {
		auto &select = statement->node->Cast<SelectNode>();
		auto entry = GroupByNodes().find(&select);
		if (entry != GroupByNodes().end() && entry->second.first == &t) {
			bool grouping_sets = entry->second.second;
			GroupByNodes().erase(entry);
			for (auto &modifier : statement->node->modifiers) {
				if (modifier->type != ResultModifierType::ORDER_MODIFIER) {
					continue;
				}
				for (auto &order : modifier->Cast<OrderModifier>().orders) {
					if (grouping_sets) {
						ReplaceGroupingIdColumn(order.expression, select);
					} else if (order.expression && ContainsGroupingFunction(*order.expression)) {
						ThrowGroupingWithoutGroupingSets();
					}
				}
			}
		}
	}
	if (statement->node && statement->node->type == QueryNodeType::SELECT_NODE) {
		ResolveCastOrderNames(statement->node->Cast<SelectNode>());
		LiftOrderByReferences(statement->node->Cast<SelectNode>());
	}
	return statement;
}

//! The output name of a select-list item when the parser knows it (an alias, a column reference), else empty
string KnownOutputName(ParsedExpression &item) {
	if (!item.GetAlias().empty()) {
		return item.GetAlias().GetIdentifierName();
	}
	if (item.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		return item.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
	}
	return "";
}

//! Table names and aliases of a FROM clause (lower case)
void CollectFromNames(TableRef &ref, unordered_set<string> &names) {
	if (ref.type == TableReferenceType::JOIN) {
		auto &join = ref.Cast<JoinRef>();
		if (join.left) {
			CollectFromNames(*join.left, names);
		}
		if (join.right) {
			CollectFromNames(*join.right, names);
		}
		return;
	}
	if (!ref.alias.empty()) {
		names.insert(StringUtil::Lower(ref.alias.GetIdentifierName()));
	} else if (ref.type == TableReferenceType::BASE_TABLE) {
		names.insert(StringUtil::Lower(ref.Cast<BaseTableRef>().Table().GetIdentifierName()));
	}
}

//! A USING or NATURAL join merges the join columns into one, so a name of both sides is not ambiguous in Spark
bool HasUsingOrNaturalJoin(TableRef &ref) {
	if (ref.type != TableReferenceType::JOIN) {
		return false;
	}
	auto &join = ref.Cast<JoinRef>();
	if (!join.using_columns.empty() || join.ref_type == JoinRefType::NATURAL) {
		return true;
	}
	return (join.left && HasUsingOrNaturalJoin(*join.left)) || (join.right && HasUsingOrNaturalJoin(*join.right));
}

//! The column names (last part, also of a qualified reference) `expr` refers to, not inside subqueries
void CollectColumnNames(ParsedExpression &expr, vector<string> &names) {
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return;
	}
	if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		names.push_back(expr.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(expr,
	                                            [&](ParsedExpression &child) { CollectColumnNames(child, names); });
}

//! The unqualified column names `expr` refers to (not inside subqueries)
void CollectUnqualifiedNames(ParsedExpression &expr, vector<string> &names) {
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return;
	}
	if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &ref = expr.Cast<ColumnRefExpression>();
		if (!ref.IsQualified()) {
			names.push_back(ref.GetColumnName().GetIdentifierName());
		}
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(expr,
	                                            [&](ParsedExpression &child) { CollectUnqualifiedNames(child, names); });
}

//! Spark 3.5's aggregate functions, as written in a query
bool IsSparkAggregateName(const string &name) {
	static const unordered_set<string> names {
	    "any", "any_value", "approx_count_distinct", "approx_percentile", "array_agg", "avg", "bit_and", "bit_or",
	    "bit_xor", "bitmap_construct_agg", "bitmap_or_agg", "bool_and", "bool_or", "collect_list", "collect_set",
	    "corr", "count", "count_if", "count_min_sketch", "covar_pop", "covar_samp", "every", "first", "first_value",
	    "histogram_numeric", "kurtosis", "last", "last_value", "max", "max_by", "mean", "median", "min", "min_by",
	    "mode", "percentile", "percentile_approx", "regr_avgx", "regr_avgy", "regr_count", "regr_intercept", "regr_r2",
	    "regr_slope", "regr_sxx", "regr_sxy", "regr_syy", "skewness", "some", "std", "stddev", "stddev_pop",
	    "stddev_samp", "sum", "try_avg", "try_sum", "var_pop", "var_samp", "variance", "count_star", "hll_sketch_agg",
	    "hll_union_agg", "macro_aggregate",
	    // the internal aggregates of rewritten forms (mode, WITHIN GROUP, percentile_approx(DISTINCT ...))
	    "histogram", "list", "quantile_cont", "quantile_disc"};
	auto lower = StringUtil::Lower(name);
	// sum / avg / mean are already renamed by the time the check runs
	if (StringUtil::StartsWith(lower, "spark_")) {
		lower = lower.substr(6);
	}
	return names.count(lower) > 0;
}

//! The first aggregate call of `expr` (not inside a subquery or a window function: those have their own errors),
//! and the column names its arguments refer to
bool FindAggregateCall(ParsedExpression &expr, vector<string> &columns) {
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY || expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		return false;
	}
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
	    IsSparkAggregateName(expr.Cast<FunctionExpression>().FunctionName().GetIdentifierName())) {
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) {
			CollectColumnNames(child, columns);
		});
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) {
		found = found || FindAggregateCall(child, columns);
	});
	return found;
}

//! spark_strict: with a HAVING clause, Spark's Sort sits on a Filter over the Aggregate, and an aggregate function in
//! ORDER BY is not resolved against the Aggregate: UNRESOLVED_COLUMN for the first column of its arguments that the
//! aggregate does not output (not a grouping column or a select-list name), else UNSUPPORTED_EXPR_FOR_OPERATOR.
//! DuckDB computes the aggregate. An alias or ordinal of the select list is fine.
void StrictCheckHavingOrderBy(SelectNode &node) {
	if (!node.having) {
		return;
	}
	unordered_set<string> outputs;
	for (auto &item : node.select_list) {
		auto name = KnownOutputName(*item);
		if (!name.empty()) {
			outputs.insert(StringUtil::Lower(name));
		}
	}
	for (auto &group : node.groups.group_expressions) {
		vector<string> names;
		CollectColumnNames(*group, names);
		if (group->GetExpressionClass() == ExpressionClass::COLUMN_REF && !names.empty()) {
			outputs.insert(StringUtil::Lower(names[0]));
		}
	}
	for (auto &modifier : node.modifiers) {
		if (modifier->type != ResultModifierType::ORDER_MODIFIER) {
			continue;
		}
		for (auto &order : modifier->Cast<OrderModifier>().orders) {
			vector<string> columns;
			if (!order.expression || !FindAggregateCall(*order.expression, columns)) {
				continue;
			}
			for (auto &column : columns) {
				if (!outputs.count(StringUtil::Lower(column))) {
					throw BinderException("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column or function parameter with "
					                      "name `%s` cannot be resolved: an aggregate function in ORDER BY is not "
					                      "resolved against a query with HAVING",
					                      column);
				}
			}
			throw BinderException("[UNSUPPORTED_EXPR_FOR_OPERATOR] A query operator contains one or more unsupported "
			                      "expressions. Consider to rewrite it to avoid window functions, aggregate "
			                      "functions, and generator functions in the WHERE clause. Invalid expressions: "
			                      "[%s]", order.expression->ToString());
		}
	}
}

//! spark_strict: the sort keys of a query (ORDER BY, SORT BY, DISTRIBUTE BY's distribute_key) that Spark refuses and
//! DuckDB computes:
//! - a window function stays in the Sort (ExtractWindowExpressions looks at projections and aggregates only), even when
//!   the select list has the same one; its alias is fine
//! - an aggregate function over a query without aggregates, over DISTINCT, or in DISTRIBUTE BY
//!   (ResolveAggregateFunctions looks at a Sort or Filter right above an Aggregate)
//! - a generator
//! - over SELECT DISTINCT or a set operation, a column the select list does not output (the missing attributes of a
//!   Sort are not looked up below a Distinct)
void StrictCheckSortKeys(QueryNode &node) {
	bool ordered = false, distinct = false;
	for (auto &modifier : node.modifiers) {
		ordered = ordered || modifier->type == ResultModifierType::ORDER_MODIFIER;
		distinct = distinct || (modifier->type == ResultModifierType::DISTINCT_MODIFIER &&
		                        modifier->Cast<DistinctModifier>().distinct_on_targets.empty());
	}
	if (!ordered) {
		return;
	}
	auto unsupported = [](const string &text) {
		throw BinderException("[UNSUPPORTED_EXPR_FOR_OPERATOR] A query operator contains one or more unsupported "
		                      "expressions. Consider to rewrite it to avoid window functions, aggregate functions, and "
		                      "generator functions in the WHERE clause. Invalid expressions: [%s]", text);
	};
	auto unresolved = [](const string &column) {
		throw BinderException("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column or function parameter with name `%s` cannot "
		                      "be resolved",
		                      column);
	};
	auto select = node.type == QueryNodeType::SELECT_NODE ? &node.Cast<SelectNode>() : nullptr;
	bool aggregates = select && (select->having || !select->groups.group_expressions.empty() ||
	                             !select->groups.grouping_sets.empty());
	// (a grouping that LiftNestedWindows moved into a derived table)
	for (auto source = select ? select->from_table.get() : nullptr;
	     source && source->type == TableReferenceType::SUBQUERY && source->Cast<SubqueryRef>().subquery;) {
		aggregates = aggregates || source->alias == Identifier("__spark_grouped");
		auto below = source->Cast<SubqueryRef>().subquery->node.get();
		source = below && below->type == QueryNodeType::SELECT_NODE ? below->Cast<SelectNode>().from_table.get() : nullptr;
	}
	bool windows = false, known = true;
	unordered_set<string> outputs, columns;
	// (a set operation has the names of its first query)
	auto first_query = &node;
	while (first_query->type == QueryNodeType::SET_OPERATION_NODE &&
	       !first_query->Cast<SetOperationNode>().children.empty() && first_query->Cast<SetOperationNode>().children[0]) {
		first_query = first_query->Cast<SetOperationNode>().children[0].get();
	}
	auto named = first_query->type == QueryNodeType::SELECT_NODE ? &first_query->Cast<SelectNode>() : nullptr;
	known = named != nullptr;
	distinct = distinct || !select;
	if (named) {
		std::function<void(const ParsedExpression &)> find_window = [&](const ParsedExpression &expr) {
			windows = windows || expr.GetExpressionClass() == ExpressionClass::WINDOW;
			ParsedExpressionIterator::EnumerateChildren(expr, find_window);
		};
		for (auto &item : named->select_list) {
			vector<string> ignored;
			aggregates = select && (aggregates || FindAggregateCall(*item, ignored));
			if (select && item->GetExpressionClass() == ExpressionClass::WINDOW) {
				ParsedExpressionIterator::EnumerateChildren(*item, [&](ParsedExpression &child) {
					aggregates = aggregates || FindAggregateCall(child, ignored);
				});
			}
			find_window(*item);
			auto name = KnownOutputName(*item);
			known = known && item->GetExpressionClass() != ExpressionClass::STAR &&
			        item->GetExpressionType() != ExpressionType::OPERATOR_UNPACK;
			outputs.insert(StringUtil::Lower(name));
			if (item->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
			    StringUtil::CIEquals(name, item->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName())) {
				columns.insert(StringUtil::Lower(name)); // (keeps its table's name)
			}
		}
	}
	std::function<void(ParsedExpression &, bool)> check = [&](ParsedExpression &expr, bool distribute) {
		vector<string> names;
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::SUBQUERY:
		case ExpressionClass::LAMBDA:
			return;
		case ExpressionClass::WINDOW: {
			bool found = false;
			ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) {
				found = found || FindAggregateCall(child, names);
			});
			if (found && windows && !names.empty()) {
				unresolved(names[0]);
			}
			unsupported(expr.ToString());
			return;
		}
		case ExpressionClass::COLUMN_REF: {
			if (!distinct || !known) {
				return;
			}
			auto &parts = expr.Cast<ColumnRefExpression>().ColumnNames();
			auto first = StringUtil::Lower(parts[0].GetIdentifierName());
			auto last = StringUtil::Lower(parts.back().GetIdentifierName());
			// (x.y: the field y of an output x, or an output column y of the table x)
			if (outputs.count(first) || (parts.size() > 1 && columns.count(last))) {
				return;
			}
			for (idx_t i = 1; i < parts.size(); i++) {
				if (columns.count(StringUtil::Lower(parts[i].GetIdentifierName()))) {
					return;
				}
			}
			unresolved(StringUtil::Join(vector<string> {parts.back().GetIdentifierName()}, "."));
			return;
		}
		case ExpressionClass::FUNCTION: {
			auto name = StringUtil::Lower(expr.Cast<FunctionExpression>().FunctionName().GetIdentifierName());
			distribute = distribute || name == "distribute_key";
			static const unordered_set<string> GENERATORS = {"explode",  "explode_outer", "posexplode", "posexplode_outer",
			                                                 "inline",   "inline_outer",  "stack",      "json_tuple",
			                                                 "unnest"};
			if (GENERATORS.count(name)) {
				throw BinderException("[UNSUPPORTED_GENERATOR.OUTSIDE_SELECT] The generator is not supported: outside "
				                      "the SELECT clause, found: %s.",
				                      name);
			}
			if (IsSparkAggregateName(name) && (!aggregates || distinct || distribute)) {
				FindAggregateCall(expr, names);
				if (aggregates && (distribute || distinct)) {
					for (auto &column : names) {
						if (!outputs.count(StringUtil::Lower(column))) {
							unresolved(column);
						}
					}
				}
				unsupported(expr.ToString());
			}
			break;
		}
		default:
			break;
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { check(child, distribute); });
	};
	for (auto &modifier : node.modifiers) {
		if (modifier->type != ResultModifierType::ORDER_MODIFIER) {
			continue;
		}
		for (auto &order : modifier->Cast<OrderModifier>().orders) {
			if (order.expression) {
				check(*order.expression, false);
			}
		}
	}
}

//! spark_strict: Spark resolves an ORDER BY name against the select list, then against the FROM clause. When the
//! select list has two columns q1.x and q2.x of different FROM tables, x is ambiguous in the FROM clause, and unless
//! exactly one select-list column is named x, ORDER BY x is UNRESOLVED_COLUMN (DuckDB picks one of them)
void StrictCheckOrderBy(SelectNode &node) {
	if (node.modifiers.empty() || !node.from_table || HasUsingOrNaturalJoin(*node.from_table)) {
		return;
	}
	vector<string> order_names;
	for (auto &modifier : node.modifiers) {
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			for (auto &order : modifier->Cast<OrderModifier>().orders) {
				if (order.expression) {
					CollectUnqualifiedNames(*order.expression, order_names);
				}
			}
		}
	}
	if (order_names.empty()) {
		return;
	}
	unordered_set<string> from_names;
	CollectFromNames(*node.from_table, from_names);
	for (auto &name : order_names) {
		idx_t outputs = 0;
		unordered_set<string> tables;
		for (auto &item : node.select_list) {
			if (StringUtil::CIEquals(KnownOutputName(*item), name)) {
				outputs++;
			}
			if (item->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
				continue;
			}
			auto &ref = item->Cast<ColumnRefExpression>();
			if (ref.ColumnNames().size() == 2 && StringUtil::CIEquals(ref.GetColumnName().GetIdentifierName(), name)) {
				auto table = StringUtil::Lower(ref.ColumnNames()[0].GetIdentifierName());
				if (from_names.count(table)) {
					tables.insert(table);
				}
			}
		}
		if (tables.size() >= 2 && outputs != 1) {
			throw BinderException("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column or function parameter with name `%s` "
			                      "cannot be resolved: it is ambiguous in the select list and in the FROM clause",
			                      name);
		}
	}
}

//! CURRENT_DATE, CURRENT_TIMESTAMP, CURRENT_USER and USER are keywords of Spark's `currentLike` rule: a function call
//! without parentheses, never a column name
bool IsCurrentLikeColumn(const ColumnRefExpression &ref) {
	if (ref.IsQualified()) {
		return false;
	}
	auto name = StringUtil::Lower(ref.GetColumnName().GetIdentifierName());
	return name == "current_date" || name == "current_timestamp" || name == "current_user" || name == "user";
}

//! The column names in a HAVING predicate outside aggregate functions and subqueries (comparisons, AND / OR / NOT,
//! arithmetic, casts, BETWEEN) and constants; false when the predicate has any other shape
bool HavingPlainNames(ParsedExpression &expr, vector<string> &names) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &ref = expr.Cast<ColumnRefExpression>();
		if (IsCurrentLikeColumn(ref)) {
			return true;
		}
		if (ref.IsQualified()) {
			// table.column: stored as "table\x1fcolumn"
			if (ref.ColumnNames().size() != 2) {
				return false;
			}
			names.push_back(ref.ColumnNames()[0].GetIdentifierName() + "\x1f" + ref.GetColumnName().GetIdentifierName());
			return true;
		}
		names.push_back(ref.GetColumnName().GetIdentifierName());
		return true;
	}
	case ExpressionClass::CONSTANT:
		return true;
	case ExpressionClass::COMPARISON:
	case ExpressionClass::CONJUNCTION:
	case ExpressionClass::OPERATOR:
	case ExpressionClass::CAST:
	case ExpressionClass::BETWEEN: {
		bool plain = true;
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) {
			plain = plain && HavingPlainNames(child, names);
		});
		return plain;
	}
	case ExpressionClass::FUNCTION: {
		// the operators of the Spark expression ladder are calls of spark.cmp_* / add / ...; a scalar function is looked
		// into, an aggregate is not
		static const unordered_set<string> operators = {"cmp_eq", "cmp_ne", "cmp_lt", "cmp_gt", "cmp_le", "cmp_ge",
		                                                "cmp_nsafe", "add", "subtract", "multiply", "divide", "negative"};
		auto &function = expr.Cast<FunctionExpression>();
		auto is_operator = StringUtil::CIEquals(function.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA) &&
		                   operators.count(function.FunctionName().GetIdentifierName());
		if (!is_operator && IsSparkAggregateName(function.FunctionName().GetIdentifierName())) {
			return false;
		}
		bool plain = true;
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) {
			plain = plain && HavingPlainNames(child, names);
		});
		return plain;
	}
	default:
		return false;
	}
}

//! Spark's Levenshtein distance, as used to order the suggested columns of an unresolved name
idx_t EditDistance(const string &a, const string &b) {
	vector<idx_t> row(b.size() + 1);
	for (idx_t j = 0; j <= b.size(); j++) {
		row[j] = j;
	}
	for (idx_t i = 1; i <= a.size(); i++) {
		idx_t diagonal = row[0];
		row[0] = i;
		for (idx_t j = 1; j <= b.size(); j++) {
			idx_t above = row[j];
			row[j] = MinValue(MinValue(row[j] + 1, row[j - 1] + 1), diagonal + (a[i - 1] == b[j - 1] ? 0 : 1));
			diagonal = above;
		}
	}
	return row[b.size()];
}

//! Spark's "Did you mean one of the following?" list: the (at most five) output columns of the Aggregate closest to
//! the name, nearest first, equal distances in alphabetical order
string SuggestionList(const string &qualifier, const string &name, const vector<pair<string, string>> &candidates) {
	// candidates: (qualifier or empty, column name); the distance is taken on as many trailing parts as the name has
	auto base = StringUtil::Lower(qualifier.empty() ? name : qualifier + "." + name);
	vector<pair<pair<idx_t, string>, string>> ranked;
	for (auto &candidate : candidates) {
		auto text = "`" + candidate.second + "`";
		if (!candidate.first.empty()) {
			text = "`" + candidate.first + "`." + text;
		}
		auto stripped = candidate.first.empty() || qualifier.empty() ? candidate.second : candidate.first + "." + candidate.second;
		ranked.push_back({{EditDistance(base, StringUtil::Lower(stripped)), text}, text});
	}
	std::sort(ranked.begin(), ranked.end());
	string result;
	for (idx_t i = 0; i < ranked.size() && i < 5; i++) {
		result += (i ? ", " : "") + ranked[i].second;
	}
	return result;
}

//! The table qualifier of a FROM clause of one table, or empty
string SingleFromQualifier(SelectNode &select) {
	if (!select.from_table || select.from_table->type == TableReferenceType::JOIN) {
		return "";
	}
	unordered_set<string> names;
	if (!select.from_table->alias.empty()) {
		return select.from_table->alias.GetIdentifierName();
	}
	if (select.from_table->type == TableReferenceType::BASE_TABLE) {
		return select.from_table->Cast<BaseTableRef>().Table().GetIdentifierName();
	}
	return "";
}

//! Whether a function name is one of Spark's built-in functions (or a call the transformer generated): other calls
//! (a macro, a DuckDB function) are not checked
bool IsKnownSparkFunction(const FunctionExpression &function) {
	static const unordered_set<string> names = [] {
		unordered_set<string> result;
		for (auto name : SPARK_FUNCTION_NAMES) {
			result.insert(name);
		}
		return result;
	}();
	if (StringUtil::CIEquals(function.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA)) {
		return true;
	}
	auto lower = StringUtil::Lower(function.FunctionName().GetIdentifierName());
	return names.count(lower) > 0;
}

//! Whether `expr` reads a column outside an aggregate call (not inside subqueries); `unknown` is set when it holds
//! something the check cannot judge (a subquery, a window, a lambda, a lateral alias, a function it does not know)
bool ReadsColumnOutsideAggregate(ParsedExpression &expr, bool &unknown, const unordered_set<string> &aliases) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		auto &ref = expr.Cast<ColumnRefExpression>();
		if (IsCurrentLikeColumn(ref)) {
			return false;
		}
		if (!ref.IsQualified() && aliases.count(StringUtil::Lower(ref.GetColumnName().GetIdentifierName()))) {
			// lateral column alias
			unknown = true;
			return false;
		}
		return true;
	}
	case ExpressionClass::STAR:
		return true;
	case ExpressionClass::SUBQUERY:
	case ExpressionClass::WINDOW:
	case ExpressionClass::LAMBDA:
		unknown = true;
		return false;
	default:
		break;
	}
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &function = expr.Cast<FunctionExpression>();
		if (IsSparkAggregateName(function.FunctionName().GetIdentifierName()) || function.Filter() ||
		    (function.OrderBy() && !function.OrderBy()->orders.empty())) {
			return false;
		}
		if (!IsKnownSparkFunction(function)) {
			unknown = true;
			return false;
		}
	}
	bool reads = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) {
		reads = ReadsColumnOutsideAggregate(child, unknown, aliases) || reads;
	});
	return reads;
}

//! spark_strict: a HAVING name that is neither a grouping column nor a select-list name is UNRESOLVED_COLUMN in Spark
//! (a column that exists nowhere or an ungrouped one; the message lists the Aggregate's output columns nearest first);
//! DuckDB says it must appear in the GROUP BY clause. Without GROUP BY, Spark aggregates the whole input: a select list
//! that reads a column outside an aggregate is MISSING_GROUP_BY. Only a top-level block of plain grouping columns is
//! checked: a subquery's HAVING may hold outer references.
void StrictCheckHaving(QueryNode &node) {
	if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		for (auto &child : node.Cast<SetOperationNode>().children) {
			if (child) {
				StrictCheckHaving(*child);
			}
		}
		return;
	}
	if (node.type != QueryNodeType::SELECT_NODE) {
		return;
	}
	auto &select = node.Cast<SelectNode>();
	if (!select.having || select.groups.grouping_sets.size() > 1 ||
	    select.aggregate_handling != AggregateHandling::STANDARD_HANDLING) {
		return;
	}
	bool grouped = !select.groups.group_expressions.empty();
	if (!grouped) {
		unordered_set<string> aliases;
		for (auto &item : select.select_list) {
			bool unknown = false;
			if (ReadsColumnOutsideAggregate(*item, unknown, aliases)) {
				throw BinderException("[MISSING_GROUP_BY] The query does not include a GROUP BY clause. Add GROUP BY or "
				                      "turn it into the window functions using OVER clauses.");
			}
			if (unknown) {
				return;
			}
			auto written = item->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
			               StringUtil::CIEquals(item->GetAlias().GetIdentifierName(),
			                                    item->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
			if (!item->GetAlias().empty() && !written) {
				aliases.insert(StringUtil::Lower(item->GetAlias().GetIdentifierName()));
			}
		}
	}
	unordered_set<string> known;
	for (auto &group : select.groups.group_expressions) {
		if (group->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
			return;
		}
		auto group_name = StringUtil::Lower(group->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
		known.insert(group_name);
		// GROUP BY <select-list alias>: Spark groups by the aliased expression, so its column is a grouping column
		for (auto &item : select.select_list) {
			if (item->GetAlias().empty() || StringUtil::Lower(item->GetAlias().GetIdentifierName()) != group_name) {
				continue;
			}
			if (item->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
				return;
			}
			known.insert(StringUtil::Lower(item->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName()));
		}
	}
	// the Aggregate's output columns: (qualifier, name); the list is only given when every item has a known name
	vector<pair<string, string>> outputs;
	bool complete = true;
	bool all_columns = true;
	for (auto &item : select.select_list) {
		auto name = KnownOutputName(*item);
		if (item->GetExpressionClass() == ExpressionClass::STAR) {
			return;
		}
		if (name.empty()) {
			complete = false;
			all_columns = false;
			continue;
		}
		known.insert(StringUtil::Lower(name));
		// the transformer's written-name alias of a plain column does not make it an alias
		bool bare = item->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
		            StringUtil::CIEquals(item->GetAlias().GetIdentifierName(),
		                                 item->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
		bare = bare || (item->GetExpressionClass() == ExpressionClass::COLUMN_REF && item->GetAlias().empty());
		all_columns = all_columns && bare;
		outputs.push_back({bare ? "bare" : "", name});
	}
	vector<string> names;
	if (!HavingPlainNames(*select.having, names)) {
		return;
	}
	auto qualifier = all_columns ? string() : SingleFromQualifier(select);
	for (auto &written : names) {
		auto split = written.find('\x1f');
		auto table = split == string::npos ? string() : written.substr(0, split);
		auto name = split == string::npos ? written : written.substr(split + 1);
		if (known.count(StringUtil::Lower(name))) {
			continue;
		}
		auto from_qualifier = SingleFromQualifier(select);
		if (!table.empty() && !StringUtil::CIEquals(table, from_qualifier)) {
			return;
		}
		auto shown = table.empty() ? "`" + name + "`" : "`" + table + "`.`" + name + "`";
		string message = StringUtil::Format("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column or function parameter with "
		                                    "name %s cannot be resolved.",
		                                    shown);
		// a bare column is qualified by its table unless the select list is only bare columns
		bool any_bare = false;
		for (auto &output : outputs) {
			any_bare = any_bare || output.first == "bare";
		}
		if (complete && !outputs.empty() && (all_columns || !any_bare || !from_qualifier.empty())) {
			vector<pair<string, string>> candidates;
			for (auto &output : outputs) {
				candidates.push_back({output.first == "bare" ? (table.empty() ? qualifier : from_qualifier) : string(),
				                      output.second});
			}
			message += " Did you mean one of the following? [" + SuggestionList(table, name, candidates) + "].";
		}
		throw BinderException("%s", message);
	}
}

unique_ptr<SQLStatement> StrictStatementPost(PEGTransformer &t, ParseResult &pr, unique_ptr<SQLStatement> statement,
                                             idx_t state) {
	// (a deferred unknown function that no subquery took: fail closed)
	auto &deferral = DeferredRoutines();
	for (idx_t k = 0; k < deferral.pending.size(); k++) {
		if (!deferral.pending[k].empty()) {
			auto message = deferral.pending[k];
			auto location = k < deferral.locations.size() ? deferral.locations[k] : QueryLocation();
			deferral.pending.clear();
			deferral.locations.clear();
			deferral.depth = 0;
			throw BinderException(location, "%s", message);
		}
	}
	if (statement->type == StatementType::SELECT_STATEMENT && statement->Cast<SelectStatement>().node) {
		StrictCheckHaving(*statement->Cast<SelectStatement>().node);
	}
	return StatementPost(t, pr, std::move(statement), state);
}

//! spark_strict: a JOIN ... ON condition that is not a boolean (ON 1, ON 'abc') is Spark's
//! JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE. DuckDB casts it and folds a constant one away while binding, so the condition is
//! checked by spark.join_condition, whose bind returns the condition itself.
void StrictJoinConditions(TableRef &ref) {
	if (ref.type != TableReferenceType::JOIN) {
		return;
	}
	auto &join = ref.Cast<JoinRef>();
	if (join.left) {
		StrictJoinConditions(*join.left);
	}
	if (join.right) {
		StrictJoinConditions(*join.right);
	}
	bool wrapped = join.condition && join.condition->GetExpressionClass() == ExpressionClass::FUNCTION &&
	               StringUtil::CIEquals(join.condition->Cast<FunctionExpression>().FunctionName().GetIdentifierName(),
	                                    "join_condition");
	if (join.condition && !wrapped) {
		// (ResolveWindowTime handles operators with one child only)
		std::function<void(const ParsedExpression &)> window_times = [&](const ParsedExpression &expr) {
			if (expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
			    StringUtil::CIEquals(expr.Cast<FunctionExpression>().FunctionName().GetIdentifierName(), "window_time")) {
				throw BinderException("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name "
				                      "%s cannot be resolved.",
				                      expr.ToString());
			}
			ParsedExpressionIterator::EnumerateChildren(expr, window_times);
		};
		window_times(*join.condition);
		join.condition = SparkCall("join_condition", std::move(join.condition));
	}
}

//! spark_strict: a generator inside an expression, and more than one generator over an aggregation
void StrictCheckGenerators(SelectNode &node) {
	std::function<void(ParsedExpression &)> nested = [&](ParsedExpression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) {
			if (GeneratorRows(child)) {
				throw BinderException("[UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS] The generator is not supported: nested "
				                      "in expressions \"%s\".",
				                      expr.ToString());
			}
			nested(child);
		});
	};
	// window_time(w) over GROUP BY w: Spark computes it below the aggregation, where it is no grouping expression
	auto &groups = node.groups.group_expressions;
	bool time_window = !groups.empty();
	for (auto &group : groups) {
		time_window = time_window && group->GetExpressionClass() == ExpressionClass::COLUMN_REF;
	}
	std::function<void(const ParsedExpression &)> window_times = [&](const ParsedExpression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY || ContainsAggregateCall(expr)) {
			return;
		}
		if (expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
		    StringUtil::CIEquals(expr.Cast<FunctionExpression>().FunctionName().GetIdentifierName(), "window_time")) {
			throw BinderException("[MISSING_AGGREGATION] The non-aggregating expression \"window\" is based on columns which "
			                      "are not participating in the GROUP BY clause.");
		}
		ParsedExpressionIterator::EnumerateChildren(expr, window_times);
	};
	for (auto &item : node.select_list) {
		if (time_window) {
			window_times(*item);
		}
	}
	// (HAVING and ORDER BY hold it as a TempResolvedColumn, which has lost the window column's mark)
	std::function<void(const ParsedExpression &)> lost_window = [&](const ParsedExpression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY || ContainsAggregateCall(expr)) {
			return;
		}
		if (expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
		    StringUtil::CIEquals(expr.Cast<FunctionExpression>().FunctionName().GetIdentifierName(), "window_time")) {
			throw BinderException("The input is not a correct window column: %s", expr.ToString());
		}
		ParsedExpressionIterator::EnumerateChildren(expr, lost_window);
	};
	if (time_window && node.having) {
		lost_window(*node.having);
	}
	for (auto &modifier : node.modifiers) {
		if (time_window && modifier->type == ResultModifierType::ORDER_MODIFIER) {
			for (auto &order : modifier->Cast<OrderModifier>().orders) {
				lost_window(*order.expression);
			}
		}
	}
	idx_t generators = 0;
	bool aggregate = !node.groups.group_expressions.empty() || !node.groups.grouping_sets.empty() || node.having;
	for (auto &item : node.select_list) {
		nested(*item);
		aggregate = aggregate || ContainsAggregateCall(*item);
		generators += GeneratorRows(*item) ? 1 : 0;
	}
	if (aggregate && generators > 1) {
		throw BinderException("[UNSUPPORTED_GENERATOR.MULTI_GENERATOR] The generator is not supported: only one generator "
		                      "allowed per aggregate clause but found %llu.",
		                      (unsigned long long)generators);
	}
}

//! spark_strict: LIMIT / OFFSET of a column. Spark resolves it, then refuses it: IS_UNFOLDABLE; an unknown one is
//! UNRESOLVED_COLUMN, which the binder reports after the tables (here: known when the select list has it)
void StrictCheckLimitColumns(QueryNode &node) {
	for (auto &modifier : node.modifiers) {
		if (modifier->type != ResultModifierType::LIMIT_MODIFIER || node.type != QueryNodeType::SELECT_NODE) {
			continue;
		}
		vector<string> names;
		auto &limit = modifier->Cast<LimitModifier>();
		auto &from = node.Cast<SelectNode>().from_table;
		bool plain = true; // (a lambda's parameter is no column)
		for (auto expr : {limit.limit.get(), limit.offset.get()}) {
			if (expr) {
				CollectColumnNames(*expr, names);
				plain = plain && !ContainsLambda(*expr);
			}
		}
		for (auto &name : names) {
			for (auto &item : node.Cast<SelectNode>().select_list) {
				if (StringUtil::CIEquals(KnownOutputName(*item), name)) {
					throw BinderException("[INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE] The limit like expression \"%s\" is "
					                      "invalid. The limit expression must evaluate to a constant value.",
					                      name);
				}
			}
			if (from && from->type == TableReferenceType::EMPTY_FROM && plain) {
				throw BinderException("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column or function parameter with name `%s` "
				                      "cannot be resolved.",
				                      name);
			}
		}
	}
}

unique_ptr<SelectStatement> StrictSelectStatementInternalPost(PEGTransformer &t, ParseResult &pr,
                                                              unique_ptr<SelectStatement> statement, idx_t state) {
	if (statement->node) {
		IntMinAsPosition(*statement->node);
	}
	if (statement->node && statement->node->type == QueryNodeType::SELECT_NODE) {
		auto &select = statement->node->Cast<SelectNode>();
		StrictCheckHavingOrderBy(select);
		StrictCheckGenerators(select);
	}
	if (statement->node) {
		StrictCheckSortKeys(*statement->node);
		StrictCheckLimitColumns(*statement->node);
		OrderByAllAlias(*statement->node); // (its copy of a select item is none the query wrote)
	}
	return SelectStatementInternalPost(t, pr, std::move(statement), state);
}

//! The output names of a query that the parser knows (empty: unknown)
vector<string> KnownOutputNames(QueryNode &node) {
	if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		auto &children = node.Cast<SetOperationNode>().children;
		return children.empty() || !children[0] ? vector<string>() : KnownOutputNames(*children[0]);
	}
	vector<string> names;
	if (node.type == QueryNodeType::SELECT_NODE) {
		for (auto &item : node.Cast<SelectNode>().select_list) {
			names.push_back(KnownOutputName(*item));
		}
	}
	return names;
}

//! Whether the parse result of a CREATE statement has a USING clause (not looking into the query of a CTAS)
//! the first word of a parse result (an identifier, a keyword or a token)
string FirstWord(ParseResult &pr) {
	switch (pr.type) {
	case ParseResultType::IDENTIFIER:
		return pr.Cast<IdentifierParseResult>().identifier.GetIdentifierName();
	case ParseResultType::KEYWORD:
		return pr.Cast<KeywordParseResult>().keyword;
	case ParseResultType::TOKEN:
		return pr.Cast<TokenParseResult>().text;
	case ParseResultType::LIST:
		for (auto &child : pr.Cast<ListParseResult>().GetChildren()) {
			auto word = FirstWord(child.get());
			if (!word.empty()) {
				return word;
			}
		}
		return string();
	case ParseResultType::CHOICE:
		return FirstWord(pr.Cast<ChoiceParseResult>().GetResult());
	case ParseResultType::OPTIONAL: {
		auto &opt = pr.Cast<OptionalParseResult>();
		return opt.HasResult() ? FirstWord(opt.GetResult()) : string();
	}
	default:
		return string();
	}
}

//! a USING clause in the statement; *provider is set to its data source (`USING parquet`: "parquet")
bool HasUsingClause(ParseResult &pr, string *provider = nullptr) {
	if (pr.Name() == "SpUsingClause") {
		if (provider) {
			auto &list = Unwrap(pr).Cast<ListParseResult>();
			*provider = list.GetChildren().size() > 1 ? StringUtil::Lower(FirstWord(list.GetChild(1))) : string();
		}
		return true;
	}
	if (pr.Name() == "Statement") {
		return false;
	}
	switch (pr.type) {
	case ParseResultType::LIST:
		for (auto &child : pr.Cast<ListParseResult>().GetChildren()) {
			if (HasUsingClause(child.get(), provider)) {
				return true;
			}
		}
		return false;
	case ParseResultType::REPEAT:
		for (auto &child : pr.Cast<RepeatParseResult>().GetChildren()) {
			if (HasUsingClause(child.get(), provider)) {
				return true;
			}
		}
		return false;
	case ParseResultType::OPTIONAL: {
		auto &opt = pr.Cast<OptionalParseResult>();
		return opt.HasResult() && HasUsingClause(opt.GetResult(), provider);
	}
	case ParseResultType::CHOICE:
		return HasUsingClause(pr.Cast<ChoiceParseResult>().GetResult(), provider);
	default:
		return false;
	}
}

//! SpMetaCreate <- SpMetaClause CreateStatementVariation: the tokenizer's clause of Spark metadata in front of CREATE
//! TABLE / VIEW / SCHEMA. Only the statement is transformed (the clause is read from the parse result by
//! ApplyCreateMeta, in the CreateStatement hook)
class MetaCreateProcess final : public TransformProcess {
public:
	explicit MetaCreateProcess(ParseResult &pr_p) : pr(pr_p) {
	}

	TransformStep Resume(arena_ptr<TransformResultValue> child_result) override {
		if (!started) {
			started = true;
			return TransformStep::Child(TransformInput(AsList(pr).GetChild(1)));
		}
		return TransformStep::Complete(std::move(child_result));
	}

private:
	ParseResult &pr;
	bool started = false;
};

arena_ptr<TransformProcess> MetaCreateTransform(PEGTransformer &t, ParseResult &pr) {
	return t.MakeProcess<MetaCreateProcess>(pr);
}

//! The pairs of the SPARK_META clause of a CREATE statement's parse result: CreateStatement <- 'CREATE' OrReplace?
//! Temporary? CreateStatementVariation, whose chosen alternative is SpMetaCreate <- SpMetaClause ... when there is one
bool FindMetaClause(ParseResult &create, vector<pair<string, string>> &items) {
	auto &list = AsList(create);
	if (list.GetChildren().size() < 4) {
		return false;
	}
	auto &variation = Unwrap(list.GetChild(3));
	ParseResult *chosen = &variation;
	if (variation.type == ParseResultType::CHOICE) {
		chosen = &Unwrap(variation.Cast<ChoiceParseResult>().GetResult());
	}
	// the rule's own result may wrap the chosen alternative
	for (int level = 0; level < 3 && chosen->Name() != "SpMetaCreate"; level++) {
		if (chosen->type == ParseResultType::LIST && chosen->Cast<ListParseResult>().GetChildren().size() == 1) {
			chosen = &Unwrap(chosen->Cast<ListParseResult>().GetChild(0));
		} else {
			break;
		}
	}
	if (chosen->Name() != "SpMetaCreate") {
		return false;
	}
	auto &pr = Unwrap(AsList(*chosen).GetChild(0));
	if (pr.Name() == "SpMetaClause") {
		// 'SPARK_META' '(' List(SpMetaPair) ')'
		for (auto &item : ListItems(AsList(pr).GetChild(2))) {
			auto &pair_pr = AsList(item.get());
			items.emplace_back(ConfText(pair_pr.GetChild(0)), ConfText(pair_pr.GetChild(1)));
		}
		return true;
	}
	return false;
}

//! CREATE TABLE / VIEW / SCHEMA in a Spark dialect: the Spark metadata into the entry's tags and comments (spark_catalog.cpp)
void ApplyCreateMeta(PEGTransformer &t, ParseResult &pr, SQLStatement &statement, bool strict) {
	if (statement.type != StatementType::CREATE_STATEMENT) {
		return;
	}
	auto &info = *statement.Cast<CreateStatement>().info;
	if (info.type != CatalogType::TABLE_ENTRY && info.type != CatalogType::VIEW_ENTRY &&
	    info.type != CatalogType::SCHEMA_ENTRY) {
		return;
	}
	vector<pair<string, string>> items;
	FindMetaClause(pr, items);
	for (auto &item : items) {
		if (item.first == "options") {
			// OPTIONS: cleanTableOptions checks them like TBLPROPERTIES
			item.second = CleanReservedProperties(t.options.context.get(), item.second, true);
		}
		if (item.first == "tblproperties" || item.first == "dbproperties") {
			item.second =
			    CleanReservedProperties(t.options.context.get(), item.second, item.first == "tblproperties", true);
		}
	}
	SparkApplyCreateMeta(info, items);
	SparkCreateHiveTable(t.options.context.get(), info, strict);
}

//! CREATE GLOBAL TEMPORARY VIEW v: a temporary view named `__spark_global_temp.v` (DuckDB has no temporary schemas); the
//! tokenizer reads Spark's `global_temp.v` as that name
unique_ptr<SQLStatement> GlobalTempView(unique_ptr<SQLStatement> statement) {
	if (statement->type != StatementType::CREATE_STATEMENT) {
		return statement;
	}
	auto &info = *statement->Cast<CreateStatement>().info;
	if (info.type != CatalogType::VIEW_ENTRY || info.tags.find("spark.global_temp") == info.tags.end()) {
		return statement;
	}
	info.temporary = true;
	info.SetQualifiedName(QualifiedName(Identifier(TEMP_CATALOG), Identifier(DEFAULT_SCHEMA),
	                                    Identifier("__spark_global_temp." + info.GetQualifiedName().Name().GetIdentifierName())));
	return statement;
}

//! spark_strict: CREATE TABLE ... AS and CREATE VIEW ... AS without a column list raise COLUMN_ALREADY_EXISTS for two
//! output columns of the same name (case-insensitive); DuckDB renames the second one (a_1). Only the names the parser
//! knows are compared (not SELECT *).
unique_ptr<SQLStatement> CreateViewPost(PEGTransformer &t, ParseResult &pr, unique_ptr<SQLStatement> statement,
                                        idx_t strict) {
	ApplyCreateMeta(t, pr, *statement, strict != 0);
	if (statement->type != StatementType::CREATE_STATEMENT || !t.options.context) {
		return statement;
	}
	auto &info = *statement->Cast<CreateStatement>().info;
	if (info.type == CatalogType::VIEW_ENTRY && info.Cast<CreateViewInfo>().query &&
	    info.Cast<CreateViewInfo>().query->node) {
		auto &context = *t.options.context;
		ParsedExpressionIterator::EnumerateQueryNodeChildren(*info.Cast<CreateViewInfo>().query->node,
		                                                     [&](unique_ptr<ParsedExpression> &child) {
			                                                     if (child) {
				                                                     FreezeSubstitutions(context, child);
			                                                     }
		                                                     });
	}
	return statement;
}

void CreateDuplicateNames(SelectStatement &query, bool case_sensitive);

//! The data source of CREATE TABLE ... USING
void CheckProvider(const CreateInfo &info, bool strict) {
	auto entry = info.tags.find("spark.provider");
	if (info.type != CatalogType::TABLE_ENTRY || entry == info.tags.end()) {
		return;
	}
	if (StringUtil::CIEquals(entry->second, "hive")) {
		return; // (SparkCreateHiveTable)
	}
	if (strict) {
		SparkCheckDataSource(entry->second);
	}
}

unique_ptr<SQLStatement> LenientCreatePost(PEGTransformer &t, ParseResult &pr, unique_ptr<SQLStatement> statement,
                                           idx_t) {
	statement = CreateViewPost(t, pr, std::move(statement), 0);
	if (statement->type == StatementType::CREATE_STATEMENT) {
		auto &info = *statement->Cast<CreateStatement>().info;
		CheckProvider(info, false);
		bool case_sensitive = t.options.context && SparkConfBool(*t.options.context, "spark.sql.caseSensitive");
		if (info.type == CatalogType::TABLE_ENTRY && info.Cast<CreateTableInfo>().query) {
			CreateDuplicateNames(*info.Cast<CreateTableInfo>().query, case_sensitive);
		} else if (info.type == CatalogType::VIEW_ENTRY && info.Cast<CreateViewInfo>().aliases.empty() &&
		           info.Cast<CreateViewInfo>().query) {
			CreateDuplicateNames(*info.Cast<CreateViewInfo>().query, case_sensitive);
		}
	}
	return GlobalTempView(std::move(statement));
}

//! spark_strict: the column types a built-in file data source cannot store (FileFormat.supportDataType): Spark's
//! CalendarInterval (`INTERVAL` without a range) in every file format, VOID in all but JSON. Spark raises
//! UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE when the table is created. Read from the written tokens: the parsed column
//! types are not bound yet, and a bound INTERVAL no longer tells the calendar interval from a range.
void CheckDataSourceColumnTypes(CreateTableInfo &table, const string &provider) {
	static const unordered_map<string, string> FORMATS = {
	    {"parquet", "Parquet"}, {"orc", "ORC"}, {"csv", "CSV"}, {"json", "JSON"}};
	auto format = FORMATS.find(provider);
	if (format == FORMATS.end()) {
		return;
	}
	// the parsed types: a calendar interval is DuckDB's unqualified INTERVAL (a range is system.spark.spark_interval_*,
	// decision D6), VOID is NULL (SpTypeAlias); at any depth (ARRAY<INTERVAL>)
	std::function<string(const ParsedExpression &)> unsupported = [&](const ParsedExpression &expr) -> string {
		if (expr.GetExpressionClass() == ExpressionClass::TYPE) {
			auto &type = expr.Cast<TypeExpression>();
			auto name = StringUtil::Upper(type.GetTypeName().GetIdentifierName());
			if (type.GetQualifiedName().Schema().empty()) {
				if (name == "INTERVAL") {
					return "INTERVAL";
				}
				if (name == "NULL" && provider != "json") {
					return "VOID";
				}
			}
		}
		string found;
		ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
			if (found.empty()) {
				found = unsupported(child);
			}
		});
		return found;
	};
	for (auto &column : table.columns.Logical()) {
		auto &type = column.Type();
		if (type.id() != LogicalTypeId::UNBOUND) {
			continue;
		}
		auto found = unsupported(*UnboundType::GetTypeExpression(type));
		if (!found.empty()) {
			throw ParserException("[UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE] The %s datasource doesn't support the "
			                      "column `%s` of the type \"%s\".",
			                      format->second, column.Name().GetIdentifierName(), found);
		}
	}
}

//! Two output columns of the query of CREATE TABLE ... AS / CREATE VIEW ... AS with the same name
//! (case-insensitive) are COLUMN_ALREADY_EXISTS: in both dialects (owner decision D11 for the lenient one: DuckDB
//! renames the second one, so a later reference by that name reads the first)
void CreateDuplicateNames(SelectStatement &query, bool case_sensitive) {
	if (!query.node) {
		return;
	}
	unordered_set<string> seen;
	for (auto &name : KnownOutputNames(*query.node)) {
		if (name.empty()) {
			continue;
		}
		// SchemaUtils.checkColumnNameDuplication under spark.sql.caseSensitive
		auto key = case_sensitive ? name : StringUtil::Lower(name);
		if (!seen.insert(key).second) {
			throw BinderException("[COLUMN_ALREADY_EXISTS] The column `%s` already exists. Consider to choose another "
			                      "name or rename the existing column.",
			                      key);
		}
	}
}

unique_ptr<SQLStatement> StrictCreatePost(PEGTransformer &t, ParseResult &pr, unique_ptr<SQLStatement> statement,
                                          idx_t) {
	if (statement->type != StatementType::CREATE_STATEMENT) {
		return GlobalTempView(std::move(statement));
	}
	statement = CreateViewPost(t, pr, std::move(statement), 1);
	auto &info = *statement->Cast<CreateStatement>().info;
	CheckProvider(info, true);
	SelectStatement *query = nullptr;
	if (info.type == CatalogType::TABLE_ENTRY) {
		auto &table = info.Cast<CreateTableInfo>();
		// raised by the pre-optimizer: DuckDB also parses type strings as CREATE TABLE statements. Spark's session
		// catalog cannot replace a table (with or without USING): that error comes before the Hive one
		if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
			auto schema = StringUtil::Lower(info.GetQualifiedName().Schema().GetIdentifierName());
			if (schema.empty() || schema == "main") {
				schema = "default";
			}
			info.tags["spark_replace_table"] = "`spark_catalog`.`" + schema + "`.`" +
			                                   StringUtil::Lower(info.GetQualifiedName().Name().GetIdentifierName()) +
			                                   (table.query ? "`|REPLACE TABLE AS SELECT" : "`|REPLACE TABLE");
		} else {
			string provider;
			if (!HasUsingClause(pr, &provider) && info.tags.find("spark.hive_serde") == info.tags.end()) {
				info.tags["spark_hive_table"] = "1";
			} else if (!table.query) {
				CheckDataSourceColumnTypes(table, provider);
			}
		}
		query = table.query.get();
	} else if (info.type == CatalogType::VIEW_ENTRY && info.Cast<CreateViewInfo>().aliases.empty()) {
		query = info.Cast<CreateViewInfo>().query.get();
	}
	if (!query || !query->node) {
		return GlobalTempView(std::move(statement));
	}
	CreateDuplicateNames(*query, t.options.context && SparkConfBool(*t.options.context, "spark.sql.caseSensitive"));
	return GlobalTempView(std::move(statement));
}

//! UPDATE / DELETE: the subqueries in their expressions (SET, WHERE, USING / FROM, RETURNING) have no enclosing
//! SimpleSelect to remove the written-name aliases (StripWrittenColumnNames)
unique_ptr<SQLStatement> DataModificationPost(PEGTransformer &, ParseResult &, unique_ptr<SQLStatement> statement,
                                              idx_t) {
	QueryNode *node = nullptr;
	if (statement->type == StatementType::UPDATE_STATEMENT) {
		node = statement->Cast<UpdateStatement>().node.get();
	} else if (statement->type == StatementType::DELETE_STATEMENT) {
		node = statement->Cast<DeleteStatement>().node.get();
	}
	if (node) {
		ParsedExpressionIterator::EnumerateQueryNodeChildren(*node, [&](unique_ptr<ParsedExpression> &child) {
			if (child) {
				StripSubqueryColumnNames(*child);
			}
		});
	}
	return statement;
}

//! SpAliasList <- Expression 'AS' '(' List(ColLabel) ')': `generator AS (a, b)` names the generated columns
ExprPtr TransformAliasList(PEGTransformer &t, ParseResult &pr) {
	auto &parts = AsList(pr);
	auto expr = Expr(t, parts.GetChild(0));
	string aliases;
	for (auto &item : ListItems(parts.GetChild(3))) {
		aliases += (aliases.empty() ? "" : ",") + t.Transform<string>(item.get());
	}
	if (!RenameGeneratorColumns(*expr, aliases)) {
		throw ParserException("Syntax error: an alias list (AS (a, b)) is only allowed after a generator function "
		                      "(explode, posexplode, inline, ...)");
	}
	expr->SetAlias(Identifier(aliases));
	return expr;
}

//! AliasedExpression (SpAliasList / DuckDB's alternatives): `generator AS name` names the generated column
ExprPtr AliasedExpressionPost(PEGTransformer &, ParseResult &pr, ExprPtr expr, idx_t) {
	if (StringUtil::CIEquals(Alt(pr).Name(), "SpAliasList")) {
		return expr;
	}
	if (!expr->GetAlias().empty()) {
		RenameGeneratorColumns(*expr, expr->GetAlias().GetIdentifierName());
	} else {
		SetCoalesceColumnName(*expr);
	}
	return expr;
}

//! GROUPING(...) is a BYTE in Spark (DuckDB: BIGINT); GROUPING_ID stays BIGINT, an INT under
//! spark.sql.legacy.integerGroupingId (spark.grouping_id_result)
idx_t GroupingPre(PEGTransformer &, ParseResult &pr) {
	// GroupingExpression <- GroupingOrGroupingId ...
	return StringUtil::CIEquals(Literal(AsList(pr).GetChild(0)), "GROUPING") ? 1 : 0;
}

ExprPtr GroupingPost(PEGTransformer &, ParseResult &, ExprPtr expr, idx_t is_grouping) {
	GroupingCallsSeen()++;
	if (is_grouping) {
		if (expr->GetExpressionType() == ExpressionType::GROUPING_FUNCTION &&
		    expr->Cast<OperatorExpression>().GetChildren().size() != 1) {
			throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `grouping` requires 1 parameters but the actual "
			                      "number is %llu.",
			                      (unsigned long long)expr->Cast<OperatorExpression>().GetChildren().size());
		}
		return make_uniq<CastExpression>(LogicalType::TINYINT, std::move(expr));
	}
	auto alias = expr->GetAlias();
	expr->SetAlias(Identifier());
	auto result = SparkCall("grouping_id_result", std::move(expr));
	result->SetAlias(alias);
	return result;
}

//! A function call: a window function inside another window's definition is allowed (Spark evaluates the inner
//! window first, see LiftNestedWindows), so DuckDB's "inside a window definition" state is cleared while the call
//! is transformed and restored after it
idx_t FunctionCallPre(PEGTransformer &t, ParseResult &) {
	idx_t in_window_definition = t.in_window_definition ? 1 : 0;
	t.in_window_definition = false;
	return in_window_definition;
}

//! timestampadd / timestampdiff (and 3-argument dateadd / datediff): the call with its unquoted unit as a constant,
//! or nullptr
ExprPtr DatetimeUnitCall(ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION ||
	    !expr.Cast<FunctionExpression>().GetQualifiedName().Schema().empty()) {
		return nullptr;
	}
	auto &func = expr.Cast<FunctionExpression>();
	return SparkDatetimeUnitCall(StringUtil::Lower(func.FunctionName().GetIdentifierName()), func);
}

//! Spark checks foldability *before* replacing expressions such as IFNULL with COALESCE.
//! Recognize only these source forms, including every operand of a conditional or constructor.
enum class FoldableArgument { STRUCT_NAME, STACK_COUNT };

bool EligibleFoldableSource(ParseResult &pr, FoldableArgument argument, idx_t depth = 0) {
	if (depth > 256) {
		return false;
	}
	auto &name = pr.Name();
	if (argument == FoldableArgument::STACK_COUNT && name == "SpUnaryOp") {
		auto &unary = AsList(pr);
		auto sign = Literal(unary.GetChild(0));
		return (sign == "-" || sign == "+") && EligibleFoldableSource(unary.GetChild(1), argument, depth + 1);
	}
	if (name == "LiteralExpression" || name == "Parameter" || name == "Type" || name == "SpField") {
		return true;
	}
	if (name == "FunctionExpression") {
		if (argument == FoldableArgument::STACK_COUNT) {
			// A numeric suffix expands to a helper call. The tokenizer anchors both its qualified
			// name and its opening parenthesis at the number; a written call has distinct offsets.
			auto &call = AsList(pr);
			auto name_at = call.GetChild(0).GetLocation();
			auto args_at = call.GetChild(1).GetLocation();
			if (!name_at.IsValid() || !args_at.IsValid() || name_at.offset != args_at.offset) {
				return false;
			}
			vector<string> parts;
			CollectTokens(call.GetChild(0), parts);
			return parts.size() == 3 && parts[0] == SYSTEM_CATALOG && parts[1] == SPARK_SCHEMA &&
			       (parts[2] == "typed_literal" || parts[2] == "floating_literal");
		}
		auto &call = AsList(pr);
		vector<string> parts;
		CollectTokens(call.GetChild(0), parts);
		if (parts.size() != 1 || (StringUtil::Lower(parts[0]) != "if" && StringUtil::Lower(parts[0]) != "greatest" &&
		                          StringUtil::Lower(parts[0]) != "least" && StringUtil::Lower(parts[0]) != "named_struct")) {
			return false;
		}
		for (idx_t i = 2; i < call.GetChildren().size(); i++) {
			if (HasOptional(call.GetChild(i))) {
				return false;
			}
		}
		return EligibleFoldableSource(call.GetChild(1), argument, depth + 1);
	}
	static const unordered_set<string> wrappers = {
	    "FunctionExpressionArguments", "FunctionExpressionArgumentList", "FunctionArgumentList", "FunctionArgument",
	    "PositionalFunctionArgument", "Expression", "SpExpression", "SpNot", "SpUnary", "SpPrimary", "SpAtom",
	    "SingleExpression", "SpecialFunctionExpression", "ParensExpression", "Parens", "List", "CoalesceExpression",
	    "CaseExpression", "CaseWhenThen", "CaseElse", "CastExpression", "CastOrTryCast", "CastKeyword", "CastArguments",
	    "SpArrayCtor", "SpIndirection", "SpSubscript"};
	if (!name.empty() && !wrappers.count(name)) {
		return false;
	}
	switch (pr.type) {
	case ParseResultType::CHOICE:
		return EligibleFoldableSource(pr.Cast<ChoiceParseResult>().GetResult(), argument, depth + 1);
	case ParseResultType::OPTIONAL:
		return !HasOptional(pr) || EligibleFoldableSource(OptionalValue(pr), argument, depth + 1);
	case ParseResultType::LIST:
		for (auto &child : pr.Cast<ListParseResult>().GetChildren()) {
			if (!EligibleFoldableSource(child.get(), argument, depth + 1)) {
				return false;
			}
		}
		return true;
	case ParseResultType::REPEAT:
		for (auto &child : pr.Cast<RepeatParseResult>().GetChildren()) {
			if (!EligibleFoldableSource(child.get(), argument, depth + 1)) {
				return false;
			}
		}
		return true;
	default:
		return pr.type == ParseResultType::KEYWORD;
	}
}

//! A named_struct field name as Spark's CheckAnalysis sees it: CreateNamedStruct wants a foldable name, and every
//! built-in over foldable arguments is foldable except a RuntimeReplaceable one, which inherits Expression.foldable =
//! false and is replaced only by the optimizer (Spark expert, live 3.5.10: lower('A'), concat, || are accepted, ifnull /
//! nvl / nvl2 / nullif are not). The dialect rewrites some of those at parse time (ifnull to coalesce), so a written
//! call to one is told here; columns, subqueries and nondeterministic calls are not foldable when bound.
bool StructNameWithoutReplaceable(ParseResult &pr, idx_t depth = 0) {
	if (depth > 256) {
		return false;
	}
	if (pr.Name() == "NullIfExpression") {
		return false;
	}
	if (pr.Name() == "FunctionExpression" || pr.Name() == "SpKeywordFunction") {
		// a class Spark never folds (spark_foldable.inc, generated from Spark); a keyword's call (left, right) is
		// SpKeywordFunction
		vector<string> parts;
		CollectTokens(pr.Name() == "FunctionExpression" ? AsList(pr).GetChild(0) : pr, parts);
		// (a schema-qualified call is no Spark built-in: not foldable as a name)
		bool qualified = pr.Name() == "FunctionExpression" ? parts.size() != 1 : parts.empty();
		if (qualified || SparkFunctionNotFoldable(StringUtil::Lower(parts[0]))) {
			return false;
		}
	}
	switch (pr.type) {
	case ParseResultType::CHOICE:
		return StructNameWithoutReplaceable(pr.Cast<ChoiceParseResult>().GetResult(), depth + 1);
	case ParseResultType::OPTIONAL:
		return !HasOptional(pr) || StructNameWithoutReplaceable(OptionalValue(pr), depth + 1);
	case ParseResultType::LIST:
		for (auto &child : pr.Cast<ListParseResult>().GetChildren()) {
			if (!StructNameWithoutReplaceable(child.get(), depth + 1)) {
				return false;
			}
		}
		return true;
	case ParseResultType::REPEAT:
		for (auto &child : pr.Cast<RepeatParseResult>().GetChildren()) {
			if (!StructNameWithoutReplaceable(child.get(), depth + 1)) {
				return false;
			}
		}
		return true;
	default:
		return true;
	}
}

vector<reference<ParseResult>> FunctionArgumentSources(ParseResult &pr) {
	// FunctionExpressionArguments -> Parens(FunctionExpressionArgumentList) -> FunctionArgumentList -> List
	auto &parens = AsList(AsList(pr).GetChild(1)).GetChild(0);
	auto &arg_list = AsList(AsList(parens).GetChild(1)).GetChild(1);
	return ListItems(AsList(OptionalValue(arg_list)).GetChild(0));
}

//! For the supported numeric literals, widening takes the maximum of these categories.
//! Neither a common BYTE/SHORT nor any type wider than INT is a valid STACK count.
enum class StackCountType { UNTYPED_NULL, NARROW, INT, WIDE };

bool StackNumericAtom(const ParsedExpression &expr, StackCountType &type, bool &is_null, int64_t &value) {
	if (expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
		auto &literal = expr.Cast<ConstantExpression>().GetLiteral();
		is_null = literal.IsNull();
		if (is_null) {
			type = StackCountType::UNTYPED_NULL;
		} else if (literal.kind == LiteralKind::INTEGER) {
			bool fits = literal.TryGetInt64(value) && value >= NumericLimits<int32_t>::Minimum() &&
			            value <= NumericLimits<int32_t>::Maximum();
			type = fits ? StackCountType::INT : StackCountType::WIDE;
		} else if (literal.kind == LiteralKind::NUMERIC) {
			type = StackCountType::WIDE;
		} else {
			return false;
		}
		return true;
	}
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto internal = [](const FunctionExpression &f, const char *name) {
		return f.GetQualifiedName().Catalog() == Identifier(SYSTEM_CATALOG) &&
		       f.GetQualifiedName().Schema() == Identifier(SPARK_SCHEMA) && f.FunctionName() == Identifier(name);
	};
	auto cast = &expr.Cast<FunctionExpression>();
	bool typed = internal(*cast, "typed_literal") || internal(*cast, "floating_literal");
	if (typed) {
		if (cast->GetArguments().size() != 1 ||
		    cast->GetArguments()[0].GetExpression().GetExpressionClass() != ExpressionClass::FUNCTION) {
			return false;
		}
		cast = &cast->GetArguments()[0].GetExpression().Cast<FunctionExpression>();
	}
	if (!internal(*cast, "cast_value") || cast->GetArguments().size() != 2) {
		return false;
	}
	auto &child = cast->GetArguments()[0].GetExpression();
	auto &target = cast->GetArguments()[1].GetExpression();
	if (child.GetExpressionClass() != ExpressionClass::CONSTANT || target.GetExpressionClass() != ExpressionClass::CAST) {
		return false;
	}
	auto &literal = child.Cast<ConstantExpression>().GetLiteral();
	auto name = target.Cast<CastExpression>().TargetType().ToString();
	is_null = literal.IsNull();
	if (name == "TINYINT" || name == "SMALLINT" || name == "INTEGER" || name == "INT") {
		type = name == "TINYINT" || name == "SMALLINT" ? StackCountType::NARROW : StackCountType::INT;
		// Signed suffix literals use a string child for the magnitude including its minus sign.
		if (is_null || !typed) {
			return is_null;
		}
		return literal.TryGetInt64(value) ||
		       (literal.kind == LiteralKind::STRING && duckdb::Literal::Number(literal.text).TryGetInt64(value));
	}
	if (name == "BIGINT" || name == "FLOAT" || name == "DOUBLE" || StringUtil::StartsWith(name, "DECIMAL")) {
		type = StackCountType::WIDE;
		return typed || is_null || literal.IsNumeric() || literal.kind == LiteralKind::STRING;
	}
	return false;
}

bool StackNumericLiteral(const ParsedExpression &expr, StackCountType &type, bool &is_null, int64_t &value) {
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &call = expr.Cast<FunctionExpression>();
		auto minus = call.FunctionName() == Identifier("negative");
		if ((minus || call.FunctionName() == Identifier("positive")) && call.GetArguments().size() == 1 &&
		    call.GetQualifiedName().Catalog() == Identifier(SYSTEM_CATALOG) &&
		    call.GetQualifiedName().Schema() == Identifier(SPARK_SCHEMA)) {
			// TransformUnary leaves a sign around rewritten literals such as -0.5 or +2Y.
			// The sign cannot make a wide numeric type INT. Do not evaluate negation (in
			// particular, do not negate INT_MIN); signed integer literals already carry their value.
			return StackNumericAtom(call.GetArguments()[0].GetExpression(), type, is_null, value) &&
			       !is_null && (!minus || type == StackCountType::WIDE);
		}
	}
	return StackNumericAtom(expr, type, is_null, value);
}

//! STACK needs its output width before binding. Inspect even unselected operands, without executing any expression.
void FoldStackCount(ParseResult &pr, ParsedExpression &expr) {
	if (pr.Name() != "FunctionExpression" || expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return;
	}
	auto &func = expr.Cast<FunctionExpression>();
	if (func.FunctionName() != Identifier("stack") || !func.GetQualifiedName().Schema().empty() ||
	    !func.GetQualifiedName().Catalog().empty() || func.GetArguments().size() < 2 || func.Distinct() ||
	    func.Filter() || func.ExportState() || (func.OrderBy() && !func.OrderBy()->orders.empty())) {
		return;
	}
	auto &count = func.GetArgumentsMutable()[0].GetExpressionMutable();
	if (count->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return;
	}
	auto &call = count->Cast<FunctionExpression>();
	if (call.GetQualifiedName().Catalog() != Identifier(SYSTEM_CATALOG) ||
	    call.GetQualifiedName().Schema() != Identifier(SPARK_SCHEMA) ||
	    (call.FunctionName() != Identifier("coalesce_value") && call.FunctionName() != Identifier("ifnull_value"))) {
		return;
	}
	auto sources = FunctionArgumentSources(pr);
	if (sources.size() != func.GetArguments().size() ||
	    !EligibleFoldableSource(sources[0], FoldableArgument::STACK_COUNT)) {
		return;
	}
	auto common = StackCountType::UNTYPED_NULL;
	bool selected = false;
	int64_t rows = 0;
	for (auto &arg : call.GetArguments()) {
		StackCountType type;
		bool is_null;
		int64_t value = 0;
		if (!StackNumericLiteral(arg.GetExpression(), type, is_null, value)) {
			return;
		}
		common = MaxValue(common, type);
		if (!selected && !is_null) {
			rows = value;
			selected = true;
		}
	}
	if (common != StackCountType::INT) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Parameter 1 of stack requires INT");
	}
	if (!selected) {
		throw BinderException("[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] The row count of stack cannot be NULL");
	}
	count = ConstantExpression::Integer(rows);
}

ExprPtr RewriteNamedStruct(PEGTransformer &t, ParseResult &pr, ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return nullptr;
	}
	auto &func = expr.Cast<FunctionExpression>();
	if (!func.GetQualifiedName().Schema().empty() || !func.GetQualifiedName().Catalog().empty() ||
	    func.FunctionName() != Identifier("named_struct")) {
		return nullptr;
	}
	if (func.ExportState() || (func.OrderBy() && !func.OrderBy()->orders.empty())) {
		throw ParserException(pr.GetLocation(), "[PARSE_SYNTAX_ERROR] Unexpected clause in named_struct");
	}
	if (func.Distinct() || func.Filter()) {
		// Spark's analyzer: a function that is not an aggregate with DISTINCT (_LEGACY_ERROR_TEMP_1023, the FILTER
		// form too)
		throw BinderException("[_LEGACY_ERROR_TEMP_1023] Function named_struct does not support %s.",
		                      func.Distinct() ? "DISTINCT" : "FILTER clause");
	}
	auto args = TakeArguments(func);
	if (args.size() % 2 != 0) {
		throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `named_struct` requires 2n (n > 0) parameters "
		                      "but the actual number is %llu.",
		                      (unsigned long long)args.size());
	}
	vector<pair<string, ExprPtr>> fields;
	if (args.empty()) {
		return StructPack(std::move(fields));
	}
	auto sources = FunctionArgumentSources(pr);
	vector<ExprPtr> triples;
	bool literals = true;
	for (idx_t i = 0; i < args.size(); i += 2) {
		string text;
		if (t.options.context && IsSubstituteLiteral(*args[i], text)) {
			args[i] = SubstitutedLiteral(*t.options.context, text);
		}
		bool eligible =
		    sources.size() == args.size() && StructNameWithoutReplaceable(sources[i]);
		literals = literals && eligible && args[i]->GetExpressionClass() == ExpressionClass::CONSTANT &&
		           args[i]->Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::STRING;
		triples.push_back(ConstantExpression::Boolean(eligible));
		triples.push_back(std::move(args[i]));
		triples.push_back(std::move(args[i + 1]));
	}
	if (!literals) {
		return SparkCall("__named_struct", std::move(triples));
	}
	// Spark's empty or repeated field names: their placeholders (DuckDB reads an empty name as an unnamed field and
	// keeps a struct's names unique)
	vector<string> names;
	for (idx_t i = 0; i < triples.size(); i += 3) {
		names.push_back(triples[i + 1]->Cast<ConstantExpression>().GetLiteral().text);
	}
	SparkStructFieldNames(names);
	for (idx_t i = 0; i < triples.size(); i += 3) {
		fields.emplace_back(names[i / 3], std::move(triples[i + 2]));
	}
	return StructPack(std::move(fields));
}

//! count(t.*) as Spark expands it under spark.sql.legacy.allowStarWithSingleTableIdentifierInCount: count(x, y, ...)
//! over the columns of t, i.e. the rows where none of them is NULL (with DISTINCT: the distinct rows of those)
void CountOfTableStar(vector<FunctionArgument> &arguments, bool distinct) {
	// nested: each star is its own row (t.*, t.* would give the outer row two fields of each name)
	auto unpacked = [&](bool nested) {
		vector<ExprPtr> out;
		for (auto &arg : arguments) {
			auto &argument = arg.GetExpression();
			if (argument.GetExpressionClass() == ExpressionClass::STAR) {
				auto star = argument.Copy();
				star->Cast<StarExpression>().IsColumnsMutable() = true;
				vector<ExprPtr> children;
				children.push_back(std::move(star));
				auto columns = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_UNPACK, std::move(children));
				if (nested) {
					// the star's row as a struct of its columns (struct_pack(*COLUMNS(t.*)), as t.* reads elsewhere)
					vector<ExprPtr> row;
					row.push_back(std::move(columns));
					out.push_back(make_uniq<FunctionExpression>(Identifier("struct_pack"), std::move(row)));
				} else {
					out.push_back(std::move(columns));
				}
			} else {
				out.push_back(argument.Copy());
			}
		}
		return out;
	};
	ExprPtr counted = SparkCall("all_not_null", unpacked(false));
	if (distinct) {
		auto guarded = make_uniq<CaseExpression>();
		CaseCheck check;
		check.when_expr = std::move(counted);
		// the distinct value: one item as it is (a star as the struct of its columns), else a row of the items; a
		// repeated item (t.*, t.*) adds nothing to the distinct rows and is left out (DuckDB's star expansion drops the
		// field names of a function around *COLUMNS, so no named wrapper is built)
		vector<ExprPtr> items;
		vector<string> seen;
		for (auto &part : unpacked(true)) {
			auto text = part->ToString();
			if (std::find(seen.begin(), seen.end(), text) == seen.end()) {
				seen.push_back(text);
				items.push_back(std::move(part));
			}
		}
		check.then_expr = items.size() == 1 ? std::move(items[0])
		                                    : make_uniq<FunctionExpression>(Identifier("row"), std::move(items));
		guarded->CaseChecksMutable().push_back(std::move(check));
		guarded->ElseMutable() = ConstantExpression::Null();
		counted = std::move(guarded);
	}
	arguments.clear();
	arguments.emplace_back(std::move(counted));
}

//! Spark 3.5's built-in functions with a FunctionSignature, the only ones that take named arguments: their parameter
//! names (case-sensitive) and the defaults of the optional ones (nullptr: NULL, or required when before `optional`)
struct NamedSignature {
	vector<const char *> names;
	vector<const char *> defaults;
	idx_t required;
};

const NamedSignature *NamedArgumentSignature(const string &name) {
	static const NamedSignature mask {{"str", "upperChar", "lowerChar", "digitChar", "otherChar"},
	                                  {nullptr, "X", "x", "n", nullptr},
	                                  1};
	static const NamedSignature generator {{"collection"}, {nullptr}, 1};
	// CountMinSketchAggExpressionBuilder's FunctionSignature
	static const NamedSignature count_min_sketch {
	    {"column", "epsilon", "confidence", "seed"}, {nullptr, nullptr, nullptr, nullptr}, 4};
	if (name == "mask") {
		return &mask;
	}
	if (name == "count_min_sketch") {
		return &count_min_sketch;
	}
	if (name == "explode" || name == "explode_outer") {
		return &generator;
	}
	return nullptr;
}

//! A call with named arguments (Spark's NamedParametersSupport.defaultRearrange): the arguments in the order of the
//! signature, the missing optional ones with their defaults
void PositionalArguments(FunctionExpression &func, const string &name, const NamedSignature &signature) {
	auto &names = signature.names;
	auto &args = func.GetArgumentsMutable();
	vector<ExprPtr> slots(names.size());
	idx_t positional = 0;
	string first_named;
	for (auto &arg : args) {
		if (!arg.HasName()) {
			if (!first_named.empty()) {
				throw BinderException("[UNEXPECTED_POSITIONAL_ARGUMENT] Cannot invoke function `%s` because it contains "
				                      "positional argument(s) following the named argument assigned to `%s`; please "
				                      "rearrange them so the positional arguments come first and then retry the query again.",
				                      name, first_named);
			}
			if (positional >= slots.size()) {
				throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `%s` requires at most %llu parameters but "
				                      "the actual number is %llu.",
				                      name, (unsigned long long)slots.size(), (unsigned long long)args.size());
			}
			slots[positional++] = std::move(arg.GetExpressionMutable());
			continue;
		}
		auto parameter = arg.GetName().GetIdentifierName();
		if (first_named.empty()) {
			first_named = parameter;
		}
		idx_t slot = 0;
		while (slot < names.size() && parameter != names[slot]) {
			slot++;
		}
		if (slot == names.size()) {
			throw BinderException("[UNRECOGNIZED_PARAMETER_NAME] Cannot invoke function `%s` because the function call "
			                      "included a named argument reference for the argument named `%s`, but this function "
			                      "does not include any signature containing an argument with this name.",
			                      name, parameter);
		}
		if (slots[slot]) {
			throw BinderException("[DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.%s] Call to function `%s` is invalid because "
			                      "it includes multiple argument assignments to the same parameter name `%s`.",
			                      slot < positional ? "BOTH_POSITIONAL_AND_NAMED" : "DOUBLE_NAMED_ARGUMENT_REFERENCE",
			                      name, parameter);
		}
		slots[slot] = std::move(arg.GetExpressionMutable());
	}
	args.clear();
	for (idx_t i = 0; i < slots.size(); i++) {
		if (!slots[i]) {
			if (i < signature.required) {
				throw BinderException("[REQUIRED_PARAMETER_NOT_FOUND] Cannot invoke function `%s` because the parameter "
				                      "named `%s` is required, but the function call did not supply a value.",
				                      name, names[i]);
			}
			slots[i] = signature.defaults[i] ? ConstantExpression::String(signature.defaults[i])
			                                 : ConstantExpression::Null();
		}
		args.emplace_back(std::move(slots[i]));
	}
}

//! Is the argument list count's `t.*` (a star qualified by a relation)?
bool HasTableStar(const vector<FunctionArgument> &arguments) {
	for (auto &arg : arguments) {
		auto &argument = arg.GetExpression();
		if (argument.GetExpressionClass() == ExpressionClass::STAR &&
		    !argument.Cast<StarExpression>().RelationName().empty() && !argument.Cast<StarExpression>().IsColumns()) {
			return true;
		}
	}
	return false;
}

//! OverClause's first child is SpOverKeyword; DuckDB's transformer handles its WindowFrame as usual.
void ApplyPostfixNullTreatment(PEGTransformer &t, ParseResult &pr, WindowExpression &window, bool strict) {
	auto &over = OptionalValue(AsList(pr).GetChild(5));
	auto &option = AsList(AsList(over).GetChild(0)).GetChild(0);
	if (!HasOptional(option)) {
		return;
	}
	auto &qualified = window.GetQualifiedName();
	auto name = StringUtil::Lower(window.FunctionName().GetIdentifierName());
	if (!qualified.Schema().empty() || !qualified.Catalog().empty() || (name != "lag" && name != "lead")) {
		throw ParserException(option.GetLocation(), "Postfix NULL treatment is only supported for lag and lead");
	}
	if (window.HasIgnoreNulls()) {
		throw ParserException(option.GetLocation(), "Cannot specify NULL treatment twice");
	}
	if (window.Filter() || window.Distinct() || !window.ArgOrders().empty()) {
		throw ParserException(option.GetLocation(), "Postfix NULL treatment requires a plain lag or lead call");
	}
	if (window.OrderBy().empty()) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1037] Window function %s requires window to be ordered", name);
	}
	window.HasIgnoreNullsMutable() = true;
	window.IgnoreNullsMutable() = t.Transform<bool>(OptionalValue(option));
	if (strict && window.GetArguments().size() >= 2) {
		window.SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA), Identifier("postfix_" + name));
	}
}

//! A constant date spelling, not a foldability test. In particular a CASE returning
//! a NULL date can interact differently with Spark's constant folding of its day cast.
bool IsDateShiftLiteral(const ParsedExpression &expr, ParseResult &pr) {
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
	    StringUtil::CIEquals(expr.Cast<FunctionExpression>().FunctionName().GetIdentifierName(), "timestamp_literal")) {
		// TIMESTAMP '...' (TypeLiteralPost)
		auto &args = expr.Cast<FunctionExpression>().GetArguments();
		return args.size() == 1 && args[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT &&
		       args[0].GetExpression().Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::STRING;
	}
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION && pr.Name() == "FunctionExpression") {
		// RewriteLiterals anchors every injected CAST token at the original timestamp keyword;
		// only the string retains its own offset. A written CAST has distinct token offsets.
		auto &func = expr.Cast<FunctionExpression>();
		if (func.FunctionName() != Identifier("cast_value") || func.GetArguments().empty() ||
		    func.GetArguments()[0].GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT ||
		    func.GetArguments()[0].GetExpression().Cast<ConstantExpression>().GetLiteral().kind != LiteralKind::STRING) {
			return false;
		}
		auto sources = FunctionArgumentSources(pr);
		if (sources.size() != 2) {
			return false;
		}
		vector<string> tokens;
		vector<QueryLocation> at;
		CollectTokens(sources[0], tokens, &at);
		idx_t i = 0, end = tokens.size();
		// CollectTokens omits the string literal, checked on the expression above.
		while (end - i > 5 && tokens[i] == "(" && tokens[end - 1] == ")") {
			i++;
			end--;
		}
		return end - i == 5 && StringUtil::CIEquals(tokens[i], "CAST") && tokens[i + 1] == "(" &&
		       StringUtil::CIEquals(tokens[i + 2], "AS") && tokens[i + 4] == ")" &&
		       (StringUtil::CIEquals(tokens[i + 3], "TIMESTAMP") || StringUtil::CIEquals(tokens[i + 3], "TIMESTAMP_NTZ") ||
		        StringUtil::CIEquals(tokens[i + 3], "TIMESTAMP_LTZ")) &&
		       at[i].IsValid() && at[i + 1].IsValid() && at[i].offset == at[i + 1].offset;
	}
	auto child = &expr;
	if (expr.GetExpressionClass() == ExpressionClass::CAST) {
		auto &cast = expr.Cast<CastExpression>();
		auto target = StringUtil::Upper(cast.TargetType().GetTypeName().GetIdentifierName());
		if (target != "DATE" && target != "TIMESTAMP") {
			return false;
		}
		child = &cast.Child();
	} else if (expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
	           StringUtil::CIEquals(expr.Cast<FunctionExpression>().FunctionName().GetIdentifierName(),
	                                "timestamp_literal") &&
	           expr.Cast<FunctionExpression>().GetArguments().size() == 1) {
		// TIMESTAMP '...' (TypeLiteralPost)
		child = &expr.Cast<FunctionExpression>().GetArguments()[0].GetExpression();
	}
	return child->GetExpressionClass() == ExpressionClass::CONSTANT &&
	       child->Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::STRING;
}

//! The settings Spark reads when it builds a function call (parser, FunctionRegistry and the analyzer's star
//! expansion), read here when the statement is parsed, from the connection's Spark settings
void ApplyFunctionCallSettings(PEGTransformer &t, ParseResult &pr, ExprPtr &expr, bool strict) {
	if (!t.options.context) {
		return;
	}
	auto &context = *t.options.context;
	auto expression_class = expr->GetExpressionClass();
	if (expression_class != ExpressionClass::FUNCTION && expression_class != ExpressionClass::WINDOW) {
		return;
	}
	bool window = expression_class == ExpressionClass::WINDOW;
	auto &qualified = window ? expr->Cast<WindowExpression>().GetQualifiedName()
	                         : expr->Cast<FunctionExpression>().GetQualifiedName();
	if (!qualified.Schema().empty()) {
		return;
	}
	auto name = StringUtil::Lower(qualified.Name().GetIdentifierName());
	auto &args = window ? expr->Cast<WindowExpression>().GetArgumentsMutable()
	                    : expr->Cast<FunctionExpression>().GetArgumentsMutable();
	// Mark only malformed string literals. Leave Catalyst foldability and evaluation of
	// arbitrary day expressions to the existing call path, including scalar subqueries.
	if (!window && qualified.Catalog().empty() && (name == "date_add" || name == "date_sub" || name == "dateadd") &&
	    args.size() == 2 && !args[0].HasName() && !args[1].HasName()) {
		auto &day = args[1].GetExpressionMutable();
		if (day->GetExpressionClass() == ExpressionClass::CONSTANT) {
			auto &literal = day->Cast<ConstantExpression>().GetLiteral();
			if (literal.kind == LiteralKind::STRING && !IsSparkIntString(literal.text) &&
			    IsDateShiftLiteral(args[0].GetExpression(), pr)) {
				day = SparkCall("invalid_literal_days", std::move(day),
				                ConstantExpression::String(name == "dateadd" ? "date_add" : name));
			}
		}
	}
	bool distinct = window ? expr->Cast<WindowExpression>().Distinct() : expr->Cast<FunctionExpression>().Distinct();
	if ((name == "count" || name == "count_star") && args.empty()) {
		// count() (not count(*)): spark.sql.legacy.allowParameterlessCount
		vector<string> tokens;
		CollectTokens(pr, tokens);
		idx_t open = 0;
		while (open < tokens.size() && tokens[open] != "(") {
			open++;
		}
		if (open + 1 >= tokens.size() || tokens[open + 1] != ")") {
			return;
		}
		if (SparkConfBool(context, "spark.sql.legacy.allowParameterlessCount")) {
			// Spark's Count(Seq()) counts the rows where all of its (no) children are not NULL: none
			if (window) {
				expr->Cast<WindowExpression>().SetFunctionName("count");
			} else {
				expr->Cast<FunctionExpression>().SetFunctionName("count");
			}
			args.emplace_back(ConstantExpression::Null());
		} else if (strict) {
			throw BinderException(
			    "[WRONG_NUM_ARGS.WITH_SUGGESTION] The `count` requires  >= 1 parameters but the actual number is 0. "
			    "If you have to call this function with 0 parameters, set the legacy configuration "
			    "\"spark.sql.legacy.allowParameterlessCount\" to \"true\".");
		}
		return;
	}
	if (name == "count" && distinct && args.size() == 1 &&
	    args[0].GetExpression().GetExpressionClass() == ExpressionClass::STAR &&
	    args[0].GetExpression().Cast<StarExpression>().RelationName().empty() &&
	    !args[0].GetExpression().Cast<StarExpression>().IsColumns()) {
		// count(DISTINCT *): Spark expands the star into the columns (count(DISTINCT a, b, ...))
		CountOfTableStar(args, distinct);
		return;
	}
	if (name == "count" && HasTableStar(args)) {
		// count(t.*) alone needs spark.sql.legacy.allowStarWithSingleTableIdentifierInCount; with more arguments
		// Spark expands t.* in any case
		if (args.size() > 1 || SparkConfBool(context, "spark.sql.legacy.allowStarWithSingleTableIdentifierInCount")) {
			CountOfTableStar(args, distinct);
		} else if (strict) {
			throw BinderException("[_LEGACY_ERROR_TEMP_1021] count(%s) is not allowed. Please use count(*) or expand the "
			                      "columns manually, e.g. count(col1, col2).",
			                      args[0].GetExpression().ToString());
		}
		return;
	}
	if (window) {
		// min_by / max_by: the dialect's in both dialects (Spark's ties and NULL values; the strict one checks the bound
		// key). Lenient lag / lead keep the native binder; strict ones check the explicit default.
		if (name == "min_by" || name == "max_by" || (strict && (name == "lag" || name == "lead") && args.size() == 3)) {
			expr->Cast<WindowExpression>().SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA),
			                                                Identifier(name));
		}
		return;
	}
	auto &func = expr->Cast<FunctionExpression>();
	if ((name == "min_by" || name == "max_by") && args.size() == 2 && func.Filter()) {
		// both dialects (owner decision D11 for the lenient one): a FILTER that is not a boolean
		func.FilterMutable() = SparkCall("by_filter", std::move(func.FilterMutable()));
	}
	bool named = false;
	for (auto &arg : args) {
		named = named || arg.HasName();
	}
	if (named) {
		if (!SparkConfBool(context, "spark.sql.allowNamedFunctionArguments")) {
			// Spark's parser has no named arguments with the setting off
			// Spark 3.5's parser keeps the named argument and its analyzer rejects it (QueryCompilationErrors.
			// namedArgumentsNotEnabledError)
			string reference;
			for (auto &arg : args) {
				if (arg.HasName()) {
					reference = arg.GetName().GetIdentifierName() + " => " + arg.GetExpression().ToString();
					break;
				}
			}
			throw ParserException(pr.GetLocation(),
			                      "[NAMED_PARAMETER_SUPPORT_DISABLED] Cannot call function `%s` because named argument "
			                      "references are not enabled here. In this case, the named argument reference was `%s`. "
			                      "Set \"spark.sql.allowNamedFunctionArguments\" to \"true\" to turn on feature.",
			                      name, reference);
		}
		if (auto signature = NamedArgumentSignature(name)) {
			PositionalArguments(func, name, *signature);
		} else if (strict && IsSparkFunction(name)) {
			throw BinderException("[NAMED_PARAMETERS_NOT_SUPPORTED] Named parameters are not supported for function "
			                      "`%s`; please retry the query with positional arguments to the function call instead.",
			                      name);
		}
	}
	if ((name == "format_string" || name == "printf") && !args.empty()) {
		// FormatString: a literal format with an argument index 0 is an analysis error unless
		// spark.sql.legacy.allowZeroIndexInFormatString (then java.util.Formatter fails when it runs)
		auto &format = args[0].GetExpression();
		if (format.GetExpressionClass() == ExpressionClass::CONSTANT &&
		    format.Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::STRING &&
		    format.Cast<ConstantExpression>().GetLiteral().text.find("%0$") != string::npos &&
		    !SparkConfBool(context, "spark.sql.legacy.allowZeroIndexInFormatString")) {
			throw BinderException("[INVALID_PARAMETER_VALUE.ZERO_INDEX] The value of parameter(s) `strfmt` in `%s` is "
			                      "invalid: expects %%1$, %%2$ and so on, but got %%0$.",
			                      name);
		}
	}
}

//! ifnull(a, b): DuckDB's transformer has made it a COALESCE operator. Spark's Nvl is a RuntimeReplaceable expression,
//! not foldable like Coalesce, so it keeps its own name (system.spark.ifnull_value binds like coalesce_value)
ExprPtr KeepIfnullIdentity(ParseResult &pr, ExprPtr expr) {
	if (expr->GetExpressionClass() != ExpressionClass::OPERATOR ||
	    expr->GetExpressionType() != ExpressionType::OPERATOR_COALESCE || pr.Name() != "FunctionExpression") {
		return expr;
	}
	vector<string> tokens;
	CollectTokens(AsList(pr).GetChild(0), tokens);
	if (tokens.size() != 1 || !StringUtil::CIEquals(tokens[0], "ifnull")) {
		return expr;
	}
	vector<ExprPtr> operands;
	for (auto &child : expr->Cast<OperatorExpression>().GetChildrenMutable()) {
		operands.push_back(std::move(child));
	}
	return SparkCall("ifnull_value", std::move(operands));
}

void WrapArgTypeChecks(ParsedExpression &expr, bool strict, const string *lower_name);

bool TimestampTypeIsNtz(PEGTransformer &t);

//! spark.sql.timestampType=TIMESTAMP_NTZ: to_timestamp, try_to_timestamp and make_timestamp return TIMESTAMP_NTZ
//! (ParseToTimestamp / MakeTimestamp take the session's timestamp type when the function is looked up; read here when
//! the statement is parsed, which a view captures like Spark's view.sqlConfig). The calls become the dialect's
//! ntz_* variants, which the name builder prints as the function called.
//! spark.sql.legacy.interval.enabled: Spark's parser makes every interval literal a CalendarInterval (AstBuilder
//! visitInterval), and without it rejects a literal that mixes year-month and day-time fields. The tokenizer, which
//! cannot read the setting, marks such a literal's range "MIXED <error>"; read here when the statement is parsed.
void ApplyLegacyIntervalToCall(PEGTransformer &t, FunctionExpression &func) {
	// the tokenizer's call is system.spark.interval_typed: the schema first (almost every call has none)
	if (func.GetArguments().size() != 2 ||
	    !StringUtil::CIEquals(func.GetQualifiedName().Schema().GetIdentifierName(), SPARK_SCHEMA) ||
	    !StringUtil::CIEquals(func.FunctionName().GetIdentifierName(), "interval_typed") ||
	    func.GetArguments()[1].GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT) {
		return;
	}
	auto value = func.GetArguments()[1].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue();
	if (value.IsNull() || value.type().id() != LogicalTypeId::VARCHAR) {
		return;
	}
	auto &range = StringValue::Get(value);
	if (t.options.context && SparkConfBool(*t.options.context, "spark.sql.legacy.interval.enabled")) {
		if (range != "CALENDAR") {
			func.GetArgumentsMutable()[1].GetExpressionMutable() = make_uniq<ConstantExpression>(Literal::String("CALENDAR"));
		}
	} else if (StringUtil::StartsWith(range, "MIXED ")) {
		throw ParserException(range.substr(6));
	}
}

ExprPtr ApplyTimestampTypeToCall(PEGTransformer &t, ExprPtr expr) {
	if (!expr || expr->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return expr;
	}
	ApplyLegacyIntervalToCall(t, expr->Cast<FunctionExpression>());
	auto &func = expr->Cast<FunctionExpression>();
	auto &qname = func.GetQualifiedName();
	bool spark = (qname.Catalog().empty() && qname.Schema().empty()) ||
	             StringUtil::CIEquals(qname.Schema().GetIdentifierName(), SPARK_SCHEMA);
	if (!spark) {
		return expr;
	}
	auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
	if (name != "to_timestamp" && name != "try_to_timestamp" && name != "make_timestamp") {
		return expr;
	}
	if (!TimestampTypeIsNtz(t)) {
		return expr;
	}
	func.SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA), Identifier("ntz_" + name));
	return expr;
}

//! histogram_numeric(x, n) FILTER (WHERE c): the function is a macro over an aggregate (a macro takes no FILTER) and
//! Spark's NumericHistogram skips NULL inputs, so it is histogram_numeric(CASE WHEN c THEN x END, n), named as written
void HistogramNumericFilter(ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return;
	}
	auto &func = expr.Cast<FunctionExpression>();
	if (!func.Filter() || func.Distinct() || (func.OrderBy() && !func.OrderBy()->orders.empty()) ||
	    !StringUtil::CIEquals(func.FunctionName().GetIdentifierName(), "histogram_numeric") ||
	    func.GetArguments().size() != 2 || !func.GetArguments()[0].GetName().empty()) {
		return;
	}
	string value, buckets, condition;
	if (expr.GetAlias().empty() && SparkNameText(func.GetArguments()[0].GetExpression(), value) &&
	    SparkNameText(func.GetArguments()[1].GetExpression(), buckets) && SparkNameText(*func.Filter(), condition)) {
		expr.SetAlias(Identifier("histogram_numeric(" + value + ", " + buckets + ") FILTER (WHERE " + condition + ")"));
	}
	auto filtered = make_uniq<CaseExpression>();
	CaseCheck check;
	check.when_expr = std::move(func.FilterMutable());
	check.then_expr = std::move(func.GetArgumentsMutable()[0].GetExpressionMutable());
	filtered->CaseChecksMutable().push_back(std::move(check));
	filtered->ElseMutable() = make_uniq<CastExpression>(LogicalType::SQLNULL, ConstantExpression::Null());
	func.GetArgumentsMutable()[0].GetExpressionMutable() = std::move(filtered);
}

//! ExprUtils.convertToMapData: the options argument of from_json / from_csv / to_json / to_csv / schema_of_json /
//! schema_of_csv is a map(...) call (INVALID_OPTIONS.NON_MAP_FUNCTION) of string keys and values (NON_STRING_TYPE: a
//! literal that is no string here; the binder checks the map's type)
void CheckFormatOptions(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return;
	}
	auto &func = expr.Cast<FunctionExpression>();
	auto &name = func.FunctionName().GetIdentifierName();
	if (name.size() < 6 || name.size() > 14) {
		return;
	}
	idx_t index;
	if (StringUtil::CIEquals(name, "from_json") || StringUtil::CIEquals(name, "from_csv")) {
		index = 2;
	} else if (StringUtil::CIEquals(name, "to_json") || StringUtil::CIEquals(name, "to_csv") ||
	           StringUtil::CIEquals(name, "schema_of_json") || StringUtil::CIEquals(name, "schema_of_csv")) {
		index = 1;
	} else {
		return;
	}
	auto &args = func.GetArguments();
	if (args.size() <= index || args[index].HasName()) {
		return;
	}
	auto &options = args[index].GetExpression();
	// (the schema is evaluated before the options)
	if (index == 2 && args[1].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
		auto type = args[1].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().type().id();
		if (type != LogicalTypeId::VARCHAR && type != LogicalTypeId::STRING_LITERAL) {
			throw BinderException("[INVALID_SCHEMA.NON_STRING_LITERAL] The input schema \"%s\" must be a string literal.",
			                      args[1].GetExpression().ToString());
		}
	}
	auto constructor = options.GetExpressionClass() == ExpressionClass::FUNCTION
	                       ? StringUtil::Lower(options.Cast<FunctionExpression>().FunctionName().GetIdentifierName())
	                       : string();
	if (constructor != "map" && constructor != "map_ctor") {
		throw BinderException("[INVALID_OPTIONS.NON_MAP_FUNCTION] Invalid options: Must use the `map()` function for "
		                      "options.");
	}
	// the map's key and value types must be STRING (convertToMapData: sameType as map<string,string>): CreateMap widens
	// a list of literals to one type, which is STRING when one of them is a string; NULLs alone (or no entries) are
	// NullType. (map_ctor(array(keys...), array(values...)), TransformMapCtor)
	vector<vector<reference<const ParsedExpression>>> lists(2);
	auto &parts = options.Cast<FunctionExpression>().GetArguments();
	if (constructor == "map_ctor") {
		for (idx_t i = 0; i < parts.size() && i < 2; i++) {
			auto &list = parts[i].GetExpression();
			if (list.GetExpressionClass() != ExpressionClass::FUNCTION) {
				return;
			}
			for (auto &item : list.Cast<FunctionExpression>().GetArguments()) {
				lists[i].push_back(item.GetExpression());
			}
		}
	} else {
		for (idx_t i = 0; i < parts.size(); i++) {
			lists[i % 2].push_back(parts[i].GetExpression());
		}
	}
	for (auto &list : lists) {
		bool string_type = false;
		for (auto &entry : list) {
			auto &value = entry.get();
			if (value.GetExpressionClass() != ExpressionClass::CONSTANT) {
				string_type = true; // (an expression's type is checked when it is bound)
				break;
			}
			auto type = value.Cast<ConstantExpression>().GetLiteral().ToValue().type().id();
			string_type = string_type || type == LogicalTypeId::VARCHAR || type == LogicalTypeId::STRING_LITERAL;
		}
		if (!string_type) {
			throw BinderException("[INVALID_OPTIONS.NON_STRING_TYPE] Invalid options: A type of keys and values in "
			                      "`map()` must be string, but got \"MAP\".");
		}
	}
}

bool CheckFoldableArguments(ParsedExpression &expr);

//! f(*), f(t.*), f(x, *): Spark's analyzer writes the star out as the columns before it resolves the function
//! (expandStarExpression), so the arity checks and rewrites of the call and its generated name see the columns. The
//! columns are only known when the statement is bound: the call becomes spark.star_call(statement text, 'offset:length
//! ...' of its stars, function name[, the call as DuckDB reads it]), which ExpandStarCalls (spark_semantics.cpp)
//! replaces by parsing the text again. nullptr for a call without a star (count(*), count(t.*) have their own rules).
ExprPtr StarCall(PEGTransformer &t, ParseResult &pr, ParsedExpression &expr) {
	auto is_star = [](const ParsedExpression &child) {
		return child.GetExpressionClass() == ExpressionClass::STAR && !child.Cast<StarExpression>().IsColumns();
	};
	bool written = false, empty = false;
	string name;
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION || expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		bool window = expr.GetExpressionClass() == ExpressionClass::WINDOW;
		auto &args = window ? expr.Cast<WindowExpression>().GetArguments() : expr.Cast<FunctionExpression>().GetArguments();
		// (DuckDB's transformer drops a single unqualified star: count(*) is count())
		empty = args.empty();
		for (auto &arg : args) {
			written = written || is_star(arg.GetExpression());
		}
		if (!written && !empty) {
			return nullptr;
		}
		name = StringUtil::Lower((window ? expr.Cast<WindowExpression>().FunctionName()
		                                 : expr.Cast<FunctionExpression>().FunctionName())
		                             .GetIdentifierName());
		if (name == "count_star" || name == "spark_script_line" || (name == "count" && args.size() <= 1) || StringUtil::StartsWith(name, "__spark_")) {
			return nullptr;
		}
	} else if (expr.GetExpressionClass() == ExpressionClass::OPERATOR || expr.GetExpressionClass() == ExpressionClass::CASE) {
		ParsedExpressionIterator::EnumerateChildren(
		    expr, [&](const ParsedExpression &child) { written = written || is_star(child); });
		if (!written) {
			return nullptr;
		}
	} else {
		return nullptr;
	}
	auto source = t.token_iterator.Source();
	if (!source) {
		return nullptr;
	}
	vector<string> tokens;
	vector<QueryLocation> locations;
	CollectTokens(pr, tokens, &locations);
	idx_t open = 0;
	while (open < tokens.size() && tokens[open] != "(") {
		open++;
	}
	if (open + 1 >= tokens.size() || locations.size() != tokens.size() || (empty && tokens[open + 1] != "*")) {
		return nullptr;
	}
	if (open > 0 && (name.empty() || name == "struct_pack")) {
		name = StringUtil::Lower(tokens[open - 1]);
	}
	string stars;
	idx_t depth = 0, statement_start = 0, statement_end = 0;
	for (idx_t i = open; i < tokens.size(); i++) {
		if (tokens[i] == "(" || tokens[i] == "[") {
			depth++;
		} else if (tokens[i] == ")" || tokens[i] == "]") {
			if (--depth == 0) {
				break;
			}
		} else if (depth == 1 && tokens[i] == "*" && i + 1 < tokens.size() &&
		           (tokens[i + 1] == "," || tokens[i + 1] == ")")) {
			auto begin = i;
			// t.*, db.t.* (CollectTokens leaves the dots out)
			auto after_dot = [&](idx_t token) {
				auto at = locations[token].IsValid() ? MinValue<idx_t>(locations[token].offset, source->size()) : 0;
				while (at > 0 && StringUtil::CharacterIsSpace((*source)[at - 1])) {
					at--;
				}
				return at > 0 && (*source)[at - 1] == '.';
			};
			while (begin > open + 1 && after_dot(begin)) {
				begin--;
			}
			auto first = locations[begin].offset, last = locations[i].offset;
			if (!locations[begin].IsValid() || !locations[i].IsValid() || last >= source->size() ||
			    (*source)[last] != '*' || first > last ||
			    !(stars.empty() ? SparkEnclosingStatementSpan(source.get(), first, statement_start, statement_end)
			                    : first >= statement_start && last < statement_end)) {
				return nullptr;
			}
			stars += (stars.empty() ? "" : " ") + to_string(first - statement_start) + ":" + to_string(last + 1 - first);
		}
	}
	if (stars.empty()) {
		return nullptr;
	}
	auto end = MinValue<idx_t>(statement_end, source->size());
	vector<ExprPtr> args;
	args.push_back(ConstantExpression::String(source->substr(statement_start, end - statement_start)));
	args.push_back(ConstantExpression::String(stars));
	args.push_back(ConstantExpression::String(name));
	if (written) {
		args.push_back(expr.Copy());
	}
	auto result = SparkCall("star_call", std::move(args));
	result->SetQueryLocation(pr.GetLocation());
	return result;
}

ExprPtr FunctionCallPost(PEGTransformer &t, ParseResult &pr, ExprPtr expr, idx_t in_window_definition) {
	t.in_window_definition = in_window_definition != 0;
	if (auto star_call = StarCall(t, pr, *expr)) {
		return star_call;
	}
	if (expr->GetExpressionClass() == ExpressionClass::FUNCTION && pr.Name() == "FunctionExpression") {
		// iff is not a Spark 3.5 function (FunctionRegistry has only `if`): UNRESOLVED_ROUTINE, as spark_strict reports
		// it (CheckSparkFunctionName), in the lenient dialect too
		auto &func = expr->Cast<FunctionExpression>();
		if (func.GetQualifiedName().Schema().empty() && StringUtil::Lower(func.FunctionName().GetIdentifierName()) == "iff") {
			vector<string> written;
			CollectTokens(AsList(pr).GetChild(0), written);
			throw BinderException(pr.GetLocation(),
			                      "[UNRESOLVED_ROUTINE] Cannot resolve function `%s`: it is not a Spark SQL function",
			                      written.size() == 1 ? written[0] : func.FunctionName().GetIdentifierName());
		}
	}
	expr = KeepIfnullIdentity(pr, std::move(expr));
	if (expr->GetExpressionClass() == ExpressionClass::WINDOW && pr.Name() == "FunctionExpression") {
		ApplyPostfixNullTreatment(t, pr, expr->Cast<WindowExpression>(), false);
	}
	ApplyFunctionCallSettings(t, pr, expr, false);
	CheckFormatOptions(*expr);
	FoldStackCount(pr, *expr);
	if (auto result = RewriteNamedStruct(t, pr, *expr)) {
		return result;
	}
	if (auto unit_call = DatetimeUnitCall(*expr)) {
		return FinalizeFunctionHookResult(std::move(unit_call));
	}
	if (expr->GetExpressionClass() == ExpressionClass::WINDOW) {
		// owner decision D11: a non-constant bucket count / offset of ntile / nth_value (a per-row value gives a result
		// without meaning) is Spark's NON_FOLDABLE_INPUT in the lenient dialect too
		auto window_name = StringUtil::Lower(expr->Cast<WindowExpression>().FunctionName().GetIdentifierName());
		if (window_name == "ntile" || window_name == "nth_value") {
			CheckFoldableArguments(*expr);
		}
		WrapWindowArguments(*expr, false); // a call is wrapped by RewriteFunction, a window function here
	}
	HistogramNumericFilter(*expr);
	if (!expr->HasQueryLocation() && pr.GetOffset().IsValid()) {
		// the call's own location (the transformer sets it only on the returned node, which a rewrite can wrap):
		// its binder errors keep their position
		expr->SetQueryLocation(pr.GetLocation());
	}
	return ApplyTimestampTypeToCall(t, FinalizeFunctionHookResult(std::move(expr)));
}

//! Is a parsed expression foldable in Spark's analyzer? Expression.foldable is a property of the expression class:
//! columns, subqueries, lambda variables and windows are not; a function call is when its arguments are, unless its
//! Spark class is never foldable (spark_foldable.inc, generated from Spark: nvl, ifnull, nvl2, nullif, left, try_add,
//! aggregates, higher-order functions, ...)
bool IsFoldable(const ParsedExpression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF:
	case ExpressionClass::SUBQUERY:
	case ExpressionClass::LAMBDA_REF:
	case ExpressionClass::WINDOW:
	case ExpressionClass::STAR:
		return false;
	case ExpressionClass::FUNCTION: {
		auto &func = expr.Cast<FunctionExpression>();
		auto &qname = func.GetQualifiedName();
		bool spark = (qname.Catalog().empty() && qname.Schema().empty()) ||
		             StringUtil::CIEquals(qname.Schema().GetIdentifierName(), SPARK_SCHEMA);
		auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		if (spark && SparkFunctionNotFoldable(name == "ifnull_value" ? "ifnull" : name)) {
			return false;
		}
		break;
	}
	default:
		break;
	}
	bool foldable = true;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		foldable = foldable && IsFoldable(child);
	});
	return foldable;
}

//! spark_strict: arguments that Spark requires to be foldable or literal (spark_foldable.inc, found by analyzing each
//! documented call in Spark with the argument replaced by a scalar subquery and by coalesce(arg, arg))
//! the expression reads a column (of the FROM clause or an outer query)
bool ReferencesColumn(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { found = found || ReferencesColumn(child); });
	return found;
}

//! returns true when an argument was replaced by its bind-time error
bool CheckFoldableArguments(ParsedExpression &expr) {
	const QualifiedName *qualified;
	vector<FunctionArgument> *arguments;
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		qualified = &expr.Cast<FunctionExpression>().GetQualifiedName();
		arguments = &expr.Cast<FunctionExpression>().GetArgumentsMutable();
	} else if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		qualified = &expr.Cast<WindowExpression>().GetQualifiedName();
		arguments = &expr.Cast<WindowExpression>().GetArgumentsMutable();
	} else {
		return false;
	}
	auto &qname = *qualified;
	bool unqualified = qname.Catalog().empty() && qname.Schema().empty();
	bool builtin = StringUtil::CIEquals(qname.Catalog().GetIdentifierName(), SYSTEM_CATALOG) &&
	               StringUtil::CIEquals(qname.Schema().GetIdentifierName(), SPARK_SCHEMA);
	if (!unqualified && !builtin) {
		return false;
	}
	auto name = StringUtil::Lower(qname.Name().GetIdentifierName());
	if (!HasSparkConstantArguments(name)) {
		return false; // one lookup for the calls without such arguments, which are most
	}
	auto &args = *arguments;
	if (args.size() == 2 && (name == "first" || name == "first_value" || name == "last" || name == "last_value" ||
	                         name == "any_value")) {
		// FirstLast.validateIgnoreNullExpr, when the call is built (before its arguments resolve): the ignoreNulls
		// argument is the literal TRUE or FALSE as written (not NULL, a number or a foldable expression); the message
		// names the class (last for last_value, first for first_value)
		auto &arg = WithoutArgumentCheck(args[1].GetExpression());
		bool literal = arg.GetExpressionClass() == ExpressionClass::CONSTANT &&
		               arg.Cast<ConstantExpression>().GetLiteral().ToValue().type().id() == LogicalTypeId::BOOLEAN &&
		               !arg.Cast<ConstantExpression>().GetLiteral().ToValue().IsNull();
		if (!literal) {
			string shown = name == "first_value" ? string("first") : name == "last_value" ? string("last") : name;
			throw BinderException("[_LEGACY_ERROR_TEMP_1210] The second argument in %s should be a boolean literal.",
			                      shown.c_str());
		}
	}
	for (idx_t pos = 0; pos < args.size(); pos++) {
		auto rule = FindSparkConstantArgument(name, args.size(), pos);
		if (!rule) {
			continue;
		}
		auto &arg = WithoutArgumentCheck(args[pos].GetExpression());
		bool ok = rule->literal ? arg.GetExpressionClass() == ExpressionClass::CONSTANT : IsFoldable(arg);
		if (!ok && !ReferencesColumn(arg)) {
			// no column: raised now, so also in a CTE the query does not use (DuckDB does not bind it, Spark analyzes
			// it) and before the errors of the other arguments (sort_array's direction before its array's ordering)
			throw BinderException("[%s] Cannot resolve \"%s\" due to data type mismatch: argument %llu of %s must be %s.",
			                      *rule->error ? rule->error : "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT", name,
			                      (unsigned long long)(pos + 1), name, rule->literal ? "a literal" : "foldable");
		}
		if (!ok) {
			// a column: raised when the argument is bound (non_foldable_error), after the FROM clause, whose errors
			// (an invalid inline table, an unresolved column) Spark's analyzer reports first
			auto message = StringUtil::Format(
			    "[%s] Cannot resolve \"%s\" due to data type mismatch: argument %llu of %s must be %s.",
			    *rule->error ? rule->error : "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT", name,
			    (unsigned long long)(pos + 1), name, rule->literal ? "a literal" : "foldable");
			vector<ExprPtr> error_args;
			error_args.push_back(std::move(args[pos].GetExpressionMutable()));
			error_args.push_back(ConstantExpression::String(message));
			// the slot's check_arg key: its type is checked first, as in Spark's checkInputDataTypes
			error_args.push_back(
			    ConstantExpression::String(name + ":" + to_string(pos) + ":" + to_string(args.size())));
			args[pos].GetExpressionMutable() = SparkCall("non_foldable_error", std::move(error_args));
			return true;
		}
	}
	return false;
}

//! spark_strict: an untyped NULL literal where Spark's analyzer wants a typed value (found by calling every Spark
//! function with NULL in each position): the check has to run on the parsed query, as DuckDB types the NULL later
void CheckNullLiteralArguments(const ParsedExpression &expr) {
	// {function, {position, error class}}
	using Rule = vector<pair<idx_t, const char *>>;
	static const unordered_map<string, Rule> RULES = {
	    {"array_contains", {{0, "NULL_TYPE"}, {1, "NULL_TYPE"}}},
	    {"array_position", {{0, "NULL_TYPE"}}},
	    {"map_contains_key", {{1, "NULL_TYPE"}}},
	    {"array_append", {{0, "UNEXPECTED_INPUT_TYPE"}}},
	    {"array_prepend", {{0, "UNEXPECTED_INPUT_TYPE"}}},
	    // ArrayInsert: no common element type with a NULL array, an INT position
	    {"array_insert", {{0, "ARRAY_FUNCTION_DIFF_TYPES"}, {1, "UNEXPECTED_INPUT_TYPE"}}},
	    {"array_remove", {{0, "ARRAY_FUNCTION_DIFF_TYPES"}}},
	    {"array_sort", {{0, "UNEXPECTED_INPUT_TYPE"}}}};
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return;
	}
	auto &func = expr.Cast<FunctionExpression>();
	auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
	auto &args = func.GetArguments();
	auto is_null = [&](idx_t position) {
		auto &arg = WithoutArgumentCheck(args[position].GetExpression());
		return arg.GetExpressionClass() == ExpressionClass::CONSTANT &&
		       arg.Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::NULL_LITERAL;
	};
	auto entry = RULES.find(name);
	if (entry == RULES.end()) {
		// the slots where Spark rejects a NULL literal (generated from Spark's answers)
		bool unqualified = func.GetQualifiedName().Catalog().empty() && func.GetQualifiedName().Schema().empty();
		for (idx_t position = 0; unqualified && position < args.size(); position++) {
			if (args[position].HasName() || !is_null(position)) {
				continue;
			}
			if (auto error = FindSparkNullArgumentError(name, args.size(), position)) {
				// the call as Spark prints it; DuckDB's text would show the dialect's internal rewrites (map_ctor)
				string shown;
				if (!SparkNameText(expr, shown)) {
					shown = func.ToString();
				}
				throw BinderException("[%s] Cannot resolve \"%s\" due to data type mismatch: Parameter %llu of %s does "
				                      "not accept an untyped NULL.",
				                      error, shown, (unsigned long long)position + 1, name);
			}
		}
		return;
	}
	// the call as Spark prints it; DuckDB's text would show the dialect's internal rewrites (map_ctor, "array")
	string shown;
	if (!SparkNameText(expr, shown)) {
		shown = func.ToString();
	}
	for (auto &rule : entry->second) {
		auto position = rule.first;
		string error = rule.second;
		if (position < args.size() &&
		    WithoutArgumentCheck(args[position].GetExpression()).GetExpressionClass() == ExpressionClass::CONSTANT &&
		    StringUtil::CIEquals(WithoutArgumentCheck(args[position].GetExpression()).ToString(), "NULL")) {
			if (error == "NULL_TYPE") {
				throw BinderException("[DATATYPE_MISMATCH.NULL_TYPE] Cannot resolve \"%s\" due to data type mismatch: "
				                      "Null typed values cannot be used as arguments of `%s`.",
				                      shown, name);
			}
			if (error == "ARRAY_FUNCTION_DIFF_TYPES") {
				throw BinderException("[DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES] Cannot resolve \"%s\" due to data "
				                      "type mismatch: Input to `%s` should have been \"ARRAY\" followed by a value with "
				                      "same element type, but it's [\"VOID\", ...].",
				                      shown, name);
			}
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s\" due to data type "
			                      "mismatch: Parameter %llu requires the \"%s\" type, however NULL has the type "
			                      "\"VOID\".",
			                      shown, (unsigned long long)position, position == 0 ? "ARRAY" : "INT");
		}
	}
}

//! Arguments of a Spark function call are wrapped in check_arg(value, 'function:position:arity'), checked at bind
//! time against the types Spark's expression declares (spark_arg_specs.inc: Spark's implicit cast in both dialects, a
//! rejection in spark_strict) and, in spark_strict, against the argument types Spark rejects (spark_arg_types.inc).
//! Lambdas and calls with named arguments are left alone.
//! A number as the transformer builds it for relativeSD: a constant, a typed (0.05D) or exponent (1e-1) literal, a
//! decimal literal (cast_value('0.05', NULL::DECIMAL(2,2)) with exactly the literal's own type, so that CAST('0.05' AS
//! DOUBLE) is not one; CAST('0.05' AS DECIMAL(2,2)) builds the same tree and passes), or the negation of one
bool IsRelativeSDLiteral(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
		return expr.Cast<ConstantExpression>().GetLiteral().ToValue().type().IsNumeric();
	}
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &func = expr.Cast<FunctionExpression>();
	auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
	auto &args = func.GetArguments();
	if (args.size() == 1 && (name == "typed_literal" || name == "floating_literal")) {
		return IsNumericLiteralExpr(args[0].GetExpression());
	}
	if (args.size() == 1 && name == "negative") {
		return IsRelativeSDLiteral(args[0].GetExpression());
	}
	if (name != "cast_value" || args.size() != 2 ||
	    args[0].GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT) {
		return false;
	}
	auto text = args[0].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue();
	if (text.type().id() != LogicalTypeId::VARCHAR) {
		return false;
	}
	string plain;
	auto type = SparkDecimalLiteralType(StringValue::Get(text), plain);
	return StringUtil::Replace(args[1].GetExpression().ToString(), " ", "") ==
	       StringUtil::Replace("CAST(NULL AS " + type + ")", " ", "");
}

void WrapArgTypeChecks(ParsedExpression &expr, bool strict, const string *lower_name) {
	vector<FunctionArgument> *arguments;
	string name;
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = expr.Cast<FunctionExpression>();
		if (!func.GetQualifiedName().Schema().empty()) {
			return;
		}
		name = lower_name ? *lower_name : StringUtil::Lower(func.FunctionName().GetIdentifierName());
		arguments = &func.GetArgumentsMutable();
	} else if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		auto &window = expr.Cast<WindowExpression>();
		if (!window.GetQualifiedName().Schema().empty() || !window.GetQualifiedName().Catalog().empty()) {
			return;
		}
		name = StringUtil::Lower(window.FunctionName().GetIdentifierName());
		arguments = &window.GetArgumentsMutable();
	} else {
		return;
	}
	if ((name == "date_part" || name == "datepart" || name == "extract") && arguments->size() == 2 &&
	    (*arguments)[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT &&
	    (*arguments)[0].GetExpression().Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::NULL_LITERAL) {
		return; // DatePart.toEquivalentExpr: a NULL field is a NULL DOUBLE without a look at the source
	}
	if ((name == "aggregate" || name == "reduce") && arguments->size() >= 3 &&
	    (*arguments)[2].GetExpression().GetExpressionClass() == ExpressionClass::LAMBDA) {
		// ArrayAggregate reinterprets the merge lambda's result under the accumulator's field names
		// (equalsStructurally): a struct other than a row (which stays unnamed, NameRows) is made positional, once
		auto &body = (*arguments)[2].GetExpressionMutable()->Cast<LambdaExpression>().RightMutable();
		bool wrapped = body->GetExpressionClass() == ExpressionClass::FUNCTION &&
		               StringUtil::CIEquals(body->Cast<FunctionExpression>().FunctionName().GetIdentifierName(),
		                                    "unname_struct");
		if (!wrapped && !IsRowCall(*body)) {
			body = SparkCall("unname_struct", std::move(body));
		}
	}
	if (name == "approx_count_distinct" && arguments->size() == 2) {
		// validateDoubleLiteral: relativeSD must be written as a number; anything else is a string here, which the
		// aggregate's bind rejects with _LEGACY_ERROR_TEMP_1104 (a literal's own type is checked there)
		if (!IsRelativeSDLiteral((*arguments)[1].GetExpression())) {
			(*arguments)[1] = FunctionArgument(ConstantExpression::String("not a literal"));
		}
	}
	// ElementAt checks the pair of bound types and emits the specific array/map error.
	// (decode of more than two arguments compares values of any type)
	if (name == "element_at" || name == "try_element_at" || !HasArgTypeRows(name) ||
	    (name == "decode" && arguments->size() > 2)) {
		return;
	}
	auto &args = *arguments;
	for (auto &arg : args) {
		if (arg.HasName()) {
			return;
		}
	}
	// NullIntolerant functions whose arguments can fail to convert under ANSI: with a NULL literal the call is NULL and
	// the other arguments are never evaluated (round('x', NULL)); so is trunc(d, 'no format') (TruncInstant)
	static const unordered_set<string> NULL_INTOLERANT = {
	    "atan2",     "round",         "bround",  "date_format", "from_unixtime", "from_utc_timestamp", "to_utc_timestamp",
	    "log",       "to_char",       "to_varchar", "trunc"};
	idx_t null_argument = args.size();
	if (args.size() == 2 && NULL_INTOLERANT.count(name)) {
		for (idx_t i = 0; i < args.size(); i++) {
			if (args[i].GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT) {
				continue;
			}
			auto value = args[i].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue();
			static const unordered_set<string> TRUNC_FORMATS = {"year", "yyyy", "yy", "quarter", "month", "mm", "mon", "week"};
			if (i == 0 && (name == "to_char" || name == "to_varchar" || name == "round" || name == "bround")) {
				continue; // (the format or the scale is evaluated at analysis, with a NULL number too)
			}
			if (value.IsNull() ||
			    (name == "trunc" && i == 1 && !TRUNC_FORMATS.count(StringUtil::Lower(value.ToString())))) {
				null_argument = i;
			}
		}
	}
	for (idx_t i = 0; i < args.size(); i++) {
		auto &argument = args[i].GetExpressionMutable();
		if (argument->GetExpressionClass() == ExpressionClass::LAMBDA || &WithoutArgumentCheck(*argument) != argument.get()) {
			continue;
		}
		bool spec = HasArgTypeSpec(name, args.size(), i);
		if (!spec && !(strict ? HasArgTypeRule(name, i) : HasD11ArgTypeRule(name, i))) {
			continue;
		}
		if (!spec && argument->GetExpressionClass() == ExpressionClass::FUNCTION) {
			// a constructor call (as transformed: array, map_ctor, map_from_arrays, struct_pack, __named_struct) whose
			// kind the strict-only rule accepts passes it unchanged: no wrapper, so the column name is the lenient one
			auto &call = argument->Cast<FunctionExpression>();
			auto &qualified = call.GetQualifiedName();
			auto &function = call.FunctionName().GetIdentifierName();
			bool spark = StringUtil::CIEquals(qualified.Schema().GetIdentifierName(), SPARK_SCHEMA);
			const char *constructor = nullptr;
			if (qualified.Schema().empty() && function == "struct_pack") {
				constructor = "struct";
			} else if ((spark || qualified.Schema().empty()) &&
			           (function == "array" || function == "map_from_arrays")) {
				constructor = function == "array" ? "array" : "map";
			} else if (spark && (function == "map_ctor" || function == "__named_struct")) {
				constructor = function == "map_ctor" ? "map" : "struct";
			}
			if (constructor && ArgTypeRuleAcceptsConstructor(name, i, constructor)) {
				continue;
			}
		}
		// one constant key, 'function:position[:arity]' (each argument of the wrapper costs binding)
		vector<ExprPtr> check;
		check.reserve(2);
		check.push_back(std::move(argument));
		bool unevaluated = null_argument < args.size() && i != null_argument;
		check.push_back(ConstantExpression::String(name + ":" + to_string(i) + ":" + to_string(args.size()) +
		                                           (unevaluated ? "!" : "")));
		argument = SparkCall("check_arg", std::move(check));
	}
}

//! spark_strict: unknown functions inside expression subqueries (scalar, EXISTS, IN, ANY / ALL, ARRAY(SELECT ...)).
//! Spark's LookupFunctions checks a plan's own expressions before anything else, but not those of a subquery, which
//! the analyzer resolves only once the enclosing operator's relations resolve (Spark expert, live 3.5.10). So a name
//! inside such a subquery is not rejected while parsing: the subquery's FROM becomes spark_bind_error(message), which
//! DuckDB binds after the enclosing FROM and before the subquery's own relations and expressions.
idx_t ExpressionSubqueryPre(PEGTransformer &, ParseResult &) {
	auto &state = DeferredRoutines();
	state.depth++;
	if (state.pending.size() <= state.depth) {
		state.pending.resize(state.depth + 1);
		state.locations.resize(state.depth + 1);
	}
	state.pending[state.depth].clear();
	return 0;
}

//! The subquery of a transformed expression subquery: its leftmost query block gets spark_bind_error as its FROM
void ApplyDeferredRoutine(ParsedExpression *expr) {
	auto &state = DeferredRoutines();
	if (state.depth == 0) {
		return;
	}
	auto message = std::move(state.pending[state.depth]);
	auto location = state.locations[state.depth];
	state.pending[state.depth].clear();
	state.depth--;
	if (message.empty()) {
		return;
	}
	// (NOT EXISTS is a NOT over the subquery)
	if (expr && expr->GetExpressionType() == ExpressionType::OPERATOR_NOT &&
	    expr->GetExpressionClass() == ExpressionClass::OPERATOR &&
	    expr->Cast<OperatorExpression>().GetChildren().size() == 1) {
		expr = expr->Cast<OperatorExpression>().GetChildrenMutable()[0].get();
	}
	QueryNode *node = nullptr;
	if (expr && expr->GetExpressionClass() == ExpressionClass::SUBQUERY) {
		auto &subquery = expr->Cast<SubqueryExpression>();
		if (subquery.Subquery() && subquery.Subquery()->node) {
			node = subquery.SubqueryMutable()->node.get();
		}
	}
	while (node && node->type == QueryNodeType::SET_OPERATION_NODE && !node->Cast<SetOperationNode>().children.empty()) {
		node = node->Cast<SetOperationNode>().children[0].get();
	}
	if (!node || node->type != QueryNodeType::SELECT_NODE) {
		// (no query block to carry it: reported now rather than lost)
		throw BinderException(location, "%s", message);
	}
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(message));
	auto function = make_uniq<TableFunctionRef>();
	function->function = make_uniq<FunctionExpression>(
	    QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA), Identifier("spark_bind_error")),
	    std::move(args));
	// (the call's position: the binder adds it to the error the table function raises)
	function->query_location = location;
	node->Cast<SelectNode>().from_table = std::move(function);
}

ExprPtr ExpressionSubqueryPost(PEGTransformer &, ParseResult &, ExprPtr expr, idx_t) {
	ApplyDeferredRoutine(expr.get());
	return expr;
}

OtherOperatorTail AnyAllSubqueryPost(PEGTransformer &, ParseResult &, OtherOperatorTail tail, idx_t) {
	ApplyDeferredRoutine(tail.expression.get());
	return tail;
}

idx_t StrictStatementPre(PEGTransformer &, ParseResult &) {
	auto &state = DeferredRoutines();
	state.depth = 0;
	state.pending.clear();
	state.locations.clear();
	return 0;
}

//! FunctionExpression in spark_strict: the name the user wrote must be a Spark function (checked before the
//! arguments are transformed and before DuckDB's own rewrites such as count() -> count_star)
//! TrimExpression <- 'TRIM' Parens(TrimArguments), TrimArguments <- TrimDirection? TrimSource? List(Expression): 1 when
//! neither the direction nor `... FROM` is written (trim(a, b), a function call), else 0
idx_t TrimCallPre(PEGTransformer &, ParseResult &pr) {
	auto &parens = AsList(AsList(pr).GetChild(1));
	auto &arguments = AsList(parens.GetChild(1));
	return !HasOptional(arguments.GetChild(0)) && !HasOptional(arguments.GetChild(1)) ? 1 : 0;
}

//! trim(trimStr, str) called as a function (TrimCallPre): DuckDB's TrimExpression made it trim(trimStr, str) in
//! DuckDB's order (string, characters); Spark's characters come first, so the arguments trade places
ExprPtr TrimCallPost(PEGTransformer &, ParseResult &, ExprPtr expr, idx_t call) {
	if (call && expr->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &args = expr->Cast<FunctionExpression>().GetArgumentsMutable();
		if (args.size() == 2) {
			std::swap(args[0], args[1]);
		}
	}
	return expr;
}

//! A function call trim(trimStr, str), ltrim(trimStr, str) or rtrim(trimStr, str): Spark's StringTrim* builders take
//! the characters first (trim('a', 'aba') = 'b'); the call becomes trim(str, trimStr), the order DuckDB's trim and the
//! TRIM(BOTH c FROM s) form use, before the function hook (only on FunctionExpression: the FROM forms are already so)
template <hook_post_t<ExprPtr> POST>
ExprPtr TrimCallArguments(PEGTransformer &t, ParseResult &pr, ExprPtr expr, idx_t state) {
	if (expr->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = expr->Cast<FunctionExpression>();
		auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		auto &args = func.GetArgumentsMutable();
		if (func.GetQualifiedName().Schema().empty() && (name == "trim" || name == "ltrim" || name == "rtrim") &&
		    args.size() == 2 && args[0].GetName().empty() && args[1].GetName().empty()) {
			std::swap(args[0], args[1]);
		}
	}
	return POST(t, pr, std::move(expr), state);
}

//! spark_strict: a call of a built-in function with a number of arguments its FunctionRegistry entry does not take, which
//! Spark reports before it looks at the arguments' types
static void CheckSparkArgumentCount(const string &name, ParseResult &pr) {
	static const unordered_map<string, pair<int, int>> ARITY = {
#include "spark_function_arity.inc"
	};
	auto entry = ARITY.find(StringUtil::Lower(name));
	if (entry == ARITY.end()) {
		return;
	}
	idx_t count = 0;
	// FunctionExpressionArguments -> Parens(FunctionExpressionArgumentList) -> FunctionArgumentList? -> List
	auto &parens = AsList(AsList(pr).GetChild(1)).GetChild(0);
	auto &arguments = AsList(AsList(parens).GetChild(1)).GetChild(1);
	if (arguments.type == ParseResultType::OPTIONAL && arguments.Cast<OptionalParseResult>().HasResult()) {
		count = FunctionArgumentSources(pr).size();
	}
	auto least = idx_t(entry->second.first);
	auto most = entry->second.second < 0 ? NumericLimits<idx_t>::Maximum() : idx_t(entry->second.second);
	if (count >= least && count <= most) {
		return;
	}
	if (HasOptional(AsList(pr).GetChild(2))) {
		return; // f(...) WITHIN GROUP (...): percentile_cont's and percentile_disc's syntax only (StrictFunctionCallPost)
	}
	static const unordered_set<string> UNIT_FORMS = {"dateadd", "date_add", "datediff", "date_diff"};
	if (count == 3 && UNIT_FORMS.count(entry->first)) {
		return; // DATEADD(DAY, 1, d): the grammar's datetime unit forms
	}
	if (count > 0) {
		for (auto &item : FunctionArgumentSources(pr)) {
			vector<string> tokens;
			CollectTokens(item.get(), tokens, nullptr, true);
			// f(*) and f(t.*) have one argument per column; named arguments are PositionalArguments' to check
			if (tokens.empty() || tokens.back() == "*" ||
			    (tokens.size() > 2 && (tokens[1] == "=>" || tokens[1] == ":="))) {
				return;
			}
		}
	}
	string expected;
	if (entry->second.second < 0) {
		expected = "> " + to_string(least - 1);
	} else if (least >= most) {
		expected = to_string(most);
	} else {
		for (idx_t i = least; i <= most; i++) {
			expected += (i == least ? "[" : ", ") + to_string(i);
		}
		expected += "]";
	}
	throw BinderException(pr.GetLocation(),
	                      "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `%s` requires %s parameters but the actual number is "
	                      "%llu. Please, refer to 'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix.",
	                      entry->first, expected, (unsigned long long)count);
}

idx_t StrictFunctionCallPre(PEGTransformer &t, ParseResult &pr) {
	// FunctionExpression <- FunctionIdentifier ...
	vector<string> tokens;
	CollectTokens(AsList(pr).GetChild(0), tokens);
	auto location = pr.GetLocation();
	string quoted;
	if (location.IsValid() && !(SparkCurrentLexFlags() & SPARK_LEX_DOUBLE_QUOTED_IDENTIFIERS) && t.options.context &&
	    !(SparkAnsiEnabled(*t.options.context) &&
	      SparkConfBool(*t.options.context, "spark.sql.ansi.doubleQuotedIdentifiers")) &&
	    SparkPendingQuotedName(t.token_iterator.Source().get(), location.offset, location.offset + 1, quoted)) {
		// "f"(...): a string where Spark's grammar wants a function name (spark.sql.ansi.doubleQuotedIdentifiers off)
		throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", quoted);
	}
	if (tokens.size() == 1) {
		auto &deferred = DeferredRoutines();
		if (deferred.depth > 0) {
			// (inside an expression subquery: reported when the subquery is bound, see RoutineDeferral)
			try {
				CheckSparkArgumentCount(tokens[0], pr);
				CheckSparkFunctionName(tokens[0], location);
			} catch (BinderException &e) {
				if (deferred.pending[deferred.depth].empty()) {
					deferred.pending[deferred.depth] = ErrorData(e).RawMessage();
					deferred.locations[deferred.depth] = location;
				}
			}
		} else {
			CheckSparkArgumentCount(tokens[0], pr);
			CheckSparkFunctionName(tokens[0], location);
		}
	}
	return FunctionCallPre(t, pr);
}

ExprPtr StrictFunctionCallPost(PEGTransformer &t, ParseResult &pr, ExprPtr expr, idx_t in_window_definition) {
	t.in_window_definition = in_window_definition != 0;
	if (auto star_call = StarCall(t, pr, *expr)) {
		return star_call;
	}
	if (expr->GetExpressionClass() == ExpressionClass::FUNCTION && expr->Cast<FunctionExpression>().GetArguments().empty()) {
		auto name = StringUtil::Lower(expr->Cast<FunctionExpression>().FunctionName().GetIdentifierName());
		if (name == "hash" || name == "xxhash64") {
			throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `%s` requires > 0 parameters but the actual "
			                      "number is 0.",
			                      name);
		}
	}
	expr = KeepIfnullIdentity(pr, std::move(expr));
	if (expr->GetExpressionClass() == ExpressionClass::FUNCTION) {
		// Spark 3.5's WITHIN GROUP is percentile_cont / percentile_disc's only (mode() WITHIN GROUP is 4.0)
		auto &func = expr->Cast<FunctionExpression>();
		if (StringUtil::CIEquals(func.FunctionName().GetIdentifierName(), "mode") && func.GetArguments().empty() &&
		    func.OrderBy() && !func.OrderBy()->orders.empty()) {
			throw ParserException(pr.GetLocation(), "[PARSE_SYNTAX_ERROR] Syntax error at or near '('.");
		}
	}
	if (expr->GetExpressionClass() == ExpressionClass::WINDOW) {
		// DuckDB evaluates both; Spark's analyzer rejects them (the lenient dialect keeps DuckDB's behaviour)
		auto &window = expr->Cast<WindowExpression>();
		StrictWindowFrame(window);
		ApplyPostfixNullTreatment(t, pr, window, true);
		auto name = StringUtil::Lower(window.FunctionName().GetIdentifierName());
		if ((name == "median" || name == "percentile_cont") && window.GetQualifiedName().Schema().empty() &&
		    (!window.OrderBy().empty() || window.WindowStart() != WindowBoundary::UNBOUNDED_PRECEDING ||
		     window.WindowEnd() != WindowBoundary::CURRENT_ROW_RANGE ||
		     window.WindowExclude() != WindowExcludeMode::NO_OTHER)) {
			// Spark's inverse distribution functions take no ORDER BY or frame in their window (a frame left out is
			// RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, which a written default is not told apart from)
			throw ParserException(pr.GetLocation(),
			                      "[INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC] Cannot specify ORDER BY or a window "
			                      "frame for \"%s\".",
			                      name);
		}
		bool unqualified = window.GetQualifiedName().Schema().empty() && window.GetQualifiedName().Catalog().empty();
		bool collect = unqualified && name == "collect_set" && window.GetArguments().size() == 1 &&
		               window.GetArguments()[0].GetExpression().GetExpressionClass() != ExpressionClass::STAR;
		bool by = collect || (unqualified && (name == "min_by" || name == "max_by") && window.GetArguments().size() == 2);
		if (window.Filter() && !by) {
			// _LEGACY_ERROR_TEMP_1030 comes from CheckAnalysis, after ResolveFunctions checked the FILTER condition
			// (non-deterministic: 1024, not a boolean: 1025): the condition is bound first (aggregate_filter, with the
			// aggregate's column arguments for their errors), then window_filter_error raises 1030
			vector<ExprPtr> checked;
			for (auto &argument : window.GetArguments()) {
				if (argument.GetExpression().GetExpressionClass() != ExpressionClass::STAR) {
					checked.push_back(argument.GetExpression().Copy());
				}
			}
			checked.push_back(std::move(window.FilterMutable()));
			auto result = SparkCall("window_filter_error", SparkCall("aggregate_filter", std::move(checked)));
			result->SetAlias(window.GetAlias());
			result->SetQueryLocation(window.GetQueryLocation());
			return result;
		}
		string distinct_text;
		if (window.Distinct()) {
			// Spark prints the frame it would use
			auto text = window.ToString();
			if (text.find(" BETWEEN ") == string::npos && text.back() == ')') {
				text.pop_back();
				string separator = text.back() == '(' ? "" : " ";
				text += window.OrderBy().empty() ? separator + "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
				                                 : separator + "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)";
			}
			if (!by) {
				throw ParserException(pr.GetLocation(),
			                      "[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED] Distinct window functions are not supported: \"%s\"",
			                      text);
			}
			distinct_text = std::move(text);
		}
		if (by && (window.Filter() || window.Distinct())) {
			// Bind real operands, predicate and window references before selecting an analysis error.
			auto &args = window.GetArgumentsMutable();
			if (collect) {
				args.push_back(args[0].GetExpression().Copy()); // collect_set's input decides its own error first
			}
			bool filtered = bool(window.Filter());
			args.emplace_back(filtered ? std::move(window.FilterMutable()) : ConstantExpression::Boolean(true));
			args.emplace_back(ConstantExpression::String(name));
			args.emplace_back(ConstantExpression::String(filtered ? "" : distinct_text));
			window.SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA), Identifier("by_window_error"));
			return expr;
		}
	}
	ApplyFunctionCallSettings(t, pr, expr, true);
	CheckFormatOptions(*expr);
	FoldStackCount(pr, *expr);
	if (auto unit_call = DatetimeUnitCall(*expr)) {
		return FinalizeFunctionHookResult(std::move(unit_call));
	}
	if (expr->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = expr->Cast<FunctionExpression>();
		if (func.GetQualifiedName().Schema().empty()) {
			vector<ExprPtr *> args;
			for (auto &arg : func.GetArgumentsMutable()) {
				args.push_back(&arg.GetExpressionMutable());
			}
			TypeNullCollections(StringUtil::Lower(func.FunctionName().GetIdentifierName()), std::move(args));
		}
	}
	// Spark checks foldability before an untyped NULL (ApproximatePercentile.checkInputDataTypes)
	if (!CheckFoldableArguments(*expr)) {
		CheckNullLiteralArguments(*expr);
	}
	HistogramNumericFilter(*expr);
	if (expr->GetExpressionClass() == ExpressionClass::WINDOW) {
		WrapWindowArguments(*expr, true);
	} else {
		WrapArgTypeChecks(*expr, true);
	}
	if (auto result = RewriteNamedStruct(t, pr, *expr)) {
		return result;
	}
	if (!expr->HasQueryLocation() && pr.GetOffset().IsValid()) {
		expr->SetQueryLocation(pr.GetLocation()); // as in FunctionCallPost
	}
	return ApplyTimestampTypeToCall(t, FinalizeFunctionHookResult(std::move(expr)));
}

//! Spark's TIMESTAMP_NTZ in a type: the extension's alias type system.spark.spark_timestamp_ntz
ExprPtr NtzTypeExpression() {
	return make_uniq<TypeExpression>(
	    QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA), Identifier("spark_timestamp_ntz")),
	    vector<ExprPtr> {});
}

bool IsNtzTypeExpression(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::TYPE) {
		return false;
	}
	auto &type = expr.Cast<TypeExpression>();
	return type.GetChildren().empty() && StringUtil::CIEquals(type.GetTypeName().GetIdentifierName(), "spark_timestamp_ntz");
}

//! spark.sql.timestampType=TIMESTAMP_NTZ: the TIMESTAMP keyword of a type and a TIMESTAMP '...' literal without a zone
//! are TIMESTAMP_NTZ (Spark's parser reads the setting: AstBuilder / DataTypeAstBuilder, so a view keeps the type of its
//! creation, as here: its parsed query is stored)
bool TimestampTypeIsNtz(PEGTransformer &t) {
	return t.options.context && !SparkTimestampTypeSuppressed() &&
	       StringUtil::CIEquals(SparkConfGet(*t.options.context, "spark.sql.timestampType"), "TIMESTAMP_NTZ");
}

//! TimeType: TIMESTAMP (without modifiers; spark_strict's guard rejects a zone, the lenient dialect takes TIMESTAMP
//! WITHOUT TIME ZONE as TIMESTAMP too) under spark.sql.timestampType=TIMESTAMP_NTZ
ExprPtr TimeTypePost(PEGTransformer &t, ParseResult &, ExprPtr expr, idx_t) {
	if (expr && expr->GetExpressionClass() == ExpressionClass::TYPE) {
		auto &type = expr->Cast<TypeExpression>();
		if (type.GetChildren().empty() && type.GetQualifiedName().Schema().empty() &&
		    StringUtil::CIEquals(type.GetTypeName().GetIdentifierName(), "TIMESTAMP") && TimestampTypeIsNtz(t)) {
			return NtzTypeExpression();
		}
	}
	return expr;
}

//! TIMESTAMP '...' (a typed literal without a zone; the tokenizer turns one with a zone into a CAST): DuckDB folds it
//! with its own string cast while binding, keeping a wall clock that falls in a DST gap of the session zone.
//! timestamp_literal converts the text like Spark's literal (the time after the gap) and raises INVALID_TYPED_LITERAL
ExprPtr TypeLiteralPost(PEGTransformer &, ParseResult &, ExprPtr expr, idx_t) {
	if (expr->GetExpressionClass() != ExpressionClass::CAST) {
		return expr;
	}
	auto &cast = expr->Cast<CastExpression>();
	auto &target = cast.TargetType();
	if (target.GetExpressionClass() != ExpressionClass::TYPE || cast.Child().GetExpressionClass() != ExpressionClass::CONSTANT) {
		return expr;
	}
	if (IsNtzTypeExpression(target)) {
		// TIMESTAMP '...' under spark.sql.timestampType=TIMESTAMP_NTZ (TimeTypePost): TIMESTAMP_NTZ '...', as the
		// tokenizer writes that literal (CastPost: a TIMESTAMP_NTZ typed literal)
		vector<ExprPtr> args;
		args.push_back(std::move(cast.ChildMutable()));
		args.push_back(make_uniq<CastExpression>(make_uniq<TypeExpression>(Identifier("TIMESTAMP"), vector<ExprPtr> {}),
		                                         ConstantExpression::Null()));
		args.push_back(ConstantExpression::String("literal"));
		auto result = SparkCall("cast_value", std::move(args));
		result->SetQueryLocation(expr->GetQueryLocation());
		return result;
	}
	auto &type = target.Cast<TypeExpression>();
	if (StringUtil::StartsWith(type.GetTypeName().GetIdentifierName(), "spark_interval_")) {
		// `INTERVAL DAY '1'`: Spark has no typed literal of an interval range type (its literal is INTERVAL '1' DAY)
		throw ParserException(expr->GetQueryLocation(), "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.",
		                      cast.Child().ToString());
	}
	if (!type.GetChildren().empty() || !type.GetQualifiedName().Schema().empty() ||
	    !StringUtil::CIEquals(type.GetTypeName().GetIdentifierName(), "TIMESTAMP")) {
		return expr;
	}
	vector<ExprPtr> args;
	args.push_back(std::move(cast.ChildMutable()));
	auto result = SparkCall("timestamp_literal", std::move(args));
	result->SetQueryLocation(expr->GetQueryLocation());
	return result;
}

//! CAST(x AS T) has Spark (non-ANSI) semantics: invalid input becomes NULL, numbers truncate/wrap
ExprPtr CastPost(PEGTransformer &, ParseResult &pr, ExprPtr expr, idx_t) {
	if (expr->GetExpressionClass() != ExpressionClass::CAST) {
		return expr;
	}
	auto &cast = expr->Cast<CastExpression>();
	{
		// CAST(x AS INTERVAL) without a range is Spark's CalendarInterval (a string parses with stringToInterval);
		// DuckDB's transform gives INTERVAL DAY TO SECOND and friends the same type, so the written tokens decide
		vector<string> tokens;
		CollectTokens(pr, tokens);
		auto n = tokens.size();
		if (n >= 3 && tokens[n - 1] == ")" && StringUtil::CIEquals(tokens[n - 2], "INTERVAL") &&
		    StringUtil::CIEquals(tokens[n - 3], "AS")) {
			vector<ExprPtr> args;
			args.push_back(std::move(cast.ChildMutable()));
			return SparkCall("calendar_interval_cast", std::move(args));
		}
	}
	{
		// CAST(x AS INTERVAL <range>): DuckDB has one INTERVAL type, the written range decides the conversion
		vector<string> tokens;
		CollectTokens(pr, tokens);
		auto n = tokens.size();
		auto is_field = [](const string &token) {
			for (auto field : {"YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"}) {
				if (StringUtil::CIEquals(token, field)) {
					return true;
				}
			}
			return false;
		};
		string range;
		if (n >= 5 && tokens[n - 1] == ")" && is_field(tokens[n - 2]) && StringUtil::CIEquals(tokens[n - 3], "TO") &&
		    is_field(tokens[n - 4]) && StringUtil::CIEquals(tokens[n - 5], "INTERVAL")) {
			range = StringUtil::Upper(tokens[n - 4]) + " TO " + StringUtil::Upper(tokens[n - 2]);
		} else if (n >= 4 && tokens[n - 1] == ")" && is_field(tokens[n - 2]) &&
		           StringUtil::CIEquals(tokens[n - 3], "INTERVAL") && StringUtil::CIEquals(tokens[n - 4], "AS")) {
			range = StringUtil::Upper(tokens[n - 2]);
		}
		if (!range.empty()) {
			vector<ExprPtr> args;
			args.push_back(std::move(cast.ChildMutable()));
			args.push_back(ConstantExpression::String(range));
			args.push_back(ConstantExpression::Boolean(cast.IsTryCast()));
			return SparkCall("interval_range_cast", std::move(args));
		}
	}
	// TIMESTAMP_NTZ is DuckDB's TIMESTAMP after the alias: the written tokens tell the cast not to move a wall clock
	// time out of a DST gap
	bool ntz = false;
	bool tokens_are_literal = false;
	{
		vector<string> tokens;
		vector<QueryLocation> locations;
		CollectTokens(pr, tokens, &locations);
		auto n = tokens.size();
		auto is_ntz = [&](idx_t i) { return i < n && StringUtil::CIEquals(tokens[i], "TIMESTAMP_NTZ"); };
		ntz = n >= 1 && (is_ntz(n - 1) || (n >= 2 && tokens[n - 1] == ")" && is_ntz(n - 2)) || (n == 2 && is_ntz(0)));
		// TIMESTAMP under spark.sql.timestampType=TIMESTAMP_NTZ (TimeTypePost)
		ntz = ntz || IsNtzTypeExpression(cast.TargetType());
		// the tokenizer writes TIMESTAMP_NTZ '...' as CAST('...' AS TIMESTAMP_NTZ) with its CAST and AS at the same
		// offset (RewriteLiterals); a written CAST has CAST and AS at their own offsets
		tokens_are_literal = (n == 2 && is_ntz(0)) ||
		                     (ntz && n >= 5 && locations.size() == n && StringUtil::CIEquals(tokens[0], "CAST") &&
		                      locations[0].offset == locations[n - 3].offset);
	}
	auto type_expr = unique_ptr_cast<ParsedExpression, TypeExpression>(cast.TargetType().Copy());
	if (IsNtzTypeExpression(*type_expr)) {
		// a top-level TIMESTAMP_NTZ target: DuckDB's TIMESTAMP, the `ntz` argument below says what was written
		type_expr = make_uniq<TypeExpression>(Identifier("TIMESTAMP"), vector<ExprPtr> {});
	}
	auto null_of_type = make_uniq<CastExpression>(std::move(type_expr), ConstantExpression::Null());
	auto child = std::move(cast.ChildMutable());
	vector<ExprPtr> call_args;
	call_args.push_back(std::move(child));
	call_args.push_back(std::move(null_of_type));
	if (ntz) {
		// TRY_CAST written by the user: 'ntz' (the result has the TIMESTAMP_NTZ type; the internal callers pass true)
		// TIMESTAMP_NTZ '...' (a typed literal, not a CAST): 'literal', so that the column name shows the literal
		bool literal = !cast.IsTryCast() && tokens_are_literal;
		call_args.push_back(cast.IsTryCast() ? ConstantExpression::String("ntz")
		                    : literal       ? ConstantExpression::String("literal")
		                                    : ConstantExpression::Boolean(true));
	}
	return SparkCall(cast.IsTryCast() ? "try_cast_value" : "cast_value", std::move(call_args));
}

//! CASE: Spark coerces the branch values to a common type (a string wins over numbers) - see spark.case_when
ExprPtr CasePost(PEGTransformer &, ParseResult &, ExprPtr expr, idx_t) {
	if (expr->GetExpressionClass() != ExpressionClass::CASE) {
		return expr;
	}
	auto &case_expr = expr->Cast<CaseExpression>();
	vector<ExprPtr> args;
	for (auto &check : case_expr.CaseChecksMutable()) {
		if (check.when_expr->GetExpressionType() == ExpressionType::COMPARE_EQUAL) {
			// CASE x WHEN v (a written `=` is already cmp_eq): Spark's CaseKeyWhen compares with EqualTo, so with
			// its implicit casts (an INT key against a STRING value compares as INT, NULL for a non-number)
			auto &comparison = check.when_expr->Cast<ComparisonExpression>();
			check.when_expr = SparkCall("cmp_eq", std::move(comparison.LeftMutable()), std::move(comparison.RightMutable()));
		}
		args.push_back(std::move(check.when_expr));
		args.push_back(std::move(check.then_expr));
	}
	args.push_back(case_expr.ElseMutable() ? std::move(case_expr.ElseMutable()) : ConstantExpression::Null());
	return SparkCall("case_when", std::move(args));
}

//! ORDER BY x: Spark sorts NULLs first for ASC and last for DESC (DuckDB: last for both)
OrderByNode OrderByPost(PEGTransformer &, ParseResult &, OrderByNode node, idx_t) {
	if (node.type == OrderType::ORDER_DEFAULT) {
		// independent of DuckDB's default_order setting
		node.type = OrderType::ASCENDING;
	}
	if (node.null_order == OrderByNullType::ORDER_DEFAULT) {
		node.null_order = node.type == OrderType::DESCENDING ? OrderByNullType::NULLS_LAST : OrderByNullType::NULLS_FIRST;
	}
	return node;
}

//! ORDER BY ALL: the same defaults for the whole list
vector<OrderByNode> OrderByAllPost(PEGTransformer &t, ParseResult &r, vector<OrderByNode> nodes, idx_t i) {
	for (auto &node : nodes) {
		node = OrderByPost(t, r, std::move(node), i);
	}
	return nodes;
}

//===----------------------------------------------------------------------===//
// Types
//===----------------------------------------------------------------------===//
ExprPtr TypeNamed(const string &name, vector<ExprPtr> children = {}) {
	return make_uniq<TypeExpression>(Identifier(name), std::move(children));
}

//! A type inside ARRAY / MAP / STRUCT. DuckDB's IntervalType rule drops the range of INTERVAL DAY TO SECOND; written
//! there, it is Spark's interval range type (system.spark.spark_interval_day_to_second), as at the top level of a column
//! definition (SpIntervalRangeType; a CAST to it is CastPost's interval_range_cast)
//! The interval range type of the written tokens `INTERVAL <field> [TO <field>]` (system.spark.spark_interval_<range>),
//! or null when the tokens are no interval range. An end field that is not after the start is Spark's AstBuilder error
//! (_LEGACY_ERROR_TEMP_0028), as for a literal.
ExprPtr IntervalRangeTypeExpr(ParseResult &pr) {
	vector<string> tokens;
	CollectTokens(pr, tokens);
	if ((tokens.size() != 2 && tokens.size() != 4) || !StringUtil::CIEquals(tokens[0], "INTERVAL") ||
	    (tokens.size() == 4 && !StringUtil::CIEquals(tokens[2], "TO"))) {
		return nullptr;
	}
	static const char *FIELDS[] = {"year", "month", "day", "hour", "minute", "second"};
	auto field = [&](const string &word) {
		for (int f = 0; f < 6; f++) {
			if (StringUtil::CIEquals(word, FIELDS[f])) {
				return f;
			}
		}
		return -1;
	};
	int start = field(tokens[1]), end = tokens.size() == 4 ? field(tokens[3]) : start;
	if (start < 0 || end < 0 || (start < 2) != (end < 2)) {
		return nullptr;
	}
	if (tokens.size() == 4 && end <= start) {
		throw ParserException(pr.GetLocation(), "[_LEGACY_ERROR_TEMP_0028] Intervals FROM %s TO %s are not supported.",
		                      FIELDS[start], FIELDS[end]);
	}
	string name = string("spark_interval_") + FIELDS[start] + (end != start ? string("_to_") + FIELDS[end] : "");
	return make_uniq<TypeExpression>(QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA), Identifier(name)),
	                                 vector<ExprPtr>());
}

ExprPtr NestedTypeExpr(PEGTransformer &t, ParseResult &pr) {
	if (auto range = IntervalRangeTypeExpr(pr)) {
		return range;
	}
	return Expr(t, pr);
}

//! SpIntervalRangeType: a column's INTERVAL <range> is Spark's interval range type (decision D6: a table stores it), as
//! inside ARRAY / MAP / STRUCT (NestedTypeExpr); a CAST to it is CastPost's interval_range_cast, read from the tokens
ExprPtr TransformIntervalRangeType(PEGTransformer &, ParseResult &pr) {
	auto range = IntervalRangeTypeExpr(pr);
	if (!range) {
		throw InternalException("SpIntervalRangeType matched no interval range");
	}
	return range;
}

//! SpArrayType <- 'ARRAY' '<' NestedType '>'
ExprPtr TransformArrayType(PEGTransformer &t, ParseResult &pr) {
	vector<ExprPtr> children;
	children.push_back(NestedTypeExpr(t, AsList(pr).GetChild(2)));
	return TypeNamed("list", std::move(children));
}

//! SpMapType <- 'MAP' '<' NestedType ',' NestedType '>'
ExprPtr TransformMapType(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	vector<ExprPtr> children;
	children.push_back(NestedTypeExpr(t, list.GetChild(2)));
	children.push_back(NestedTypeExpr(t, list.GetChild(4)));
	return TypeNamed("MAP", std::move(children));
}

//! SpStructType <- 'STRUCT' '<' List(SpStructTypeField)? '>' ; SpStructTypeField <- ColLabel ':'? NestedType ('NOT' 'NULL')? SpComment?
ExprPtr TransformStructType(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	vector<ExprPtr> children;
	if (HasOptional(list.GetChild(2))) {
		for (auto &item_ref : ListItems(OptionalValue(list.GetChild(2)))) {
			auto &item = AsList(item_ref.get());
			auto name = t.Transform<string>(item.GetChild(0));
			auto type = NestedTypeExpr(t, item.GetChild(2));
			type->SetAlias(Identifier(name));
			children.push_back(std::move(type));
		}
	}
	return TypeNamed("STRUCT", std::move(children));
}

//! spark_strict: CHAR / VARCHAR / CHARACTER without a length is Spark's DATATYPE_MISSING_SIZE
ExprPtr TransformCharTypeStrict(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	if (!HasOptional(list.GetChild(1))) {
		auto name = StringUtil::Upper(Literal(list.GetChild(0)));
		throw ParserException(pr.GetLocation(),
		                      "[DATATYPE_MISSING_SIZE] DataType \"%s\" requires a length parameter, for example "
		                      "\"%s\"(10). Please specify the length.",
		                      name, name);
	}
	return TypeNamed("VARCHAR");
}

//! SpTypeAlias <- 'STRING' / 'LONG' / ...
ExprPtr TransformTypeAlias(PEGTransformer &t, ParseResult &pr) {
	auto name = StringUtil::Upper(Literal(pr));
	static const unordered_map<string, string> aliases = {
	    {"STRING", "VARCHAR"},       {"LONG", "BIGINT"},         {"SHORT", "SMALLINT"},
	    {"BYTE", "TINYINT"},         {"BINARY", "BLOB"},         {"TIMESTAMP_NTZ", "TIMESTAMP"},
	    {"TIMESTAMP_LTZ", "TIMESTAMP"}, {"VOID", "NULL"},        {"INT", "INTEGER"}};
	if (name == "TIMESTAMP_NTZ") {
		// the alias type, so that TIMESTAMP_NTZ inside ARRAY / MAP / STRUCT keeps its type; a top-level CAST target
		// is DuckDB's TIMESTAMP again (CastPost: the cast functions mark the value)
		return NtzTypeExpression();
	}
	auto entry = aliases.find(name);
	return TypeNamed(entry == aliases.end() ? name : entry->second);
}

//! SpDecimalType <- ('DECIMAL' / 'DEC' / 'NUMERIC') SpDecimalModifiers?
//! Without modifiers Spark's DECIMAL is DECIMAL(10, 0) (DuckDB's default is (18, 3)).
ExprPtr TransformDecimalType(PEGTransformer &t, ParseResult &pr) {
	auto &list = AsList(pr);
	vector<ExprPtr> children;
	auto &mods = list.GetChild(1);
	if (HasOptional(mods)) {
		auto &mod_list = AsList(OptionalValue(mods));
		for (auto &item : ListItems(mod_list.GetChild(1))) {
			children.push_back(Expr(t, item.get()));
		}
		if (children.size() == 1) {
			children.push_back(ConstantExpression::Integer(0));
		}
	} else {
		children.push_back(ConstantExpression::Integer(10));
		children.push_back(ConstantExpression::Integer(0));
	}
	return TypeNamed("DECIMAL", std::move(children));
}

//! SpCharType <- ('CHAR' / 'CHARACTER' / 'VARCHAR') SpCharLength? : Spark strings have no length limit here
ExprPtr TransformCharType(PEGTransformer &t, ParseResult &pr) {
	return TypeNamed("VARCHAR");
}


//===----------------------------------------------------------------------===//
// spark_strict: reject DuckDB-only syntax
//===----------------------------------------------------------------------===//
string RuleName(const char *definition) {
	string text(definition);
	return StringUtil::Replace(text.substr(0, text.find("<-")), " ", "");
}

//! The error class Spark 3.5 raises for a construct that strict mode rejects (from the goldens: a DuckDB-only
//! keyword or clause is a syntax error in Spark, a DuckDB-only special function an unknown function)
enum class SparkRejection { PARSE_SYNTAX_ERROR, UNRESOLVED_ROUTINE };

//! Raise when the rule matches: the dialect has no such construct. The rule keeps DuckDB's recipe, so that a
//! keyword of a removed clause is not read as an alias instead (`FROM t QUALIFY x > 1`); a RemoveChoice is only
//! used where no other alternative can start with the same tokens. The error carries the class Spark raises and
//! the position of the match (DuckDB prints the caret).
void RejectRule(ParsedGrammar &g, const char *definition, const string &message,
                SparkRejection spark_class = SparkRejection::PARSE_SYNTAX_ERROR) {
	auto name = RuleName(definition);
	auto rule = g.GetRule(name);
	if (!rule) {
		throw InternalException("spark dialect: rule %s not found", name);
	}
	g.SetTransformProcess(
	    name,
	    [message, spark_class](PEGTransformer &, ParseResult &pr) -> arena_ptr<TransformProcess> {
		    auto token = FirstToken(pr);
		    if (StringUtil::StartsWith(message, "[")) {
			    throw ParserException(pr.GetLocation(), "%s", message);
		    }
		    if (spark_class == SparkRejection::UNRESOLVED_ROUTINE) {
			    throw ParserException(pr.GetLocation(), "[UNRESOLVED_ROUTINE] Cannot resolve function `%s`: %s",
			                          StringUtil::Lower(token), message);
		    }
		    throw ParserException(pr.GetLocation(), "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s': %s", token,
		                          message);
	    },
	    false, rule->suppress_suggestions);
}

//! Keep the rule's transform but run `check` on the parse result first (the check raises)
void GuardRule(ParsedGrammar &g, const char *definition, std::function<void(ParseResult &)> check) {
	auto name = RuleName(definition);
	auto rule = g.GetRule(name);
	if (!rule || !rule->transform_process) {
		throw InternalException("spark dialect: cannot guard rule %s", definition);
	}
	auto original = rule->transform_process;
	// not collapsible: the check must see every match
	g.SetTransformProcess(
	    name,
	    [original, check](PEGTransformer &t, ParseResult &pr) -> arena_ptr<TransformProcess> {
		    try {
			    check(pr);
		    } catch (ParserException &e) {
			    throw ParserException(pr.GetLocation(), "%s", ErrorData(e).RawMessage());
		    } catch (BinderException &e) {
			    throw BinderException(pr.GetLocation(), "%s", ErrorData(e).RawMessage());
		    }
		    return original(t, pr);
	    },
	    false, rule->suppress_suggestions);
}

//! Remove the alternative `name` from a choice rule
void RemoveReference(ParsedGrammar &g, const char *rule, const char *name) {
	g.RemoveChoice(rule, [name](const PEGExpression &e) {
		return e.type == PEGExpression::Type::REFERENCE && e.text.GetString() == name;
	});
}

bool HasToken(ParseResult &pr, const char *upper_token) {
	vector<string> tokens;
	CollectTokens(pr, tokens);
	for (auto &token : tokens) {
		if (StringUtil::CIEquals(token, upper_token)) {
			return true;
		}
	}
	return false;
}

//! Spark 3.5 type names (a type the user wrote, lower case)
bool IsSparkTypeName(const string &name) {
	static const unordered_set<string> names = {
	    "boolean", "tinyint",   "byte",          "smallint", "short",     "int",       "integer", "bigint",
	    "long",    "float",     "real",          "double",   "decimal",   "dec",       "numeric", "string",
	    "varchar", "char",      "character",     "binary",   "date",      "timestamp", "timestamp_ntz",
	    "timestamp_ltz", "interval", "void"};
	return names.count(name) > 0;
}

//! Spark 3.5 table-valued functions
bool IsSparkTableFunction(const string &name) {
	static const unordered_set<string> names = {"range",         "explode",   "explode_outer", "inline",
	                                            "inline_outer",  "posexplode", "posexplode_outer", "stack",
	                                            "json_tuple",    "sql_keywords"};
	return names.count(name) > 0;
}

//! A string literal with a ${...} reference is substituted when the statement runs (spark.sql.variable.substitute)
//! An exponent literal (1E2, 1.5e-3; the tokenizer leaves those without a suffix alone): a DOUBLE that must be in range
//! when the statement is parsed, or under spark.sql.legacy.exponentLiteralAsDecimal.enabled (a parser setting, read
//! when the statement is parsed) a DECIMAL like 1E2BD (Spark's visitLegacyDecimalLiteral: Literal(BigDecimal(text)),
//! a negative scale folded to 0 since spark.sql.legacy.allowNegativeScaleOfDecimal is not emulated)
ExprPtr ExponentLiteral(PEGTransformer &t, ExprPtr result) {
	auto &literal = result->Cast<ConstantExpression>().GetLiteral();
	auto &text = literal.text;
	if (literal.kind != LiteralKind::NUMERIC || text.find_first_of("eE") == string::npos ||
	    text.find_first_not_of("0123456789.eE+-") != string::npos) {
		return result;
	}
	if (t.options.context && SparkConfBool(*t.options.context, "spark.sql.legacy.exponentLiteralAsDecimal.enabled")) {
		string plain;
		auto type = SparkDecimalLiteralType(text, plain);
		auto open = type.find('('), comma = type.find(','), close = type.find(')');
		auto width = uint8_t(std::stoi(type.substr(open + 1, comma - open - 1)));
		auto scale = uint8_t(std::stoi(type.substr(comma + 1, close - comma - 1)));
		auto alias = result->GetAlias();
		auto null_of_type = make_uniq<CastExpression>(LogicalType::DECIMAL(width, scale), ConstantExpression::Null());
		auto decimal = SparkCall("cast_value", ConstantExpression::String(plain), std::move(null_of_type));
		decimal->SetAlias(alias);
		return decimal;
	}
	char *end = nullptr;
	auto value = std::fabs(std::strtold(text.c_str(), &end));
	static const long double double_max = std::strtold("1.7976931348623157E308", nullptr);
	if (end && *end == '\0' && value > double_max) {
		throw ParserException("[INVALID_NUMERIC_LITERAL_RANGE] Numeric literal %s does not fit in range for type double",
		                      text);
	}
	return result;
}

ExprPtr SubstituteLiteral(PEGTransformer &t, ParseResult &, ExprPtr result, idx_t) {
	if (result->GetExpressionClass() != ExpressionClass::CONSTANT) {
		return result;
	}
	auto &value = result->Cast<ConstantExpression>().GetLiteral();
	if (value.kind == LiteralKind::NUMERIC) {
		return ExponentLiteral(t, std::move(result));
	}
	if (value.kind != LiteralKind::STRING ||
	    (value.text.find("${") == string::npos && value.text.find(ESCAPED_BRACE) == string::npos)) {
		return result;
	}
	return SparkCall("spark_substitute", std::move(result));
}

void ApplyStrictGrammar(ParsedGrammar &g) {
	// CHAR / VARCHAR without a length is a Spark parse error (DuckDB: a string type)
	g.SetTransformProcess("SpCharType", ExprProcess<TransformCharTypeStrict>, false);
	// WITH RECURSIVE is a Spark 3.5 parse error (the RECURSIVE keyword is not in its grammar)
	GuardRule(g, "WithClause <- 'WITH' Recursive? List(WithStatement)", [](ParseResult &pr) {
		// the optional keyword, not the token text: a CTE named `recursive` is valid Spark
		if (HasOptional(AsList(pr).GetChild(1))) {
			// Spark's grammar fails at the CTE name that follows the keyword
			vector<string> tokens;
			CollectTokens(AsList(pr).GetChild(2), tokens);
			auto &statements = AsList(pr).GetChild(2);
			throw ParserException(statements.GetLocation(),
			                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s': Spark SQL does not support "
			                      "recursive CTEs (WITH RECURSIVE)",
			                      tokens.empty() ? string("RECURSIVE") : tokens[0]);
		}
	});
	// windowSpec: a name, (name), or partition, order and ROWS / RANGE frame; no window built on a named one, no
	// EXCLUDE, no GROUPS
	HookRule<unique_ptr<WindowExpression>, StrictWindowContentsPost>(g, "WindowFrameContents");
	GuardRule(g, "WindowFrameNameContents <- BaseWindowName? WindowFrameContents", [](ParseResult &pr) {
		if (HasOptional(AsList(pr).GetChild(0))) {
			throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error in a window specification: a named window takes no "
			                      "further clauses");
		}
	});
	RejectRule(g, "WindowExcludeClause <- 'EXCLUDE' WindowExcludeElement", "Spark SQL has no EXCLUDE in a window frame");
	RejectRule(g, "GroupsFraming <- 'GROUPS'", "Spark SQL window frames are ROWS or RANGE");
	RejectRule(g, "FetchClause <- FetchClauseWithoutValue / FetchClauseWithValue", "Spark SQL has no FETCH clause");
	GuardRule(g, "FromSelectClause <- FromClause SelectClause?", [](ParseResult &pr) {
		if (!HasOptional(AsList(pr).GetChild(1))) {
			throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near end of input: Spark SQL needs a SELECT after "
			                      "FROM");
		}
	});
	GuardRule(g, "OffsetLimitClause <- OffsetClause LimitClause?", [](ParseResult &pr) {
		if (HasOptional(AsList(pr).GetChild(1))) {
			throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near 'LIMIT': OFFSET comes after LIMIT");
		}
	});
	GuardRule(g, "UnpivotTargetList <- Parens(TargetList)", [](ParseResult &pr) {
		vector<string> tokens;
		CollectTokens(pr, tokens, nullptr, true);
		for (idx_t i = 1; i < tokens.size(); i++) {
			if (StringUtil::CIEquals(tokens[i - 1], "AS") && !tokens[i].empty() && tokens[i][0] == '\'') {
				throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", tokens[i]);
			}
		}
	});
	GuardRule(g, "DistinctOn <- 'DISTINCT' DistinctOnTargets?", [](ParseResult &pr) {
		if (HasOptional(AsList(pr).GetChild(1))) {
			// (a call of a function `on`)
			throw BinderException("[UNRESOLVED_ROUTINE] Cannot resolve function `on` on search path [`system`.`builtin`, "
			                      "`system`.`session`, `spark_catalog`.`default`].");
		}
	});
	// UNION / INTERSECT / EXCEPT ... BY NAME is not Spark 3.5 syntax
	GuardRule(g, "SetopClause <- SetopType DistinctOrAll? ByName?", [](ParseResult &pr) {
		auto &by_name = AsList(pr).GetChild(2);
		if (HasOptional(by_name)) {
			throw ParserException(by_name.GetLocation(), "[PARSE_SYNTAX_ERROR] Syntax error at or near 'BY': Spark SQL "
			                                             "does not support set operations BY NAME");
		}
	});
	// CUBE(a, ()) / ROLLUP(a, ()): Spark's parser rejects an empty set inside CUBE / ROLLUP
	GuardRule(g, "CubeOrRollupClause <- CubeOrRollup Parens(List(Expression)?)", [](ParseResult &pr) {
		auto &clause = AsList(pr);
		auto &items = AsList(clause.GetChild(1)).GetChild(1);
		if (!HasOptional(items)) {
			return;
		}
		for (auto &item : ListItems(OptionalValue(items))) {
			vector<string> tokens;
			CollectTokens(item.get(), tokens);
			if (tokens.size() == 2 && tokens[0] == "(" && tokens[1] == ")") {
				throw ParserException("[_LEGACY_ERROR_TEMP_0051] Empty set in %s grouping sets is not supported.",
				                      StringUtil::Upper(Literal(clause.GetChild(0))));
			}
		}
	});
	// GROUP BY () (an empty grouping item outside GROUPING SETS) is a Spark parse error; GROUPING SETS (()) is valid
	GuardRule(g, "GroupByList <- List(GroupByExpression)", [](ParseResult &pr) {
		std::function<void(ParseResult &, idx_t)> find = [&](ParseResult &node, idx_t depth) {
			auto &name = node.Name();
			if (name == "EmptyGroupingItem") {
				throw ParserException(node.GetLocation(), "[PARSE_SYNTAX_ERROR] Syntax error at or near ')': Spark SQL "
				                                          "does not support GROUP BY (); use GROUPING SETS (())");
			}
			if (depth > 8 || name == "GroupingSetsClause" || name == "CubeOrRollupClause" ||
			    name == "GroupByBaseExpression" || name == "Expression") {
				return;
			}
			switch (node.type) {
			case ParseResultType::CHOICE:
				find(node.Cast<ChoiceParseResult>().GetResult(), depth + 1);
				return;
			case ParseResultType::OPTIONAL:
				if (HasOptional(node)) {
					find(OptionalValue(node), depth + 1);
				}
				return;
			case ParseResultType::LIST:
				for (auto &child : node.Cast<ListParseResult>().GetChildren()) {
					find(child.get(), depth + 1);
				}
				return;
			case ParseResultType::REPEAT:
				for (auto &child : node.Cast<RepeatParseResult>().GetChildren()) {
					find(child.get(), depth + 1);
				}
				return;
			default:
				return;
			}
		};
		find(pr, 0);
	});
	// ---- expressions ----
	RejectRule(g, "ListExpression <- ArrayBoundedListExpression / ArrayParensSelect",
	           "Spark SQL does not support DuckDB's list literals; use array(...)");
	RejectRule(g, "ListComprehensionExpression <- '[' Expression 'FOR' List(ColIdOrString) 'IN' Expression "
	              "ListComprehensionFilter? ']'",
	           "Spark SQL does not support list comprehensions");
	// '{' and '#' start no other expression: removing the alternatives makes them DuckDB's own syntax error at
	// that token (Spark: PARSE_SYNTAX_ERROR)
	RemoveReference(g, "SingleExpression", "StructExpression");
	RejectRule(g, "MapExpression <- 'MAP' MapStructExpression",
	           "Spark SQL does not support DuckDB's MAP {...} literals; use map(...)");
	RemoveReference(g, "SingleExpression", "PositionalExpression");
	RejectRule(g, "TryExpression <- 'TRY' Parens(Expression)", "Spark SQL does not support DuckDB's TRY(...)",
	           SparkRejection::UNRESOLVED_ROUTINE);
	RejectRule(g, "ColumnsExpression <- StarSymbol? 'COLUMNS' Parens(Expression)",
	           "Spark SQL does not support DuckDB's COLUMNS(...)", SparkRejection::UNRESOLVED_ROUTINE);
	RejectRule(g, "UnpackExpression <- 'UNPACK' Parens(Expression)", "Spark SQL does not support DuckDB's UNPACK(...)",
	           SparkRejection::UNRESOLVED_ROUTINE);
	RejectRule(g, "LambdaExpression <- 'LAMBDA' List(ColIdOrString) ':' Expression",
	           "Spark SQL does not support DuckDB's lambda syntax; use x -> expr");
	RejectRule(g, "ColIdExpression <- ColId ':' Expression", "Spark SQL does not support the 'alias: expression' syntax");
	RejectRule(g, "ExcludeList <- ExcludeOrExcept ExcludeNames", "Spark SQL does not support * EXCLUDE / * EXCEPT");
	RejectRule(g, "ReplaceList <- 'REPLACE' ReplaceEntries", "Spark SQL does not support * REPLACE");
	RejectRule(g, "RenameList <- 'RENAME' RenameEntries", "Spark SQL does not support * RENAME");

	RemoveReference(g, "SpIndirection", "SpCast");
	RejectRule(g, "SummarizeRule <- 'SUMMARIZE'", "Spark SQL does not support SUMMARIZE");

	// ---- query clauses ----
	RejectRule(g, "QualifyClause <- 'QUALIFY' Expression", "Spark SQL does not support QUALIFY");
	RejectRule(g, "Asof <- 'ASOF'", "Spark SQL does not support ASOF joins");
	RejectRule(g, "PositionalJoinPrefix <- 'POSITIONAL'", "Spark SQL does not support POSITIONAL joins");
	RejectRule(g, "JoinByClause <- 'JOIN' 'BY' Parens('TYPE' ColLabel) TableRef JoinQualifier",
	           "Spark SQL does not support JOIN BY");
	RejectRule(g, "NearestJoinClause <- NearestJoinBare / NearestJoinAliased",
	           "Spark SQL does not support NEAREST BY joins");
	RejectRule(g, "SelectSampleClause <- UsingSample SampleEntry", "Spark SQL does not support USING SAMPLE; use TABLESAMPLE");
	RejectRule(g, "SampleFunction <- ColId", "Spark SQL does not support TABLESAMPLE sampling methods");
	RejectRule(g, "SampleProperties <- ColId (',' SampleSeed)?", "Spark SQL does not support TABLESAMPLE sampling methods");
	RejectRule(g, "LimitLiteralPercent <- NumberLiteral 'PERCENT'", "Spark SQL does not support LIMIT <n> PERCENT");
	GuardRule(g, "LimitExpression <- Expression '%'?", [](ParseResult &pr) {
		if (HasOptional(AsList(pr).GetChild(1))) {
			throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near '%': Spark SQL does not support "
			                      "LIMIT <n>%");
		}
	});
	GuardRule(g, "SamplePercentage <- '%' / 'PERCENT'", [](ParseResult &pr) {
		if (Literal(pr) == "%") {
			throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near '%': Spark SQL does not support "
			                      "TABLESAMPLE <n>%; use <n> PERCENT");
		}
	});
	// table functions in FROM are limited to Spark's own
	GuardRule(g, "QualifiedTableFunction <- CatalogQualification? SchemaQualification* TableFunctionName",
	          [](ParseResult &pr) {
		          vector<string> tokens;
		          CollectTokens(pr, tokens);
		          // table functions generated by the tokenizer are qualified (system.spark.sql_keywords)
		          if (tokens.size() >= 3 && StringUtil::CIEquals(tokens[0], SYSTEM_CATALOG) &&
		              StringUtil::CIEquals(tokens[1], SPARK_SCHEMA)) {
			          return;
		          }
		          if (tokens.size() != 1 || !IsSparkTableFunction(StringUtil::Lower(tokens[0]))) {
			          auto name = tokens.empty() ? string() : tokens.back();
			          throw BinderException("[UNRESOLVABLE_TABLE_VALUED_FUNCTION] Could not resolve `%s` to a table-valued "
			                                "function. Please make sure that `%s` is defined as a table-valued function "
			                                "and that all required parameters are provided correctly.",
			                                name, name);
		          }
	          });

	// ---- statements ----
	for (auto name : {"ExternalResourceStatement", "ExtensionRepositoryStatement", "PragmaStatement", "CallStatement",
	                  "CopyStatement", "PrepareStatement", "ExecuteStatement", "TransactionStatement",
	                  "AttachStatement", "DetachStatement", "CheckpointStatement", "VacuumStatement",
	                  "ExportStatement", "ImportStatement", "DeallocateStatement", "LoadStatement",
	                  "InstallStatement", "UpdateExtensionsStatement", "ConnectStatement", "DisconnectStatement"}) {
		RemoveReference(g, "Statement", name);
	}
	RemoveReference(g, "SelectStatementType", "PivotStatement");
	RemoveReference(g, "SelectStatementType", "UnpivotStatement");
	for (auto name : {"CreateMacroStmt", "CreateSequenceStmt", "CreateTypeStmt", "CreateIndexStmt", "CreateSecretStmt",
	                  "CreateTriggerStmt"}) {
		RemoveReference(g, "CreateStatementVariation", name);
	}
	RejectRule(g, "OrAction <- InsertOrReplace / InsertOrIgnore", "Spark SQL does not support INSERT OR REPLACE / IGNORE");
	RejectRule(g, "OnConflictClause <- 'ON' 'CONFLICT' OnConflictTarget? OnConflictAction",
	           "Spark SQL does not support ON CONFLICT");
	RejectRule(g, "ReturningClause <- 'RETURNING' TargetList", "Spark SQL does not support RETURNING");

	// ---- types ----
	// a type name with integer parameters Spark's visitPrimitiveDataType does not take (INT(5), STRING(5),
	// TIMESTAMP(3)) is UNSUPPORTED_DATATYPE with the name and parameters; DECIMAL and the CHAR family
	// keep their own rules ahead of it, and the aliases (STRING, INT, ...) come after it, since a choice that
	// matches the bare name never comes back for the parameters
	g.AddRule("SpUnsupportedParamType <- ColLabel '(' List(NumberLiteral) ')'",
	          [](PEGTransformer &, ParseResult &pr) -> arena_ptr<TransformProcess> {
		          vector<string> names, numbers;
		          CollectTokens(AsList(pr).GetChild(0), names);
		          CollectNumbers(AsList(pr).GetChild(2), numbers);
		          throw ParserException(pr.GetLocation(), "[UNSUPPORTED_DATATYPE] Unsupported data type \"%s(%s)\".",
		                                names.empty() ? string() : StringUtil::Upper(names[0]),
		                                StringUtil::Join(numbers, ","));
	          });
	for (auto name : {"SpTypeAlias", "SpDecimalType", "SpCharType"}) {
		RemoveReference(g, "TypeVariations", name);
	}
	for (auto name : {"SpTypeAlias", "SpUnsupportedParamType", "SpCharType", "SpDecimalType"}) {
		g.PrependChoice("TypeVariations", name);
	}
	RejectRule(g, "BitType <- 'BIT' 'VARYING'? Parens(List(Expression))?",
	           "[UNSUPPORTED_DATATYPE] Unsupported data type \"BIT\".");
	for (auto name : {"RowType", "VariantType", "MapType", "TupleType", "GeometryType", "UnionType",
	                  "SetofType"}) {
		RemoveReference(g, "TypeVariations", name);
	}
	RejectRule(g, "ArrayBounds <- ArrayKeywordWithBounds / SquareBracketsArray / ArrayKeyword",
	           "Spark SQL does not support DuckDB's array types (T[]); use ARRAY<T>");
	GuardRule(g, "QualifiedSimpleType <- QualifiedTypeName TypeModifiers?", [](ParseResult &pr) {
		vector<string> tokens;
		CollectTokens(AsList(pr).GetChild(0), tokens);
		// the extension's own system.spark.* types are allowed
		if (tokens.size() >= 3 && StringUtil::CIEquals(tokens[0], SYSTEM_CATALOG) &&
		    StringUtil::CIEquals(tokens[1], SPARK_SCHEMA)) {
			return;
		}
		if (tokens.size() != 1 || !IsSparkTypeName(StringUtil::Lower(tokens[0]))) {
			// (a type's parameters are integers in Spark's grammar, which SpUnsupportedParamType takes)
			if (HasOptional(AsList(pr).GetChild(1))) {
				throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near '('");
			}
			throw ParserException("[UNSUPPORTED_DATATYPE] Spark SQL does not support the data type `%s`",
			                      tokens.empty() ? string() : tokens.back());
		}
	});
	// DuckDB's DOUBLE PRECISION and FLOAT(n) are not Spark types
	RejectRule(g, "DoubleType <- ('DOUBLE' 'PRECISION')",
	           "[PARSE_SYNTAX_ERROR] Syntax error at or near 'PRECISION': Spark SQL does not support DOUBLE PRECISION");
	GuardRule(g, "FloatType <- 'FLOAT' Parens(NumberLiteral)?", [](ParseResult &pr) {
		if (HasOptional(AsList(pr).GetChild(1))) {
			throw ParserException("[UNSUPPORTED_DATATYPE] Spark SQL does not support the data type FLOAT(n)");
		}
	});
	GuardRule(g, "TimeType <- TimeOrTimestamp TypeModifiers? TimeZone?", [](ParseResult &pr) {
		auto &list = AsList(pr);
		if (HasOptional(list.GetChild(2))) {
			// WITH / WITHOUT TIME ZONE is not in Spark's grammar: a syntax error at that keyword
			throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.",
			                      StringUtil::Lower(FirstToken(list.GetChild(2))));
		}
		if (!HasToken(list.GetChild(0), "TIMESTAMP") || HasOptional(list.GetChild(1))) {
			throw ParserException("[UNSUPPORTED_DATATYPE] Spark SQL only supports TIMESTAMP, TIMESTAMP_NTZ and "
			                      "TIMESTAMP_LTZ");
		}
	});
}

//===----------------------------------------------------------------------===//
// Grammar text
//===----------------------------------------------------------------------===//
struct RuleDef {
	const char *definition;
	grammar_transform_process_function_t transform;
};

} // namespace

//! Spark 3.5's aggregate function names (for the semantics pass)
bool SparkIsAggregateName(const string &name) {
	return IsSparkAggregateName(name);
}

//! Spark's text of an expression as the parse-time namer spells it (false: no Spark spelling)
bool SparkNameTextOf(const ParsedExpression &expr, string &out) {
	return SparkNameText(expr, out);
}

//! Spark's text of a select item as the parser named it in a block whose FROM is `enclosing_from` (the relations a
//! qualified outer reference of a subquery may name)
bool SparkNameTextInBlock(const ParsedExpression &expr, const TableRef *enclosing_from, string &out) {
	unordered_set<string> qualifiers;
	if (enclosing_from) {
		FromQualifiers(*enclosing_from, qualifiers);
	}
	EnclosingQualifiersScope qualifier_scope(&qualifiers);
	return SparkNameText(expr, out);
}

//! The generated name of a select item with subqueries, the subqueries' bare outer references included: `bind`
//! gives the bindings of a FROM clause (null when it cannot be bound alone), `enclosing` the enclosing block's.
//! False when a FROM clause could not be bound or there is no Spark spelling.
bool SparkSubqueryNameWithColumns(const ParsedExpression &expr, shared_ptr<unordered_set<string>> enclosing,
                                  std::function<shared_ptr<unordered_set<string>>(const TableRef &)> columns,
                                  const CommonTableExpressionMap *outer_ctes, const TableRef *enclosing_from,
                                  string &out) {
	OuterColumnResolver resolver;
	resolver.columns = std::move(columns);
	if (outer_ctes) {
		resolver.ctes.push_back(outer_ctes);
	}
	resolver.enclosing = std::move(enclosing);
	// the enclosing block's relations: a qualified column of one of them is an outer reference (as while parsing)
	unordered_set<string> qualifiers;
	if (enclosing_from) {
		FromQualifiers(*enclosing_from, qualifiers);
	}
	EnclosingQualifiersScope qualifier_scope(&qualifiers);
	auto previous = ActiveOuterColumnResolver();
	ActiveOuterColumnResolver() = &resolver;
	bool named = false;
	try {
		named = SparkNameText(expr, out);
	} catch (...) {
		ActiveOuterColumnResolver() = previous;
		throw;
	}
	ActiveOuterColumnResolver() = previous;
	return named && !resolver.failed;
}

//! The generated name of a select item that references earlier items' aliases (`lateral`, lower case) of a block
//! whose FROM clause exposes `columns`: a bare name that is an earlier alias and no column is
//! lateralAliasReference(name). False when there is no Spark spelling.
bool SparkLateralAliasName(const ParsedExpression &expr, shared_ptr<unordered_set<string>> columns,
                           const unordered_set<string> &lateral, const TableRef *enclosing_from, string &out) {
	OuterColumnResolver resolver;
	resolver.enclosing = std::move(columns);
	resolver.lateral_aliases = lateral;
	unordered_set<string> qualifiers;
	if (enclosing_from) {
		FromQualifiers(*enclosing_from, qualifiers);
	}
	EnclosingQualifiersScope qualifier_scope(&qualifiers);
	auto previous = ActiveOuterColumnResolver();
	ActiveOuterColumnResolver() = &resolver;
	bool named = false;
	try {
		named = SparkNameText(expr, out);
	} catch (...) {
		ActiveOuterColumnResolver() = previous;
		throw;
	}
	ActiveOuterColumnResolver() = previous;
	return named && !resolver.failed;
}

//! The names a FROM clause's relations are referenced by (lower case)
void SparkFromQualifiers(const TableRef &ref, unordered_set<string> &names) {
	FromQualifiers(ref, names);
}

//! The generated name of a LATERAL subquery's select item with its outer references: `outer` lists the relations to
//! the subquery's left as (name a qualified reference uses, printed qualifier, columns); `own_names` / `own_columns`
//! describe the subquery's own FROM. False when a relation's qualifier is not known or there is no Spark spelling.
bool SparkLateralOuterName(const ParsedExpression &expr, const vector<std::tuple<string, string, shared_ptr<unordered_set<string>>>> &outer,
                           const unordered_set<string> &own_names, shared_ptr<unordered_set<string>> own_columns,
                           const TableRef *own_from, string &out) {
	OuterColumnResolver resolver;
	for (auto &relation : outer) {
		resolver.lateral_outer.push_back({std::get<0>(relation), std::get<1>(relation), std::get<2>(relation)});
	}
	resolver.lateral_own_names = own_names;
	resolver.lateral_own_columns = std::move(own_columns);
	unordered_set<string> qualifiers;
	if (own_from) {
		FromQualifiers(*own_from, qualifiers);
	}
	EnclosingQualifiersScope qualifier_scope(&qualifiers);
	auto previous = ActiveOuterColumnResolver();
	ActiveOuterColumnResolver() = &resolver;
	bool named = false;
	try {
		named = SparkNameText(expr, out);
	} catch (...) {
		ActiveOuterColumnResolver() = previous;
		throw;
	}
	ActiveOuterColumnResolver() = previous;
	return named && !resolver.failed;
}

//! A statement: SpTopLevelStatement (the grammar's own TopLevelStatement), and where that fails
//! 1. the statement again with a keyword read as a name. Spark reserves no word (without
//!    spark.sql.ansi.enforceReservedKeywords): SELECT order, to FROM table is a query. The grammar reserves some eighty,
//!    so the word where it failed, or one shortly before it, is replaced by its quoted form and the statement matched
//!    again, for as long as that gets further. A statement that parses as it is never comes here, so none changes its
//!    meaning; one with no such reading fails with the error of the first attempt.
//! 2. Spark's PARSE_SYNTAX_ERROR. DuckDB builds its syntax error without a class and offers a dialect no hook for its text
//!    (PEGTransformerFactory::TransformTopLevelStatement); the same error is raised here for the same token
//!    (MatchState::GetMaxTokenIndex), with Spark's class.
class SparkStatementMatcher final : public SparkStatementMatcherBase {
public:
	SparkStatementMatcher(const PEGKeywordHelper &keywords_p, bool strict_p) : keywords(keywords_p), strict(strict_p) {
	}

	MatcherResult MatchAtomic(MatchState &state) const override {
		if (!state.BuildParseResult()) {
			// autocomplete matches in RECOGNIZE_ONLY mode: no error there
			return inner->MatchParseResult(state);
		}
		MatchState first(state);
		auto result = inner->MatchParseResult(first);
		auto start = state.token_iterator.Position();
		auto failed_at = state.GetMaxTokenIndex();
		if (result.IsSuccess() && !MissingListItem(state.token_iterator, start, first.token_iterator.Position(), failed_at)) {
			state.token_iterator.SetPosition(first.token_iterator);
			return result;
		}
		if (state.token_iterator.Size() == 0) {
			return result;
		}
		// the reading with the fewest names first: SELECT DISTINCT from FROM order has the column `from`, not `DISTINCT`
		NameSearch search(state, start);
		for (idx_t names : {1, 2, 3, 100000}) {
			search.failed_attempts = 0;
			search.max_names = names;
			search.limited = false;
			if (ReadKeywordsAsNames(search, failed_at)) {
				state.token_iterator.SetPosition(search.end);
				return search.result;
			}
			if (!search.limited) {
				break;
			}
		}
		if (result.IsSuccess()) {
			// (DuckDB's error for the missing list)
			state.token_iterator.SetPosition(first.token_iterator);
			return result;
		}
		ThrowSyntaxError(state.token_iterator, failed_at);
	}
	SuggestionType AddSuggestionInternal(MatchState &state) const override {
		return inner->AddSuggestion(state);
	}
	string ToString() const override {
		return "TopLevelStatement";
	}

private:
	//! How far before the token where the match failed the keyword can be: SELECT * FROM table fails at the end
	static constexpr idx_t LOOK_BACK = 5;
	//! How many of a statement's CASE CASE are tried beyond that
	static constexpr idx_t MAX_CASES = 4;
	//! The keywords read as names one by one before further uses of one are read so together
	static constexpr idx_t NAMES_ONE_BY_ONE = 8;
	//! The most matches of one statement that got no further than the one before, and the tokens all its matches may visit
	//! together: what a statement with a syntax error costs at most (some tenths of a second)
	static constexpr idx_t MAX_FAILED_ATTEMPTS = 512;
	static constexpr idx_t MAX_VISITED_TOKENS = 200000;

	struct NameSearch {
		NameSearch(MatchState &state_p, idx_t start_p) : state(state_p), start(start_p) {
		}
		MatchState &state;
		idx_t start;
		idx_t failed_attempts = 0;
		idx_t visited_tokens = 0;
		//! The most keywords read as names, and whether the search left one out for it
		idx_t max_names = 0;
		bool limited = false;
		//! The last match failed for an item only (MissingListItem)
		bool missing = false;
		MatcherResult result = MatcherResult::Failure();
		idx_t end = 0;
	};

	[[noreturn]] static void ThrowSyntaxError(const TokenIterator &tokens, idx_t failed_at) {
		idx_t index = MinValue<idx_t>(failed_at, tokens.Size() - 1);
		bool at_end = IsEnd(tokens.GetToken(index));
		if (at_end && index > 0) {
			index--;
		}
		auto &token = tokens.GetToken(index);
		// Spark names the end of input when the statement stops early (SELECT (1); the location stays DuckDB's
		auto near = at_end ? string("end of input") : "'" + token.text + "'";
		throw ParserException::SyntaxError(string(), "[PARSE_SYNTAX_ERROR] Syntax error at or near " + near,
		                                   QueryLocation(token.offset, token.length));
	}

	static bool IsEnd(const MatcherToken &token) {
		return token.type == TokenType::END_OF_INPUT || token.type == TokenType::END_OF_INPUT_AUTOCOMPLETE;
	}

	//! A keyword of the grammar written without quotes
	bool IsBareKeyword(const MatcherToken &token) const {
		if (token.type == TokenType::STRING_LITERAL || token.text.empty() ||
		    !(StringUtil::CharacterIsAlpha(token.text[0]) || token.text[0] == '_')) {
			return false;
		}
		return keywords.IsKeyword(token.text);
	}

	//! Whether the statement that matches the tokens [start, end) does so only by a form the grammar takes beyond Spark's,
	//! where Spark reads the word after it as a name: a SELECT without a list (SELECT from FROM t), a query of a set
	//! operation that starts with FROM and has no SELECT (SELECT 1 union FROM t), and in spark_strict a list that ends with
	//! a comma (SELECT a, FROM t). `at` is that word's token
	bool MissingListItem(const TokenIterator &tokens, idx_t start, idx_t end, idx_t &at) const {
		// (the tokenizer has made the operator MINUS an EXCEPT: a MINUS is a name)
		static const case_insensitive_set_t AFTER_LIST = {"FROM",  "WHERE",  "GROUP",  "HAVING",  "ORDER",    "LIMIT",
		                                                  "OFFSET", "UNION", "EXCEPT", "WINDOW", "QUALIFY", "INTERSECT"};
		static const case_insensitive_set_t SET_OPERATIONS = {"UNION", "MINUS", "EXCEPT", "INTERSECT"};
		auto is = [&](idx_t i, const char *word) { return StringUtil::CIEquals(tokens.GetToken(i).text, word); };
		for (idx_t i = start; i < end; i++) {
			auto &text = tokens.GetToken(i).text;
			// f(distinct): the argument, not the quantifier of none; INSERT ... SELECT a returning FROM t: an alias
			if (i > start && i + 1 < end && tokens.GetToken(i - 1).text == "(" && tokens.GetToken(i + 1).text == ")" &&
			    (is(i, "DISTINCT") || is(i, "ALL"))) {
				at = i;
				return true;
			}
			if (i + 1 < end && text.size() == 9 && is(i, "RETURNING") && is(i + 1, "`FROM`") && i > start &&
			    tokens.GetToken(i - 1).text != "." && !is(i - 1, "AS")) {
				at = i;
				return true;
			}
			bool select = text.size() == 6 && (text[0] == 's' || text[0] == 'S') && StringUtil::CIEquals(text, "SELECT");
			bool from = text.size() == 4 && (text[0] == 'f' || text[0] == 'F') && StringUtil::CIEquals(text, "FROM");
			if (from && i > start + 1) {
				idx_t before = i - 1;
				if (is(before, "ALL") || is(before, "DISTINCT")) {
					before--;
				}
				bool operation = SET_OPERATIONS.count(tokens.GetToken(before).text) > 0 && before > start &&
				                 !is(before - 1, "AS") && tokens.GetToken(before - 1).text != ".";
				if (operation || (strict && tokens.GetToken(i - 1).text == ",")) {
					at = i;
					return true;
				}
			}
			if (!select || (i > start && (tokens.GetToken(i - 1).text == "." || is(i - 1, "AS")))) {
				continue; // (after AS or a dot it is a name itself)
			}
			idx_t next = i + 1;
			if (next < end && (is(next, "DISTINCT") || is(next, "ALL"))) {
				next++;
			}
			if (next < tokens.Size() && (next >= end || IsEnd(tokens.GetToken(next)) || tokens.GetToken(next).text == ";" ||
			                             tokens.GetToken(next).text == ")" || AFTER_LIST.count(tokens.GetToken(next).text))) {
				at = next;
				return true;
			}
		}
		return false;
	}

	//! The FROM at `index` belongs to a call (extract(DAY FROM a - left))
	static bool IsArgumentFrom(const TokenIterator &tokens, idx_t start, idx_t index) {
		static const case_insensitive_set_t CALLS = {"EXTRACT", "TRIM", "SUBSTRING", "SUBSTR", "OVERLAY"};
		idx_t depth = 0;
		for (idx_t i = index; i-- > start;) {
			auto &text = tokens.GetToken(i).text;
			if (text == ")") {
				depth++;
			} else if (text == "(" && depth-- == 0) {
				return i > start && CALLS.count(tokens.GetToken(i - 1).text) > 0;
			} else if (depth == 0 && StringUtil::CIEquals(text, "SELECT")) {
				return false;
			}
		}
		return false;
	}

	//! Whether Spark reads the word at `index` as no name: as a table alias (strictIdentifier) it takes none of
	//! strictNonReserved, the words that continue a relation (FROM t left is a syntax error, SELECT a left is not)
	static bool RefusedAsName(const TokenIterator &tokens, idx_t start, idx_t index) {
		// (no name comes before a string: that is a literal of a type Spark has none of)
		if (index + 1 < tokens.Size() && tokens.GetToken(index + 1).type == TokenType::STRING_LITERAL) {
			return true;
		}
		static const case_insensitive_set_t STRICT_NON_RESERVED = {
		    "ANTI", "CROSS", "EXCEPT", "FULL",  "INNER", "INTERSECT", "JOIN",  "LATERAL",
		    "LEFT", "NATURAL", "ON",   "RIGHT", "SEMI",  "MINUS",     "UNION", "USING"};
		if (index <= start || !STRICT_NON_RESERVED.count(tokens.GetToken(index).text)) {
			return false;
		}
		// the words after which a name starts a relation or an operand rather than follows one
		static const case_insensitive_set_t OPENS = {"FROM", "JOIN", "ON", "WHERE", "BY", "SELECT", "TABLE",
		                                             "AND",  "OR",   "NOT", "HAVING", "INTO", "UPDATE", "USING",
		                                             "OVER", "WINDOW", "VIEW"};
		auto &previous = tokens.GetToken(index - 1);
		bool lateral = StringUtil::CIEquals(tokens.GetToken(index).text, "LATERAL");
		if (lateral && StringUtil::CIEquals(previous.text, "JOIN")) {
			return true; // the relation's keyword
		}
		if (previous.text == "," || previous.text == "." || previous.text == "(" || OPENS.count(previous.text)) {
			return false;
		}
		static const case_insensitive_set_t CLAUSES = {"SELECT", "WHERE", "BY", "HAVING", "SET", "ON", "WINDOW"};
		static const case_insensitive_set_t RELATIONS = {"FROM", "JOIN", "INTO", "UPDATE"};
		idx_t depth = 0;
		for (idx_t i = index; i-- > start;) {
			auto &text = tokens.GetToken(i).text;
			if (text == ")") {
				depth++;
			} else if (text == "(") {
				if (depth == 0) {
					return false;
				}
				depth--;
			} else if (depth == 0 && StringUtil::CIEquals(text, "FROM") && IsArgumentFrom(tokens, start, i)) {
				return false;
			} else if (depth == 0 && (RELATIONS.count(text) || (StringUtil::CIEquals(text, "USING") &&
			                                                    StringUtil::CIEquals(tokens.GetToken(start).text, "MERGE")))) {
				return true;
			} else if (depth == 0 && CLAUSES.count(text)) {
				return false;
			}
		}
		return false;
	}

	//! The statement matched from its start with the tokens as they are now: true when it matches, else `failed_at`
	bool Attempt(NameSearch &search, idx_t &failed_at) const {
		{
			ParseResultAllocator discarded;
			if (!Match(search, discarded, failed_at)) {
				return false;
			}
		}
		// (again for the caller, whose allocator keeps every parse result until the statement is transformed)
		return Match(search, search.state.context.allocator, failed_at);
	}

	bool Match(NameSearch &search, ParseResultAllocator &allocator, idx_t &failed_at) const {
		auto &context = search.state.context;
		// (what a match caches holds for its tokens only)
		ArenaAllocator process_allocator(Allocator::DefaultAllocator());
		ArenaAllocator packrat_allocator(Allocator::DefaultAllocator());
		ParserPackratCache packrat_cache(packrat_allocator, search.start, search.state.token_iterator.Size());
		idx_t max_token_index = search.start;
		MatchContext match_context(context.suggestions, allocator, process_allocator, max_token_index, context.mode,
		                           context.identifier_case_mode, &packrat_cache);
		TokenIterator tokens(search.state.token_iterator);
		tokens.SetPosition(search.start);
		MatchState match(tokens, match_context);
		auto result = inner->MatchParseResult(match);
		search.visited_tokens += max_token_index - search.start + 1;
		search.missing = result.IsSuccess() &&
		                 MissingListItem(tokens, search.start, match.token_iterator.Position(), max_token_index);
		if (result.IsSuccess() && !search.missing) {
			search.result = result;
			search.end = match.token_iterator.Position();
			return true;
		}
		failed_at = max_token_index;
		return false;
	}

	//! The statement fails at token `failed_at`: whether it matches with keywords there read as names (the tokens then
	//! stay replaced, and `search` holds the match)
	bool ReadKeywordsAsNames(NameSearch &search, idx_t failed_at) const {
		// (every replacement is undone unless the statement matches: a stack, a long statement can use a word often)
		struct Level {
			idx_t failed_at;
			idx_t next = 0;
			//! CASE case WHEN ...: the second CASE fails only where the statement ends too early
			vector<idx_t> cases;
			//! The tokens read as names, with what they were
			vector<std::pair<idx_t, MatcherToken>> replaced;
		};
		auto &tokens = search.state.token_iterator;
		// (the tokens belong to the parse of this text, whose later steps are to read the same names)
		auto token_at = [&](idx_t index) -> MatcherToken & {
			return const_cast<MatcherToken &>(tokens.GetToken(index));
		};
		vector<Level> levels;
		auto push = [&](idx_t at) {
			Level level;
			level.failed_at = MinValue<idx_t>(at, tokens.Size() - 1);
			for (idx_t i = level.failed_at; i > search.start && level.cases.size() < MAX_CASES;) {
				i--;
				if (level.failed_at - i > LOOK_BACK && i > search.start && StringUtil::CIEquals(tokens.GetToken(i).text, "CASE") &&
				    StringUtil::CIEquals(tokens.GetToken(i - 1).text, "CASE")) {
					level.cases.push_back(i);
				}
			}
			levels.push_back(std::move(level));
		};
		auto restore = [&](Level &level, idx_t keep) {
			while (level.replaced.size() > keep) {
				token_at(level.replaced.back().first) = std::move(level.replaced.back().second);
				level.replaced.pop_back();
			}
		};
		auto replace = [&](Level &level, idx_t index) {
			auto &token = token_at(index);
			MatcherToken name("`" + token.text + "`", token.offset, TokenType::IDENTIFIER);
			name.length = token.length;
			name.preceded_by_newline = token.preceded_by_newline;
			name.preceded_by_block_comment = token.preceded_by_block_comment;
			level.replaced.emplace_back(index, std::move(token));
			token = std::move(name);
		};
		push(failed_at);
		while (!levels.empty()) {
			auto &level = levels.back();
			restore(level, 0);
			if (level.next > LOOK_BACK + level.cases.size() || search.failed_attempts >= MAX_FAILED_ATTEMPTS ||
			    search.visited_tokens >= MAX_VISITED_TOKENS) {
				// (a match that got further, but to no end, is one that failed)
				search.failed_attempts++;
				levels.pop_back();
				continue;
			}
			auto step = level.next++;
			if (step <= LOOK_BACK && level.failed_at < search.start + step) {
				continue;
			}
			auto index = step <= LOOK_BACK ? level.failed_at - step : level.cases[step - LOOK_BACK - 1];
			if (!IsBareKeyword(tokens.GetToken(index)) || RefusedAsName(tokens, search.start, index)) {
				continue;
			}
			replace(level, index);
			idx_t next_failure = 0;
			if (Attempt(search, next_failure)) {
				return true;
			}
			// (one that still fails there can be a step as well: FROM by by needs both)
			// (and one that parses but for a missing item, wherever that is)
			if (search.missing || next_failure > level.failed_at || (next_failure == level.failed_at && index < level.failed_at)) {
				if (levels.size() >= search.max_names) {
					search.limited = true;
					continue;
				}
				if (levels.size() >= NAMES_ONE_BY_ONE && next_failure > level.failed_at && index > search.start) {
					// a long statement that uses the word again and again (a generated list of columns): every later use
					// between the same two tokens at once, where that gets further
					auto word = level.replaced.back().second.text;
					auto before = tokens.GetToken(index - 1).text;
					auto after = index + 1 < tokens.Size() ? tokens.GetToken(index + 1).text : string();
					for (idx_t i = index + 1; i < tokens.Size(); i++) {
						if (tokens.GetToken(i).text == word && tokens.GetToken(i - 1).text == before &&
						    (i + 1 < tokens.Size() ? tokens.GetToken(i + 1).text : string()) == after &&
						    IsBareKeyword(tokens.GetToken(i))) {
							replace(level, i);
						}
					}
					idx_t failure = 0;
					if (level.replaced.size() > 1) {
						if (Attempt(search, failure)) {
							return true;
						}
						if (failure > next_failure) {
							next_failure = failure;
						} else {
							restore(level, 1);
						}
					}
				}
				push(next_failure);
			} else {
				search.failed_attempts++;
			}
		}
		return false;
	}

	const PEGKeywordHelper &keywords;
	bool strict;
};

void SparkDialect::ApplyGrammarChanges(GrammarChangesInput &input) {
	auto &g = input.parsed_grammar;

	// a statement that fails: keywords as names, Spark's syntax error (SparkStatementMatcher, the TopLevelStatement
	// rule; SparkMatcherFactory hands it the grammar's own, SpTopLevelStatement)
	{
		auto top_level = g.GetRule("TopLevelStatement");
		if (!top_level) {
			throw InternalException("the Spark dialect requires a TopLevelStatement rule");
		}
		g.AddRule("SpTopLevelStatement <- Statement? (';'+ / EndOfInput)", top_level->transform_process);
		g.AddTerminalRuleOverride("TopLevelStatement", [strict = strict](const PEGKeywordHelper &keywords) -> unique_ptr<Matcher> {
			return make_uniq<SparkStatementMatcher>(keywords, strict);
		});
	}

	// new words must stay usable as identifiers
	// and as bare column aliases (SELECT 1 long, SELECT x div): ExpressionOptIdentifier <- Expression BareColLabel?
	// tries the operator tails first, so `a DIV b` / `a RLIKE b` stay operators and only a word that no operand
	// follows is an alias, like in Spark. (DuckDB requires a bare label keyword to be unreserved.)
	for (auto word : {"RLIKE", "REGEXP", "DIV", "LONG", "SHORT", "BYTE", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "VOID"}) {
		g.AddChoice("UnreservedKeyword", string("'") + word + "'");
		g.AddChoice("BareLabelKeyword", string("'") + word + "'");
	}
	// ANY and SOME are reserved in DuckDB for quantified comparisons (x = ANY (...)), which the Spark expression
	// ladder does not have; Spark does not reserve them, so they are column names too ('a' LIKE any, SELECT some
	// FROM t). any(x) / some(x) and LIKE ANY (...) are matched before a column reference (SpKeywordFunction,
	// SpLikeQuantified).
	for (auto word : {"ANY", "SOME"}) {
		g.RemoveChoice("ReservedKeyword", [word](const PEGExpression &e) {
			return e.type == PEGExpression::Type::LITERAL && StringUtil::CIEquals(e.text.GetString(), word);
		});
		g.AddChoice("UnreservedKeyword", string("'") + word + "'");
	}

	vector<RuleDef> rules = {
	    {"SpAliasList <- Expression 'AS' '(' List(ColLabel) ')'", ExprProcess<TransformAliasList>},
	    {"SpOverKeyword <- IgnoreOrRespectNulls? 'OVER'", nullptr},
	    {"SpExpression <- SpOr SpLambdaTail?", ExprProcess<TransformExprMain>},
	    {"SpLambdaTail <- '->' SpExpression", nullptr},
	    {"SpOr <- SpAnd SpOrTail*", ExprProcess<TransformOr>},
	    {"SpOrTail <- 'OR' SpAnd", nullptr},
	    {"SpAnd <- SpNot SpAndTail*", ExprProcess<TransformAnd>},
	    {"SpAndTail <- 'AND' SpNot", nullptr},
	    {"SpNot <- SpNotPrefix / SpPredicated", ExprProcess<TransformForward>},
	    {"SpNotPrefix <- 'NOT' SpNot", ExprProcess<TransformNotPrefix>},
	    {"SpPredicated <- SpComparison SpPredicate?", ExprProcess<TransformPredicated>},
	    // the shared prefixes ('NOT'?, 'IS' 'NOT'?, 'IN' '(', 'LIKE' / 'ILIKE') are matched once; the forms that
	    // share them keep their order (IN query before IN list, LIKE ANY / SOME / ALL before LIKE pattern) and each
	    // includes its closing token, so a failed IN query still falls back to the IN list
	    {"SpPredicate <- SpNotPredicate / SpIsPredicate", nullptr},
	    {"SpNotPredicate <- 'NOT'? (SpBetween / SpIn / SpRLike / SpLike)", nullptr},
	    {"SpBetween <- 'BETWEEN' SpComparison 'AND' SpComparison", nullptr},
	    {"SpIn <- 'IN' '(' (SpInQuery / SpInList)", nullptr},
	    {"SpInQuery <- SelectStatementInternal ')'", nullptr},
	    // Expression (= SpExpression) is memoized: position(x IN (...), y) parses the parentheses as the IN form's
	    // operand first, and an IN list re-reads the same items from the memo instead of parsing them again
	    {"SpInList <- List(Expression) ')'", nullptr},
	    {"SpRLike <- ('RLIKE' / 'REGEXP') SpComparison", nullptr},
	    {"SpLike <- ('LIKE' / 'ILIKE') (SpLikeQuantified / SpLikePattern)", nullptr},
	    {"SpLikeQuantified <- ('ANY' / 'SOME' / 'ALL') '(' List(SpExpression)? ')'", nullptr},
	    {"SpLikePattern <- SpComparison SpEscape?", nullptr},
	    {"SpEscape <- 'ESCAPE' SpComparison", nullptr},
	    {"SpIsPredicate <- 'IS' 'NOT'? (SpIsDistinct / 'NULL' / 'TRUE' / 'FALSE' / 'UNKNOWN')", nullptr},
	    {"SpIsDistinct <- 'DISTINCT' 'FROM' SpComparison", nullptr},
	    {"SpComparison <- SpBitOr SpComparisonTail*", ExprProcess<TransformComparison>},
	    {"SpComparisonTail <- SpComparisonOp SpBitOr", nullptr},
	    {"SpComparisonOp <- '<=>' / '==' / '=' / '!=' / '<>' / '<=' / '>=' / '<' / '>'", nullptr},
	    {"SpBitOr <- SpBitXor SpBitOrTail*", ExprProcess<TransformBinary>},
	    {"SpBitOrTail <- '|' SpBitXor", nullptr},
	    {"SpBitXor <- SpBitAnd SpBitXorTail*", ExprProcess<TransformBinary>},
	    {"SpBitXorTail <- '^' SpBitAnd", nullptr},
	    {"SpBitAnd <- SpAdditive SpBitAndTail*", ExprProcess<TransformBinary>},
	    {"SpBitAndTail <- '&' SpAdditive", nullptr},
	    {"SpAdditive <- SpMultiplicative SpAdditiveTail*", ExprProcess<TransformBinary>},
	    {"SpAdditiveTail <- ('+' / '-' / '||') SpMultiplicative", nullptr},
	    {"SpMultiplicative <- SpUnary SpMultiplicativeTail*", ExprProcess<TransformBinary>},
	    {"SpMultiplicativeTail <- ('*' / '/' / '%' / 'DIV') SpUnary", nullptr},
	    {"SpUnary <- SpUnaryOp / SpPrimary", ExprProcess<TransformForward>},
	    {"SpUnaryOp <- ('-' / '+' / '~') SpUnary", ExprProcess<TransformUnary>},
	    {"SpPrimary <- SpAtom SpIndirection*", ExprProcess<TransformPrimary>},
	    {"SpIndirection <- SpSubscript / SpField / SpCast", nullptr},
	    {"SpSubscript <- '[' SpExpression ']'", nullptr},
	    {"SpField <- '.' ColLabel", nullptr},
	    {"SpCast <- '::' Type", nullptr},
	    {"SpAtom <- SpArrayCtor / SpMapCtor / SpStructCtor / SpExistsQuery / SpExistsFunction / SpNullIfStar / SpPositionNot / "
	     "SpPosition / SpKeywordFunction / SpCastFunction / "
	     "SpSubstrFrom / "
	     "SingleExpression",
	     ExprProcess<TransformForward>},
	    {"SpExistsQuery <- 'EXISTS' '(' SelectStatementInternal ')'", ExprProcess<TransformExistsQuery>},
	    {"SpNullIfStar <- 'NULLIF' '(' StarExpression ')'", ExprProcess<TransformNullIfStar>},
	    {"SpExistsFunction <- 'EXISTS' '(' List(SpExpression) ')'", ExprProcess<TransformExistsFunction<false>>},
	    // POSITION is not here: SpPosition parses every form of it (see TransformPosition)
	    {"SpKeywordFunction <- ('ANY' / 'SOME' / 'CHAR' / 'LEFT' / 'RIGHT') '(' List(SpExpression) ')'",
	     ExprProcess<TransformKeywordFunction>},
	    {"SpCastFunction <- SpCastFunctionName '(' SpExpression ')'", ExprProcess<TransformCastFunction>},
	    {"SpSubstrFrom <- ('SUBSTR' / 'SUBSTRING') '(' SpExpression 'FROM' SpExpression SpSubstrFor? ')'",
	     ExprProcess<TransformSubstrFrom>},
	    {"SpSubstrFor <- 'FOR' SpExpression", nullptr},
	    // an alternative of SpecialFunctionExpression (see ApplyGrammarChanges), after ExtractExpression
	    {"SpExtractCall <- 'EXTRACT' '(' List(Expression)? ')'", ExprProcess<TransformExtractCall<false>>},
	    // each form includes the closing parenthesis, so position(1 IN (1, 2), 'x') falls back to the comma form
	    {"SpPosition <- 'POSITION' '(' SpComparison (SpPositionIn / SpPositionArgs)", ExprProcess<TransformPosition>},
	    {"SpPositionNot <- 'POSITION' '(' SpNotPrefix SpAndTail* SpOrTail* SpPositionArg* ')'",
	     ExprProcess<TransformPositionNot>},
	    {"SpPositionIn <- 'IN' Expression ')'", nullptr},
	    {"SpPositionArgs <- SpPredicate? SpAndTail* SpOrTail* SpPositionArg* ')'", nullptr},
	    {"SpPositionArg <- ',' Expression", nullptr},
	    {"SpCastFunctionName <- 'INT' / 'INTEGER' / 'BIGINT' / 'SMALLINT' / 'TINYINT' / 'DOUBLE' / 'FLOAT' / "
	     "'DECIMAL' / 'STRING' / 'BOOLEAN' / 'DATE' / 'TIMESTAMP' / 'BINARY'",
	     nullptr},
	    {"SpArrayCtor <- 'ARRAY' '(' List(SpExpression)? ')'", ExprProcess<TransformArrayCtor>},
	    {"SpMapCtor <- 'MAP' '(' List(SpExpression)? ')'", ExprProcess<TransformMapCtor>},
	    {"SpStructCtor <- 'STRUCT' '(' List(SpStructArg)? ')'", ExprProcess<TransformStructCtor>},
	    {"SpStructArg <- SpExpression SpAsAlias?", nullptr},
	    {"SpAsAlias <- 'AS'? ColLabel", nullptr},
	    // types
	    // Spark's interval types: INTERVAL (YEAR | MONTH) (TO MONTH)?, INTERVAL (DAY | ... | SECOND) (TO (HOUR | MINUTE |
	    // SECOND))?; an end that is not after the start is _LEGACY_ERROR_TEMP_0028 (IntervalRangeTypeExpr)
	    {"SpIntervalRangeType <- 'INTERVAL' (SpYearMonthRange / SpDayTimeRange)", ExprProcess<TransformIntervalRangeType>},
	    {"SpYearMonthRange <- ('YEAR' / 'MONTH') ('TO' 'MONTH')?", nullptr},
	    {"SpDayTimeRange <- ('DAY' / 'HOUR' / 'MINUTE' / 'SECOND') ('TO' ('HOUR' / 'MINUTE' / 'SECOND'))?", nullptr},
	    {"SpArrayType <- 'ARRAY' '<' NestedType '>'", ExprProcess<TransformArrayType>},
	    {"SpMapType <- 'MAP' '<' NestedType ',' NestedType '>'", ExprProcess<TransformMapType>},
	    {"SpStructType <- 'STRUCT' '<' List(SpStructTypeField)? '>'", ExprProcess<TransformStructType>},
	    {"SpStructTypeField <- ColLabel ':'? NestedType SpTypeNotNull? SpTypeComment?", nullptr},
	    {"SpTypeNotNull <- 'NOT' 'NULL'", nullptr},
	    {"SpTypeComment <- 'COMMENT' StringLiteral", nullptr},
	    {"SpTypeAlias <- 'STRING' / 'LONG' / 'SHORT' / 'BYTE' / 'BINARY' / 'TIMESTAMP_NTZ' / 'TIMESTAMP_LTZ' / "
	     "'VOID' / 'INT'",
	     ExprProcess<TransformTypeAlias>},
	    {"SpDecimalType <- ('DECIMAL' / 'DEC' / 'NUMERIC') SpDecimalModifiers?", ExprProcess<TransformDecimalType>},
	    {"SpDecimalModifiers <- '(' List(NumberLiteral) ')'", nullptr},
	    {"SpCharType <- ('CHAR' / 'CHARACTER' / 'VARCHAR') SpCharLength?", ExprProcess<TransformCharType>},
	    {"SpCharLength <- '(' NumberLiteral ')'", nullptr},
	    // CREATE TABLE ... USING provider: the tokenizer leaves the clause in place and it takes the position of
	    // the partition / sort options, after the column list or before AS
	    {"SpUsingClause <- 'USING' ColLabel DotColLabel*", UsingClauseProcess},
	    {"SpSetConf <- 'SET' StringLiteral SpSetConfValue?", SetConfProcess},
	    {"SpSetConfValue <- '=' StringLiteral", nullptr},
	    {"SpResetConf <- 'RESET' StringLiteral", ResetConfProcess},
	    {"SpSetTimeZoneLocal <- 'SET' 'TIME' 'ZONE' 'LOCAL'", SetTimeZoneLocalProcess},
	    {"SpAlterAddColumns <- 'ALTER' 'TABLE' IfExists? BaseTableName AddColumn SpMoreAddColumn+",
	     AlterAddColumnsProcess},
	    {"SpAlterAddCommented <- 'ALTER' 'TABLE' IfExists? BaseTableName AddColumn SpMoreAddColumn* SpAddedComment+",
	     AlterAddColumnsProcess},
	    {"SpAddedComment <- '~~SPARK_ADDED_COMMENT~~' StringLiteral StringLiteral", nullptr},
	    {"SpMoreAddColumn <- ',' AddColumn", nullptr},
	    {"SpMultiInsert <- (SpMultiInsertInsert / SpMultiInsertDelete)+", MultiInsertProcess},
	    {"SpMultiInsertInsert <- '~~SPARK_MULTI_INSERT~~' InsertStatement", nullptr},
	    {"SpMultiInsertDelete <- '~~SPARK_MULTI_INSERT~~' DeleteStatement", nullptr},
	    // Spark metadata of CREATE TABLE / VIEW / SCHEMA, written by the tokenizer (see ApplyCreateMeta)
	    {"SpMetaCreate <- SpMetaClause CreateStatementVariation", MetaCreateTransform},
	    {"SpMetaClause <- 'SPARK_META' '(' List(SpMetaPair) ')'", nullptr},
	    {"SpMetaPair <- StringLiteral StringLiteral", nullptr},
	    {"SpCommand <- 'SPARK_COMMAND' StringLiteral+", SparkCommandProcess},
	    {"SpWriteDirectory <- '~~SPARK_WRITE_DIRECTORY~~' CopyStatement", WriteDirectoryProcess},
	};
	// levels of the precedence ladder that return their only child unchanged when nothing else matched (no
	// operator tail, no predicate, no indirection): collapsible, so the matcher skips building a result for them
	// and a plain operand does not pass through every level's transform (like DuckDB's own expression ladder)
	static const unordered_set<string> collapsible = {
	    "SpExpression", "SpOr",     "SpAnd",      "SpNot",      "SpPredicated",     "SpComparison", "SpBitOr",
	    "SpBitXor",     "SpBitAnd", "SpAdditive", "SpMultiplicative", "SpUnary", "SpPrimary",    "SpAtom"};
	for (auto &rule : rules) {
		g.AddRule(rule.definition, rule.transform);
		string definition = rule.definition;
		auto name = definition.substr(0, definition.find(' '));
		if (rule.transform && collapsible.count(name)) {
			g.SetTransformProcess(name, rule.transform, true);
		}
	}
	// max_expression_depth: the transformer adds a rule's weight while the rule is on its stack, so a statement
	// nested deeper than the limit fails with a Parser Error before the binder (or a destructor) recurses into it.
	// CHAIN: one level per operator tail / indirection (left-deep trees); NESTING: one level per frame. SpOr and
	// SpAnd stay unweighted like DuckDB's own conjunction rules: ConjunctionExpression flattens the chain.
	for (auto name : {"SpComparison", "SpBitOr", "SpBitXor", "SpBitAnd", "SpAdditive", "SpMultiplicative",
	                  "SpPrimary"}) {
		g.SetExpressionDepth(name, ExpressionDepthKind::CHAIN);
	}
	for (auto name : {"SpExpression", "SpPredicated", "SpNotPrefix", "SpUnaryOp", "SpArrayCtor", "SpMapCtor",
	                  "SpStructCtor", "SpExistsQuery", "SpExistsFunction", "SpPosition", "SpPositionNot", "SpKeywordFunction",
	                  "SpCastFunction", "SpSubstrFrom", "SpExtractCall"}) {
		g.SetExpressionDepth(name, ExpressionDepthKind::NESTING);
	}
	// position(...) has one parse: SpPosition. A second alternative that also starts at 'POSITION' '(' (DuckDB's
	// PositionExpression, or 'POSITION' in SpKeywordFunction) re-parses the nested first operand when SpPosition
	// fails, and none of these rules is memoized: a syntax error inside N nested position(...) calls took 2^N (or
	// more) time to report (mutate.py seed 1: a stray token in 48 levels hung the parser)
	RemoveReference(g, "SpecialFunctionExpression", "PositionExpression");
	g.PrependChoice("PartitionSortedOptions", "SpUsingClause");
	g.PrependChoice("Statement", "SpSetConf");
	g.PrependChoice("Statement", "SpResetConf");
	g.PrependChoice("Statement", "SpSetTimeZoneLocal");
	g.PrependChoice("Statement", "SpAlterAddColumns");
	g.PrependChoice("Statement", "SpAlterAddCommented");
	g.PrependChoice("Statement", "SpMultiInsert");
	g.PrependChoice("CreateStatementVariation", "SpMetaCreate");
	g.PrependChoice("Statement", "SpCommand");
	g.PrependChoice("Statement", "SpWriteDirectory");
	g.PrependChoice("TypeVariations", "SpCharType");
	g.PrependChoice("TypeVariations", "SpDecimalType");
	g.PrependChoice("TypeVariations", "SpTypeAlias");
	g.PrependChoice("TypeVariations", "SpStructType");
	g.PrependChoice("TypeVariations", "SpMapType");
	g.PrependChoice("TypeVariations", "SpArrayType");
	g.PrependChoice("TypeVariations", "SpIntervalRangeType");
	// DuckDB's interval type specifiers that SpIntervalRangeType leaves (plural units: INTERVAL DAYS, INTERVAL YEARS TO
	// MONTH) would be a calendar INTERVAL: Spark's interval types take singular units only
	RejectRule(g, "IntervalWithSpecifier <- IntervalWithRangeSpecifier / IntervalWithSimpleSpecifier",
	           "Spark SQL interval types use singular units (DAY, not DAYS)");

	// Expression is the entry point used everywhere (select list, WHERE, function arguments, ...)
	g.ReplaceRule("Expression <- SpExpression", ExprProcess<TransformForward>);
	g.ReplaceRule("ColumnDefaultExpr <- SpExpression", ExprProcess<TransformForward>);
	g.ReplaceRule("OverClause <- SpOverKeyword WindowFrame", g.GetRule("OverClause")->transform_process);

	// hooks on DuckDB's rules (HookRule keeps each rule's recipe and transform and post-processes the result).
	// Function calls - including SUBSTRING(... FROM ...), OVERLAY(... PLACING ...), EXTRACT(... FROM ...),
	// POSITION(... IN ...), TRIM(...), which SpecialFunctionExpression parses - go through the Spark function hook
	// trim(trimStr, str) / ltrim / rtrim called as functions: Spark's characters come first; TRIM(BOTH c FROM s), which
	// SpecialFunctionExpression parses, and DuckDB's trim(s, c) put the string first (see TrimCallArguments)
	if (strict) {
		g.ReplaceRule("SpExistsFunction <- 'EXISTS' '(' List(SpExpression) ')'",
		              ExprProcess<TransformExistsFunction<true>>);
		g.ReplaceRule("SpExtractCall <- 'EXTRACT' '(' List(Expression)? ')'", ExprProcess<TransformExtractCall<true>>);
		// (integer(x) is no function of Spark's; the lenient dialect casts)
		g.ReplaceRule("SpCastFunctionName <- 'INT' / 'BIGINT' / 'SMALLINT' / 'TINYINT' / 'DOUBLE' / 'FLOAT' / 'DECIMAL' / "
		              "'STRING' / 'BOOLEAN' / 'DATE' / 'TIMESTAMP' / 'BINARY'",
		              nullptr);
		HookRule<ExprPtr, TrimCallArguments<StrictFunctionCallPost>, StrictFunctionCallPre>(g, "FunctionExpression");
	} else {
		HookRule<ExprPtr, TrimCallArguments<FunctionCallPost>, FunctionCallPre>(g, "FunctionExpression");
	}
	HookRule<ExprPtr, TrimCallPost, TrimCallPre>(g, "TrimExpression");
	// extract(field, source), Spark's function form: tried after DuckDB's EXTRACT(field FROM source), and like it a
	// special function (FunctionCallPost below applies to both)
	g.AddChoice("SpecialFunctionExpression", "SpExtractCall");
	// Spark's EXTRACT(field FROM source) takes an identifier as the field, not a string literal (DuckDB's
	// ExtractStringArgument): EXTRACT('year' FROM d) is PARSE_SYNTAX_ERROR at FROM, as SpExtractCall then fails there
	g.ReplaceRule("ExtractArgument <- ExtractDatePartArgument / ExtractIdentifierArgument",
	              g.GetRule("ExtractArgument")->transform_process);
	HookRule<ExprPtr, FunctionCallPost, FunctionCallPre>(g, "SpecialFunctionExpression");
	HookRule<ExprPtr, SubstituteLiteral>(g, "LiteralExpression");
	HookRule<WindowBoundaryExpression, FrameExpressionPost>(g, "FrameExpression");
	HookRule<vector<WindowBoundaryExpression>, BetweenFramePost>(g, "BetweenFrameExtent");
	for (auto name : {"ParensIdentifier", "IdentifierWindowFrame"}) {
		g.SetTransformProcess(
		    name,
		    [](PEGTransformer &t, ParseResult &pr) -> arena_ptr<TransformProcess> {
			    return t.MakeProcess<NamedWindowProcess>(t, pr);
		    },
		    false);
	}
	{
		auto rule = g.GetRule("FrameClause");
		if (!rule || !rule->transform_process) {
			throw InternalException("spark dialect: cannot hook rule FrameClause");
		}
		auto original = rule->transform_process;
		g.SetTransformProcess(
		    "FrameClause",
		    [original](PEGTransformer &t, ParseResult &pr) -> arena_ptr<TransformProcess> {
			    return t.MakeProcess<FrameClauseProcess>(pr, original(t, pr));
		    },
		    rule->collapsible, rule->suppress_suggestions);
	}
	{
		auto rule = g.GetRule("SingleFrameExtent");
		if (!rule || !rule->transform_process) {
			throw InternalException("spark dialect: cannot replace rule SingleFrameExtent");
		}
		g.SetTransformProcess(
		    "SingleFrameExtent",
		    [](PEGTransformer &t, ParseResult &pr) -> arena_ptr<TransformProcess> {
			    return t.MakeProcess<SingleFrameExtentProcess>(t, pr);
		    },
		    rule->collapsible, rule->suppress_suggestions);
	}
	HookRule<ExprPtr, TimeTypePost>(g, "TimeType");
	HookRule<ExprPtr, TypeLiteralPost>(g, "TypeLiteral");
	HookRule<unique_ptr<SelectStatement>, SimpleSelectPost>(g, "SimpleSelect");
	HookRule<unique_ptr<QueryNode>, DescribeRelationPost>(g, "DescribeByName");
	HookRule<unique_ptr<QueryNode>, DescribeSelectPost>(g, "DescribeSelect");
	HookRule<unique_ptr<SelectStatement>, SetOpChainPost>(g, "SelectSetOpChain");
	HookRule<unique_ptr<TableRef>, FromClausePost>(g, "FromClause");
	HookRule<unique_ptr<TableRef>, TableSubqueryPost>(g, "TableSubquery");
	HookRule<unique_ptr<TableRef>, TableFunctionLateralPost>(g, "TableFunctionLateralOpt");
	HookRule<unique_ptr<SelectStatement>, ValuesClausePost>(g, "ValuesClause");
	if (strict) {
		HookRule<unique_ptr<SQLStatement>, StrictStatementPost, StrictStatementPre>(g, "Statement");
		HookRule<ExprPtr, ExpressionSubqueryPost, ExpressionSubqueryPre>(g, "SubqueryExpression");
		// (DuckDB's IN / ANY subquery rules are reached only from a column's DEFAULT expression; queries go through the
		// dialect's SpExistsQuery / SpInQuery, which track the depth themselves)
		HookRule<ExprPtr, ExpressionSubqueryPost, ExpressionSubqueryPre>(g, "InSelectStatement");
		HookRule<OtherOperatorTail, AnyAllSubqueryPost, ExpressionSubqueryPre>(g, "AnyAllSubqueryTail");
	} else {
		HookRule<unique_ptr<SQLStatement>, StatementPost>(g, "Statement");
	}
	HookRule<CreateTableDefinition, NestedStatementPost<CreateTableDefinition>>(g, "CreateTableAs");
	HookRule<unique_ptr<SQLStatement>, PreparePost>(g, "PrepareStatement");
	HookRule<unique_ptr<TableRef>, NestedStatementPost<unique_ptr<TableRef>>>(g, "CTEDMLBody");
	if (strict) {
		HookRule<unique_ptr<SelectStatement>, StrictSelectStatementInternalPost>(g, "SelectStatementInternal");
		HookRule<unique_ptr<SQLStatement>, StrictCreatePost>(g, "CreateStatement");
	} else {
		HookRule<unique_ptr<SelectStatement>, SelectStatementInternalPost>(g, "SelectStatementInternal");
		HookRule<unique_ptr<SQLStatement>, LenientCreatePost>(g, "CreateStatement");
	}
	HookRule<unique_ptr<SQLStatement>, DataModificationPost>(g, "UpdateStatement");
	HookRule<unique_ptr<SQLStatement>, DataModificationPost>(g, "DeleteStatement");
	// `expr AS (a, b)` is tried before DuckDB's alternatives; AliasedExpression's transform dispatches on the
	// matched alternative's own rule
	g.PrependChoice("AliasedExpression", "SpAliasList");
	HookRule<ExprPtr, AliasedExpressionPost>(g, "AliasedExpression");
	HookRule<ExprPtr, GroupingPost, GroupingPre>(g, "GroupingExpression");
	HookRule<ExprPtr, CasePost>(g, "CaseExpression");
	HookRule<LimitPercentResult, LimitExpressionPost>(g, "LimitExpression");
	if (strict) {
		HookRule<LimitPercentResult, OffsetValuePost>(g, "OffsetValue");
	}
	HookRule<OrderByNode, OrderByPost>(g, "OrderByExpression");
	HookRule<vector<OrderByNode>, OrderByAllPost>(g, "OrderByAll");
	HookRule<ExprPtr, CastPost>(g, "CastExpression");

	// FROM (t), FROM (t x) y: parentheses around one relation (DuckDB: around a join)
	g.AddChoice("JoinedTableRef", "InnerTableRef");

	// VALUES rows without parentheses (VALUES 1, 2; x IN (VALUES 1, 2)); the parenthesized row is tried first, so
	// VALUES (1, 2) stays one row of two columns
	auto values_rule = g.GetRule("ValuesExpressions");
	if (!values_rule) {
		throw InternalException("spark dialect: ValuesExpressions rule not found");
	}
	auto values_suppress_suggestions = values_rule->suppress_suggestions;
	g.AddRule("SpValuesBareRow <- Expression");
	g.AddChoice("ValuesExpressions", "SpValuesBareRow");
	g.SetTransformProcess("ValuesExpressions", ValuesExpressionsProcess, false, values_suppress_suggestions);

	if (strict) {
		ApplyStrictGrammar(g);
	}
	// last, over any transform set above: DuckDB's own messages of these rules carry Spark's class (CatchProcess)
	for (auto name : {"SelectClause", "WithClause", "GroupByList", "FrameClause", "SingleFrameExtent", "SampleCount", "ValuesClause"}) {
		if (g.GetRule(name) && g.GetRule(name)->transform_process) {
			CatchRule(g, name);
		}
	}

}

//! Whether the item's alias is the generated column name SetGeneratedColumnName gave it (an item Spark names itself, such
//! as `(x + 1)`), not one the query wrote. An alias written as exactly that name counts as generated too.
bool SparkIsGeneratedAlias(const ParsedExpression &item) {
	if (item.GetAlias().empty()) {
		return false;
	}
	// ResolveAliases marks a name auto-generated except for a cast of a column (named by the column) and for what a
	// view may keep unaliased: a literal (1, 'x', NULL, 1L, DATE '...') and field access (live Spark 3.5.10:
	// CREATE VIEW v AS SELECT 1, decimal(b), s.x is accepted)
	if (DirectCastColumn(item) || item.GetExpressionClass() == ExpressionClass::CONSTANT || IsNumericLiteralExpr(item)) {
		return false;
	}
	if (item.GetExpressionClass() == ExpressionClass::CAST &&
	    item.Cast<CastExpression>().Child().GetExpressionClass() == ExpressionClass::CONSTANT) {
		return false; // DATE '...' / TIMESTAMP '...'
	}
	if (item.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = item.Cast<FunctionExpression>();
		auto function = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		if ((function == "timestamp_literal" || function == "get_field" || function == "struct_extract") &&
		    !func.GetArguments().empty()) {
			return false;
		}
	}
	string name;
	return SparkNameText(item, name) && !name.empty() && item.GetAlias() == name;
}

bool SparkContainsAggregate(const ParsedExpression &expr) {
	return ContainsSparkAggregate(expr);
}

void SparkNameRows(unique_ptr<ParsedExpression> &expr) {
	NameRows(expr);
}

thread_local bool spark_timestamp_type_suppressed = false;

SparkTimestampTypeGuard::SparkTimestampTypeGuard() : previous(spark_timestamp_type_suppressed) {
	spark_timestamp_type_suppressed = true;
}

SparkTimestampTypeGuard::~SparkTimestampTypeGuard() {
	spark_timestamp_type_suppressed = previous;
}

bool SparkTimestampTypeSuppressed() {
	return spark_timestamp_type_suppressed;
}

unique_ptr<SQLStatement> SparkParseExpandedStatement(ClientContext &context, const string &text, StatementType type,
                                                     const set<idx_t> &star_columns) {
	Parser parser(context);
	{
		struct Restore {
			set<idx_t> saved;
			~Restore() {
				ExpandedStarColumns() = std::move(saved);
			}
		} restore {ExpandedStarColumns()};
		ExpandedStarColumns() = star_columns;
		SparkPendingStateGuard pending;
		parser.ParseQuery(text);
	}
	auto names = context.registered_state->GetOrCreate<SparkWrittenNamesState>("spark_written_names");
	unique_ptr<SQLStatement> result;
	for (auto &parsed : parser.statements) {
		// (the statement being bound keeps its own entry)
		names->NestedStatementParsed();
		auto statement = std::move(parsed);
		while (statement && statement->type != type) {
			if (statement->type == StatementType::PREPARE_STATEMENT) {
				statement = std::move(statement->Cast<PrepareStatement>().statement);
			} else if (statement->type == StatementType::EXPLAIN_STATEMENT) {
				statement = std::move(statement->Cast<ExplainStatement>().stmt);
			} else {
				statement = nullptr;
			}
		}
		if (statement) {
			if (result) {
				return nullptr; // a statement the tokenizer splits into several of this kind
			}
			result = std::move(statement);
		}
	}
	return result;
}

} // namespace duckdb
