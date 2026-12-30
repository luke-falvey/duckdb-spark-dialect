#include "spark_dialect.hpp"
#include "spark_files.hpp"
#include "spark_hive.hpp"
#include "spark_text_files.hpp"
#include "spark_script.hpp"
#include "spark_write.hpp"

#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/peg/keyword_helper.hpp"
#include "duckdb/parser/peg/matcher.hpp"
#include "duckdb/parser/peg/matcher_factory.hpp"

namespace duckdb {

SparkDialect::SparkDialect(bool strict_p)
    : DialectExtension(strict_p ? "spark_strict" : "spark", DialectCompatibilityMode::SPARK), strict(strict_p) {
}

unique_ptr<Tokenizer> SparkDialect::CreateTokenizer(CreateTokenizerInput &input) {
	return make_uniq<SparkTokenizer>(input.keyword_helper, strict);
}

namespace {

//! DuckDB computes the FIRST sets of its own grammar's matchers (the tokens a rule can start with), so rules that cannot
//! match at a token are skipped, but not those of a dialect's grammar (DialectExtension::GetCompiledGrammar). This
//! factory builds all matchers when it is made, so that they can be prepared before the grammar is shared with other
//! threads; GetCompiledGrammar's own CreateRootMatcher then finds every rule built.
class SparkMatcherFactory final : public MatcherFactory {
public:
	explicit SparkMatcherFactory(CreateMatcherFactoryInput &input)
	    : MatcherFactory(input.allocator, input.parsed_grammar, input.rules, input.keyword_helper, {}) {
		// the overrides are added here: CreateRootMatcher moves those given to the constructor at every call
		// (Identifier is the one override that CreateRootMatcher memoizes)
		AddPackratMemoizedRule("Identifier");
		optional_ptr<SparkStatementMatcherBase> statement;
		for (auto &entry : input.terminal_rules) {
			if (StringUtil::CIEquals(entry.first, "TopLevelStatement")) {
				statement = static_cast<SparkStatementMatcherBase &>(*entry.second);
			}
			AddRuleOverride(entry.first.c_str(), std::move(entry.second));
		}
		if (!statement) {
			throw InternalException("the Spark dialect requires its TopLevelStatement matcher");
		}
		// (Program reaches the statements through that matcher only)
		auto &top_level = CreateRootMatcher("SpTopLevelStatement");
		statement->inner = top_level;
		CreateRootMatcher("Program");
		ComputeFirstSets(top_level, input.keyword_helper.GetLiteralTable());
		input.allocator.InitializeListChains();
	}
};

} // namespace

unique_ptr<MatcherFactory> SparkDialect::CreateMatcherFactory(CreateMatcherFactoryInput &input) {
	return make_uniq<SparkMatcherFactory>(input);
}

static void LoadInternal(ExtensionLoader &loader) {
	loader.SetDescription("Spark SQL (3.5) dialect: SET current_dialect = 'spark' or 'spark_strict'");
	// Spark functions live in their own schema so the default DuckDB dialect is unaffected
	loader.CreateSchema(Identifier(SPARK_SCHEMA));
	loader.UseDefaultSchema(Identifier(SPARK_SCHEMA));
	RegisterSparkFunctions(loader);
	RegisterSparkAggregates(loader);
	RegisterSparkFormatString(loader);
	RegisterSparkTypeRules(loader);
	RegisterSparkLibrary(loader);
	RegisterSparkDatetime(loader);
	RegisterSparkHashes(loader);
	RegisterSparkFormats(loader);
	RegisterSparkJsonPath(loader);
	RegisterSparkExtras(loader);
	RegisterSparkIntervals(loader);
	RegisterSparkCasts(loader);
	RegisterSparkConf(loader);
	RegisterSparkSemantics(loader);
	RegisterSparkCatalog(loader);
	RegisterSparkFiles(loader);
	RegisterSparkTextFiles(loader);
	RegisterSparkWrite(loader);
	RegisterSparkHive(loader);
	RegisterSparkScript(loader);
	RegisterSparkMacros(loader);
	FreezeSparkOverrides();
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	// SET spark.sql.ansi.enabled = true/false (rewritten to this setting by the tokenizer)
	config.AddExtensionOption(Identifier("spark_ansi_enabled"), "Spark ANSI mode: runtime errors for overflow, invalid "
	                                                            "casts, division by zero and invalid array indexes",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	config.AddExtensionOption(Identifier("spark_hive_support"),
	                          "Spark dialects: Hive tables (STORED AS, ROW FORMAT, LOAD DATA), as with Spark's "
	                          "enableHiveSupport(); set it before current_dialect",
	                          LogicalType::BOOLEAN, Value::BOOLEAN(false));
	DialectExtension::Register(config, make_shared_ptr<SparkDialect>(false));
	DialectExtension::Register(config, make_shared_ptr<SparkDialect>(true));
}

} // namespace duckdb

extern "C" {
DUCKDB_CPP_EXTENSION_ENTRY(spark_dialect, loader) {
	duckdb::LoadInternal(loader);
}
}
