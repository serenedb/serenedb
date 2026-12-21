#include "iresearch/main/builtins.hpp"

#include "iresearch/main/database.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/replacement_scan.hpp"
#include "iresearch/optimizer/optimizer_pass.hpp"
#include "iresearch/parser/tableref.hpp"
#include "iresearch/planner/planner_pass.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/common/tree_renderer.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/execution/index/index_type.hpp"

#include <absl/strings/match.h>

#ifndef IRESEARCH_BENCH
#include "iresearch/avro/read_avro.hpp"
#include "iresearch/clickhouse/storage/clickhouse_optimizer.hpp"
#include "iresearch/iceberg/planning/iceberg_planner.hpp"
#include "iresearch/json/json_functions.hpp"
#include "iresearch/markdown/markdown_reader.hpp"
#include "iresearch/optimizer/cte_filter_pusher.hpp"
#include "iresearch/postgres/storage/postgres_optimizer.hpp"
#include "iresearch/spatial/operators/spatial_operator_extension.hpp"
#include "iresearch/spatial/operators/spatial_join_optimizer.hpp"
#endif

namespace duckdb {

void DatabaseInstance::RegisterBuiltins() {
	BuiltinFunctions builtins(*this);
#ifdef IRESEARCH_BENCH
	RegisterIcu(builtins);
#else
	RegisterCoreFunctions(builtins);
	RegisterParquet(builtins);
#ifdef SDB_TPC_EXTENSIONS
	RegisterTpch(builtins);
	RegisterTpcds(builtins);
#endif
	RegisterJson(builtins);
	RegisterHttpfs(builtins);
	RegisterAvro(builtins);
	RegisterIceberg(builtins);
	RegisterPostgresScanner(builtins);
	RegisterAutocomplete(builtins);
	RegisterIcu(builtins);
	RegisterInet(builtins);
	RegisterAzure(builtins);
	RegisterSpatial(builtins);
	RegisterMarkdown(builtins);
	RegisterClickhouseScanner(builtins);
	RegisterArrow(builtins);
#endif
}

std::unique_ptr<TableRef> ReplaceTableRef(ClientContext &context, ReplacementScanInput &input) {
	static constexpr replacement_scan_t SCANS[] = {
#ifndef IRESEARCH_BENCH
	    ScanSearchIndex,
#endif
	    ReadCSVReplacement,
#ifndef IRESEARCH_BENCH
	    ParquetScanReplacement,
	    JSONFunctions::ReadJSONReplacement,
	    ReadAvro::Replacement,
	    ReadShapefileReplacement,
	    ReadOsmReplacement,
	    MarkdownReader::ReadMarkdownReplacement,
	    ReadArrowReplacement,
	    ScanDocsTable,
	    ShellScanLastResult,
#endif
	};
	for (auto scan : SCANS) {
		if (auto ref = scan(context, input)) {
			return ref;
		}
	}
	return nullptr;
}

void RunSearchConstantFolding(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan) {
#ifndef IRESEARCH_BENCH
	CTEFilterPusher::ClearDependencies(*plan);
	FoldSearchConstants(input, plan);
#endif
}

void RunSearchCallRewrite(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan) {
#ifndef IRESEARCH_BENCH
	RewriteSearchCalls(input, plan);
#endif
}

void RunSearchScanFinish(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan) {
#ifndef IRESEARCH_BENCH
	FinishSearchScans(input, plan);
#endif
}

void RunPostgresPushdown(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan) {
#ifndef IRESEARCH_BENCH
	PostgresOptimizer::Optimize(input, plan);
#endif
}

void RunSpatialJoin(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan) {
#ifndef IRESEARCH_BENCH
	SpatialJoinOptimizer::Optimize(input, plan);
#endif
}

void RunClickHousePushdown(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan) {
#ifndef IRESEARCH_BENCH
	ClickHouseOptimizer::Optimize(input, plan);
#endif
}

void RunSearchSharedCopy(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan) {
#ifndef IRESEARCH_BENCH
	MarkSharedCopy(input, plan);
#endif
}

bool RebindAfterPlanningError(ClientContext &context, const ErrorData &error) {
#ifndef IRESEARCH_BENCH
	if (error.Type() != ExceptionType::BINDER) {
		return false;
	}
	const auto &extra_info = error.ExtraInfo();
	const auto subtype = extra_info.find("error_subtype");
	if (subtype == extra_info.end() || subtype->second != "COLUMN_NOT_FOUND") {
		return false;
	}
	ClearPostgresCaches(context);
	ClearClickHouseCaches(context);
	return true;
#else
	return false;
#endif
}

void RunBuiltinPostBind(PlannerPassInput &input, BoundStatement &statement) {
#ifndef IRESEARCH_BENCH
	IcebergPlanner::PostBind(input, statement);
	WrapVariantResults(input, statement);
	ShellPostBind(input, statement);
#endif
}

GetSQLValueFunctionReturnType BindBuiltinSQLValue(PlannerPassInput &input, const std::string &column_name,
                                                  std::unique_ptr<ParsedExpression> &result) {
#ifndef IRESEARCH_BENCH
	return BindSystemUser(input, column_name, result);
#else
	return GetSQLValueFunctionReturnType::CONTINUE_BINDING;
#endif
}

std::unique_ptr<LogicalOperator> DeserializeBuiltinOperator(const std::string &name, Deserializer &deserializer) {
#ifndef IRESEARCH_BENCH
	if (name == "duckdb_spatial") {
		return DeserializeSpatialOperator(deserializer);
	}
#endif
	throw SerializationException("No deserialization method exists for operator %s", name);
}

optional_ptr<IndexType> FindIndexType(const std::string &name) {
#ifndef IRESEARCH_BENCH
	auto &inverted = InvertedIndexType();
	if (Identifier(name) == Identifier(inverted.name)) {
		return &inverted;
	}
#endif
	return nullptr;
}

std::span<const ConfigurationOption> HostSettings() {
#ifndef IRESEARCH_BENCH
	return ServerSettings();
#else
	return {};
#endif
}

std::string_view StorageExtension::ApplyAlias(std::string_view type) {
	return absl::EqualsIgnoreCase(type, "postgres") ? "postgres_scanner" : type;
}

optional_ptr<StorageExtension> StorageExtension::Find(std::string_view type) {
#ifndef IRESEARCH_BENCH
	const auto name = ApplyAlias(type);
	if (absl::EqualsIgnoreCase(name, "serenedb")) {
		return &SereneDBStorage();
	}
	if (absl::EqualsIgnoreCase(name, "postgres_scanner")) {
		return &PostgresStorage();
	}
	if (absl::EqualsIgnoreCase(name, "iceberg")) {
		return &IcebergStorage();
	}
	if (absl::EqualsIgnoreCase(name, "clickhouse")) {
		return &ClickHouseStorage();
	}
#endif
	return nullptr;
}

std::unique_ptr<TreeRenderer> CreateBuiltinRenderer(ClientContext &context, const std::string &name) {
#ifndef IRESEARCH_BENCH
	return CreateShellRenderer(context, name);
#else
	return nullptr;
#endif
}

std::vector<std::string> GetBuiltinCollationFunctions(ClientContext &context, const LogicalType &sql_type,
                                                 CollationType type) {
#ifndef IRESEARCH_BENCH
	return GetInetCollationFunctions(context, sql_type, type);
#else
	return {};
#endif
}

} // namespace duckdb
