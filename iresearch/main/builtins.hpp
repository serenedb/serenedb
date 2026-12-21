#pragma once

#include "iresearch/common/optional_ptr.hpp"
#include <memory>
#include <vector>

#include <span>
#include <string>

namespace duckdb {

class BuiltinFunctions;
class ClientContext;
class Deserializer;
class ErrorData;
class IndexType;
class StorageExtension;
class TreeRenderer;
class LogicalOperator;
class ParsedExpression;
class TableRef;
struct BoundStatement;
struct ConfigurationOption;
struct LogicalType;
struct OptimizerPassInput;
struct PlannerPassInput;
struct ReplacementScanInput;
enum class CollationType;
enum class GetSQLValueFunctionReturnType;

void RegisterArrow(BuiltinFunctions &loader);
void RegisterAutocomplete(BuiltinFunctions &loader);
void RegisterAvro(BuiltinFunctions &loader);
void RegisterAzure(BuiltinFunctions &loader);
void RegisterClickhouseScanner(BuiltinFunctions &loader);
void RegisterCoreFunctions(BuiltinFunctions &loader);
void RegisterHttpfs(BuiltinFunctions &loader);
void RegisterIceberg(BuiltinFunctions &loader);
void RegisterIcu(BuiltinFunctions &loader);
void RegisterInet(BuiltinFunctions &loader);
void RegisterJson(BuiltinFunctions &loader);
void RegisterMarkdown(BuiltinFunctions &loader);
void RegisterParquet(BuiltinFunctions &loader);
void RegisterPostgresScanner(BuiltinFunctions &loader);
void RegisterSpatial(BuiltinFunctions &loader);
void RegisterTpcds(BuiltinFunctions &loader);
void RegisterTpch(BuiltinFunctions &loader);

std::unique_ptr<TableRef> ReplaceTableRef(ClientContext &context, ReplacementScanInput &input);

std::unique_ptr<TableRef> ReadCSVReplacement(ClientContext &context, ReplacementScanInput &input);
std::unique_ptr<TableRef> ParquetScanReplacement(ClientContext &context, ReplacementScanInput &input);
std::unique_ptr<TableRef> ReadArrowReplacement(ClientContext &context, ReplacementScanInput &input);
std::unique_ptr<TableRef> ReadShapefileReplacement(ClientContext &context, ReplacementScanInput &input);
std::unique_ptr<TableRef> ReadOsmReplacement(ClientContext &context, ReplacementScanInput &input);
std::unique_ptr<TableRef> ShellScanLastResult(ClientContext &context, ReplacementScanInput &input);
std::unique_ptr<TableRef> ScanSearchIndex(ClientContext &context, ReplacementScanInput &input);
std::unique_ptr<TableRef> ScanDocsTable(ClientContext &context, ReplacementScanInput &input);

void RunSearchConstantFolding(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
void RunSearchCallRewrite(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
void RunSearchScanFinish(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
void RunPostgresPushdown(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
void RunSpatialJoin(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
void RunClickHousePushdown(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
void RunSearchSharedCopy(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
bool RebindAfterPlanningError(ClientContext &context, const ErrorData &error);

void FoldSearchConstants(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
void RewriteSearchCalls(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
void FinishSearchScans(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);
void MarkSharedCopy(OptimizerPassInput &input, std::unique_ptr<LogicalOperator> &plan);

void RunBuiltinPostBind(PlannerPassInput &input, BoundStatement &statement);
GetSQLValueFunctionReturnType BindBuiltinSQLValue(PlannerPassInput &input, const std::string &column_name,
                                                  std::unique_ptr<ParsedExpression> &result);

void ShellPostBind(PlannerPassInput &input, BoundStatement &statement);
void WrapVariantResults(PlannerPassInput &input, BoundStatement &statement);
GetSQLValueFunctionReturnType BindSystemUser(PlannerPassInput &input, const std::string &column_name,
                                             std::unique_ptr<ParsedExpression> &result);

std::unique_ptr<LogicalOperator> DeserializeBuiltinOperator(const std::string &name, Deserializer &deserializer);

optional_ptr<IndexType> FindIndexType(const std::string &name);
IndexType &InvertedIndexType();

StorageExtension &PostgresStorage();
StorageExtension &IcebergStorage();
StorageExtension &ClickHouseStorage();
StorageExtension &SereneDBStorage();

void ClearPostgresCaches(ClientContext &context);
void ClearClickHouseCaches(ClientContext &context);

std::unique_ptr<TreeRenderer> CreateBuiltinRenderer(ClientContext &context, const std::string &name);
std::unique_ptr<TreeRenderer> CreateShellRenderer(ClientContext &context, const std::string &name);

std::vector<std::string> GetBuiltinCollationFunctions(ClientContext &context, const LogicalType &sql_type,
                                                 CollationType type);
std::vector<std::string> GetInetCollationFunctions(ClientContext &context, const LogicalType &sql_type, CollationType type);

std::span<const ConfigurationOption> HostSettings();
std::span<const ConfigurationOption> ServerSettings();

} // namespace duckdb
