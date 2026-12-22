#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/common/bind_helpers.hpp"
#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/common/filename_pattern.hpp"
#include "iresearch/common/index_vector.hpp"
#include "iresearch/common/local_file_system.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/formats/copy_options.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/function/table/read_csv.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/copy_statement.hpp"
#include "iresearch/parser/query_node/copy_query_node.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/column_data_ref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/logical_column_data_get.hpp"
#include "iresearch/planner/operator/logical_copy_to_file.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/expression_binder/where_binder.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/expression_binder/table_function_binder.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/common/algorithm.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

BoundStatement Binder::BindNode(CopyQueryNode &node) {
	CopyStatement statement;
	statement.info = std::move(node.info);
	return Bind(statement, CopyToType::COPY_TO_FILE);
}

static bool GetBooleanArg(ClientContext &context, const Identifier &name, const std::vector<Value> &arg) {
	if (arg.empty()) {
		return true;
	}
	if (arg[0].IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("NULL is not supported as a valid option for COPY option ",
		                        SQLQuotedIdentifier::ToString(name)));
	}
	return arg[0].CastAs(context, LogicalType::BOOLEAN).GetValue<bool>();
}

identifier_map_t<CopyOption> Binder::GetFullCopyOptionsList(const CopyFunction &function, CopyOptionMode mode) {
	identifier_map_t<CopyOption> copy_options;
	CopyOptionsInput input(copy_options);
	function.copy_options(context, input);

	// first erase all options that don't match this type
	if (mode != CopyOptionMode::READ_WRITE) {
		std::vector<Identifier> erased_options;
		for (auto &[option_name, copy_option] : copy_options) {
			if (copy_option.mode == CopyOptionMode::READ_WRITE) {
				// used for both
				continue;
			}
			if (copy_option.mode != mode) {
				erased_options.push_back(option_name);
			}
		}
		for (auto &erased : erased_options) {
			copy_options.erase(erased);
		}
	}

	if (mode != CopyOptionMode::READ_ONLY) {
		AddGenericCopyOptions(copy_options);
	}
	return copy_options;
}

void Binder::AddGenericCopyOptions(identifier_map_t<CopyOption> &copy_options) {
	copy_options["use_tmp_file"] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
	copy_options["overwrite_or_ignore"] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
	copy_options["overwrite"] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
	copy_options["append"] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
	copy_options["filename_pattern"] = CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
	copy_options["file_extension"] = CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
	copy_options["per_thread_output"] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
	copy_options["row_group_size"] = CopyOption(LogicalType::UBIGINT, CopyOptionMode::WRITE_ONLY);
	copy_options["row_group_size_bytes"] = CopyOption(LogicalType::ANY, CopyOptionMode::WRITE_ONLY);
	copy_options["row_groups_per_file"] = CopyOption(LogicalType::UBIGINT, CopyOptionMode::WRITE_ONLY);
	copy_options["file_size_bytes"] = CopyOption(LogicalType::ANY, CopyOptionMode::WRITE_ONLY);
	copy_options["partition_by"] = CopyOption(LogicalType::ANY, CopyOptionMode::WRITE_ONLY);
	copy_options["order_by"] = CopyOption(LogicalType::ANY, CopyOptionMode::WRITE_ONLY);
	copy_options["return_files"] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
	copy_options["preserve_order"] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
	copy_options["return_stats"] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
	copy_options["write_partition_columns"] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
	copy_options["write_empty_file"] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
	copy_options["hive_file_pattern"] = CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
}

void Binder::CheckCopyOptions(const identifier_map_t<CopyOption> &copy_options, CopyInfo &info) {
	auto copy_mode = info.is_from ? CopyOptionMode::READ_ONLY : CopyOptionMode::WRITE_ONLY;
	for (auto &[provided_option, provided_values] : info.options) {
		auto option_entry = copy_options.find(provided_option);
		if (option_entry == copy_options.end()) {
			// option not found - offer an alternative suggestion
			std::vector<std::string> candidates;
			for (auto &[candidate_option, candidate] : copy_options) {
				candidates.push_back(candidate_option.GetIdentifierName());
			}
			std::string candidate_str = StringUtil::CandidatesMessage(
			    StringUtil::TopNJaroWinkler(candidates, provided_option), "Candidate options");

			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Unrecognized option ", SQLQuotedIdentifier::ToString(provided_option), " for ",
			                        info.format, "\n", candidate_str));
		}
		auto &copy_option = option_entry->second;
		// check if this matches the mode
		if (copy_option.mode != CopyOptionMode::READ_WRITE && copy_option.mode != copy_mode) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Option ", SQLQuotedIdentifier::ToString(provided_option), " is not supported for ",
			                        info.is_from ? "reading" : "writing", " - only for ",
			                        info.is_from ? "writing" : "reading"));
		}
		if (copy_option.type.id() != LogicalTypeId::ANY) {
			if (provided_values.empty()) {
				if (copy_option.type.id() == LogicalTypeId::BOOLEAN) {
					// boolean can be empty (e.g. "HEADER")
					continue;
				}
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("Copy option ", SQLQuotedIdentifier::ToString(provided_option),
				                        " requires an argument of type ", copy_option.type.ToString()));
			}
			if (provided_values.size() > 1) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("Copy option ", SQLQuotedIdentifier::ToString(provided_option),
				                        " did not expect a list as argument"));
			}
			auto &original_value = provided_values[0];
			if (original_value.IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("NULL is not supported as a valid option for COPY option ",
				                        SQLQuotedIdentifier::ToString(provided_option)));
			}
			if (copy_option.type == original_value.type()) {
				// types match
				continue;
			}
			bool can_cast = CastFunctionSet::ImplicitCastCost(context, original_value.type(), copy_option.type) >= 0;
			if (!can_cast) {
				// for backwards compatibility - we are more lax on casting rules for copy options
				if (copy_option.type.IsNumeric()) {
					can_cast = original_value.type().IsNumeric();
				} else if (copy_option.type.id() == LogicalTypeId::BOOLEAN) {
					can_cast = original_value.type().IsIntegral();
				}
				if (original_value.type().id() == LogicalTypeId::VARCHAR) {
					can_cast = true;
				}
			}

			auto new_value = can_cast ? original_value.TryCastAs(context, copy_option.type) : std::nullopt;
			if (!new_value) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("Copy option ", SQLQuotedIdentifier::ToString(provided_option),
				                        " expected an argument of type ", copy_option.type.ToString(), " - the argument \"",
				                        original_value.ToString(), "\" of type ", original_value.type().ToString(),
				                        " could not be cast as this type"));
			}
			original_value = std::move(*new_value);
		}
	}
}

static std::vector<std::unique_ptr<Expression>> CopySelectColumns(const BoundStatement &select_node) {
	auto bindings = select_node.plan->GetColumnBindings();
	std::vector<std::unique_ptr<Expression>> select_list;
	select_list.reserve(bindings.size());
	for (idx_t i = 0; i < bindings.size(); i++) {
		select_list.push_back(
		    std::make_unique<BoundColumnRefExpression>(select_node.names[i], select_node.types[i], bindings[i]));
	}
	return select_list;
}

static void ProjectCopySelect(Binder &binder, BoundStatement &select_node, std::vector<std::unique_ptr<Expression>> select_list) {
	auto projection = std::make_unique<LogicalProjection>(binder.GenerateTableIndex(), std::move(select_list));
	projection->children.push_back(std::move(select_node.plan));
	projection->ResolveOperatorTypes();
	select_node.names.clear();
	select_node.types.clear();
	for (auto &expr : projection->expressions) {
		select_node.names.push_back(expr->GetName());
		select_node.types.push_back(expr->GetReturnType());
	}
	select_node.plan = std::move(projection);
}

static idx_t ParseBytesArg(const Identifier &name, Value &arg) {
	if (arg.type().id() == LogicalTypeId::VARCHAR) {
		return DBConfig::ParseMemoryLimit(arg.ToString());
	}
	auto cast_arg = arg.DefaultTryCastAs(LogicalType::UBIGINT);
	if (!cast_arg) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Unable to parse bytes from \"", arg.ToString(), "\" for copy option \"",
		                        absl::AsciiStrToUpper(name.GetIdentifierName()), "\" "));
	}
	return cast_arg->GetValue<idx_t>();
}

struct CopyToParsedOptions {
	std::optional<bool> use_tmp_file;
	std::optional<CopyOverwriteMode> overwrite_mode;
	std::optional<FilenamePattern> filename_pattern;
	std::optional<bool> per_thread_output;
	optional_idx batch_size;
	optional_idx batch_size_bytes;
	optional_idx file_size_bytes;
	optional_idx batches_per_file;
	std::vector<idx_t> partition_cols;
	std::vector<BoundOrderByNode> order_columns;
	std::optional<bool> write_partition_columns;
	std::optional<bool> write_empty_file;
	std::optional<bool> hive_file_pattern;
	std::optional<PreserveOrderType> preserve_order;
	std::optional<CopyFunctionReturnType> return_type;
	std::unique_ptr<ParsedExpression> partition_path;

	bool UserSetUseTmpFile() const {
		return use_tmp_file.has_value();
	}

	bool PerThreadOutput() const {
		return per_thread_output.value_or(false);
	}

	bool WritePartitionColumns() const {
		return write_partition_columns.value_or(false);
	}

	bool WriteEmptyFile() const {
		return write_empty_file.value_or(true);
	}

	bool HiveFilePattern() const {
		return hive_file_pattern.value_or(true);
	}

	PreserveOrderType PreserveOrder() const {
		return preserve_order.value_or(PreserveOrderType::AUTOMATIC);
	}

	CopyOverwriteMode OverwriteMode() const {
		return overwrite_mode.value_or(CopyOverwriteMode::COPY_ERROR_ON_CONFLICT);
	}

	FilenamePattern GetFilenamePattern() const {
		return filename_pattern.value_or(FilenamePattern());
	}

	CopyFunctionReturnType ReturnType() const {
		return return_type.value_or(CopyFunctionReturnType::CHANGED_ROWS);
	}

	void SetFilenamePattern(const std::string &pattern) {
		FilenamePattern result;
		result.SetFilenamePattern(pattern);
		filename_pattern = std::move(result);
	}

	void SetReturnType(CopyFunctionReturnType return_type_p) {
		if (return_type.has_value() && *return_type != return_type_p) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Can only set one of RETURN_FILES or RETURN_STATS for COPY"));
		}
		return_type = return_type_p;
	}

	bool Rotate() const {
		return file_size_bytes.IsValid() || batches_per_file.IsValid();
	}

	bool Partitioned() const {
		return !partition_cols.empty();
	}

	bool PartitionedOrOrdered() const {
		return Partitioned() || !order_columns.empty();
	}
};

struct CopyToResolvedOptions {
	bool use_tmp_file = true;
	CopyOverwriteMode overwrite_mode = CopyOverwriteMode::COPY_ERROR_ON_CONFLICT;
	FilenamePattern filename_pattern;
	bool per_thread_output = false;
	optional_idx batch_size;
	optional_idx batch_size_bytes;
	optional_idx file_size_bytes;
	optional_idx batches_per_file;
	std::vector<idx_t> partition_cols;
	std::vector<BoundOrderByNode> order_columns;
	bool write_partition_columns = false;
	bool write_empty_file = true;
	bool hive_file_pattern = true;
	PreserveOrderType preserve_order = PreserveOrderType::AUTOMATIC;
	CopyFunctionReturnType return_type = CopyFunctionReturnType::CHANGED_ROWS;
	//! Unbound, as it is bound against the partition columns
	std::unique_ptr<ParsedExpression> partition_path;

	bool Rotate() const {
		return file_size_bytes.IsValid() || batches_per_file.IsValid();
	}

	bool Partitioned() const {
		return !partition_cols.empty();
	}

	bool PartitionedOrOrdered() const {
		return Partitioned() || !order_columns.empty();
	}
};

static bool ResolveUseTmpFile(ClientContext &context, const std::string &file_path, const CopyToParsedOptions &options) {
	if (FileSystem::IsRemoteFile(file_path)) {
		return false;
	}
	if (options.use_tmp_file.has_value()) {
		return *options.use_tmp_file;
	}

	auto &fs = FileSystem::GetFileSystem(context);
	const bool is_file_and_exists = fs.FileExists(file_path);
	const bool is_stdout = file_path == "/dev/stdout";

	// Disable temp file if multiple files could be involved.
	if (options.Rotate() || options.PerThreadOutput() || options.PartitionedOrOrdered()) {
		return false;
	}
	// Disable temp file if emit to stdout.
	if (is_stdout) {
		return false;
	}

	return is_file_and_exists;
}

static CopyToResolvedOptions ResolveCopyToOptions(ClientContext &context, const std::string &file_path,
                                                  CopyToParsedOptions options) {
	CopyToResolvedOptions result;
	result.use_tmp_file = ResolveUseTmpFile(context, file_path, options);
	result.overwrite_mode = options.OverwriteMode();
	result.filename_pattern = options.GetFilenamePattern();
	result.per_thread_output = options.PerThreadOutput();
	result.batch_size = options.batch_size;
	result.batch_size_bytes = options.batch_size_bytes;
	result.file_size_bytes = options.file_size_bytes;
	result.batches_per_file = options.batches_per_file;
	result.partition_cols = std::move(options.partition_cols);
	result.order_columns = std::move(options.order_columns);
	result.write_partition_columns = options.WritePartitionColumns();
	result.write_empty_file = options.WriteEmptyFile();
	result.hive_file_pattern = options.HiveFilePattern();
	result.preserve_order = options.PreserveOrder();
	result.return_type = options.ReturnType();
	result.partition_path = std::move(options.partition_path);
	return result;
}

static void ValidateCopyToOptionCombinations(const CopyToParsedOptions &options, const CopyFunction &function,
                                             const std::string &format) {
	if (options.OverwriteMode() == CopyOverwriteMode::COPY_APPEND && !options.GetFilenamePattern().HasUUID()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("APPEND mode requires a {uuid} label in filename_pattern"));
	}
	if (options.UserSetUseTmpFile() && options.PerThreadOutput()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Can't combine USE_TMP_FILE and PER_THREAD_OUTPUT for COPY"));
	}
	if (options.UserSetUseTmpFile() && options.Rotate()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Can't combine USE_TMP_FILE and FILE_SIZE_BYTES/BATCHES_PER_FILE for COPY"));
	}
	if (options.UserSetUseTmpFile() && options.Partitioned()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Can't combine USE_TMP_FILE and PARTITIONED BY for COPY"));
	}
	if (options.UserSetUseTmpFile() && !options.order_columns.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Can't combine USE_TMP_FILE and ORDER BY for COPY"));
	}
	if (options.PerThreadOutput() && options.Partitioned()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Can't combine PER_THREAD_OUTPUT and PARTITIONED BY for COPY"));
	}
	if (options.PerThreadOutput() && !options.order_columns.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Can't combine PER_THREAD_OUTPUT and ORDER BY for COPY"));
	}
	if (options.Rotate() && (!function.prepare_batch || !function.flush_batch)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Can't use file rotation (e.g., ROW_GROUPS_PER_FILE) with FORMAT ",
		                        SQLQuotedIdentifier::ToString(function.name)));
	}
	if (!options.WriteEmptyFile()) {
		if (options.PerThreadOutput()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Can't combine WRITE_EMPTY_FILE false with PER_THREAD_OUTPUT"));
		}
		if (options.Partitioned()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Can't combine WRITE_EMPTY_FILE false with PARTITIONED BY"));
		}
		if (!options.order_columns.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Can't combine WRITE_EMPTY_FILE false with ORDER BY"));
		}
	}
	if (options.partition_path) {
		if (!options.Partitioned()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("PARTITION_PATH requires PARTITION_BY"));
		}
		if (options.hive_file_pattern.has_value()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Can't combine HIVE_FILE_PATTERN and PARTITION_PATH for COPY"));
		}
	}
	if (options.ReturnType() == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS &&
	    !function.copy_to_get_written_statistics) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("RETURN_STATS is not supported for the \"", format, "\" copy format"));
	}
}

static void ValidateCopyToOutputColumns(const CopyToResolvedOptions &options, idx_t column_count) {
	if (!options.write_partition_columns && options.partition_cols.size() == column_count) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("No column to write as all columns are specified as partition columns. "
		                        "WRITE_PARTITION_COLUMNS option can be used to write partition columns."));
	}
}

//! Binds the PARTITION_PATH expression, which may only reference partition columns. Partition column i (in PARTITION_BY
//! order) is bound as reference i.
class PartitionPathBinder : public ExpressionBinder {
public:
	PartitionPathBinder(Binder &binder, ClientContext &context, const std::vector<Identifier> &names,
	                    const std::vector<LogicalType> &types, const std::vector<idx_t> &partition_columns)
	    : ExpressionBinder(binder, context), names(names), types(types), partition_columns(partition_columns) {
		target_type = LogicalType::VARCHAR;
	}

protected:
	BindResult BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) override {
		auto &expr = *expr_ptr;
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::WINDOW:
			return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_WINDOWING_ERROR),
			                             ERR_MSG("window functions are not allowed in PARTITION_PATH"),
			                             CURSOR_POS(expr.GetQueryLocation())));
		case ExpressionClass::SUBQUERY:
			return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                             ERR_MSG("cannot use subquery in PARTITION_PATH"),
			                             CURSOR_POS(expr.GetQueryLocation())));
		case ExpressionClass::COLUMN_REF:
			if (IsArgumentReference(expr.Cast<ColumnRefExpression>())) {
				return ExpressionBinder::BindExpression(expr_ptr, depth, root_expression);
			}
			return BindColumnReference(expr.Cast<ColumnRefExpression>());
		default:
			return ExpressionBinder::BindExpression(expr_ptr, depth, root_expression);
		}
	}

	BindResult BindLambdaFunction(FunctionExpression &expr, ScalarFunctionCatalogEntry &function,
	                              idx_t depth) override {
		return BindResult(ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                             ERR_MSG("lambda functions are not allowed in PARTITION_PATH"),
		                             CURSOR_POS(expr.GetQueryLocation())));
	}

	std::string UnsupportedAggregateMessage() override {
		return "aggregate functions are not allowed in PARTITION_PATH";
	}

private:
	BindResult BindColumnReference(ColumnRefExpression &col_ref) {
		if (col_ref.ColumnNames().size() == 1) {
			auto &column_name = col_ref.GetColumnName();
			for (idx_t i = 0; i < partition_columns.size(); i++) {
				auto column_idx = partition_columns[i];
				if (names[column_idx] == column_name) {
					return BindChunkColumn(column_name, types[column_idx], i);
				}
			}
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
		                ERR_MSG("Column \"", col_ref.ToString(), "\" referenced in PARTITION_PATH is not a PARTITION_BY column"),
		                CURSOR_POS(col_ref.GetQueryLocation()));
	}

private:
	const std::vector<Identifier> &names;
	const std::vector<LogicalType> &types;
	const std::vector<idx_t> &partition_columns;
};

BoundStatement Binder::BindCopyTo(CopyStatement &stmt, const CopyFunction &function, CopyToType copy_to_type) {
	if (function.plan) {
		// plan rewrite COPY TO
		auto result = function.plan(*this, stmt);
		// a rewrite that re-binds the COPY consumes PARTITION_PATH
		if (stmt.info && stmt.info->parsed_options.find("partition_path") != stmt.info->parsed_options.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("PARTITION_PATH is not supported for FORMAT \"", stmt.info->format, "\""));
		}
		return result;
	}

	auto &copy_info = *stmt.info;
	// bind the select statement
	// preserve SQLNULL types from table functions (e.g. JSON reader null columns)
	// so file writers that support it can emit the correct null type (e.g. parquet UNKNOWN/NullType)
	auto node_copy = copy_info.select_statement->Copy();
	auto select_node = Bind(*node_copy);

	if (!function.copy_to_bind) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("COPY TO is not supported for FORMAT \"", stmt.info->format, "\""));
	}

	CopyToParsedOptions parsed_options;
	auto partition_path_entry = stmt.info->parsed_options.find("partition_path");
	if (partition_path_entry != stmt.info->parsed_options.end()) {
		parsed_options.partition_path = std::move(partition_path_entry->second);
		stmt.info->parsed_options.erase(partition_path_entry);
	}
	CopyFunctionBindInput bind_input(*stmt.info, function.function_info);

	bind_input.file_extension = function.extension;

	auto original_options = stmt.info->options;
	stmt.info->options.clear();
	for (auto &[option_name, option_values] : original_options) {
		if (option_name == "use_tmp_file") {
			parsed_options.use_tmp_file = GetBooleanArg(context, option_name, option_values);
		} else if (option_name == "overwrite_or_ignore" || option_name == "overwrite" || option_name == "append") {
			if (parsed_options.overwrite_mode.has_value()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("Can only set one of OVERWRITE_OR_IGNORE, OVERWRITE or APPEND"));
			}

			auto boolean = GetBooleanArg(context, option_name, option_values);
			if (boolean) {
				if (option_name == "overwrite_or_ignore") {
					parsed_options.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
				} else if (option_name == "overwrite") {
					parsed_options.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE;
				} else if (option_name == "append") {
					if (!parsed_options.filename_pattern.has_value()) {
						parsed_options.SetFilenamePattern("{uuid}");
					}
					parsed_options.overwrite_mode = CopyOverwriteMode::COPY_APPEND;
				}
			} else {
				parsed_options.overwrite_mode = CopyOverwriteMode::COPY_ERROR_ON_CONFLICT;
			}
		} else if (option_name == "filename_pattern") {
			if (option_values.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("FILENAME_PATTERN cannot be empty"));
			}
			parsed_options.SetFilenamePattern(
			    option_values[0].CastAs(context, LogicalType::VARCHAR).GetValue<std::string>());
		} else if (option_name == "file_extension") {
			if (option_values.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("FILE_EXTENSION cannot be empty"));
			}
			bind_input.file_extension = option_values[0].CastAs(context, LogicalType::VARCHAR).GetValue<std::string>();
		} else if (option_name == "per_thread_output") {
			parsed_options.per_thread_output = GetBooleanArg(context, option_name, option_values);
		} else if (option_name == "batch_size" || option_name == "row_group_size") {
			if (option_values.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("BATCH_SIZE/ROW_GROUP_SIZE cannot be empty"));
			}
			parsed_options.batch_size = option_values[0].GetValue<uint64_t>();
		} else if (option_name == "batch_size_bytes" || option_name == "row_group_size_bytes") {
			if (option_values.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("BATCH_SIZE_BYTES/ROW_GROUP_SIZE_BYTES cannot be empty"));
			}
			parsed_options.batch_size_bytes = ParseBytesArg(option_name, option_values[0]);
		} else if (option_name == "file_size_bytes") {
			if (option_values.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("FILE_SIZE_BYTES cannot be empty"));
			}
			if (!function.file_size_bytes) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG("FILE_SIZE_BYTES not implemented for ", SQLQuotedIdentifier::ToString(function.name)));
			}
			parsed_options.file_size_bytes = ParseBytesArg(option_name, option_values[0]);
		} else if (option_name == "batches_per_file" || option_name == "row_groups_per_file") {
			if (option_values.empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("BATCHES_PER_FILE/ROW_GROUPS_PER_FILE cannot be empty"));
			}
			parsed_options.batches_per_file = option_values[0].GetValue<uint64_t>();
			if (parsed_options.batches_per_file.GetIndex() == 0) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("BATCHES_PER_FILE/ROW_GROUPS_PER_FILE must be greater than 0"));
			}
		} else if (option_name == "partition_by") {
			auto converted = ConvertVectorToValue(std::move(option_values));
			parsed_options.partition_cols = ParseColumnsOrdered(converted, select_node.names, option_name);
		} else if (option_name == "order_by") {
			parsed_options.order_columns = ParseOrderByColumns(*this, option_values, select_node, option_name);
		} else if (option_name == "return_files") {
			if (GetBooleanArg(context, option_name, option_values)) {
				parsed_options.SetReturnType(CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST);
			}
		} else if (option_name == "preserve_order") {
			if (GetBooleanArg(context, option_name, option_values)) {
				parsed_options.preserve_order = PreserveOrderType::PRESERVE_ORDER;
			} else {
				parsed_options.preserve_order = PreserveOrderType::DONT_PRESERVE_ORDER;
			}
		} else if (option_name == "return_stats") {
			if (GetBooleanArg(context, option_name, option_values)) {
				parsed_options.SetReturnType(CopyFunctionReturnType::WRITTEN_FILE_STATISTICS);
			}
		} else if (option_name == "write_partition_columns") {
			parsed_options.write_partition_columns = GetBooleanArg(context, option_name, option_values);
		} else if (option_name == "write_empty_file") {
			parsed_options.write_empty_file = GetBooleanArg(context, option_name, option_values);
		} else if (option_name == "hive_file_pattern") {
			parsed_options.hive_file_pattern = GetBooleanArg(context, option_name, option_values);
		} else {
			stmt.info->options[option_name] = option_values;
		}
	}

	ValidateCopyToOptionCombinations(parsed_options, function, stmt.info->format);
	auto resolved_options = ResolveCopyToOptions(context, stmt.info->file_path, std::move(parsed_options));

	auto written_type = DBConfig::GetConfig(context).copy_to_written_type;
	if (function.writes_typed_columns && written_type) {
		auto select_list = CopySelectColumns(select_node);
		bool changed = false;
		for (idx_t i = 0; i < select_list.size(); i++) {
			auto &type = select_node.types[i];
			auto target = written_type(type);
			if (target != type) {
				select_list[i] = BoundCastExpression::AddCastToType(context, std::move(select_list[i]), target, false);
				select_list[i]->SetAlias(select_node.names[i]);
				changed = true;
			}
		}
		if (changed) {
			auto names = std::move(select_node.names);
			ProjectCopySelect(*this, select_node, std::move(select_list));
			select_node.names = std::move(names);
		}
	}

	if (function.copy_to_select) {
		CopyToSelectInput input = {context, stmt.info->options, CopySelectColumns(select_node), copy_to_type};
		auto new_select_list = function.copy_to_select(input);
		if (!new_select_list.empty()) {
			ProjectCopySelect(*this, select_node, std::move(new_select_list));
		}
	}

	auto unique_column_names = select_node.names;
	QueryResult::DeduplicateColumns(unique_column_names);
	auto file_path = stmt.info->file_path;

	ValidateCopyToOutputColumns(resolved_options, select_node.names.size());

	auto names_to_write = LogicalCopyToFile::GetNamesWithoutPartitions(
	    unique_column_names, resolved_options.partition_cols, resolved_options.write_partition_columns);
	auto types_to_write = LogicalCopyToFile::GetTypesWithoutPartitions(
	    select_node.types, resolved_options.partition_cols, resolved_options.write_partition_columns);
	bind_input.query_names = LogicalCopyToFile::GetNamesWithoutPartitions(
	    select_node.names, resolved_options.partition_cols, resolved_options.write_partition_columns);
	auto function_data = function.copy_to_bind(context, bind_input, names_to_write, types_to_write);

	std::unique_ptr<Expression> partition_path_expression;
	if (resolved_options.partition_path) {
		PartitionPathBinder partition_path_binder(*this, context, select_node.names, select_node.types,
		                                          resolved_options.partition_cols);
		partition_path_expression = partition_path_binder.Bind(resolved_options.partition_path);
		if (partition_path_expression->HasParameter()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
		}
	}

	// now create the copy information
	auto copy =
	    std::make_unique<LogicalCopyToFile>(function, std::move(function_data), std::move(stmt.info), GenerateTableIndex());
	copy->file_path = file_path;
	copy->use_tmp_file = resolved_options.use_tmp_file;
	copy->overwrite_mode = resolved_options.overwrite_mode;
	copy->filename_pattern = resolved_options.filename_pattern;
	copy->file_extension = bind_input.file_extension;
	copy->per_thread_output = resolved_options.per_thread_output;
	copy->batch_size = resolved_options.batch_size;
	copy->batch_size_bytes = resolved_options.batch_size_bytes;
	copy->batches_per_file = resolved_options.batches_per_file;
	copy->file_size_bytes = resolved_options.file_size_bytes;
	copy->rotate = resolved_options.Rotate();
	copy->partition_output = resolved_options.PartitionedOrOrdered();
	copy->write_partition_columns = resolved_options.write_partition_columns;
	copy->partition_columns = std::move(resolved_options.partition_cols);
	copy->write_empty_file = resolved_options.write_empty_file;
	copy->return_type = resolved_options.return_type;
	copy->preserve_order = resolved_options.preserve_order;
	copy->hive_file_pattern = resolved_options.hive_file_pattern;
	copy->order_columns = std::move(resolved_options.order_columns);
	copy->partition_path_expression = std::move(partition_path_expression);

	copy->names = unique_column_names;
	copy->query_names = select_node.names;
	copy->expected_types = select_node.types;

	copy->AddChild(std::move(select_node.plan));

	auto &properties = GetStatementProperties();
	switch (copy->return_type) {
	case CopyFunctionReturnType::CHANGED_ROWS:
		properties.return_type = StatementReturnType::CHANGED_ROWS;
		break;
	case CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST:
	case CopyFunctionReturnType::WRITTEN_FILE_STATISTICS:
		properties.return_type = StatementReturnType::QUERY_RESULT;
		break;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unknown CopyFunctionReturnType"));
	}

	// This must be set
	if (!copy->batch_size.IsValid() && copy->function.desired_batch_size) {
		copy->batch_size = copy->function.desired_batch_size(context, *copy->bind_data);
	}

	BoundStatement result;
	result.names = GetCopyFunctionReturnNames(copy->return_type);
	result.types = GetCopyFunctionReturnLogicalTypes(copy->return_type);
	result.plan = std::move(copy);

	return result;
}

static optional_ptr<std::unique_ptr<LogicalOperator>> FindCopySource(std::unique_ptr<LogicalOperator> &op,
                                                                ColumnDataCollection &copy_source) {
	StackDepth::Check();
	if (op->type == LogicalOperatorType::LOGICAL_CHUNK_GET &&
	    op->Cast<LogicalColumnDataGet>().collection.get() == &copy_source) {
		return op;
	}
	for (auto &child : op->children) {
		auto source = FindCopySource(child, copy_source);
		if (source) {
			return source;
		}
	}
	return nullptr;
}

BoundStatement Binder::BindCopyFrom(CopyStatement &stmt, const CopyFunction &function) {
	BoundStatement result;
	result.types = {LogicalType::BIGINT};
	result.names = {"Count"};

	if (stmt.info->Table().empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("COPY FROM requires a table name to be specified"));
	}
	if (!function.copy_from_bind) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("COPY FROM is not supported for FORMAT \"", stmt.info->format, "\""));
	}

	// lookup the table to copy into
	stmt.info->SetQualifiedName(BindTableName(stmt.info->GetQualifiedName()));
	auto &table = entry_retriever.GetEntry<TableCatalogEntry>(AclMode::NoRights, stmt.info->GetQualifiedName());
	IndexVector<idx_t, PhysicalIndex> column_index_map;
	std::vector<LogicalIndex> named_column_map;
	std::vector<LogicalType> expected_types;
	std::vector<Identifier> expected_names;
	BindInsertColumnList(table, stmt.info->select_list, false, named_column_map, expected_types, column_index_map);
	expected_names.reserve(named_column_map.size());
	for (auto &column_index : named_column_map) {
		auto &column = table.GetColumn(column_index);
		if (column.Generated()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
			                ERR_MSG("column \"", column.Name().GetIdentifierName(), "\" is a generated column"),
			                ERR_DETAIL("Generated columns cannot be used in COPY."));
		}
		expected_names.push_back(column.Name());
	}

	// COPY FROM a file
	// generate an insert statement for the to-be-inserted table
	InsertStatement insert;
	auto &insert_node = *insert.node;
	insert_node.qualified_name = stmt.info->GetQualifiedName();
	insert_node.columns = expected_names;
	ColumnDataCollection empty_collection(Allocator::DefaultAllocator(), expected_types);
	auto empty_select = std::make_unique<SelectStatement>();
	auto empty_select_node = std::make_unique<SelectNode>();
	empty_select_node->select_list.push_back(std::make_unique<StarExpression>());
	auto empty_table = std::make_unique<ColumnDataRef>(empty_collection, expected_names);
	empty_table->alias = "__copy_from";
	empty_select_node->from_table = std::move(empty_table);
	empty_select->node = std::move(empty_select_node);
	insert_node.select_statement = std::move(empty_select);

	// bind the insert statement to the base table
	auto insert_statement = Bind(insert);
	auto copy_source = FindCopySource(insert_statement.plan, empty_collection);
	if (!copy_source) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Failed to find the source operator for COPY FROM"));
	}
	D_ASSERT((*copy_source)->Cast<LogicalColumnDataGet>().chunk_types == expected_types);
	auto source_bindings = (*copy_source)->GetColumnBindings();
	D_ASSERT(!source_bindings.empty());

	auto copy_from_function = function.copy_from_function;
	CopyFromFunctionBindInput input(*stmt.info, copy_from_function, table);
	auto function_data = function.copy_from_bind(context, input, expected_names, expected_types);
	auto get = std::make_unique<LogicalGet>(source_bindings[0].table_index, BoundTableFunction(copy_from_function),
	                                 std::move(function_data), expected_types, expected_names);
	for (idx_t i = 0; i < expected_types.size(); i++) {
		get->AddColumnId(i);
	}
	std::unique_ptr<LogicalOperator> source = std::move(get);

	// COPY FROM ... WHERE: inject a filter between the file scan and insert.
	if (stmt.info->where_clause) {
		bind_context.AddGenericBinding(source_bindings[0].table_index, table.name, expected_names, expected_types);
		WhereBinder where_binder(*this, context);
		auto condition = where_binder.Bind(stmt.info->where_clause);
		PlanSubqueries(condition, source);
		auto filter = std::make_unique<LogicalFilter>(std::move(condition));
		filter->AddChild(std::move(source));
		source = std::move(filter);
	}
	*copy_source = std::move(source);
	result.plan = std::move(insert_statement.plan);
	return result;
}

std::vector<Value> BindCopyOption(ClientContext &context, TableFunctionBinder &option_binder, const Identifier &name,
                             std::unique_ptr<ParsedExpression> &expr) {
	std::vector<Value> result;
	if (!expr) {
		return result;
	}
	if (expr->GetExpressionType() == ExpressionType::STAR) {
		auto &star = expr->Cast<StarExpression>();
		// for compatibility with previous copy implementation - turn a raw * into a * string literal
		if (star.RelationName().empty() && star.ExcludeList().empty() && star.ReplaceList().empty() &&
		    star.RenameList().empty() && !star.Expression() && !star.IsColumns()) {
			result.push_back("*");
			return result;
		}
	}
	const bool is_partition_by = name == "partition_by";

	if (is_partition_by) {
		//! When binding the 'partition_by' option, we don't want to resolve a column reference to a SQLValueFunction
		//! (like 'user')
		option_binder.DisableSQLValueFunctions();
	}
	auto bound_expr = option_binder.Bind(expr);
	if (bound_expr->HasParameter()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDETERMINATE_DATATYPE), ERR_MSG("Parameter types could not be resolved"));
	}
	if (is_partition_by) {
		option_binder.EnableSQLValueFunctions();
	}

	auto val = ExpressionExecutor::EvaluateScalar(context, *bound_expr, true);
	if (val.IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("NULL is not supported as a valid option for COPY option \"", name.GetIdentifierName(),
		                        "\""));
	}
	if (val.type().id() == LogicalTypeId::TUPLE) {
		// unpack unnamed structs (tuples) into a list of options
		return StructValue::GetChildren(val);
	}
	result.push_back(std::move(val));
	return result;
}

namespace {
// Derive the COPY format from a file extension (after stripping a .gz/.zst suffix).
std::string ExtractFormat(const std::string &file_path) {
	auto format = absl::AsciiStrToLower(file_path);
	if (absl::EndsWith(format, CompressionExtensionFromType(FileCompressionType::GZIP))) {
		format = format.substr(0, format.size() - 3);
	} else if (absl::EndsWith(format, CompressionExtensionFromType(FileCompressionType::ZSTD))) {
		format = format.substr(0, format.size() - 4);
	}
	size_t dot_pos = format.rfind('.');
	if (dot_pos == std::string::npos || dot_pos == format.length() - 1) {
		return "";
	}
	return format.substr(dot_pos + 1);
}

constexpr const char *DATA_FILE_FORMATS[] = {"arrow",    "arrows", "avro",    "fgb",   "geojson",
                                             "geojsonl", "gpkg",   "json",    "jsonl", "markdown",
                                             "md",       "ndjson", "parquet", "shp",   "xlsx"};

bool IsDataFileFormat(const std::string &format) {
	for (auto name : DATA_FILE_FORMATS) {
		if (format == name) {
			return true;
		}
	}
	return false;
}
} // namespace

void Binder::BindCopyOptions(CopyInfo &info) {
	TableFunctionBinder option_binder(*this, context, "Copy", "Copy options", true);
	bool resolved_path_expression = info.file_path_expression != nullptr;
	if (info.file_path_expression) {
		auto inputs = BindCopyOption(context, option_binder, "filename", info.file_path_expression);
		if (inputs.size() != 1 || inputs[0].type().id() != LogicalTypeId::VARCHAR) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
			                ERR_MSG("Unsupported parameter type for filename: expected e.g. TARGET 'file.parquet'"));
		}
		if (!info.file_path.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Both a file path and a file path expression were provided for COPY - only one of "
			                        "the two can be provided"));
		}
		info.file_path = inputs[0].ToString();
		info.file_path_expression.reset();
	}
	std::unique_ptr<ParsedExpression> partition_path;
	for (auto &[option_name, option_expr] : info.parsed_options) {
		if (option_name == "partition_path") {
			// bound later against the partition columns
			if (!option_expr) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("PARTITION_PATH expects an expression"));
			}
			partition_path = std::move(option_expr);
			continue;
		}
		auto inputs = BindCopyOption(context, option_binder, option_name, option_expr);
		if (option_name == "format") {
			// format specifier: interpret this option
			if (inputs.size() != 1 || inputs[0].type().id() != LogicalTypeId::VARCHAR) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("Unsupported parameter type for FORMAT: expected e.g. FORMAT 'csv', 'parquet'"));
			}
			info.format = absl::AsciiStrToLower(inputs[0].ToString());
			info.is_format_auto_detected = false;
			continue;
		}
		info.options[option_name] = std::move(inputs);
	}
	NormalizeCopyErrorOptions(info.options);
	// An expression source (e.g. getvariable()) only resolves to a path here, so the
	// parse-time format guess can be wrong (it defaults to "text" for an unknown path).
	// Re-derive from the resolved extension when the user didn't specify a format. Limit
	// this to a just-resolved path expression: a concrete path is already resolved at
	// parse, and a format plan re-binding its rewritten statement (e.g. JSON COPY routed
	// through the CSV writer) relies on the format it set surviving this pass.
	if (resolved_path_expression && info.is_format_auto_detected) {
		auto derived = ExtractFormat(info.file_path);
		if (!derived.empty()) {
			info.format = derived;
		}
	}
	// Whether an unqualified CSV write gets a header line. Decided here because this is the first point
	// where the format is known for every target shape -- a path that only resolves during binding (a
	// parameter or getvariable()) included -- so all of them agree.
	if (!info.is_from && info.format == "csv" && !info.options.contains("header") &&
	    !Settings::Get<CopyCsvHeaderDefaultSetting>(context)) {
		info.options["header"] = {Value::BOOLEAN(false)};
	}
	info.parsed_options.clear();
	if (partition_path) {
		info.parsed_options["partition_path"] = std::move(partition_path);
	}
}

BoundStatement Binder::Bind(CopyStatement &stmt, CopyToType copy_to_type) {
	// bind the copy options
	BindCopyOptions(*stmt.info);
	const ClientContext::AccessScope access_scope {.role = &ActsAs(), .properties = &GetStatementProperties()};
	ClientContext::AccessScopeGuard access_guard(context, access_scope);
	context.CheckFileAccess(stmt.info->file_path,
	                        stmt.info->is_from ? RoleCapability::ReadServerFiles : RoleCapability::WriteServerFiles);
	if (stmt.info->is_from && stmt.info->parsed_options.find("partition_path") != stmt.info->parsed_options.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Option partition_path is not supported for reading - only for writing"));
	}

	if (!stmt.info->is_from && !stmt.info->select_statement) {
		// copy table into file without a query
		// generate SELECT * FROM table;
		auto ref = std::make_unique<BaseTableRef>();
		ref->SetQualifiedName(stmt.info->GetQualifiedName());

		auto statement = std::make_unique<SelectNode>();
		statement->from_table = std::move(ref);
		if (!stmt.info->select_list.empty()) {
			for (auto &name : stmt.info->select_list) {
				statement->select_list.push_back(std::make_unique<ColumnRefExpression>(name));
			}
		} else {
			statement->select_list.push_back(std::make_unique<StarExpression>());
		}
		stmt.info->select_statement = std::move(statement);
	}

	// Let's first bind our format
	// lookup the format in the catalog
	auto on_entry_do = stmt.info->is_format_auto_detected && !IsDataFileFormat(stmt.info->format)
	                       ? OnEntryNotFound::RETURN_NULL
	                       : OnEntryNotFound::THROW_EXCEPTION;
	CatalogEntryRetriever entry_retriever {context};
	auto &catalog = Catalog::GetSystemCatalog(context);
	auto entry = catalog
	                 .LookupEntry(entry_retriever,
	                              EntryLookupInfo(CatalogType::COPY_FUNCTION_ENTRY,
	                                              QualifiedName(catalog.GetName(), *catalog.GetDefaultSchema(),
	                                                            Identifier(stmt.info->format))),
	                              on_entry_do)
	                 .entry;

	if (!entry) {
		auto lookup_format = [&](const char *name, OnEntryNotFound if_not_found) {
			return catalog
			    .LookupEntry(
			        entry_retriever,
			        EntryLookupInfo(CatalogType::COPY_FUNCTION_ENTRY,
			                        QualifiedName(catalog.GetName(), *catalog.GetDefaultSchema(), Identifier(name))),
			        if_not_found)
			    .entry;
		};
		entry = lookup_format("text", OnEntryNotFound::RETURN_NULL);
		if (!entry) {
			entry = lookup_format("csv", OnEntryNotFound::THROW_EXCEPTION);
		}
	}
	auto &copy_function = entry->Cast<CopyFunctionCatalogEntry>();
	auto &function = copy_function.function;

	if (function.copy_options) {
		auto copy_options = GetFullCopyOptionsList(function, CopyOptionMode::READ_WRITE);
		CheckCopyOptions(copy_options, *stmt.info);
	}

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::CHANGED_ROWS;
	if (stmt.info->is_from) {
		return BindCopyFrom(stmt, function);
	} else {
		return BindCopyTo(stmt, function, copy_to_type);
	}
}

} // namespace duckdb
