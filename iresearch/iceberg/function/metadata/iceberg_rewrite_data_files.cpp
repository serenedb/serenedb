#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/copy_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/maintenance/rewrite_data_files_operator.hpp"
#include "iresearch/iceberg/maintenance/rewrite_data_files_planner.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

namespace {

constexpr int64_t MIN_TARGET_FILE_SIZE_BYTES = 100;

static QualifiedName ParseRewriteTableName(const std::string &identifier) {
	auto parts = QualifiedName::ParseComponents(identifier);
	if (parts.size() != 3) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
		                ERR_MSG("iceberg_rewrite_data_files: table identifier must be 'catalog.schema.table', got '",
		                        identifier, "'"));
	}
	for (auto &part : parts) {
		if (part.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME),
			                ERR_MSG("iceberg_rewrite_data_files: table identifier '", identifier,
			                        "' has an empty component"));
		}
	}
	return QualifiedName {parts[0], parts[1], parts[2]};
}

static int64_t ParseByteSizeNamedParameter(const Value &value, const char *parameter_name) {
	idx_t parsed_value;
	if (value.type().id() == LogicalTypeId::VARCHAR) {
		auto error = StringUtil::TryParseFormattedBytes(StringValue::Get(value), parsed_value);
		if (!error.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("iceberg_rewrite_data_files: invalid '", parameter_name, "': ", error));
		}
	} else {
		auto numeric_value = value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
		if (numeric_value < MIN_TARGET_FILE_SIZE_BYTES) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("iceberg_rewrite_data_files: '", parameter_name, "' must be >= ",
			                        MIN_TARGET_FILE_SIZE_BYTES, " bytes, got ", numeric_value));
		}
		return numeric_value;
	}
	if (parsed_value < static_cast<idx_t>(MIN_TARGET_FILE_SIZE_BYTES)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("iceberg_rewrite_data_files: '", parameter_name, "' must be >= ",
		                        MIN_TARGET_FILE_SIZE_BYTES, " bytes, got ", parsed_value));
	}
	if (parsed_value > static_cast<idx_t>(NumericLimits<int64_t>::Maximum())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("iceberg_rewrite_data_files: '", parameter_name, "' is too large"));
	}
	return static_cast<int64_t>(parsed_value);
}

static RewriteDataFilesPlanInput ParseRewritePlanInput(TableFunctionBindInput &input) {
	RewriteDataFilesPlanInput result;
	result.table_name = ParseRewriteTableName(StringValue::Get(input.inputs[0]));

	for (auto &kv : input.named_parameters) {
		auto opt = absl::AsciiStrToLower(kv.first.GetIdentifierName());
		auto &val = kv.second;
		if (opt == "target_file_size_bytes") {
			result.target_file_size_bytes = ParseByteSizeNamedParameter(val, "target_file_size_bytes");
		} else if (opt == "min_file_size_bytes") {
			result.min_file_size_bytes = ParseByteSizeNamedParameter(val, "min_file_size_bytes");
		} else if (opt == "max_file_size_bytes") {
			result.max_file_size_bytes = ParseByteSizeNamedParameter(val, "max_file_size_bytes");
		} else if (opt == "min_input_files") {
			auto value = val.GetValue<int64_t>();
			if (value < 1) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("iceberg_rewrite_data_files: 'min_input_files' must be >= 1, got ", value));
			}
			result.min_input_files = value;
		} else if (opt == "max_files_to_rewrite") {
			if (val.IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				                ERR_MSG("iceberg_rewrite_data_files: 'max_files_to_rewrite' cannot be NULL"));
			}
			auto value = val.GetValue<int64_t>();
			if (value < 1) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("iceberg_rewrite_data_files: 'max_files_to_rewrite' must be >= 1, got ", value));
			}
			result.max_files_to_rewrite = value;
		} else if (opt == "rewrite_all") {
			result.rewrite_all = BooleanValue::Get(val);
		}
	}
	if (result.min_file_size_bytes && result.max_file_size_bytes &&
	    result.min_file_size_bytes.value() > result.max_file_size_bytes.value()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("iceberg_rewrite_data_files: 'min_file_size_bytes' (", result.min_file_size_bytes.value(),
		                        ") must be <= 'max_file_size_bytes' (", result.max_file_size_bytes.value(), ")"));
	}
	return result;
}

static std::unique_ptr<QueryNode> BuildCandidateSelect(const QualifiedName &table_name,
                                                  const std::vector<RewriteCandidate> &candidates) {
	auto select = std::make_unique<SelectNode>();
	select->select_list.push_back(std::make_unique<StarExpression>());

	auto table = std::make_unique<BaseTableRef>();
	table->SetQualifiedName(table_name);
	table->alias = "rewrite_source";
	select->from_table = std::move(table);

	std::vector<std::unique_ptr<ParsedExpression>> in_children;
	in_children.push_back(std::make_unique<ColumnRefExpression>("filename"));
	for (auto &candidate : candidates) {
		in_children.push_back(ConstantExpression::FromValue(Value(candidate.file_path)));
	}
	//! Read through the attached Iceberg table so the scan layer applies MoR
	//! position/equality deletes, then scope the scan to the selected rewrite
	//! source files using the `filename` virtual column.
	select->where_clause = std::make_unique<OperatorExpression>(ExpressionType::COMPARE_IN, std::move(in_children));
	return std::move(select);
}

//! Bind a LogicalCopyToFile over the candidate scan. The logical COPY is not
//! executed as-is: CreatePlan peels it off and rebuilds a PhysicalCopyToFile via
//! IcebergInsert::PlanCopyForInsert (partitioned IcebergCopyOptions). Binding
//! COPY still matters because RemoveUnusedColumns treats LOGICAL_COPY_TO_FILE as
//! "everything referenced", preserving all table columns for the later physical
//! rewrite copy.
static std::unique_ptr<LogicalOperator> BindCandidateCopy(Binder &binder, const RewritePlan &plan) {
	auto &metadata = plan.table_info->table_metadata;
	auto &current_schema = metadata.GetLatestSchema();

	auto &fs = FileSystem::GetFileSystem(binder.context);
	CopyStatement copy_statement;
	copy_statement.info->select_statement = BuildCandidateSelect(plan.table_name, plan.selected_candidates);
	copy_statement.info->file_path = metadata.GetDataPath(fs);
	copy_statement.info->format = "parquet";
	copy_statement.info->is_from = false;
	copy_statement.info->is_format_auto_detected = false;
	copy_statement.info->options["field_ids"].push_back(current_schema.GetFieldIds());
	copy_statement.info->options["filename_pattern"].push_back(Value("{uuidv7}"));
	copy_statement.info->options["file_size_bytes"].push_back(
	    Value::UBIGINT(static_cast<uint64_t>(plan.target_file_size_bytes)));
	copy_statement.info->options["return_stats"].push_back(Value::BOOLEAN(true));
	copy_statement.info->options["per_thread_output"].push_back(Value::BOOLEAN(false));
	copy_statement.info->options["append"].push_back(Value::BOOLEAN(true));

	auto copy_binder = Binder::CreateBinder(binder.context, &binder);
	auto bound_copy = copy_binder->Bind(copy_statement);
	return std::move(bound_copy.plan);
}

static std::unique_ptr<LogicalOperator> RewriteDataFilesBindOperator(ClientContext &context, TableFunctionBindInput &input,
                                                                TableIndex bind_index,
                                                                std::vector<Identifier> &return_names) {
	if (!input.binder) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("iceberg_rewrite_data_files: bind_operator called without a binder"));
	}
	auto plan_input = ParseRewritePlanInput(input);
	input.binder->EntryRetriever().GetEntry<TableCatalogEntry>(AclMode::Own, plan_input.table_name);
	input.binder->SetAlwaysRequireRebind();
	auto plan = PlanRewrite(context, plan_input);

	auto result = std::make_unique<LogicalRewriteDataFiles>(bind_index.index, std::move(plan));
	if (!result->plan.selected_candidates.empty()) {
		result->children.push_back(BindCandidateCopy(*input.binder, result->plan));
	}

	return_names = {"rewritten_data_files", "added_data_files", "rewritten_bytes"};
	return std::move(result);
}

} // namespace

TableFunctionSet IcebergFunctions::GetIcebergRewriteDataFilesFunction() {
	TableFunctionSet function_set("iceberg_rewrite_data_files");
	TableFunction function("iceberg_rewrite_data_files",
	                       FunctionSignature().AddPositionalOnly("table_name", LogicalType::VARCHAR), nullptr);
	function.bind_operator = RewriteDataFilesBindOperator;
	function.GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("target_file_size_bytes", LogicalType::ANY)
		    .Add("min_file_size_bytes", LogicalType::ANY)
		    .Add("max_file_size_bytes", LogicalType::ANY)
		    .Add("min_input_files", LogicalType::BIGINT)
		    .Add("max_files_to_rewrite", LogicalType::BIGINT)
		    .Add("rewrite_all", LogicalType::BOOLEAN);
	});
	function_set.AddFunction(function);
	return function_set;
}

} // namespace duckdb
