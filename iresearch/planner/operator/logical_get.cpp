#include "iresearch/planner/operator/logical_get.hpp"

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/function/function_serialization.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

LogicalGet::LogicalGet() : LogicalOperator(LogicalOperatorType::LOGICAL_GET) {
}

static bool OnlyColumnReferences(const LogicalOperator &op) {
	for (auto &expr : op.expressions) {
		const auto type = expr->GetExpressionType();
		if (type != ExpressionType::BOUND_REF && type != ExpressionType::BOUND_COLUMN_REF) {
			return false;
		}
	}
	return true;
}

optional_ptr<LogicalGet> LogicalGet::TopNConsumer(LogicalOperator &input, idx_t order_count,
                                                  const BoundLimitNode &limit, const BoundLimitNode &offset) {
	if (order_count != 1) {
		return nullptr;
	}
	if (limit.Type() != LimitNodeType::CONSTANT_VALUE && limit.Type() != LimitNodeType::EXPRESSION_VALUE) {
		return nullptr;
	}
	if (offset.Type() != LimitNodeType::UNSET && offset.Type() != LimitNodeType::CONSTANT_VALUE &&
	    offset.Type() != LimitNodeType::EXPRESSION_VALUE) {
		return nullptr;
	}
	std::reference_wrapper<LogicalOperator> source = input;
	while (source.get().type == LogicalOperatorType::LOGICAL_PROJECTION && OnlyColumnReferences(source.get())) {
		source = *source.get().children[0];
	}
	if (source.get().type != LogicalOperatorType::LOGICAL_GET) {
		return nullptr;
	}
	auto &get = source.get().Cast<LogicalGet>();
	if (!get.function.consume_top_n || !get.bind_data || get.extra_info.sample_options) {
		// the Top-N of a sample is taken from the sampled rows - a scan that samples cannot produce it
		return nullptr;
	}
	return &get;
}

LogicalGet::LogicalGet(TableIndex table_index, BoundTableFunction function, std::unique_ptr<FunctionData> bind_data,
                       std::vector<LogicalType> returned_types, std::vector<Identifier> returned_names,
                       virtual_column_map_t virtual_columns_p)
    : LogicalOperator(LogicalOperatorType::LOGICAL_GET), table_index(table_index), function(std::move(function)),
      bind_data(std::move(bind_data)), returned_types(std::move(returned_types)), names(std::move(returned_names)),
      virtual_columns(std::move(virtual_columns_p)), extra_info() {
}

optional_ptr<TableCatalogEntry> LogicalGet::GetTable() const {
	if (!function.get_bind_info) {
		return nullptr;
	}
	return function.get_bind_info(bind_data.get()).table;
}

template <class MAP>
void LogicalGet::AddScanParams(MAP &result) const {
	std::string filters_info;
	bool first_item = true;
	for (auto &kv : table_filters) {
		auto filter_idx = kv.GetIndex();
		auto &filter = kv.Filter().Cast<ExpressionFilter>();
		auto &col_id_entry = column_ids[filter_idx];
		const auto col_id = col_id_entry.GetPrimaryIndex();
		if (col_id_entry.IsVirtualColumn()) {
			auto entry = virtual_columns.find(col_id);
			if (entry != virtual_columns.end()) {
				absl::StrAppend(&filters_info, first_item ? "" : "\n",
				                filter.ToString(entry->second.name.GetIdentifierName()));
				first_item = false;
			}
		} else if (col_id < names.size()) {
			auto column_name = col_id_entry.GetName(names[col_id].GetIdentifierName());
			absl::StrAppend(&filters_info, first_item ? "" : "\n", filter.ToString(column_name));
			first_item = false;
		}
	}
	result["Column Filter"] = std::move(filters_info);

	if (extra_info.sample_options) {
		result["Sample Method"] = absl::StrCat("System: ", extra_info.sample_options->sample_size.ToString(),
		                                       extra_info.sample_options->is_percentage ? "%" : " rows");
	}

	if (!extra_info.file_filters.empty()) {
		result["File Filters"] = extra_info.file_filters;
		if (extra_info.filtered_files.IsValid() && extra_info.total_files.IsValid()) {
			result["Scanning Files"] =
			    absl::StrCat(extra_info.filtered_files.GetIndex(), "/", extra_info.total_files.GetIndex());
		}
	}
}

InsertionOrderPreservingMap<std::string> LogicalGet::ParamsToString() const {
	InsertionOrderPreservingMap<std::string> result;
	AddScanParams(result);
	if (function.to_string) {
		TableFunctionToStringInput input(function, bind_data.get());
		auto to_string_result = function.to_string(input);
		for (auto &it : to_string_result) {
			result[it.first] = std::move(it.second);
		}
	}
	SetParamsEstimatedCardinality(result);
	return result;
}

InsertionOrderPreservingMap<ExplainValue> LogicalGet::ParamsToValue() const {
	if (!function.to_string_value) {
		return LogicalOperator::ParamsToValue();
	}
	InsertionOrderPreservingMap<ExplainValue> result;
	AddScanParams(result);
	TableFunctionToStringInput input(function, bind_data.get());
	auto to_string_result = function.to_string_value(input);
	for (auto &it : to_string_result) {
		result[it.first] = std::move(it.second);
	}
	SetParamsEstimatedCardinality(result);
	return result;
}

void LogicalGet::SetColumnIds(std::vector<ColumnIndex> &&column_ids) {
	this->column_ids = std::move(column_ids);
}

ProjectionIndex LogicalGet::AddColumnId(column_t column_id) {
	ProjectionIndex result(column_ids.size());
	column_ids.emplace_back(column_id);
	return result;
}

const std::vector<ColumnIndex> &LogicalGet::GetColumnIds() const {
	return column_ids;
}

std::vector<ColumnIndex> &LogicalGet::GetMutableColumnIds() {
	return column_ids;
}

ProjectionIndex LogicalGet::TryGetProjectionIndex(idx_t col_idx) const {
	for (idx_t c = 0; c < column_ids.size(); c++) {
		if (column_ids[c].GetPrimaryIndex() == col_idx) {
			return ProjectionIndex(c);
		}
	}
	return ProjectionIndex();
}

const ColumnIndex &LogicalGet::GetColumnIndex(ColumnBinding binding) const {
	if (binding.table_index != table_index) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("LogicalGet::GetColumnIndex - table index does not match LogicalGet table index"));
	}
	return column_ids[binding.column_index];
}

const ColumnIndex &LogicalGet::GetColumnIndex(ProjectionIndex proj_index) const {
	return GetColumnIndex(ColumnBinding(table_index, proj_index));
}

std::vector<ColumnBinding> LogicalGet::GetColumnBindings() {
	if (column_ids.empty()) {
		return {ColumnBinding(table_index, ProjectionIndex(0))};
	}
	std::vector<ColumnBinding> result;
	if (projection_ids.empty()) {
		for (auto col_idx : ProjectionIndex::GetIndexes(column_ids.size())) {
			result.emplace_back(table_index, ProjectionIndex(col_idx));
		}
	} else {
		for (auto proj_id : projection_ids) {
			result.emplace_back(table_index, proj_id);
		}
	}
	if (!projected_input.empty()) {
		if (children.size() != 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("LogicalGet::project_input can only be set for table-in-out functions"));
		}
		auto child_bindings = children[0]->GetColumnBindings();
		for (auto entry : projected_input) {
			D_ASSERT(entry < child_bindings.size());
			result.emplace_back(child_bindings[entry]);
		}
	}
	return result;
}

const LogicalType &LogicalGet::GetColumnType(const ColumnIndex &index) const {
	if (index.IsVirtualColumn()) {
		auto entry = virtual_columns.find(index.GetPrimaryIndex());
		if (entry == virtual_columns.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Failed to find referenced virtual column ", index.GetPrimaryIndex()));
		}
		return entry->second.type;
	} else if (index.HasType()) {
		return index.GetScanType();
	} else {
		return returned_types[index.GetPrimaryIndex()];
	}
}

const Identifier &LogicalGet::GetColumnName(const ColumnIndex &index) const {
	if (index.IsVirtualColumn()) {
		auto entry = virtual_columns.find(index.GetPrimaryIndex());
		if (entry == virtual_columns.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Failed to find referenced virtual column ", index.GetPrimaryIndex()));
		}
		return entry->second.name;
	}
	return names[index.GetPrimaryIndex()];
}

column_t LogicalGet::GetAnyColumn() const {
	auto entry = virtual_columns.find(COLUMN_IDENTIFIER_EMPTY);
	if (entry != virtual_columns.end()) {
		// return the empty column if the projection supports it
		return COLUMN_IDENTIFIER_EMPTY;
	}
	entry = virtual_columns.find(COLUMN_IDENTIFIER_ROW_ID);
	if (entry != virtual_columns.end()) {
		// return the rowid column if the projection supports it
		return COLUMN_IDENTIFIER_ROW_ID;
	}
	// otherwise return the first column
	return 0;
}

void LogicalGet::ResolveTypes() {
	if (column_ids.empty()) {
		// no projection - we need to push a column
		column_ids.emplace_back(GetAnyColumn());
	}
	types.clear();
	if (projection_ids.empty()) {
		for (auto &index : column_ids) {
			types.push_back(GetColumnType(index));
		}
	} else {
		for (auto &proj_index : projection_ids) {
			auto &index = column_ids[proj_index];
			types.push_back(GetColumnType(index));
		}
	}
	if (!projected_input.empty()) {
		if (children.size() != 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("LogicalGet::project_input can only be set for table-in-out functions"));
		}
		for (auto entry : projected_input) {
			D_ASSERT(entry < children[0]->types.size());
			types.push_back(children[0]->types[entry]);
		}
	}
}

bool LogicalGet::TryGetStorageIndex(const ColumnIndex &column_index, StorageIndex &out_index) const {
	if (column_index.IsRowIdColumn()) {
		return false;
	}
	if (column_index.IsVirtualColumn()) {
		return false;
	}

	auto table = GetTable();
	if (!table || column_index.GetPrimaryIndex() >= table->GetColumns().LogicalColumnCount()) {
		out_index = StorageIndex::FromColumnIndex(column_index);
		return true;
	}

	auto &column = table->GetColumn(LogicalIndex(column_index.GetPrimaryIndex()));
	if (column.Category() == TableColumnType::GENERATED_VIRTUAL) {
		//! This is a virtual generated column, can't use the row group pruner
		return false;
	}
	out_index = table->GetStorageIndex(column_index);
	return true;
}

idx_t LogicalGet::EstimateCardinality(ClientContext &context) {
	// join order optimizer does better cardinality estimation.
	if (has_estimated_cardinality) {
		return estimated_cardinality;
	}
	return EstimateSourceCardinality(context);
}

idx_t LogicalGet::EstimateSourceCardinality(ClientContext &context) {
	if (function.cardinality) {
		auto node_stats = function.cardinality(context, bind_data.get());
		if (node_stats && node_stats->has_estimated_cardinality) {
			return node_stats->estimated_cardinality;
		}
	}
	if (!children.empty()) {
		return children[0]->EstimateCardinality(context);
	}
	return 1;
}

void LogicalGet::SetScanOrder(ClientContext &context, std::unique_ptr<RowGroupOrderOptions> options) {
	if (!function.set_scan_order) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("LogicalGet::SetScanOrder called but function does not have scan order defined"));
	}
	row_group_order_options = std::make_unique<RowGroupOrderOptions>(*options);
	function.set_scan_order(context, std::move(options), bind_data.get());
}

void LogicalGet::SetPartitionsToScan(std::vector<idx_t> partition_indices) {
	if (!function.set_partitions_to_scan) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("LogicalGet::SetPartitionsToScan called but function is not defined"));
	}
	scan_partition_indices = partition_indices;
	function.set_partitions_to_scan(std::move(partition_indices), bind_data.get());
}

void LogicalGet::Serialize(Serializer &serializer) const {
	if (bind_info) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Cannot serialize a table function with process-local bind input"));
	}
	LogicalOperator::Serialize(serializer);
	serializer.WriteProperty(200, "table_index", table_index);
	serializer.WriteProperty(201, "returned_types", returned_types);
	serializer.WriteProperty(202, "names", names);
	/* [Deleted] (vector<column_t>) "column_ids" */
	serializer.WriteProperty(204, "projection_ids", projection_ids);
	serializer.WriteProperty(205, "table_filters", table_filters);
	FunctionSerializer::Serialize(serializer, function, bind_data.get());
	serializer.WriteProperty(206, "parameters", parameters);
	serializer.WriteProperty(207, "named_parameters", named_parameters);
	serializer.WriteProperty(208, "input_table_types", input_table_types);
	serializer.WriteProperty(209, "input_table_names", input_table_names);
	serializer.WriteProperty(210, "projected_input", projected_input);
	serializer.WritePropertyWithDefault(211, "column_indexes", column_ids);
	serializer.WritePropertyWithDefault(212, "extra_info", extra_info, ExtraOperatorInfo {});
	serializer.WritePropertyWithDefault<optional_idx>(213, "ordinality_idx", ordinality_idx);
	serializer.WritePropertyWithDefault<std::unique_ptr<RowGroupOrderOptions>>(214, "row_group_order_options",
	                                                                      row_group_order_options);
	serializer.WritePropertyWithDefault(215, "scan_partition_indices", scan_partition_indices, std::vector<idx_t>());
	serializer.WritePropertyWithDefault(216, "source_ordinality", source_ordinality,
	                                    OrdinalityType::WITHOUT_ORDINALITY);
	serializer.WritePropertyWithDefault(218, "has_pushed_projection", has_pushed_projection, false);
	serializer.WritePropertyWithDefault(219, "at_clause", at_clause);
	serializer.WritePropertyWithDefault<optional_idx>(220, "bound_role", bound_role);
}

std::unique_ptr<LogicalOperator> LogicalGet::Deserialize(Deserializer &deserializer) {
	auto result = std::unique_ptr<LogicalGet>(new LogicalGet());
	deserializer.ReadProperty(200, "table_index", result->table_index);
	deserializer.ReadProperty(201, "returned_types", result->returned_types);
	deserializer.ReadProperty(202, "names", result->names);
	deserializer.ReadProperty(204, "projection_ids", result->projection_ids);
	deserializer.ReadProperty(205, "table_filters", result->table_filters);
	auto entry = FunctionSerializer::DeserializeTableFunction(deserializer);
	result->function = entry.first;
	auto &function = result->function;
	auto has_serialize = entry.second;
	std::unique_ptr<FunctionData> bind_data;
	if (has_serialize) {
		bind_data = FunctionSerializer::FunctionDeserialize(deserializer, function);
	}
	deserializer.ReadPropertyWithDefault(206, "parameters", result->parameters);
	deserializer.ReadPropertyWithDefault(207, "named_parameters", result->named_parameters);
	deserializer.ReadPropertyWithDefault(208, "input_table_types", result->input_table_types);
	deserializer.ReadPropertyWithDefault(209, "input_table_names", result->input_table_names);
	deserializer.ReadProperty(210, "projected_input", result->projected_input);
	deserializer.ReadPropertyWithDefault(211, "column_indexes", result->column_ids);
	result->extra_info = deserializer.ReadPropertyWithExplicitDefault<ExtraOperatorInfo>(212, "extra_info", {});
	deserializer.ReadPropertyWithDefault<optional_idx>(213, "ordinality_idx", result->ordinality_idx);
	auto row_group_order_options =
	    deserializer.ReadPropertyWithDefault<std::unique_ptr<RowGroupOrderOptions>>(214, "row_group_order_options");
	auto scan_partition_indices =
	    deserializer.ReadPropertyWithExplicitDefault<std::vector<idx_t>>(215, "scan_partition_indices", std::vector<idx_t>());
	result->source_ordinality = deserializer.ReadPropertyWithExplicitDefault<OrdinalityType>(
	    216, "source_ordinality", OrdinalityType::WITHOUT_ORDINALITY);
	result->has_pushed_projection =
	    deserializer.ReadPropertyWithExplicitDefault<bool>(218, "has_pushed_projection", false);
	result->at_clause = deserializer.ReadPropertyWithDefault<std::unique_ptr<BoundAtClause>>(219, "at_clause");
	deserializer.ReadPropertyWithDefault<optional_idx>(220, "bound_role", result->bound_role);
	auto &context = deserializer.Get<ClientContext &>();
	virtual_column_map_t virtual_columns;
	if (!has_serialize) {
		TableFunctionRef empty_ref;
		TableFunctionBindInput input(result->parameters, result->named_parameters, result->input_table_types,
		                             result->input_table_names, function.function_info.get(), nullptr, result->function,
		                             empty_ref, nullptr);

		std::vector<LogicalType> bind_return_types;
		std::vector<Identifier> bind_names;
		if (!function.bind) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Table function ", SQLQuotedIdentifier::ToString(function.GetName()),
			                        " has neither bind nor (de)serialize"));
		}
		bind_data = function.bind(context, input, bind_return_types, bind_names);
		if (result->ordinality_idx.IsValid()) {
			auto ordinality_pos = bind_return_types.begin() + NumericCast<int64_t>(result->ordinality_idx.GetIndex());
			bind_return_types.emplace(ordinality_pos, LogicalType::BIGINT);
		}
		if (function.get_virtual_columns) {
			virtual_columns = function.get_virtual_columns(context, bind_data.get());
		}
		for (auto &col_id : result->column_ids) {
			if (col_id.IsVirtualColumn()) {
				auto idx = col_id.GetPrimaryIndex();
				auto ventry = virtual_columns.find(idx);
				if (ventry == virtual_columns.end()) {
					THROW_SQL_ERROR(
					    ERR_CODE(deserializer.CorruptInputCode()),
					    ERR_MSG("Table function deserialization failure - could not find virtual column with id ", idx));
				}
			} else {
				auto idx = col_id.GetPrimaryIndex();
				auto &ret_type = result->returned_types[idx];
				auto &col_name = result->names[idx];
				if (bind_return_types[idx] != ret_type) {
					THROW_SQL_ERROR(ERR_CODE(deserializer.CorruptInputCode()), ERR_MSG("Table function deserialization failure in function ",
					                        SQLQuotedIdentifier::ToString(function.GetName()), " - column with name ",
					                        SQLQuotedIdentifier::ToString(col_name), " was serialized with type ",
					                        ret_type.ToString(), ", but now has type ",
					                        bind_return_types[idx].ToString()));
				}
			}
		}
		result->returned_types = std::move(bind_return_types);
	} else if (function.get_virtual_columns) {
		virtual_columns = function.get_virtual_columns(context, bind_data.get());
	}
	result->virtual_columns = std::move(virtual_columns);
	result->bind_data = std::move(bind_data);
	if (row_group_order_options) {
		result->SetScanOrder(context, std::move(row_group_order_options));
	}
	if (!scan_partition_indices.empty()) {
		result->SetPartitionsToScan(std::move(scan_partition_indices));
	}
	return std::move(result);
}

std::vector<TableIndex> LogicalGet::GetTableIndex() const {
	return std::vector<TableIndex> {table_index};
}

std::string LogicalGet::GetName() const {
#ifdef DEBUG
	if (DBConfigOptions::debug_print_bindings) {
		return absl::StrCat(absl::AsciiStrToUpper(function.GetName().GetIdentifierName()), " #", table_index.index);
	}
#endif
	return absl::AsciiStrToUpper(function.GetName().GetIdentifierName());
}

} // namespace duckdb
