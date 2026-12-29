////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/planner/operator/get.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <span>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/copy_of.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/catalog/definition.hpp"
#include "server/function/serialization.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/result_modifier.hpp"

namespace duckdb {

static bool OnlyColumnReferences(const LogicalOperator& op) {
  for (auto& expr : op.expressions) {
    const auto type = expr->GetExpressionType();
    if (type != ExpressionType::BOUND_REF &&
        type != ExpressionType::BOUND_COLUMN_REF) {
      return false;
    }
  }
  return true;
}

optional_ptr<LogicalGet> LogicalGet::TopNConsumer(
  LogicalOperator& input, idx_t order_count, const BoundLimitNode& limit,
  const BoundLimitNode& offset) {
  if (order_count != 1) {
    return nullptr;
  }
  if (limit.Type() != LimitNodeType::CONSTANT_VALUE &&
      limit.Type() != LimitNodeType::EXPRESSION_VALUE) {
    return nullptr;
  }
  if (offset.Type() != LimitNodeType::UNSET &&
      offset.Type() != LimitNodeType::CONSTANT_VALUE &&
      offset.Type() != LimitNodeType::EXPRESSION_VALUE) {
    return nullptr;
  }
  std::reference_wrapper<LogicalOperator> source = input;
  while (source.get().type == LogicalOperatorType::LOGICAL_PROJECTION &&
         OnlyColumnReferences(source.get())) {
    source = *source.get().children[0];
  }
  if (source.get().type != LogicalOperatorType::LOGICAL_GET) {
    return nullptr;
  }
  auto& get = downCast<LogicalGet>(source.get());
  if (!get.bind_data || !get.function.finds_top_n ||
      !get.function.finds_top_n(*get.bind_data) ||
      get.extra_info.sample_options) {
    // the Top-N of a sample is taken from the sampled rows - a scan that
    // samples cannot produce it
    return nullptr;
  }
  return &get;
}

LogicalGet::LogicalGet(TableIndex table_index, BoundTableFunction function,
                       std::unique_ptr<FunctionData> bind_data,
                       std::vector<LogicalType> returned_types,
                       std::vector<Identifier> returned_names,
                       virtual_column_map_t virtual_columns_p)
  : LogicalOperator(LogicalOperatorType::LOGICAL_GET),
    table_index(table_index),
    function(std::move(function)),
    bind_data(std::move(bind_data)),
    returned_types(std::move(returned_types)),
    names(std::move(returned_names)),
    virtual_columns(std::move(virtual_columns_p)),
    extra_info() {}

const sdb::catalog::TableDefinition* LogicalGet::GetTable() const {
  const auto* local =
    relation ? std::get_if<sdb::catalog::LocalRelation>(&*relation) : nullptr;
  return local ? sdb::connector::TableOf(*local) : nullptr;
}

template<typename MAP>
void LogicalGet::AddScanParams(MAP& result) const {
  std::string filters_info;
  bool first_item = true;
  for (auto& kv : table_filters) {
    auto filter_idx = kv.GetIndex();
    auto& filter = downCast<ExpressionFilter>(kv.Filter());
    auto& col_id_entry = column_ids[filter_idx];
    const auto col_id = col_id_entry.GetPrimaryIndex();
    if (col_id_entry.IsVirtualColumn()) {
      auto entry = virtual_columns.find(col_id);
      if (entry != virtual_columns.end()) {
        absl::StrAppend(
          &filters_info, first_item ? "" : "\n",
          filter.ToString(entry->second.name.GetIdentifierName()));
        first_item = false;
      }
    } else if (col_id < names.size()) {
      auto column_name =
        col_id_entry.GetName(names[col_id].GetIdentifierName());
      absl::StrAppend(&filters_info, first_item ? "" : "\n",
                      filter.ToString(column_name));
      first_item = false;
    }
  }
  result["Column Filter"] = std::move(filters_info);

  if (extra_info.sample_options) {
    result["Sample Method"] = absl::StrCat(
      "System: ", extra_info.sample_options->sample_size.ToString(),
      extra_info.sample_options->is_percentage ? "%" : " rows");
  }

  if (!extra_info.file_filters.empty()) {
    result["File Filters"] = extra_info.file_filters;
    if (extra_info.filtered_files.IsValid() &&
        extra_info.total_files.IsValid()) {
      result["Scanning Files"] =
        absl::StrCat(extra_info.filtered_files.GetIndex(), "/",
                     extra_info.total_files.GetIndex());
    }
  }
}

InsertionOrderPreservingMap<std::string> LogicalGet::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  AddScanParams(result);
  if (function.to_string) {
    TableFunctionToStringInput input(function, bind_data.get());
    auto to_string_result = function.to_string(input);
    for (auto& it : to_string_result) {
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
  for (auto& it : to_string_result) {
    result[it.first] = std::move(it.second);
  }
  SetParamsEstimatedCardinality(result);
  return result;
}

void LogicalGet::SetColumnIds(std::vector<ColumnIndex>&& column_ids) {
  this->column_ids = std::move(column_ids);
}

ProjectionIndex LogicalGet::AddColumnId(column_t column_id) {
  ProjectionIndex result(column_ids.size());
  column_ids.emplace_back(column_id);
  return result;
}

const std::vector<ColumnIndex>& LogicalGet::GetColumnIds() const {
  return column_ids;
}

std::vector<ColumnIndex>& LogicalGet::GetMutableColumnIds() {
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

const ColumnIndex& LogicalGet::GetColumnIndex(ColumnBinding binding) const {
  if (binding.table_index != table_index) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("LogicalGet::GetColumnIndex - table index does not "
                            "match LogicalGet table index"));
  }
  return column_ids[binding.column_index];
}

const ColumnIndex& LogicalGet::GetColumnIndex(
  ProjectionIndex proj_index) const {
  return GetColumnIndex(ColumnBinding(table_index, proj_index));
}

std::vector<ColumnBinding> LogicalGet::GetColumnBindings() {
  std::vector<ColumnBinding> result;
  if (column_ids.empty()) {
    result.emplace_back(table_index, ProjectionIndex(0));
  } else if (projection_ids.empty()) {
    for (auto col_idx : ProjectionIndex::GetIndexes(column_ids.size())) {
      result.emplace_back(table_index, ProjectionIndex(col_idx));
    }
  } else {
    for (auto proj_id : projection_ids) {
      result.emplace_back(table_index, proj_id);
    }
  }
  if (ProjectsAllInput()) {
    result.append_range(children[0]->GetColumnBindings());
  } else if (!projected_input.empty()) {
    if (children.size() != 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("LogicalGet::project_input can only be set for "
                              "table-in-out functions"));
    }
    auto child_bindings = children[0]->GetColumnBindings();
    for (auto entry : projected_input) {
      D_ASSERT(entry < child_bindings.size());
      result.emplace_back(child_bindings[entry]);
    }
  }
  return result;
}

const LogicalType& LogicalGet::GetColumnType(const ColumnIndex& index) const {
  if (index.IsVirtualColumn()) {
    auto entry = virtual_columns.find(index.GetPrimaryIndex());
    if (entry == virtual_columns.end()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Failed to find referenced virtual column ",
                              index.GetPrimaryIndex()));
    }
    return entry->second.type;
  } else if (index.HasType()) {
    return index.GetScanType();
  } else {
    return returned_types[index.GetPrimaryIndex()];
  }
}

const Identifier& LogicalGet::GetColumnName(const ColumnIndex& index) const {
  if (index.IsVirtualColumn()) {
    auto entry = virtual_columns.find(index.GetPrimaryIndex());
    if (entry == virtual_columns.end()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Failed to find referenced virtual column ",
                              index.GetPrimaryIndex()));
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
    for (auto& index : column_ids) {
      types.push_back(GetColumnType(index));
    }
  } else {
    for (auto& proj_index : projection_ids) {
      auto& index = column_ids[proj_index];
      types.push_back(GetColumnType(index));
    }
  }
  if (ProjectsAllInput()) {
    types.append_range(children[0]->types);
  } else if (!projected_input.empty()) {
    if (children.size() != 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("LogicalGet::project_input can only be set for "
                              "table-in-out functions"));
    }
    for (auto entry : projected_input) {
      D_ASSERT(entry < children[0]->types.size());
      types.push_back(children[0]->types[entry]);
    }
  }
}

bool LogicalGet::TryGetStorageIndex(const ColumnIndex& column_index,
                                    StorageIndex& out_index) const {
  if (column_index.IsRowIdColumn()) {
    return false;
  }
  if (column_index.IsVirtualColumn()) {
    return false;
  }

  const auto* table = GetTable();
  const auto position = column_index.GetPrimaryIndex();
  out_index = StorageIndex::FromColumnIndex(column_index);
  if (!table || position >= table->columns.size()) {
    return true;
  }
  using Content = sdb::catalog::Column::Content;
  if (table->columns[position].content == Content::Virtual) {
    //! This is a virtual generated column, can't use the row group pruner
    return false;
  }
  const auto before = std::span{table->columns}.first(position);
  out_index.SetIndex(
    position - absl::c_count_if(before, [](const sdb::catalog::Column& column) {
      return column.content == Content::Virtual;
    }));
  return true;
}

idx_t LogicalGet::EstimateCardinality(ClientContext& context) {
  // join order optimizer does better cardinality estimation.
  if (has_estimated_cardinality) {
    return estimated_cardinality;
  }
  return EstimateSourceCardinality(context);
}

idx_t LogicalGet::EstimateSourceCardinality(ClientContext& context) {
  if (function.cardinality && bind_data) {
    auto node_stats = function.cardinality(context, bind_data.get());
    if (node_stats && node_stats->has_estimated_cardinality) {
      return node_stats->estimated_cardinality;
    }
  }
  if (!children.empty()) {
    return EstimateInOutCardinality(children[0]->EstimateCardinality(context));
  }
  return 1;
}

idx_t LogicalGet::EstimateInOutCardinality(idx_t input_rows) const {
  idx_t rows;
  return TryMultiplyOperator::Operation(input_rows, estimated_rows_per_input,
                                        rows)
           ? rows
           : std::numeric_limits<idx_t>::max();
}

void LogicalGet::SetScanOrder(ClientContext& context,
                              std::unique_ptr<RowGroupOrderOptions> options) {
  if (!function.set_scan_order) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("LogicalGet::SetScanOrder called but function does "
                            "not have scan order defined"));
  }
  row_group_order_options = std::make_unique<RowGroupOrderOptions>(*options);
  function.set_scan_order(context, std::move(options), bind_data.get());
}

void LogicalGet::SetPartitionsToScan(std::vector<idx_t> partition_indices) {
  if (!function.set_partitions_to_scan) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "LogicalGet::SetPartitionsToScan called but function is not defined"));
  }
  scan_partition_indices = partition_indices;
  function.set_partitions_to_scan(std::move(partition_indices),
                                  bind_data.get());
}

bool LogicalGet::EmitsRowsAsRead() const {
  // an in-out function decides itself which of the rows it reads it emits
  return children.empty() && !table_filters.HasFilters() &&
         !extra_info.sample_options && !dynamic_filters;
}

bool LogicalGet::FiltersBeforeLimit() {
  for (auto& entry : table_filters) {
    auto pushdown = TableFilterPushdown::Reject;
    if (function.supports_pushdown_filter && bind_data) {
      const auto column = GetColumnIndex(entry.GetIndex()).GetPrimaryIndex();
      pushdown =
        function.supports_pushdown_filter(*bind_data, column, entry.Filter());
    }
    switch (pushdown) {
      case TableFilterPushdown::BeforeLimit:
      case TableFilterPushdown::Drop:
        break;
      case TableFilterPushdown::Reject:
        if (!ExpressionFilter::IsOptionalFilter(entry.Filter())) {
          return false;
        }
        break;
      case TableFilterPushdown::AfterLimit:
        return false;
    }
  }
  return true;
}

void LogicalGet::Serialize(Serializer& serializer) const {
  SDB_ASSERT(SupportSerialization());
  LogicalOperator::Serialize(serializer);
  serializer.WriteProperty(200, "table_index", table_index);
  serializer.WriteProperty(201, "returned_types", returned_types);
  serializer.WriteProperty(202, "names", names);
  serializer.WriteProperty(204, "projection_ids", projection_ids);
  serializer.WriteProperty(205, "table_filters", table_filters);
  WriteFunction(serializer, function, bind_data.get());
  serializer.WriteProperty(206, "parameters", parameters);
  serializer.WriteProperty(207, "named_parameters", named_parameters);
  serializer.WriteProperty(208, "input_table_types", input_table_types);
  serializer.WriteProperty(209, "input_table_names", input_table_names);
  serializer.WriteProperty(210, "projected_input", projected_input);
  serializer.WritePropertyWithDefault(211, "column_indexes", column_ids);
  serializer.WritePropertyWithDefault(212, "extra_info", extra_info,
                                      ExtraOperatorInfo{});
  serializer.WritePropertyWithDefault<optional_idx>(213, "ordinality_idx",
                                                    ordinality_idx);
  serializer.WritePropertyWithDefault<std::unique_ptr<RowGroupOrderOptions>>(
    214, "row_group_order_options", row_group_order_options);
  serializer.WritePropertyWithDefault(215, "scan_partition_indices",
                                      scan_partition_indices,
                                      std::vector<idx_t>());
  serializer.WritePropertyWithDefault(216, "source_ordinality",
                                      source_ordinality,
                                      OrdinalityType::WITHOUT_ORDINALITY);
  serializer.WritePropertyWithDefault(218, "has_pushed_projection",
                                      has_pushed_projection, false);
  serializer.WritePropertyWithDefault(219, "at_clause", at_clause);
  if (scope && scope->role != 0) {
    serializer.WriteProperty(220, "scope_role", scope->role);
    serializer.WriteProperty(221, "scope_role_database", scope->role_database);
  }
}

std::unique_ptr<LogicalOperator> LogicalGet::Copy() const {
  if (bind_info || ProjectsAllInput()) {
    return nullptr;
  }
  auto data = irs::utils::CopyOf(bind_data);
  if (bind_data && !data) {
    return nullptr;
  }
  auto copy =
    std::make_unique<LogicalGet>(table_index, function, std::move(data),
                                 returned_types, names, virtual_columns);
  copy->relation = relation;
  copy->projection_ids = projection_ids;
  copy->table_filters = std::move(*table_filters.Copy());
  copy->filters_implied_by_join = filters_implied_by_join;
  copy->has_pending_filters = has_pending_filters;
  copy->parameters = parameters;
  copy->named_parameters = named_parameters;
  copy->source_ordinality = source_ordinality;
  copy->input_table_types = input_table_types;
  copy->input_table_names = input_table_names;
  copy->projected_input = projected_input;
  copy->extra_info = extra_info.Copy();
  copy->has_pushed_projection = has_pushed_projection;
  if (at_clause) {
    copy->at_clause = std::make_unique<BoundAtClause>(*at_clause);
  }
  copy->scope = scope;
  copy->ordinality_idx = ordinality_idx;
  if (row_group_order_options) {
    copy->row_group_order_options =
      std::make_unique<RowGroupOrderOptions>(*row_group_order_options);
  }
  copy->scan_partition_indices = scan_partition_indices;
  copy->column_ids = column_ids;
  return WithChildren(std::move(copy));
}

std::vector<TableIndex> LogicalGet::GetTableIndex() const {
  return std::vector<TableIndex>{table_index};
}

std::string LogicalGet::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat(
      absl::AsciiStrToUpper(function.GetName().GetIdentifierName()), " #",
      table_index.index);
  }
#endif
  return absl::AsciiStrToUpper(function.GetName().GetIdentifierName());
}

}  // namespace duckdb
