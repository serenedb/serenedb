////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "catalog/builtin.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/tableref/at_clause.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/bound_expression_sql_exporter.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/sql_export/logical_plan_sql_exporter_internal.hpp"
#include "iresearch/planner/sql_export_helpers.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static std::string SQLFunctionCallGuard(const LogicalGet& get, bool has_input) {
  const auto& signature = get.function.GetSignature();
  const auto argument_count = signature.GetPositionalParameterCount();
  const bool has_expected_parameters =
    signature.GetArgs() ? get.parameters.size() >= argument_count
                        : get.parameters.size() == argument_count;
  if (!has_input && !has_expected_parameters) {
    return "positional_parameters";
  }
  if (has_input && !get.function.in_out_function) {
    return "input_child";
  }
  if (has_input &&
      (get.input_table_types.empty() ||
       get.input_table_types.size() > get.children[0]->types.size())) {
    return "input_columns";
  }
  if (get.ordinality_idx.IsValid() &&
      get.source_ordinality != OrdinalityType::WITH_ORDINALITY) {
    return "ordinality";
  }
  if (!get.scan_partition_indices.empty()) {
    return "scan_partitions";
  }
  return std::string();
}

static bool AppendTableFunctionColumnPath(std::vector<Identifier>& path,
                                          const LogicalType& parent_type,
                                          const ColumnIndex& index,
                                          LogicalType& source_type) {
  Identifier name;
  LogicalType child_type = LogicalType::INVALID;
  if (parent_type.id() == LogicalTypeId::STRUCT) {
    auto& children = StructType::GetChildTypes(parent_type);
    if (index.HasPrimaryIndex()) {
      if (index.GetPrimaryIndex() >= children.size()) {
        return false;
      }
      name = children[index.GetPrimaryIndex()].first;
      child_type = children[index.GetPrimaryIndex()].second;
    } else {
      name = Identifier(index.GetFieldName());
      for (auto& child : children) {
        if (child.first == name) {
          child_type = child.second;
          break;
        }
      }
    }
  } else if (parent_type.id() == LogicalTypeId::VARIANT &&
             !index.HasPrimaryIndex()) {
    name = Identifier(index.GetFieldName());
    child_type = parent_type;
  } else {
    return false;
  }
  path.push_back(std::move(name));
  if (index.GetChildIndexes().empty()) {
    source_type = std::move(child_type);
    return true;
  }
  if (index.GetChildIndexes().size() != 1 ||
      child_type.id() == LogicalTypeId::INVALID) {
    return false;
  }
  return AppendTableFunctionColumnPath(path, child_type,
                                       index.GetChildIndexes()[0], source_type);
}

static std::unique_ptr<ParsedExpression> TableScanColumnToSQL(
  const ColumnIndex& index, const LogicalType& type,
  std::unique_ptr<ParsedExpression> expression) {
  if (!index.IsPushdownExtract()) {
    if (index.HasType() && index.GetType() != type) {
      return std::make_unique<CastExpression>(index.GetType(),
                                              std::move(expression));
    }
    return expression;
  }
  D_ASSERT(index.ChildIndexCount() == 1);
  auto& child = index.GetChildIndex(0);
  Value key;
  LogicalType child_type;
  if (child.HasPrimaryIndex()) {
    D_ASSERT(type.id() == LogicalTypeId::STRUCT);
    auto field = child.GetPrimaryIndex();
    key = StructType::IsUnnamed(type)
            ? Value::BIGINT(NumericCast<int64_t>(field + 1))
            : Value(StructType::GetChildName(type, field));
    child_type = StructType::GetChildType(type, field);
  } else {
    D_ASSERT(type.id() == LogicalTypeId::VARIANT);
    key = Value(child.GetFieldName());
    child_type = type;
  }
  auto extract =
    std::make_unique<OperatorExpression>(ExpressionType::ARRAY_EXTRACT);
  extract->GetChildrenMutable().push_back(std::move(expression));
  extract->GetChildrenMutable().push_back(ConstantExpression::FromValue(key));
  return TableScanColumnToSQL(child, child_type, std::move(extract));
}

static std::unique_ptr<ParsedExpression> TableFunctionColumn(
  const LogicalGet& get, const TableRef& function_ref,
  const ColumnIndex& index) {
  if (get.relation) {
    if (index.IsRowNumberColumn()) {
      auto row_number = WindowExpression::Builtin(
        "row_number", sdb::catalog::Kind::WindowFunction);
      row_number->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
      row_number->WindowEndMutable() = WindowBoundary::CURRENT_ROW_RANGE;
      return std::move(row_number);
    }
    if (!index.IsVirtualColumn()) {
      const auto column = index.GetPrimaryIndex();
      return TableScanColumnToSQL(
        index, get.returned_types[column],
        std::make_unique<ColumnRefExpression>(
          function_ref.column_name_alias[column], function_ref.alias));
    }
  }
  if (index.IsVirtualColumn()) {
    if (index.IsEmptyColumn()) {
      return ConstantExpression::FromValue(Value::INTEGER(1));
    }
    auto entry = get.virtual_columns.find(index.GetPrimaryIndex());
    if (entry == get.virtual_columns.end()) {
      return nullptr;
    }
    return std::make_unique<ColumnRefExpression>(entry->second.name,
                                                 function_ref.alias);
  }
  auto primary_index = index.GetPrimaryIndex();
  if (primary_index >= function_ref.column_name_alias.size() ||
      primary_index >= get.returned_types.size()) {
    return nullptr;
  }
  std::vector<Identifier> path{function_ref.alias,
                               function_ref.column_name_alias[primary_index]};
  if (!index.IsPushdownExtract()) {
    auto column = std::make_unique<ColumnRefExpression>(std::move(path));
    if (index.HasType() &&
        !get.returned_types[primary_index].EqualsIncludingCollation(
          index.GetScanType())) {
      return std::make_unique<CastExpression>(index.GetScanType(),
                                              std::move(column));
    }
    return std::move(column);
  }
  LogicalType source_type;
  if (index.GetChildIndexes().size() != 1 ||
      !AppendTableFunctionColumnPath(path, get.returned_types[primary_index],
                                     index.GetChildIndexes()[0], source_type)) {
    return nullptr;
  }
  auto column = std::make_unique<ColumnRefExpression>(std::move(path));
  if (!source_type.EqualsIncludingCollation(index.GetScanType())) {
    return std::make_unique<CastExpression>(index.GetScanType(),
                                            std::move(column));
  }
  return std::move(column);
}

SQLSourceQueryResult LogicalPlanSQLExportHelpers::ReconstructSQLSource(
  ClientContext& context, const LogicalGet& get,
  std::unique_ptr<TableRef> input, const Identifier& relation_alias,
  bool source_ordinality) {
  if (!get.scan_partition_indices.empty()) {
    return {nullptr, "scan_partitions"};
  }
  std::unique_ptr<TableRef> source;
  if (get.function.to_sql) {
    auto result = get.function.to_sql(context, get);
    if (!result.source) {
      return {nullptr, result.unsupported_reason.empty()
                         ? "source_callback_declined"
                         : result.unsupported_reason};
    }
    if (input) {
      return {nullptr, "custom_source_input"};
    }
    source = std::move(result.source);
  } else if (get.relation) {
    auto name = FullNameOf(context.View(), *get.relation);
    source = std::make_unique<BaseTableRef>(QualifiedName{
      std::move(name.place), std::move(name.schema), std::move(name.name)});
  } else {
    if (get.bind_info) {
      return {nullptr, "process_local_input"};
    }
    const auto* builtin = BuiltinOf(get.function);
    if (!builtin) {
      return {nullptr, "function_identifier"};
    }
    auto guard = SQLFunctionCallGuard(get, input != nullptr);
    if (!guard.empty()) {
      return {nullptr, std::move(guard)};
    }
    auto function = std::make_unique<TableFunctionRef>();
    std::vector<FunctionArgument> parameters;
    const auto& signature = get.function.GetArguments();
    const bool table_parameter =
      absl::c_linear_search(signature, LogicalType::TABLE);
    if (input && !table_parameter) {
      if (input->column_name_alias.size() < get.input_table_types.size()) {
        return {nullptr, "input_columns"};
      }
      for (idx_t i = 0; i < get.input_table_types.size(); i++) {
        parameters.emplace_back(std::make_unique<ColumnRefExpression>(
          input->column_name_alias[i], input->alias));
      }
    } else {
      bool consumed_input = false;
      for (idx_t i = 0; i < get.parameters.size(); i++) {
        if (i < signature.size() && signature[i] == LogicalType::TABLE) {
          const bool has_available_input =
            input && !consumed_input && get.projected_input.empty();
          const bool has_input_columns =
            has_available_input &&
            input->column_name_alias.size() >= get.input_table_types.size() &&
            get.input_table_names.size() == get.input_table_types.size();
          if (!has_input_columns) {
            return {nullptr, "table_parameter"};
          }
          auto query = std::make_unique<SelectNode>();
          for (idx_t column_idx = 0; column_idx < get.input_table_types.size();
               column_idx++) {
            auto column = std::make_unique<ColumnRefExpression>(
              input->column_name_alias[column_idx], input->alias);
            column->SetAlias(get.input_table_names[column_idx]);
            query->select_list.push_back(std::move(column));
          }
          query->from_table = std::move(input);
          input.reset();
          auto subquery = std::make_unique<SubqueryExpression>();
          subquery->GetSubqueryTypeMutable() = SubqueryType::SCALAR;
          subquery->SubqueryMutable() = std::make_unique<SelectStatement>();
          subquery->SubqueryMutable()->node = std::move(query);
          parameters.emplace_back(std::move(subquery));
          consumed_input = true;
          continue;
        }
        auto exported = BoundExpressionSQLExporter::Export(
          BoundConstantExpression(get.parameters[i]), {});
        if (exported.HasError()) {
          return {nullptr, "positional_parameter_expression"};
        }
        parameters.emplace_back(std::move(exported.GetValue()));
      }
      if (input) {
        return {nullptr, "table_parameter"};
      }
    }
    for (auto& parameter : get.named_parameters) {
      auto exported = BoundExpressionSQLExporter::Export(
        BoundConstantExpression(parameter.second), {});
      if (exported.HasError()) {
        return {nullptr, "named_parameter_expression"};
      }
      parameters.emplace_back(parameter.first, std::move(exported.GetValue()));
    }
    const auto& schema =
      sdb::catalog::Builtins::Get().Version().Find(builtin->header.parent);
    function->function = std::make_unique<FunctionExpression>(
      QualifiedName{schema->header.name, builtin->header.name},
      std::move(parameters));
    source = std::move(function);
  }
  if (get.at_clause) {
    if (source->type != TableReferenceType::BASE_TABLE) {
      return {nullptr, "at_clause"};
    }
    downCast<BaseTableRef>(*source).at_clause = std::make_unique<AtClause>(
      get.at_clause->Unit(),
      ConstantExpression::FromValue(get.at_clause->GetValue()));
  }
  auto& function_ref = *source;
  if (source->type == TableReferenceType::TABLE_FUNCTION) {
    downCast<TableFunctionRef>(*source).with_ordinality =
      get.ordinality_idx.IsValid() || source_ordinality
        ? OrdinalityType::WITH_ORDINALITY
        : OrdinalityType::WITHOUT_ORDINALITY;
  } else if (get.ordinality_idx.IsValid() || source_ordinality) {
    return {nullptr, "source_ordinality"};
  }
  function_ref.alias = relation_alias;
  function_ref.column_name_alias.clear();
  const auto alias_count =
    get.returned_types.size() + (source_ordinality ? 1 : 0);
  function_ref.column_name_alias.reserve(alias_count);
  for (idx_t i = 0; i < alias_count; i++) {
    function_ref.column_name_alias.emplace_back(absl::StrCat("column", i));
  }
  auto select = std::make_unique<SelectNode>();
  for (auto& index : get.GetColumnIds()) {
    auto column = TableFunctionColumn(get, function_ref, index);
    if (!column) {
      return {nullptr, "to_sql_callback_declined_without_guard"};
    }
    select->select_list.push_back(std::move(column));
  }
  for (auto index : get.projected_input) {
    select->select_list.push_back(std::make_unique<ColumnRefExpression>(
      input->column_name_alias[index], input->alias));
  }
  if (source_ordinality) {
    select->select_list.push_back(std::make_unique<ColumnRefExpression>(
      function_ref.column_name_alias.back(), function_ref.alias));
  }
  if (get.extra_info.file_filter_expressions) {
    BoundExpressionSQLExportContext export_context;
    export_context.resolve_binding = [&](const ColumnBinding& binding)
      -> std::optional<ResolvedSQLColumnReference> {
      auto index = binding.column_index.GetIndex();
      if (binding.table_index !=
            TableIndex(ExtraOperatorInfo::FILE_FILTER_TABLE_INDEX) ||
          index >= get.returned_types.size()) {
        return {};
      }
      return ResolvedSQLColumnReference{
        {function_ref.alias, function_ref.column_name_alias[index]},
        get.returned_types[index]};
    };
    for (auto& predicate : *get.extra_info.file_filter_expressions) {
      auto exported =
        BoundExpressionSQLExporter::Export(*predicate, export_context);
      if (exported.HasError()) {
        return {nullptr, "to_sql_callback_declined_without_guard"};
      }
      select->where_clause = ConjunctionExpression::Conjoin(
        std::move(select->where_clause), std::move(exported.GetValue()));
    }
  }

  if (!input) {
    select->from_table = std::move(source);
    return {std::move(select), {}};
  }
  auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
  join->left = std::move(input);
  join->right = std::move(source);
  select->from_table = std::move(join);
  return {std::move(select), {}};
}

}  // namespace duckdb
