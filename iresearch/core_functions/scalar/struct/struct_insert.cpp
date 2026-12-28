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

#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/core_functions/scalar/struct_functions.hpp"
#include "iresearch/function/scalar/nested_functions.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/storage/statistics/struct_stats.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

static void StructInsertFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  const auto& starting_vec = args.data[0];
  starting_vec.Verify();

  auto& starting_child_entries = StructVector::GetEntries(starting_vec);
  auto& result_child_entries = StructVector::GetEntries(result);

  // Assign the original child entries to the STRUCT.
  for (idx_t i = 0; i < starting_child_entries.size(); i++) {
    auto& starting_child = starting_child_entries[i];
    result_child_entries[i].Reference(starting_child);
  }

  // Assign the new children to the result vector.
  for (idx_t i = 1; i < args.ColumnCount(); i++) {
    result_child_entries[starting_child_entries.size() + i - 1].Reference(
      args.data[i]);
  }
}

static std::unique_ptr<FunctionData> StructInsertBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  for (const auto& argument : arguments) {
    if (argument->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      throw ParameterNotResolvedException();
    }
  }
  if (LogicalTypeId::STRUCT != arguments[0]->GetReturnType().id()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("The first argument to struct_insert must be a STRUCT"));
  }
  if (arguments.size() < 2) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Can't insert nothing into a STRUCT"));
  }

  const auto& existing_children =
    StructType::GetChildTypes(arguments[0]->GetReturnType());
  irs::containers::FlatHashSet<std::string_view> name_collision_set;
  child_list_t<LogicalType> new_children;
  new_children.reserve(existing_children.size() + arguments.size() - 1);
  for (const auto& child : existing_children) {
    name_collision_set.insert(child.first);
    new_children.push_back(child);
  }

  // Loop through the fields that are inserted
  for (idx_t i = 1; i < arguments.size(); i++) {
    const auto name = input.GetArgumentName(i);
    if (!name_collision_set.insert(name).second) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
                      ERR_MSG("Duplicate struct entry name \"", name, "\""));
    }
    new_children.emplace_back(name, arguments[i]->GetReturnType());
  }

  bound_function.SetReturnType(LogicalType::STRUCT(std::move(new_children)));
  return std::make_unique<VariableReturnBindData>(
    bound_function.GetReturnType());
}

static std::unique_ptr<BaseStatistics> StructInsertStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& expr = input.expr;
  auto new_stats = StructStats::CreateUnknown(expr.GetReturnType());
  new_stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);

  auto existing_count = StructType::GetChildCount(child_stats[0].GetType());
  auto existing_stats = StructStats::GetChildStats(child_stats[0]);
  for (idx_t i = 0; i < existing_count; i++) {
    StructStats::SetChildStats(new_stats, i, existing_stats[i]);
  }

  auto new_count = StructType::GetChildCount(expr.GetReturnType());
  auto offset = new_count - child_stats.size();
  for (idx_t i = 1; i < child_stats.size(); i++) {
    StructStats::SetChildStats(new_stats, offset + i, child_stats[i]);
  }
  return new_stats.ToUnique();
}

static std::unique_ptr<ParsedExpression> StructInsertUnbind(
  FunctionUnbindInput& input) {
  auto& function = input.expression.Function();
  auto& types = function.GetLogicalArguments();
  auto& return_type = function.GetLogicalReturnType();
  if (types.empty() || types[0].id() != LogicalTypeId::STRUCT ||
      return_type.id() != LogicalTypeId::STRUCT ||
      input.children.size() != types.size()) {
    return nullptr;
  }
  auto existing_count = StructType::GetChildCount(types[0]);
  auto& return_children = StructType::GetChildTypes(return_type);
  if (return_children.size() != existing_count + types.size() - 1) {
    return nullptr;
  }
  std::vector<FunctionArgument> arguments;
  arguments.emplace_back(std::move(input.children[0]));
  for (idx_t i = 1; i < input.children.size(); i++) {
    arguments.emplace_back(return_children[existing_count + i - 1].first,
                           std::move(input.children[i]));
  }
  return FunctionExpression::Builtin(function.GetDefinition()->name,
                                     std::move(arguments));
}

ScalarFunction StructInsertFun::GetFunction() {
  ScalarFunction fun({}, LogicalTypeId::STRUCT, StructInsertFunction,
                     StructInsertBind, StructInsertStats);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.GetSignature()
    .AddParameter("struct", LogicalType::ANY)
    .AddKwargs("kwargs", LogicalType::ANY);
  fun.GetProperties().SetRequiresExpressionNames(true);
  fun.SetSerializeCallback(VariableReturnBindData::Serialize);
  fun.SetDeserializeCallback(VariableReturnBindData::Deserialize);
  fun.SetUnbindCallback(StructInsertUnbind);
  return fun;
}

}  // namespace duckdb
