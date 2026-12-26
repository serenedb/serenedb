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

#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/name_lookup.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/core_functions/scalar/struct_functions.hpp"
#include "iresearch/function/scalar/nested_functions.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/storage/statistics/struct_stats.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

static void StructUpdateFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  const auto& starting_vec = args.data[0];
  starting_vec.Verify();

  auto& starting_child_entries = StructVector::GetEntries(starting_vec);
  auto& result_child_entries = StructVector::GetEntries(result);

  auto& starting_types = StructType::GetChildTypes(starting_vec.GetType());

  auto& func_args = downCast<BoundFunctionExpression>(state.expr).GetChildren();
  auto new_entries = identifier_tree_t<idx_t>();
  auto is_new_field = std::vector<bool>(args.ColumnCount(), true);

  for (idx_t arg_idx = 1; arg_idx < func_args.size(); arg_idx++) {
    auto& new_child = func_args[arg_idx];
    new_entries.emplace(new_child->GetAlias(), arg_idx);
  }

  // Assign the original child entries to the STRUCT.
  for (idx_t field_idx = 0; field_idx < starting_child_entries.size();
       field_idx++) {
    auto& starting_child = starting_child_entries[field_idx];
    auto update = new_entries.find(starting_types[field_idx].first.c_str());

    if (update == new_entries.end()) {
      // No update present, copy from source
      result_child_entries[field_idx].Reference(starting_child);
    } else {
      // We found a replacement of the same name to update
      auto arg_idx = update->second;
      result_child_entries[field_idx].Reference(args.data[arg_idx]);
      is_new_field[arg_idx] = false;
    }
  }

  // Assign the new (not updated) children to the end of the result vector.
  for (idx_t arg_idx = 1, field_idx = starting_child_entries.size();
       arg_idx < args.ColumnCount(); arg_idx++) {
    if (is_new_field[arg_idx]) {
      result_child_entries[field_idx++].Reference(args.data[arg_idx]);
    }
  }
}

static std::unique_ptr<FunctionData> StructUpdateBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  if (arguments.empty()) {
    throw InvalidInputException(
      "Missing required arguments for struct_update function.");
  }
  if (LogicalTypeId::STRUCT != arguments[0]->GetReturnType().id()) {
    throw InvalidInputException(
      "The first argument to struct_update must be a STRUCT");
  }
  if (arguments.size() < 2) {
    throw InvalidInputException("Can't update nothing into a STRUCT");
  }

  auto new_children = StructType::GetChildTypes(arguments[0]->GetReturnType());
  NameIndex known;
  known.Reserve(new_children.size());
  for (idx_t field_idx = 0; field_idx < new_children.size(); field_idx++) {
    known.Add(new_children[field_idx].first, field_idx);
  }
  irs::containers::FlatHashSet<idx_t> updated;
  for (idx_t arg_idx = 1; arg_idx < arguments.size(); arg_idx++) {
    auto& argument = *arguments[arg_idx];
    const auto written = input.GetArgumentName(arg_idx);
    const auto field = known.FindListed(written);
    if (!field) {
      new_children.emplace_back(written, argument.GetReturnType());
      continue;
    }
    if (!updated.insert(field.position).second) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
        ERR_MSG("Duplicate struct entry name \"", field.name, "\""));
    }
    auto& [name, type] = new_children[field.position];
    type = argument.GetReturnType();
    argument.SetAlias(name);
  }

  bound_function.SetReturnType(LogicalType::STRUCT(std::move(new_children)));
  return std::make_unique<VariableReturnBindData>(
    bound_function.GetReturnType());
}

static std::unique_ptr<BaseStatistics> StructUpdateStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& expr = input.expr;

  auto incoming_children = identifier_tree_t<idx_t>();
  auto is_new_field = std::vector<bool>(expr.GetChildren().size(), true);
  auto new_stats = StructStats::CreateUnknown(expr.GetReturnType());
  new_stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);

  for (idx_t arg_idx = 1; arg_idx < expr.GetChildren().size(); arg_idx++) {
    auto& new_child = expr.GetChildren()[arg_idx];
    incoming_children.emplace(new_child->GetAlias(), arg_idx);
  }

  auto existing_type = child_stats[0].GetType();
  auto existing_count = StructType::GetChildCount(existing_type);
  auto existing_stats = StructStats::GetChildStats(child_stats[0]);
  for (idx_t field_idx = 0; field_idx < existing_count; field_idx++) {
    auto& existing_child = existing_stats[field_idx];
    auto update = incoming_children.find(
      StructType::GetChildName(existing_type, field_idx));
    if (update == incoming_children.end()) {
      StructStats::SetChildStats(new_stats, field_idx, existing_child);
    } else {
      auto arg_idx = update->second;
      StructStats::SetChildStats(new_stats, field_idx, child_stats[arg_idx]);
      is_new_field[arg_idx] = false;
    }
  }

  for (idx_t arg_idx = 1, field_idx = existing_count;
       arg_idx < expr.GetChildren().size(); arg_idx++) {
    if (is_new_field[arg_idx]) {
      StructStats::SetChildStats(new_stats, field_idx++, child_stats[arg_idx]);
    }
  }

  return new_stats.ToUnique();
}

static std::unique_ptr<ParsedExpression> StructUpdateUnbind(
  FunctionUnbindInput& input) {
  std::vector<FunctionArgument> arguments;
  for (idx_t i = 0; i < input.children.size(); i++) {
    auto name =
      i == 0 ? Identifier() : input.expression.GetChildren()[i]->GetAlias();
    if (i > 0 && name.empty()) {
      return nullptr;
    }
    arguments.emplace_back(std::move(name), std::move(input.children[i]));
  }
  return FunctionExpression::Builtin(
    input.expression.Function().GetDefinition()->name, std::move(arguments));
}

ScalarFunction StructUpdateFun::GetFunction() {
  ScalarFunction fun({}, LogicalTypeId::STRUCT, StructUpdateFunction,
                     StructUpdateBind, StructUpdateStats);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.GetSignature()
    .AddParameter("struct", LogicalType::ANY)
    .AddKwargs("kwargs", LogicalType::ANY);
  fun.GetProperties().SetRequiresExpressionNames(true);
  fun.SetUnbindCallback(StructUpdateUnbind);
  fun.SetSerializeCallback(VariableReturnBindData::Serialize);
  fun.SetDeserializeCallback(VariableReturnBindData::Deserialize);
  return fun;
}

}  // namespace duckdb
