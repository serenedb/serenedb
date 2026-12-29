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

#include "server/execution/projection/unnest.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/table/range.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/unnest.hpp"
#include "server/planner/routine.hpp"

namespace duckdb {

struct UnnestBindData : public FunctionData {
  explicit UnnestBindData(std::vector<LogicalType> input_types_p)
    : input_types(std::move(input_types_p)) {}

  std::vector<LogicalType> input_types;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<UnnestBindData>(input_types);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<UnnestBindData>(other_p);
    return input_types == other.input_types;
  }
};

struct UnnestGlobalState : public GlobalTableFunctionState {
  UnnestGlobalState() {}

  std::vector<std::unique_ptr<Expression>> select_list;

  idx_t MaxThreads() const override {
    return GlobalTableFunctionState::MAX_THREADS;
  }
};

struct UnnestLocalState : public LocalTableFunctionState {
  UnnestLocalState() {}

  std::unique_ptr<OperatorState> operator_state;
  DataChunk rows;
};

static std::unique_ptr<FunctionData> UnnestBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  if (input.input_table_types.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("UNNEST requires at least one list or array as input"));
  }
  for (idx_t i = 0; i < input.input_table_types.size(); i++) {
    auto& input_type = input.input_table_types[i];
    if (input_type.id() != LogicalTypeId::LIST &&
        input_type.id() != LogicalTypeId::ARRAY) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                      ERR_MSG("UNNEST requires list or array arguments"));
    }
    const auto& type = input_type.id() == LogicalTypeId::LIST
                         ? ListType::GetChildType(input_type)
                         : ArrayType::GetChildType(input_type);
    if (IsRowType(type)) {
      for (const auto& [name, field] : StructType::GetChildTypes(type)) {
        return_types.push_back(field);
        names.push_back(name);
      }
      input.table_function.BaseTableFunction::return_type =
        TableFunctionReturnType::TABLE_RETURNING_FUNCTION;
      continue;
    }
    return_types.push_back(type);
    names.push_back(input.input_table_types.size() > 1
                      ? Identifier(absl::StrCat("unnest", i + 1))
                      : Identifier("unnest"));
  }
  return std::make_unique<UnnestBindData>(input.input_table_types);
}

static std::unique_ptr<LocalTableFunctionState> UnnestLocalInit(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState* global_state) {
  auto& gstate = downCast<UnnestGlobalState>(*global_state);

  auto result = std::make_unique<UnnestLocalState>();
  result->operator_state =
    PhysicalUnnest::GetState(context, gstate.select_list);
  std::vector<LogicalType> types;
  types.reserve(gstate.select_list.size());
  for (const auto& unnest : gstate.select_list) {
    types.push_back(unnest->GetReturnType());
  }
  if (absl::c_any_of(types, IsRowType)) {
    result->rows.Initialize(context.client, types);
  }
  return std::move(result);
}

static std::unique_ptr<GlobalTableFunctionState> UnnestInit(
  ClientContext& context, TableFunctionInitInput& input) {
  auto& bind_data = downCast<UnnestBindData>(*input.bind_data);
  auto result = std::make_unique<UnnestGlobalState>();

  for (idx_t i = 0; i < bind_data.input_types.size(); i++) {
    std::unique_ptr<Expression> child =
      std::make_unique<BoundReferenceExpression>(bind_data.input_types[i], i);
    if (child->GetReturnType().id() == LogicalTypeId::ARRAY) {
      child =
        BoundCastExpression::AddArrayCastToList(context, std::move(child));
    }
    auto bound_unnest = std::make_unique<BoundUnnestExpression>(
      ListType::GetChildType(child->GetReturnType()));
    bound_unnest->ChildMutable() = std::move(child);
    result->select_list.push_back(std::move(bound_unnest));
  }
  return std::move(result);
}

static OperatorResultType UnnestFunction(ExecutionContext& context,
                                         TableFunctionInput& data_p,
                                         DataChunk& input, DataChunk& output) {
  auto& state = downCast<UnnestGlobalState>(*data_p.global_state);
  auto& lstate = downCast<UnnestLocalState>(*data_p.local_state);
  auto& rows = lstate.rows;
  if (rows.data.empty()) {
    return PhysicalUnnest::ExecuteInternal(
      context, input, output, *lstate.operator_state, state.select_list, false);
  }
  rows.Reset();
  const auto result = PhysicalUnnest::ExecuteInternal(
    context, input, rows, *lstate.operator_state, state.select_list, false);
  idx_t column = 0;
  for (const auto& row : rows.data) {
    if (!IsRowType(row.GetType())) {
      output.data[column++].Reference(row);
      continue;
    }
    for (const auto& field : StructVector::GetEntries(row)) {
      output.data[column++].Reference(field);
    }
  }
  output.SetChildCardinality(rows.size());
  return result;
}

void UnnestTableFunction::RegisterFunction(BuiltinFunctions& set) {
  TableFunction unnest_function("unnest",
                                FunctionSignature()
                                  .AddPositionalOnly("list", LogicalType::ANY)
                                  .AddArgs("lists", LogicalType::ANY),
                                nullptr, UnnestBind, UnnestInit,
                                UnnestLocalInit);
  unnest_function.in_out_function = UnnestFunction;
  unnest_function.stability = FunctionStability::CONSISTENT;
  unnest_function.return_type = TableFunctionReturnType::SET_RETURNING_FUNCTION;
  set.AddFunction(unnest_function);
}

}  // namespace duckdb
