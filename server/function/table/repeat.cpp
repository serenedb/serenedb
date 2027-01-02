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

#include <absl/strings/str_cat.h>

#include <algorithm>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/execution/progress_data.hpp"
#include "server/function/table/range.hpp"

namespace duckdb {

struct RepeatFunctionData : public TableFunctionData {
  RepeatFunctionData(std::vector<Value> values, idx_t target_count)
    : values(std::move(values)), target_count(target_count) {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<RepeatFunctionData>(*this);
  }

  std::vector<Value> values;
  idx_t target_count;
};

struct RepeatOperatorData : public GlobalTableFunctionState {
  std::atomic<idx_t> current_count{0};
};

static std::unique_ptr<FunctionData> RepeatBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  // the repeat function returns the type of the first argument
  auto& inputs = input.inputs;
  return_types.push_back(inputs[0].type());
  names.emplace_back(inputs[0].ToString());
  if (inputs[1].IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("Repeat second parameter cannot be NULL"));
  }
  auto repeat_count = inputs[1].GetValue<int64_t>();
  if (repeat_count < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Repeat second parameter cannot be less than 0"));
  }
  return std::make_unique<RepeatFunctionData>(std::vector{inputs[0]},
                                              NumericCast<idx_t>(repeat_count));
}

static std::unique_ptr<FunctionData> RepeatRowBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto& inputs = input.inputs;
  for (idx_t input_idx = 0; input_idx < inputs.size(); input_idx++) {
    return_types.push_back(inputs[input_idx].type());
    names.emplace_back(absl::StrCat("column", input_idx));
  }
  auto& num_rows = input.named_parameters.at("num_rows");
  if (inputs.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("repeat_rows requires at least one column to be specified"));
  }
  if (num_rows.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("num_rows should be an integer value >= 0"));
  }
  auto repeat_rows = num_rows.GetValue<int64_t>();
  if (repeat_rows < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("num_rows cannot be less than zero"));
  }
  return std::make_unique<RepeatFunctionData>(inputs,
                                              NumericCast<idx_t>(repeat_rows));
}

static std::unique_ptr<GlobalTableFunctionState> RepeatInit(
  ClientContext& context, TableFunctionInitInput& input) {
  return std::make_unique<RepeatOperatorData>();
}

static void RepeatFunction(ClientContext& context, TableFunctionInput& data_p,
                           DataChunk& output) {
  auto& bind_data = downCast<RepeatFunctionData>(*data_p.bind_data);
  auto& state = downCast<RepeatOperatorData>(*data_p.global_state);

  idx_t remaining = std::min<idx_t>(
    bind_data.target_count - state.current_count, STANDARD_VECTOR_SIZE);
  for (idx_t i = 0; i < bind_data.values.size(); i++) {
    output.data[i].Reference(bind_data.values[i], count_t(remaining));
  }
  output.SetChildCardinality(remaining);
  state.current_count += remaining;
}

static double RepeatProgress(ClientContext&, const FunctionData* bind_data_p,
                             const GlobalTableFunctionState* state_p) {
  if (!state_p) {
    return -1;
  }
  auto& bind_data = downCast<RepeatFunctionData>(*bind_data_p);
  auto& state = downCast<RepeatOperatorData>(*state_p);
  return Percent(state.current_count.load(), bind_data.target_count);
}

static std::unique_ptr<NodeStatistics> RepeatCardinality(
  ClientContext& context, const FunctionData* bind_data_p) {
  auto& bind_data = downCast<RepeatFunctionData>(*bind_data_p);
  return std::make_unique<NodeStatistics>(bind_data.target_count,
                                          bind_data.target_count);
}

static void RegisterRepeat(BuiltinFunctions& set, std::string_view name,
                           FunctionSignature signature,
                           table_function_bind_t bind) {
  TableFunction repeat(name, std::move(signature), RepeatFunction, bind,
                       RepeatInit);
  repeat.cardinality = RepeatCardinality;
  repeat.stability = FunctionStability::CONSISTENT;
  repeat.table_scan_progress = RepeatProgress;
  set.AddFunction(std::move(repeat));
}

void RepeatTableFunction::RegisterFunction(BuiltinFunctions& set) {
  RegisterRepeat(set, "repeat",
                 FunctionSignature()
                   .AddPositionalOnly("value", LogicalType::ANY)
                   .AddPositionalOnly("count", LogicalType::BIGINT),
                 RepeatBind);
}

void RepeatRowTableFunction::RegisterFunction(BuiltinFunctions& set) {
  // a positional list, so it declares "*args" and no "**kwargs" - an argument
  // named after no parameter is an error
  RegisterRepeat(set, "repeat_row",
                 FunctionSignature()
                   .AddArgs("args", LogicalType::ANY)
                   .AddKeywordOnly("num_rows", LogicalType::BIGINT),
                 RepeatRowBind);
}

}  // namespace duckdb
