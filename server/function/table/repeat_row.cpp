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
#include "server/function/table/range.hpp"

namespace duckdb {

struct RepeatRowFunctionData : public TableFunctionData {
  RepeatRowFunctionData(std::vector<Value> values, idx_t target_count)
    : values(std::move(values)), target_count(target_count) {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<RepeatRowFunctionData>(*this);
  }

  const std::vector<Value> values;
  idx_t target_count;
};

struct RepeatRowOperatorData : public GlobalTableFunctionState {
  RepeatRowOperatorData() : current_count(0) {}
  std::atomic<idx_t> current_count;
};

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
  return std::make_unique<RepeatRowFunctionData>(
    inputs, NumericCast<idx_t>(repeat_rows));
}

static std::unique_ptr<GlobalTableFunctionState> RepeatRowInit(
  ClientContext& context, TableFunctionInitInput& input) {
  return std::make_unique<RepeatRowOperatorData>();
}

static void RepeatRowFunction(ClientContext& context,
                              TableFunctionInput& data_p, DataChunk& output) {
  auto& bind_data = downCast<RepeatRowFunctionData>(*data_p.bind_data);
  auto& state = downCast<RepeatRowOperatorData>(*data_p.global_state);

  idx_t remaining = std::min<idx_t>(
    bind_data.target_count - state.current_count, STANDARD_VECTOR_SIZE);
  for (idx_t val_idx = 0; val_idx < bind_data.values.size(); val_idx++) {
    output.data[val_idx].Reference(bind_data.values[val_idx],
                                   count_t(remaining));
  }
  output.SetChildCardinality(remaining);
  state.current_count += remaining;
}

static double RepeatRowProgress(ClientContext&, const FunctionData* bind_data_p,
                                const GlobalTableFunctionState* state_p) {
  if (!state_p) {
    return -1;
  }
  auto& bind_data = downCast<RepeatRowFunctionData>(*bind_data_p);
  auto& state = downCast<RepeatRowOperatorData>(*state_p);
  return bind_data.target_count == 0
           ? 100
           : 100.0 * double(state.current_count.load()) /
               double(bind_data.target_count);
}

static std::unique_ptr<NodeStatistics> RepeatRowCardinality(
  ClientContext& context, const FunctionData* bind_data_p) {
  auto& bind_data = downCast<RepeatRowFunctionData>(*bind_data_p);
  return std::make_unique<NodeStatistics>(bind_data.target_count,
                                          bind_data.target_count);
}

void RepeatRowTableFunction::RegisterFunction(BuiltinFunctions& set) {
  TableFunction repeat_row("repeat_row", {}, RepeatRowFunction, RepeatRowBind,
                           RepeatRowInit);
  // a positional list, so it declares "*args" and no "**kwargs" - an argument
  // named after no parameter is an error
  repeat_row.GetSignature().AddArgs("args", LogicalType::ANY);
  repeat_row.GetSignature().AddKeywordOnly("num_rows", LogicalType::BIGINT);
  repeat_row.cardinality = RepeatRowCardinality;
  repeat_row.stability = FunctionStability::CONSISTENT;
  repeat_row.table_scan_progress = RepeatRowProgress;
  set.AddFunction(repeat_row);
}

}  // namespace duckdb
