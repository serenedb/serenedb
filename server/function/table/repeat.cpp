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

#include <algorithm>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/function/table/range.hpp"

namespace duckdb {

struct RepeatFunctionData : public TableFunctionData {
  RepeatFunctionData(Value value, idx_t target_count)
    : value(std::move(value)), target_count(target_count) {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<RepeatFunctionData>(*this);
  }

  Value value;
  idx_t target_count;
};

struct RepeatOperatorData : public GlobalTableFunctionState {
  RepeatOperatorData() : current_count(0) {}
  std::atomic<idx_t> current_count;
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
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Repeat second parameter cannot be be less than 0"));
  }
  return std::make_unique<RepeatFunctionData>(inputs[0],
                                              NumericCast<idx_t>(repeat_count));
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
  output.data[0].Reference(bind_data.value, count_t(remaining));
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
  return bind_data.target_count == 0
           ? 100
           : 100.0 * double(state.current_count.load()) /
               double(bind_data.target_count);
}

static std::unique_ptr<NodeStatistics> RepeatCardinality(
  ClientContext& context, const FunctionData* bind_data_p) {
  auto& bind_data = downCast<RepeatFunctionData>(*bind_data_p);
  return std::make_unique<NodeStatistics>(bind_data.target_count,
                                          bind_data.target_count);
}

void RepeatTableFunction::RegisterFunction(BuiltinFunctions& set) {
  TableFunction repeat("repeat",
                       FunctionSignature()
                         .AddPositionalOnly("value", LogicalType::ANY)
                         .AddPositionalOnly("count", LogicalType::BIGINT),
                       RepeatFunction, RepeatBind, RepeatInit);
  repeat.cardinality = RepeatCardinality;
  repeat.stability = FunctionStability::CONSISTENT;
  repeat.table_scan_progress = RepeatProgress;
  set.AddFunction(repeat);
}

}  // namespace duckdb
