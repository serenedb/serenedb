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

#include "server/execution/filter/limit_percent.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include <algorithm>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/filter/limit.hpp"

namespace duckdb {

PhysicalLimitPercent::PhysicalLimitPercent(PhysicalPlan& physical_plan,
                                           std::vector<LogicalType> types,
                                           BoundLimitNode limit_val_p,
                                           BoundLimitNode offset_val_p,
                                           idx_t estimated_cardinality)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::LIMIT_PERCENT,
                     std::move(types), estimated_cardinality),
    limit_val(std::move(limit_val_p)),
    offset_val(std::move(offset_val_p)) {
  D_ASSERT(limit_val.Type() == LimitNodeType::CONSTANT_PERCENTAGE ||
           limit_val.Type() == LimitNodeType::EXPRESSION_PERCENTAGE);
}
//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class LimitPercentGlobalState : public GlobalSinkState {
 public:
  explicit LimitPercentGlobalState(ClientContext& context,
                                   const PhysicalLimitPercent& op)
    : current_offset(0), data(context, op.GetTypes()) {
    switch (op.limit_val.Type()) {
      case LimitNodeType::CONSTANT_PERCENTAGE:
        this->limit_percent = op.limit_val.GetConstantPercentage();
        this->is_limit_set = true;
        break;
      case LimitNodeType::EXPRESSION_PERCENTAGE:
        this->is_limit_set = false;
        break;
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Unsupported type for limit value in PhysicalLimitPercent"));
    }
    switch (op.offset_val.Type()) {
      case LimitNodeType::CONSTANT_VALUE:
        this->offset = op.offset_val.GetConstantValue();
        break;
      case LimitNodeType::UNSET:
        this->offset = 0;
        break;
      case LimitNodeType::EXPRESSION_VALUE:
        break;
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Unsupported type for offset value in PhysicalLimitPercent"));
    }
  }

  bool is_limit_set = false;
  idx_t current_offset;
  double limit_percent;
  optional_idx offset;
  ColumnDataCollection data;
};

std::unique_ptr<GlobalSinkState> PhysicalLimitPercent::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<LimitPercentGlobalState>(context, *this);
}

SinkResultType PhysicalLimitPercent::Sink(ExecutionContext& context,
                                          DataChunk& chunk,
                                          OperatorSinkInput& input) const {
  D_ASSERT(chunk.size() > 0);
  auto& state = downCast<LimitPercentGlobalState>(input.global_state);
  auto& limit_percent = state.limit_percent;
  auto& offset = state.offset;

  // get the next chunk from the child
  if (!state.is_limit_set) {
    Value val = PhysicalLimit::GetDelimiter(
      context, chunk, limit_val.GetPercentageExpression());
    if (!val.IsNull()) {
      limit_percent = val.GetValue<double>();
    } else {
      limit_percent = 100.0;
    }
    if (Value::IsNan(limit_percent) || limit_percent < 0 ||
        limit_percent > 100) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE),
        ERR_MSG("Limit percent out of range, should be between 0% and 100%"));
    }
    state.is_limit_set = true;
  }
  if (!state.offset.IsValid()) {
    Value val = PhysicalLimit::GetDelimiter(context, chunk,
                                            offset_val.GetValueExpression());
    offset = PhysicalLimit::GetLimitValue(val, 0);
  }

  if (!PhysicalLimit::HandleOffset(chunk, state.current_offset,
                                   offset.GetIndex(),
                                   std::numeric_limits<idx_t>::max())) {
    return SinkResultType::NEED_MORE_INPUT;
  }

  state.data.Append(chunk);
  return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class LimitPercentOperatorState : public GlobalSourceState {
 public:
  explicit LimitPercentOperatorState(const PhysicalLimitPercent& op)
    : limit_validated(false), current_offset(0) {
    D_ASSERT(op.sink_state);
    auto& gstate = downCast<LimitPercentGlobalState>(*op.sink_state);
    gstate.data.InitializeScan(scan_state);
  }

  std::atomic<bool> finished{false};
  std::atomic<bool> limit_validated;
  ColumnDataScanState scan_state;
  optional_idx limit;
  idx_t current_offset;
  //! The number of rows that will be emitted, the rows scanned so far and
  //! whether the source finished
  std::atomic<idx_t> total_rows{0};
  std::atomic<idx_t> scanned_rows{0};
};

std::unique_ptr<GlobalSourceState> PhysicalLimitPercent::GetGlobalSourceState(
  ClientContext& context) const {
  return std::make_unique<LimitPercentOperatorState>(*this);
}

ProgressData PhysicalLimitPercent::GetProgress(
  ClientContext& context, GlobalSourceState& gstate) const {
  auto& state = downCast<LimitPercentOperatorState>(gstate);
  if (state.finished.load(std::memory_order_relaxed)) {
    return ProgressData{1.0, 1.0, false};
  }
  auto total_rows = state.total_rows.load(std::memory_order_relaxed);
  if (total_rows == 0) {
    return ProgressData{0.0, 1.0, false};
  }
  auto scanned_rows = std::min<idx_t>(
    state.scanned_rows.load(std::memory_order_relaxed), total_rows);
  return ProgressData{double(scanned_rows), double(total_rows), false};
}

void PhysicalLimitPercent::SourceFinished(ClientContext& context,
                                          GlobalSourceState& gstate) const {
  auto& state = downCast<LimitPercentOperatorState>(gstate);
  if (state.limit_validated.load(std::memory_order_relaxed)) {
    state.finished.store(true, std::memory_order_relaxed);
  }
}

SourceResultType PhysicalLimitPercent::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& gstate = downCast<LimitPercentGlobalState>(*sink_state);
  auto& state = downCast<LimitPercentOperatorState>(input.global_state);
  auto& percent_limit = gstate.limit_percent;
  auto& offset = gstate.offset;
  auto& limit = state.limit;
  auto& current_offset = state.current_offset;

  if (!limit.IsValid()) {
    if (!gstate.is_limit_set) {
      // no limit value and we have not set limit_percent
      // we are running LIMIT % with a subquery over an empty table
      D_ASSERT(gstate.data.Count() == 0);
      state.limit_validated.store(true, std::memory_order_relaxed);
      return SourceResultType::FINISHED;
    }
    idx_t count = gstate.data.Count();
    if (count > 0) {
      count += offset.GetIndex();
    }
    auto limit_percentage = idx_t(percent_limit / 100.0 * double(count));
    if (limit_percentage > count) {
      limit = count;
    } else {
      limit = idx_t(limit_percentage);
    }
    state.total_rows.store(
      std::min<idx_t>(limit.GetIndex(), gstate.data.Count()),
      std::memory_order_relaxed);
    state.limit_validated.store(true, std::memory_order_relaxed);
    if (limit == 0) {
      return SourceResultType::FINISHED;
    }
  }

  if (current_offset >= limit.GetIndex()) {
    return SourceResultType::FINISHED;
  }
  if (!gstate.data.Scan(state.scan_state, chunk)) {
    return SourceResultType::FINISHED;
  }

  PhysicalLimit::HandleOffset(chunk, current_offset, 0, limit.GetIndex());
  state.scanned_rows.store(current_offset, std::memory_order_relaxed);

  return SourceResultType::HAVE_MORE_OUTPUT;
}

InsertionOrderPreservingMap<std::string> PhysicalLimitPercent::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  if (limit_val.Type() == LimitNodeType::CONSTANT_PERCENTAGE) {
    result["Limit"] =
      absl::StrFormat("%f%%", limit_val.GetConstantPercentage());
  }
  if (offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
    auto offset = offset_val.GetConstantValue();
    if (offset > 0) {
      result["Offset"] = absl::StrCat(offset);
    }
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
