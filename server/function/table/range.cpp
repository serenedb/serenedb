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

#include "server/function/table/range.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/set.hpp"
#include "server/function/table/summary.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Range (integers)
//===--------------------------------------------------------------------===//
static void GetParameters(int64_t values[], idx_t value_count, hugeint_t& start,
                          hugeint_t& end, hugeint_t& increment) {
  if (value_count < 2) {
    // single argument: only the end is specified
    start = 0;
    end = values[0];
  } else {
    // two arguments: first two arguments are start and end
    start = values[0];
    end = values[1];
  }
  if (value_count < 3) {
    increment = 1;
  } else {
    increment = values[2];
  }
}

struct RangeFunctionBindData : public TableFunctionData {
  explicit RangeFunctionBindData(std::span<const Value> inputs,
                                 bool generate_series)
    : cardinality(0) {
    int64_t values[3];
    for (idx_t i = 0; i < inputs.size(); i++) {
      if (inputs[i].IsNull()) {
        return;
      }
      values[i] = inputs[i].GetValue<int64_t>();
    }
    hugeint_t start;
    hugeint_t end;
    hugeint_t increment;
    GetParameters(values, inputs.size(), start, end, increment);
    if (generate_series) {
      // generate_series has inclusive bounds on the RHS
      end += increment < 0 ? -1 : 1;
    }

    cardinality = Hugeint::Cast<idx_t>((end - start) / increment);
    if ((end - start) % increment != 0) {
      cardinality += 1;
    }
  }

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<RangeFunctionBindData>(*this);
  }

  idx_t cardinality;
};

template<bool GENERATE_SERIES, bool INTEGER_RESULT = false>
static std::unique_ptr<FunctionData> RangeFunctionBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  return_types.emplace_back(INTEGER_RESULT ? LogicalType::INTEGER
                                           : LogicalType::BIGINT);
  if (GENERATE_SERIES) {
    names.emplace_back("generate_series");
  } else {
    names.emplace_back("range");
  }
  if (input.inputs.empty() || input.inputs.size() > 3) {
    return nullptr;
  }
  return std::make_unique<RangeFunctionBindData>(input.inputs, GENERATE_SERIES);
}

//! Progress of a range used as a source (i.e. with a single input row)
struct RangeFunctionGlobalState : public GlobalTableFunctionState {
  //! The number of values of the input rows, and the number of values that were
  //! generated
  std::atomic<idx_t> total_values{0};
  std::atomic<idx_t> generated_values{0};
  bool source = false;
  idx_t max_threads = 1;
  idx_t morsel_size = STANDARD_VECTOR_SIZE;
  std::atomic<idx_t> next_index{0};

  idx_t MaxThreads() const override { return max_threads; }
};

static idx_t RangeMorselSize(
  ClientContext& context,
  optional_ptr<const OperatorPartitionInfo> partition_info) {
  if (!partition_info || !partition_info->RequiresBatchIndex() ||
      !partition_info->preferred_batch_size.IsValid() ||
      context.config.verify_parallelism) {
    return STANDARD_VECTOR_SIZE;
  }
  auto vector_count = (partition_info->preferred_batch_size.GetIndex() +
                       STANDARD_VECTOR_SIZE - 1) /
                      STANDARD_VECTOR_SIZE;
  return std::max<idx_t>(vector_count, 1) * STANDARD_VECTOR_SIZE;
}

static idx_t RangeMorselCount(idx_t count, idx_t morsel_size) {
  return std::max<idx_t>(1, count / morsel_size);
}

static bool NextRangeMorsel(std::atomic<idx_t>& next_index, idx_t morsel_size,
                            idx_t count, idx_t& begin, idx_t& end,
                            idx_t& batch_index) {
  auto start = next_index.fetch_add(morsel_size, std::memory_order_relaxed);
  auto morsel_idx = start / morsel_size;
  auto morsel_count = RangeMorselCount(count, morsel_size);
  if (start >= count || morsel_idx >= morsel_count) {
    return false;
  }
  begin = start;
  end = morsel_idx + 1 == morsel_count ? count : start + morsel_size;
  batch_index = morsel_idx;
  return true;
}

static std::unique_ptr<GlobalTableFunctionState> RangeFunctionGlobalInit(
  ClientContext& context, TableFunctionInitInput& input) {
  auto result = std::make_unique<RangeFunctionGlobalState>();
  if (input.bind_data) {
    auto cardinality =
      downCast<RangeFunctionBindData>(*input.bind_data).cardinality;
    result->source = true;
    result->morsel_size = RangeMorselSize(context, input.partition_info);
    result->max_threads = RangeMorselCount(cardinality, result->morsel_size);
  }
  return std::move(result);
}

static double RangeFunctionProgress(
  ClientContext& context, const FunctionData* bind_data,
  const GlobalTableFunctionState* global_state) {
  auto& state = downCast<RangeFunctionGlobalState>(*global_state);
  auto total = state.total_values.load(std::memory_order_relaxed);
  if (total == 0) {
    return 0;
  }
  auto generated = std::min<idx_t>(
    state.generated_values.load(std::memory_order_relaxed), total);
  return 100.0 * static_cast<double>(generated) / static_cast<double>(total);
}

struct RangeFunctionLocalState : public LocalTableFunctionState {
  explicit RangeFunctionLocalState(
    optional_ptr<GlobalTableFunctionState> global_state)
    : global_state(global_state
                     ? &downCast<RangeFunctionGlobalState>(*global_state)
                     : nullptr) {}

  optional_ptr<RangeFunctionGlobalState> global_state;

  bool initialized_row = false;
  bool empty_range = false;
  idx_t current_input_row = 0;
  idx_t current_idx = 0;

  hugeint_t start;
  hugeint_t end;
  hugeint_t increment;
  //! The number of values generated for the current input row
  idx_t row_count = 0;
  idx_t morsel_end = 0;
  idx_t batch_index = 0;

  std::vector<Vector> casted_parameters;
  std::vector<VectorIterator<int64_t>> parameters;
};

static std::unique_ptr<LocalTableFunctionState> RangeFunctionLocalInit(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState* global_state) {
  return std::make_unique<RangeFunctionLocalState>(global_state);
}

static void ReadRangeParameters(DataChunk& input,
                                RangeFunctionLocalState& state) {
  if (input.ColumnCount() > 3) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported parameter count for range function"));
  }
  state.parameters.clear();
  state.casted_parameters.clear();
  state.parameters.reserve(input.ColumnCount());
  state.casted_parameters.reserve(input.ColumnCount());
  for (auto& column : input.data) {
    if (column.GetType().id() == LogicalTypeId::BIGINT) {
      state.parameters.emplace_back(column);
      continue;
    }
    state.casted_parameters.emplace_back(LogicalType::BIGINT, input.size());
    VectorOperations::DefaultCast(column, state.casted_parameters.back(),
                                  input.size());
    state.parameters.emplace_back(state.casted_parameters.back());
  }
}

template<bool GENERATE_SERIES>
static void GenerateRangeParameters(idx_t row_id,
                                    RangeFunctionLocalState& result) {
  int64_t values[3];
  for (idx_t c = 0; c < result.parameters.size(); c++) {
    auto entry = result.parameters[c][row_id];
    if (!entry.IsValid()) {
      result.start = GENERATE_SERIES ? 1 : 0;
      result.end = 0;
      result.increment = 1;
      result.row_count = 0;
      return;
    }
    values[c] = entry.GetValue();
  }
  GetParameters(values, result.parameters.size(), result.start, result.end,
                result.increment);
  if (result.increment == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("interval cannot be 0!"));
  }
  result.empty_range = false;
  if (result.start > result.end && result.increment > 0) {
    result.empty_range = true;
  }
  if (result.start < result.end && result.increment < 0) {
    result.empty_range = true;
  }
  if (GENERATE_SERIES) {
    // generate_series has inclusive bounds on the RHS
    if (result.increment < 0) {
      result.end = result.end - 1;
    } else {
      result.end = result.end + 1;
    }
  }
  if (result.empty_range) {
    result.row_count = 0;
  } else {
    auto difference = result.end - result.start;
    auto row_count = difference / result.increment;
    if (difference % result.increment != 0) {
      row_count += 1;
    }
    if (!Hugeint::TryCast<idx_t>(row_count, result.row_count)) {
      result.row_count = std::numeric_limits<idx_t>::max();
    }
  }
}

static OperatorResultType RangeSourceFunction(RangeFunctionLocalState& state,
                                              DataChunk& output) {
  auto& global_state = *state.global_state;
  if (state.empty_range) {
    return OperatorResultType::NEED_MORE_INPUT;
  }
  if (state.current_idx >= state.morsel_end &&
      !NextRangeMorsel(global_state.next_index, global_state.morsel_size,
                       state.row_count, state.current_idx, state.morsel_end,
                       state.batch_index)) {
    return OperatorResultType::NEED_MORE_INPUT;
  }
  hugeint_t current_value =
    state.start +
    state.increment * UnsafeNumericCast<int64_t>(state.current_idx);
  int64_t current_value_i64;
  if (!Hugeint::TryCast<int64_t>(current_value, current_value_i64)) {
    return OperatorResultType::NEED_MORE_INPUT;
  }
  auto count =
    std::min<idx_t>(state.morsel_end - state.current_idx, STANDARD_VECTOR_SIZE);
  output.data[0].Sequence(current_value_i64,
                          Hugeint::Cast<int64_t>(state.increment), count);
  state.current_idx += count;
  global_state.generated_values.fetch_add(count, std::memory_order_relaxed);
  return OperatorResultType::HAVE_MORE_OUTPUT;
}

template<bool GENERATE_SERIES>
static OperatorResultType RangeFunction(ExecutionContext& context,
                                        TableFunctionInput& data_p,
                                        DataChunk& input, DataChunk& output) {
  auto& state = downCast<RangeFunctionLocalState>(*data_p.local_state);
  if (state.global_state && state.global_state->source) {
    if (!state.initialized_row) {
      ReadRangeParameters(input, state);
      GenerateRangeParameters<GENERATE_SERIES>(0, state);
      state.initialized_row = true;
      state.current_idx = 0;
      state.morsel_end = 0;
      idx_t expected = 0;
      state.global_state->total_values.compare_exchange_strong(expected,
                                                               state.row_count);
    }
    return RangeSourceFunction(state, output);
  }
  while (true) {
    if (!state.initialized_row) {
      // initialize for the current input row
      if (state.current_input_row >= input.size()) {
        // ran out of rows
        state.current_input_row = 0;
        state.initialized_row = false;
        return OperatorResultType::NEED_MORE_INPUT;
      }
      if (state.current_input_row == 0) {
        ReadRangeParameters(input, state);
      }
      GenerateRangeParameters<GENERATE_SERIES>(state.current_input_row, state);
      state.initialized_row = true;
      state.current_idx = 0;
      if (state.global_state) {
        state.global_state->total_values.fetch_add(state.row_count,
                                                   std::memory_order_relaxed);
      }
    }
    if (state.empty_range) {
      // empty range
      state.current_input_row++;
      state.initialized_row = false;
      return OperatorResultType::HAVE_MORE_OUTPUT;
    }
    auto increment = state.increment;
    auto end = state.end;
    hugeint_t current_value =
      state.start + increment * UnsafeNumericCast<int64_t>(state.current_idx);
    int64_t current_value_i64;
    if (!Hugeint::TryCast<int64_t>(current_value, current_value_i64)) {
      // move to next row
      state.current_input_row++;
      state.initialized_row = false;
      continue;
    }
    int64_t offset = increment < 0 ? 1 : -1;
    idx_t remaining = std::min<idx_t>(
      Hugeint::Cast<idx_t>((end - current_value + (increment + offset)) /
                           increment),
      STANDARD_VECTOR_SIZE);
    // set the result vector as a sequence vector
    output.data[0].Sequence(current_value_i64,
                            Hugeint::Cast<int64_t>(increment), remaining);
    // increment the index pointer by the remaining count
    state.current_idx += remaining;
    if (remaining == 0) {
      // move to next row
      state.current_input_row++;
      state.initialized_row = false;
      continue;
    }
    if (state.global_state) {
      state.global_state->generated_values.fetch_add(remaining,
                                                     std::memory_order_relaxed);
    }
    return OperatorResultType::HAVE_MORE_OUTPUT;
  }
}

static OperatorPartitionData RangeGetPartitionData(
  ClientContext& context, TableFunctionGetPartitionInput& input) {
  return OperatorPartitionData(
    downCast<RangeFunctionLocalState>(*input.local_state).batch_index);
}

std::unique_ptr<NodeStatistics> RangeCardinality(
  ClientContext& context, const FunctionData* bind_data_p) {
  if (!bind_data_p) {
    return nullptr;
  }
  auto& bind_data = downCast<RangeFunctionBindData>(*bind_data_p);
  return std::make_unique<NodeStatistics>(bind_data.cardinality,
                                          bind_data.cardinality);
}

//===--------------------------------------------------------------------===//
// Range (timestamp)
//===--------------------------------------------------------------------===//
optional_idx RangeTableFunction::EstimateRows(int64_t start, int64_t end,
                                              interval_t step) {
  int64_t step_micros;
  if (!Interval::TryGetMicro(step, step_micros) || step_micros == 0) {
    return optional_idx();
  }
  const auto steps =
    (hugeint_t(end) - hugeint_t(start)) / hugeint_t(step_micros);
  return static_cast<idx_t>(std::max(steps, hugeint_t(1)));
}

struct RangeDateTimeBindData : public TableFunctionData {
  RangeDateTimeBindData(std::span<const Value> inputs, bool generate_series) {
    timestamp_t bounds[2];
    interval_t step;
    for (idx_t i = 0; i < inputs.size(); i++) {
      if (inputs[i].IsNull()) {
        return;
      }
      if (i >= 2) {
        step = inputs[i].GetValue<interval_t>();
      } else {
        bounds[i] = inputs[i].GetValue<timestamp_t>();
      }
    }
    if (!TryCountSequence(bounds[0], bounds[1], step, generate_series)) {
      estimate = RangeTableFunction::EstimateRows(bounds[0].value,
                                                  bounds[1].value, step);
    }
  }

  bool TryCountSequence(timestamp_t start_p, timestamp_t end_p, interval_t step,
                        bool inclusive) {
    if (!start_p.IsFinite() || !end_p.IsFinite() || step.months != 0) {
      return false;
    }
    if ((step.days > 0 && step.micros < 0) ||
        (step.days < 0 && step.micros > 0)) {
      return false;
    }
    hugeint_t step_value =
      hugeint_t(step.days) * hugeint_t(Interval::MICROS_PER_DAY) +
      hugeint_t(step.micros);
    if (step_value == 0 ||
        !Hugeint::TryCast<int64_t>(step_value, step_micros)) {
      return false;
    }
    hugeint_t delta = hugeint_t(end_p.value) - hugeint_t(start_p.value);
    hugeint_t abs_step = step_value;
    if (step_value < 0) {
      delta = -delta;
      abs_step = -step_value;
    }
    hugeint_t rows = 0;
    if (inclusive && delta >= 0) {
      rows = delta / abs_step + 1;
    } else if (!inclusive && delta > 0) {
      rows = (delta - 1) / abs_step + 1;
    }
    if (!Hugeint::TryCast<idx_t>(rows, count)) {
      return false;
    }
    start = start_p;
    sequenced = true;
    return true;
  }

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<RangeDateTimeBindData>(*this);
  }

  optional_idx estimate;
  bool sequenced = false;
  timestamp_t start;
  int64_t step_micros = 0;
  idx_t count = 0;
};

template<bool GENERATE_SERIES>
static std::unique_ptr<FunctionData> RangeDateTimeBind(
  ClientContext& context, TableFunctionBindInput& input,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  return_types.push_back(LogicalType::TIMESTAMP);
  if (GENERATE_SERIES) {
    names.emplace_back("generate_series");
  } else {
    names.emplace_back("range");
  }
  if (input.inputs.size() != 3) {
    return nullptr;
  }
  return std::make_unique<RangeDateTimeBindData>(input.inputs, GENERATE_SERIES);
}

std::unique_ptr<NodeStatistics> RangeDateTimeCardinality(
  ClientContext& context, const FunctionData* bind_data_p) {
  if (!bind_data_p) {
    return nullptr;
  }
  auto& bind_data = downCast<RangeDateTimeBindData>(*bind_data_p);
  if (bind_data.sequenced) {
    return std::make_unique<NodeStatistics>(bind_data.count, bind_data.count);
  }
  return bind_data.estimate.IsValid()
           ? std::make_unique<NodeStatistics>(bind_data.estimate.GetIndex())
           : nullptr;
}

//! Progress of a timestamp range used as a source (i.e. with a single input
//! row)
struct RangeDateTimeGlobalState : public GlobalTableFunctionState {
  //! The bounds of the range, and the timestamp that is generated next
  std::atomic<int64_t> start{0};
  std::atomic<int64_t> end{0};
  std::atomic<int64_t> current{0};

  bool sequenced = false;
  timestamp_t sequence_start;
  int64_t step_micros = 0;
  idx_t count = 0;
  idx_t morsel_size = STANDARD_VECTOR_SIZE;
  idx_t max_threads = 1;
  std::atomic<idx_t> next_index{0};
  std::atomic<idx_t> generated{0};

  idx_t MaxThreads() const override { return max_threads; }

  void Initialize(timestamp_t start_p, timestamp_t end_p) {
    start.store(start_p.value, std::memory_order_relaxed);
    end.store(end_p.value, std::memory_order_relaxed);
    current.store(start_p.value, std::memory_order_relaxed);
  }
};

static std::unique_ptr<GlobalTableFunctionState> RangeDateTimeGlobalInit(
  ClientContext& context, TableFunctionInitInput& input) {
  auto result = std::make_unique<RangeDateTimeGlobalState>();
  if (input.bind_data) {
    auto& bind_data = downCast<RangeDateTimeBindData>(*input.bind_data);
    if (bind_data.sequenced) {
      result->sequenced = true;
      result->sequence_start = bind_data.start;
      result->step_micros = bind_data.step_micros;
      result->count = bind_data.count;
      result->morsel_size = RangeMorselSize(context, input.partition_info);
      result->max_threads =
        RangeMorselCount(result->count, result->morsel_size);
    }
  }
  return std::move(result);
}

static double RangeDateTimeProgress(
  ClientContext& context, const FunctionData* bind_data,
  const GlobalTableFunctionState* global_state) {
  auto& state = downCast<RangeDateTimeGlobalState>(*global_state);
  if (state.sequenced) {
    if (state.count == 0) {
      return 0;
    }
    auto generated = std::min<idx_t>(
      state.generated.load(std::memory_order_relaxed), state.count);
    return 100.0 * static_cast<double>(generated) /
           static_cast<double>(state.count);
  }
  auto start = static_cast<double>(state.start.load(std::memory_order_relaxed));
  auto range =
    static_cast<double>(state.end.load(std::memory_order_relaxed)) - start;
  if (range == 0) {
    return 0;
  }
  auto fraction =
    (static_cast<double>(state.current.load(std::memory_order_relaxed)) -
     start) /
    range;
  return 100.0 * std::max<double>(0.0, std::min<double>(1.0, fraction));
}

struct RangeDateTimeLocalState : public LocalTableFunctionState {
  explicit RangeDateTimeLocalState(
    optional_ptr<GlobalTableFunctionState> global_state)
    : global_state(global_state
                     ? &downCast<RangeDateTimeGlobalState>(*global_state)
                     : nullptr) {}

  optional_ptr<RangeDateTimeGlobalState> global_state;

  bool initialized_row = false;
  bool inclusive_bound;
  bool greater_than_check;
  bool empty_range = false;
  idx_t current_input_row = 0;
  timestamp_t current_state;

  timestamp_t start;
  timestamp_t end;
  interval_t increment;

  idx_t current_idx = 0;
  idx_t morsel_end = 0;
  idx_t batch_index = 0;

  bool Finished(timestamp_t current_value) const {
    if (greater_than_check) {
      if (inclusive_bound) {
        return current_value > end;
      } else {
        return current_value >= end;
      }
    } else {
      if (inclusive_bound) {
        return current_value < end;
      } else {
        return current_value <= end;
      }
    }
  }
};

template<bool GENERATE_SERIES>
static void GenerateRangeDateTimeParameters(DataChunk& input, idx_t row_id,
                                            RangeDateTimeLocalState& result) {
  input.Flatten();

  // The local state is reused for every input row, so empty_range must be reset
  // here. Without this it is only ever set to true and never back to false, so
  // once ONE row produces an empty range every subsequent row is treated as
  // empty and silently emits nothing. The integer overload
  // (GenerateRangeParameters) already resets it, which is why only the
  // timestamp overload was affected.
  result.empty_range = false;

  for (idx_t c = 0; c < input.ColumnCount(); c++) {
    if (FlatVector::IsNull(input.data[c], row_id)) {
      result.start = timestamp_t(0);
      result.end = timestamp_t(0);
      result.increment = interval_t();
      result.greater_than_check = true;
      result.inclusive_bound = false;
      return;
    }
  }

  result.start = FlatVector::GetValue<timestamp_t>(input.data[0], row_id);
  result.end = FlatVector::GetValue<timestamp_t>(input.data[1], row_id);
  result.increment = FlatVector::GetValue<interval_t>(input.data[2], row_id);

  // Infinities either cause errors or infinite loops, so just ban them
  if (!result.start.IsFinite() || !result.end.IsFinite()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("RANGE with infinite bounds is not supported"));
  }

  constexpr interval_t ZERO{0, 0, 0};
  if (result.increment == ZERO) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("interval cannot be 0!"));
  }
  if (result.increment > ZERO) {
    result.greater_than_check = true;
    if (result.start > result.end) {
      result.empty_range = true;
    }
  } else {
    result.greater_than_check = false;
    if (result.start < result.end) {
      result.empty_range = true;
    }
  }
  result.inclusive_bound = GENERATE_SERIES;
}

static std::unique_ptr<LocalTableFunctionState> RangeDateTimeLocalInit(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState* global_state) {
  return std::make_unique<RangeDateTimeLocalState>(global_state);
}

static OperatorResultType RangeDateTimeSequence(RangeDateTimeLocalState& state,
                                                DataChunk& output) {
  auto& global_state = *state.global_state;
  if (state.current_idx >= state.morsel_end &&
      !NextRangeMorsel(global_state.next_index, global_state.morsel_size,
                       global_state.count, state.current_idx, state.morsel_end,
                       state.batch_index)) {
    return OperatorResultType::NEED_MORE_INPUT;
  }
  auto count =
    std::min<idx_t>(state.morsel_end - state.current_idx, STANDARD_VECTOR_SIZE);
  auto value = Hugeint::Cast<int64_t>(
    hugeint_t(global_state.sequence_start.value) +
    hugeint_t(global_state.step_micros) * hugeint_t(state.current_idx));
  auto result_data = FlatVector::ScatterWriter<timestamp_t>(output.data[0]);
  for (idx_t i = 0; i < count; i++) {
    result_data[i] = timestamp_t(value);
    if (i + 1 < count) {
      value += global_state.step_micros;
    }
  }
  output.SetChildCardinality(count);
  state.current_idx += count;
  global_state.generated.fetch_add(count, std::memory_order_relaxed);
  return OperatorResultType::HAVE_MORE_OUTPUT;
}

template<bool GENERATE_SERIES>
static OperatorResultType RangeDateTimeFunction(ExecutionContext& context,
                                                TableFunctionInput& data_p,
                                                DataChunk& input,
                                                DataChunk& output) {
  auto& state = downCast<RangeDateTimeLocalState>(*data_p.local_state);
  if (state.global_state && state.global_state->sequenced) {
    return RangeDateTimeSequence(state, output);
  }
  while (true) {
    if (!state.initialized_row) {
      // initialize for the current input row
      if (state.current_input_row >= input.size()) {
        // ran out of rows
        state.current_input_row = 0;
        state.initialized_row = false;
        return OperatorResultType::NEED_MORE_INPUT;
      }
      GenerateRangeDateTimeParameters<GENERATE_SERIES>(
        input, state.current_input_row, state);
      state.initialized_row = true;
      state.current_state = state.start;
      if (state.global_state) {
        state.global_state->Initialize(state.start, state.end);
      }
    }
    if (state.empty_range) {
      // empty range
      state.current_input_row++;
      state.initialized_row = false;
      return OperatorResultType::HAVE_MORE_OUTPUT;
    }
    idx_t size = 0;
    auto result_data = FlatVector::ScatterWriter<timestamp_t>(output.data[0]);
    while (true) {
      if (state.Finished(state.current_state)) {
        break;
      }
      if (size >= STANDARD_VECTOR_SIZE) {
        break;
      }
      result_data[size] = state.current_state;
      size++;
      state.current_state =
        AddOperator::Operation<timestamp_t, interval_t, timestamp_t>(
          state.current_state, state.increment);
    }
    if (size == 0) {
      // move to next row
      state.current_input_row++;
      state.initialized_row = false;
      continue;
    }
    output.SetChildCardinality(size);
    if (state.global_state) {
      state.global_state->current.store(state.current_state.value,
                                        std::memory_order_relaxed);
    }
    return OperatorResultType::HAVE_MORE_OUTPUT;
  }
}

static OperatorPartitionData RangeDateTimeGetPartitionData(
  ClientContext& context, TableFunctionGetPartitionInput& input) {
  return OperatorPartitionData(
    downCast<RangeDateTimeLocalState>(*input.local_state).batch_index);
}

void RangeTableFunction::RegisterFunction(BuiltinFunctions& set) {
  TableFunctionSet range("range");

  const auto stop_only =
    FunctionSignature().AddPositionalOnly("stop", LogicalType::BIGINT);
  const auto start_stop = FunctionSignature()
                            .AddPositionalOnly("start", LogicalType::BIGINT)
                            .AddPositionalOnly("stop", LogicalType::BIGINT);
  auto start_stop_step = start_stop;
  start_stop_step.AddPositionalOnly("step", LogicalType::BIGINT);
  const auto timestamps = FunctionSignature()
                            .AddPositionalOnly("start", LogicalType::TIMESTAMP)
                            .AddPositionalOnly("stop", LogicalType::TIMESTAMP)
                            .AddPositionalOnly("step", LogicalType::INTERVAL);

  TableFunction range_function(stop_only, nullptr, RangeFunctionBind<false>,
                               RangeFunctionGlobalInit, RangeFunctionLocalInit);
  range_function.table_scan_progress = RangeFunctionProgress;
  range_function.in_out_function = RangeFunction<false>;
  range_function.cardinality = RangeCardinality;
  range_function.stability = FunctionStability::CONSISTENT;
  range_function.get_partition_data = RangeGetPartitionData;
  range_function.return_type = TableFunctionReturnType::SET_RETURNING_FUNCTION;

  // single argument range: (end) - implicit start = 0 and increment = 1
  range.AddFunction(range_function);
  // two arguments range: (start, end) - implicit increment = 1
  range_function.GetSignature() = start_stop;
  range.AddFunction(range_function);
  // three arguments range: (start, end, increment)
  range_function.GetSignature() = start_stop_step;
  range.AddFunction(range_function);
  TableFunction range_in_out(timestamps, nullptr, RangeDateTimeBind<false>,
                             RangeDateTimeGlobalInit, RangeDateTimeLocalInit);
  range_in_out.table_scan_progress = RangeDateTimeProgress;
  range_in_out.in_out_function = RangeDateTimeFunction<false>;
  range_in_out.cardinality = RangeDateTimeCardinality;
  range_in_out.stability = FunctionStability::CONSISTENT;
  range_in_out.get_partition_data = RangeDateTimeGetPartitionData;
  range_in_out.return_type = TableFunctionReturnType::SET_RETURNING_FUNCTION;
  range.AddFunction(range_in_out);
  set.AddFunction(range);
  TableFunctionSet range_st("range_st");
  range_st.functions = range.functions;
  range_st.ApplyToFunctions(
    [](TableFunction& function) { function.get_partition_data = nullptr; });
  set.AddFunction(std::move(range_st));
  // generate_series: similar to range, but inclusive instead of exclusive
  // bounds on the RHS
  TableFunctionSet generate_series("generate_series");
  range_function.bind = RangeFunctionBind<true>;
  range_function.in_out_function = RangeFunction<true>;
  range_function.return_type = TableFunctionReturnType::SET_RETURNING_FUNCTION;
  range_function.GetSignature() = stop_only;
  generate_series.AddFunction(range_function);
  range_function.GetSignature() = start_stop;
  generate_series.AddFunction(range_function);
  range_function.GetSignature() = start_stop_step;
  generate_series.AddFunction(range_function);
  // integer arguments generate integers, as in PostgreSQL
  range_function.bind = RangeFunctionBind<true, true>;
  range_function.GetSignature() =
    FunctionSignature()
      .AddPositionalOnly("start", LogicalType::INTEGER)
      .AddPositionalOnly("stop", LogicalType::INTEGER);
  generate_series.AddFunction(range_function);
  range_function.GetSignature().AddPositionalOnly("step", LogicalType::INTEGER);
  generate_series.AddFunction(range_function);
  TableFunction generate_series_in_out(
    timestamps, nullptr, RangeDateTimeBind<true>, RangeDateTimeGlobalInit,
    RangeDateTimeLocalInit);
  generate_series_in_out.table_scan_progress = RangeDateTimeProgress;
  generate_series_in_out.in_out_function = RangeDateTimeFunction<true>;
  generate_series_in_out.cardinality = RangeDateTimeCardinality;
  generate_series_in_out.stability = FunctionStability::CONSISTENT;
  generate_series_in_out.get_partition_data = RangeDateTimeGetPartitionData;
  generate_series_in_out.return_type =
    TableFunctionReturnType::SET_RETURNING_FUNCTION;
  generate_series.AddFunction(generate_series_in_out);
  set.AddFunction(generate_series);
}

void RegisterTableFunctions(BuiltinFunctions& builtins) {
  GlobTableFunction::RegisterFunction(builtins);
  RangeTableFunction::RegisterFunction(builtins);
  RepeatTableFunction::RegisterFunction(builtins);
  SummaryTableFunction::RegisterFunction(builtins);
  UnnestTableFunction::RegisterFunction(builtins);
  RepeatRowTableFunction::RegisterFunction(builtins);
  CSVSnifferFunction::RegisterFunction(builtins);
  ReadBlobFunction::RegisterFunction(builtins);
  ReadTextFunction::RegisterFunction(builtins);
  QueryTableFunction::RegisterFunction(builtins);
}

}  // namespace duckdb
