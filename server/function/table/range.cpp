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

#include <algorithm>
#include <atomic>
#include <limits>
#include <optional>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/progress_data.hpp"
#include "server/function/series.hpp"
#include "server/function/set.hpp"
#include "server/function/table/summary.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {
namespace {

[[noreturn]] void ThrowNoStep(bool inclusive) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("the step of ", inclusive ? "generate_series" : "range",
            "() must not be 0"));
}

struct SeriesBindData : public TableFunctionData {
  std::optional<Series> series;
  optional_idx estimate;
};

struct SeriesGlobalState final : public GlobalTableFunctionState {
  idx_t MaxThreads() const override { return series ? Morsels() : 1; }

  idx_t Morsels() const {
    return std::max<idx_t>(1, series->count / morsel_size);
  }

  bool NextMorsel(idx_t& begin, idx_t& end, idx_t& morsel) {
    begin = next_index.fetch_add(morsel_size, std::memory_order_relaxed);
    morsel = begin / morsel_size;
    if (begin >= series->count || morsel >= Morsels()) {
      return false;
    }
    end = morsel + 1 == Morsels() ? series->count : begin + morsel_size;
    return true;
  }

  std::optional<Series> series;
  idx_t morsel_size = STANDARD_VECTOR_SIZE;
  std::atomic<idx_t> next_index{0};
  std::atomic<idx_t> total{0};
  std::atomic<idx_t> generated{0};
};

template<typename T>
class IntegerSeries {
 public:
  struct Zone {
    explicit Zone(ClientContext&) {}
  };

  static LogicalType Type() {
    return std::is_same_v<T, int32_t> ? LogicalType::INTEGER
                                      : LogicalType::BIGINT;
  }

  static bool KnowsBounds(idx_t inputs) { return inputs >= 1 && inputs <= 3; }

  static void Bind(std::span<const Value> inputs, bool inclusive,
                   SeriesBindData& bind_data) {
    int64_t values[3];
    for (idx_t i = 0; i < inputs.size(); i++) {
      if (inputs[i].IsNull()) {
        bind_data.series.emplace();
        return;
      }
      values[i] = inputs[i].GetValue<int64_t>();
    }
    const auto series = SeriesOf({values, inputs.size()}, inclusive);
    if (series.step != 0) {
      bind_data.series = series;
    }
  }

  static void Emit(const Series& series, idx_t from, idx_t size,
                   DataChunk& output) {
    output.data[0].Sequence(series.At(from), series.step, size);
  }

  explicit IntegerSeries(const Zone*) {}

  void Read(DataChunk& input) {
    if (input.ColumnCount() > 3) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unsupported parameter count for range function"));
    }
    _columns.clear();
    _casted.clear();
    _casted.reserve(input.ColumnCount());
    for (auto& column : input.data) {
      if (column.GetType().id() == LogicalTypeId::BIGINT) {
        _columns.emplace_back(column);
        continue;
      }
      _casted.emplace_back(LogicalType::BIGINT, input.size());
      VectorOperations::DefaultCast(column, _casted.back(), input.size());
      _columns.emplace_back(_casted.back());
    }
  }

  idx_t Open(idx_t row, bool inclusive) {
    _next = 0;
    _series = {};
    int64_t values[3];
    for (idx_t i = 0; i < _columns.size(); i++) {
      const auto entry = _columns[i][row];
      if (!entry.IsValid()) {
        return 0;
      }
      values[i] = entry.GetValue();
    }
    _series = SeriesOf({values, _columns.size()}, inclusive);
    if (_series.step == 0) {
      ThrowNoStep(inclusive);
    }
    return _series.count;
  }

  idx_t Next(DataChunk& output) {
    const auto size =
      std::min<idx_t>(_series.count - _next, STANDARD_VECTOR_SIZE);
    if (size != 0) {
      Emit(_series, _next, size, output);
      _next += size;
    }
    return size;
  }

 private:
  static Series SeriesOf(std::span<const int64_t> values, bool inclusive) {
    return Series::Of(values.size() > 1 ? values[0] : 0,
                      values.size() > 1 ? values[1] : values[0],
                      values.size() > 2 ? values[2] : 1, inclusive);
  }

  std::vector<VectorIterator<int64_t>> _columns;
  std::vector<Vector> _casted;
  Series _series;
  idx_t _next = 0;
};

template<typename STEP>
class TimestampSeries {
 public:
  using T = STEP::Type;
  using Zone = STEP::Zone;

  static LogicalType Type() {
    return std::is_same_v<T, timestamp_t> ? LogicalType::TIMESTAMP
                                          : LogicalType::TIMESTAMP_TZ;
  }

  static bool KnowsBounds(idx_t inputs) {
    return inputs == 3 || std::is_same_v<STEP, ZonedStep>;
  }

  static void Bind(std::span<const Value> inputs, bool inclusive,
                   SeriesBindData& bind_data) {
    if (inputs.size() != 3 ||
        absl::c_any_of(inputs, [](const Value& v) { return v.IsNull(); })) {
      return;
    }
    const auto start = inputs[0].GetValue<T>();
    const auto end = inputs[1].GetValue<T>();
    const auto step = inputs[2].GetValue<interval_t>();
    bind_data.series = TryEvenSeries<STEP>(start, end, step, inclusive);
    if (!bind_data.series) {
      bind_data.estimate = Estimate(start, end, step);
    }
  }

  static void Emit(const Series& series, idx_t from, idx_t size,
                   DataChunk& output) {
    series.Write(from, size,
                 FlatVector::GetDataMutable<int64_t>(output.data[0]));
    output.SetChildCardinality(size);
  }

  explicit TimestampSeries(const Zone* zone) : _add{zone} {}

  void Read(DataChunk& input) {
    _starts.emplace(input.data[0]);
    _ends.emplace(input.data[1]);
    _steps.emplace(input.data[2]);
  }

  idx_t Open(idx_t row, bool inclusive) {
    _next = 0;
    _series.emplace();
    const auto start = (*_starts)[row];
    const auto end = (*_ends)[row];
    const auto step = (*_steps)[row];
    if (!start.IsValid() || !end.IsValid() || !step.IsValid()) {
      return 0;
    }
    _value = start.GetValue();
    _step = step.GetValue();
    _end.emplace(end.GetValue(), _step, inclusive);
    if (!_value.IsFinite() || !_end->end.IsFinite()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("RANGE with infinite bounds is not supported"));
    }
    if (_step == NO_STEP) {
      ThrowNoStep(inclusive);
    }
    _series = TryEvenSeries<STEP>(_value, _end->end, _step, inclusive);
    if (_series) {
      return _series->count;
    }
    const auto estimate = Estimate(_value, _end->end, _step);
    return estimate.IsValid() ? estimate.GetIndex() : 0;
  }

  idx_t Next(DataChunk& output) {
    idx_t size = 0;
    if (_series) {
      size = std::min<idx_t>(_series->count - _next, STANDARD_VECTOR_SIZE);
      if (size != 0) {
        Emit(*_series, _next, size, output);
        _next += size;
      }
      return size;
    }
    auto* const values = FlatVector::GetDataMutable<T>(output.data[0]);
    for (; size < STANDARD_VECTOR_SIZE && !_end->Reached(_value); ++size) {
      values[size] = _value;
      _value = _add(_value, _step);
    }
    if (size != 0) {
      output.SetChildCardinality(size);
    }
    return size;
  }

 private:
  static optional_idx Estimate(T start, T end, const interval_t& step) {
    int64_t micros = 0;
    if (!Interval::TryGetMicro(step, micros) || micros == 0) {
      return {};
    }
    return static_cast<idx_t>(std::max<__int128>(
      (__int128{end.value} - __int128{start.value}) / micros, 1));
  }

  STEP _add;
  std::optional<VectorIterator<T>> _starts;
  std::optional<VectorIterator<T>> _ends;
  std::optional<VectorIterator<interval_t>> _steps;
  std::optional<Series> _series;
  idx_t _next = 0;
  T _value;
  interval_t _step;
  std::optional<SeriesEnd<T>> _end;
};

template<typename KIND>
struct KindBindData final : public SeriesBindData {
  explicit KindBindData(ClientContext& context) : zone(context) {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<KindBindData>(*this);
  }

  KIND::Zone zone;
};

template<typename KIND>
struct SeriesLocalState final : public LocalTableFunctionState {
  explicit SeriesLocalState(const KIND::Zone* zone) : kind(zone) {}

  KIND kind;
  idx_t input_row = 0;
  bool opened = false;
  idx_t current = 0;
  idx_t morsel_end = 0;
  idx_t batch_index = 0;
};

template<typename KIND, bool INCLUSIVE>
std::unique_ptr<FunctionData> SeriesBind(ClientContext& context,
                                         TableFunctionBindInput& input,
                                         std::vector<LogicalType>& return_types,
                                         std::vector<Identifier>& names) {
  return_types.push_back(KIND::Type());
  names.emplace_back(INCLUSIVE ? "generate_series" : "range");
  if (!KIND::KnowsBounds(input.inputs.size())) {
    return nullptr;
  }
  auto result = std::make_unique<KindBindData<KIND>>(context);
  KIND::Bind(input.inputs, INCLUSIVE, *result);
  return std::move(result);
}

idx_t SeriesMorselSize(
  ClientContext& context,
  optional_ptr<const OperatorPartitionInfo> partition_info) {
  if (!partition_info || !partition_info->RequiresBatchIndex() ||
      !partition_info->preferred_batch_size.IsValid() ||
      context.config.verify_parallelism) {
    return STANDARD_VECTOR_SIZE;
  }
  const auto vectors = (partition_info->preferred_batch_size.GetIndex() +
                        STANDARD_VECTOR_SIZE - 1) /
                       STANDARD_VECTOR_SIZE;
  return std::max<idx_t>(vectors, 1) * STANDARD_VECTOR_SIZE;
}

std::unique_ptr<GlobalTableFunctionState> SeriesGlobalInit(
  ClientContext& context, TableFunctionInitInput& input) {
  auto result = std::make_unique<SeriesGlobalState>();
  if (input.bind_data) {
    result->series = downCast<SeriesBindData>(*input.bind_data).series;
  }
  if (result->series) {
    result->total = result->series->count;
    result->morsel_size = SeriesMorselSize(context, input.partition_info);
  }
  return std::move(result);
}

template<typename KIND>
std::unique_ptr<LocalTableFunctionState> SeriesLocalInit(
  ExecutionContext& context, TableFunctionInitInput& input,
  GlobalTableFunctionState* global_state) {
  return std::make_unique<SeriesLocalState<KIND>>(
    input.bind_data ? &downCast<KindBindData<KIND>>(*input.bind_data).zone
                    : nullptr);
}

double SeriesProgress(ClientContext& context, const FunctionData* bind_data,
                      const GlobalTableFunctionState* global_state) {
  const auto& state = downCast<SeriesGlobalState>(*global_state);
  const auto total = state.total.load(std::memory_order_relaxed);
  if (total == 0) {
    return 0;
  }
  return Percent(state.generated.load(std::memory_order_relaxed), total);
}

template<typename KIND, bool INCLUSIVE>
OperatorResultType SeriesFunction(ExecutionContext& context,
                                  TableFunctionInput& data, DataChunk& input,
                                  DataChunk& output) {
  auto& state = downCast<SeriesLocalState<KIND>>(*data.local_state);
  auto* const global = data.global_state
                         ? &downCast<SeriesGlobalState>(*data.global_state)
                         : nullptr;
  if (global && global->series) {
    if (state.current >= state.morsel_end &&
        !global->NextMorsel(state.current, state.morsel_end,
                            state.batch_index)) {
      return OperatorResultType::NEED_MORE_INPUT;
    }
    const auto size =
      std::min<idx_t>(state.morsel_end - state.current, STANDARD_VECTOR_SIZE);
    KIND::Emit(*global->series, state.current, size, output);
    state.current += size;
    global->generated.fetch_add(size, std::memory_order_relaxed);
    return OperatorResultType::HAVE_MORE_OUTPUT;
  }
  for (; state.input_row < input.size(); ++state.input_row) {
    if (!state.opened) {
      if (state.input_row == 0) {
        state.kind.Read(input);
      }
      const auto expected = state.kind.Open(state.input_row, INCLUSIVE);
      if (global) {
        global->total.fetch_add(expected, std::memory_order_relaxed);
      }
      state.opened = true;
    }
    if (const auto size = state.kind.Next(output); size != 0) {
      if (global) {
        global->generated.fetch_add(size, std::memory_order_relaxed);
      }
      return OperatorResultType::HAVE_MORE_OUTPUT;
    }
    state.opened = false;
  }
  state.input_row = 0;
  return OperatorResultType::NEED_MORE_INPUT;
}

template<typename KIND>
OperatorPartitionData SeriesPartitionData(
  ClientContext& context, TableFunctionGetPartitionInput& input) {
  return OperatorPartitionData(
    downCast<SeriesLocalState<KIND>>(*input.local_state).batch_index);
}

std::unique_ptr<NodeStatistics> SeriesCardinality(
  ClientContext& context, const FunctionData* bind_data_p) {
  if (!bind_data_p) {
    return nullptr;
  }
  const auto& bind_data = downCast<SeriesBindData>(*bind_data_p);
  if (bind_data.series) {
    return std::make_unique<NodeStatistics>(bind_data.series->count,
                                            bind_data.series->count);
  }
  return bind_data.estimate.IsValid()
           ? std::make_unique<NodeStatistics>(bind_data.estimate.GetIndex())
           : nullptr;
}

template<typename KIND, bool INCLUSIVE>
void AddSeriesFunction(TableFunctionSet& set, const LogicalType& bound,
                       const LogicalType& step, idx_t first, idx_t last) {
  for (idx_t parameters = first; parameters <= last; ++parameters) {
    FunctionSignature signature;
    if (parameters > 1) {
      signature.AddPositionalOnly("start", bound);
    }
    signature.AddPositionalOnly("stop", bound);
    if (parameters > 2) {
      signature.AddPositionalOnly("step", step);
    }
    TableFunction function(signature, nullptr, SeriesBind<KIND, INCLUSIVE>,
                           SeriesGlobalInit, SeriesLocalInit<KIND>);
    function.in_out_function = SeriesFunction<KIND, INCLUSIVE>;
    function.table_scan_progress = SeriesProgress;
    function.cardinality = SeriesCardinality;
    function.stability = FunctionStability::CONSISTENT;
    function.get_partition_data = SeriesPartitionData<KIND>;
    function.return_type = TableFunctionReturnType::SET_RETURNING_FUNCTION;
    set.AddFunction(function);
  }
}

template<bool INCLUSIVE>
TableFunctionSet SeriesFunctions(Identifier name) {
  TableFunctionSet set(std::move(name));
  AddSeriesFunction<IntegerSeries<int64_t>, INCLUSIVE>(
    set, LogicalType::BIGINT, LogicalType::BIGINT, 1, 3);
  if constexpr (INCLUSIVE) {
    AddSeriesFunction<IntegerSeries<int32_t>, INCLUSIVE>(
      set, LogicalType::INTEGER, LogicalType::INTEGER, 2, 3);
  }
  AddSeriesFunction<TimestampSeries<TimestampStep>, INCLUSIVE>(
    set, LogicalType::TIMESTAMP, LogicalType::INTERVAL, 3, 3);
  AddSeriesFunction<TimestampSeries<ZonedStep>, INCLUSIVE>(
    set, LogicalType::TIMESTAMP_TZ, LogicalType::INTERVAL, 3, 3);
  return set;
}

}  // namespace

void RangeTableFunction::RegisterFunction(BuiltinFunctions& set) {
  auto range = SeriesFunctions<false>("range");
  set.AddFunction(range);
  range.name = "range_st";
  range.ApplyToFunctions(
    [](TableFunction& function) { function.get_partition_data = nullptr; });
  set.AddFunction(std::move(range));
  set.AddFunction(SeriesFunctions<true>("generate_series"));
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
