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

#include <array>
#include <cstring>
#include <limits>
#include <utility>
#include <vector>

#include "iresearch/types/interval.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/function/series.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

class SeriesLists {
 public:
  static constexpr idx_t VALUES_PER_CHECK = 1 << 20;

  SeriesLists(Vector& result, idx_t count, ExpressionState& state)
    : _result{result},
      _lists{FlatVector::GetDataMutable<list_entry_t>(result)},
      _state{state} {
    FlatVector::SetSize(result, count_t(count));
  }

  void AddNull(idx_t row) {
    FlatVector::SetNull(_result, row, true);
    _lists[row] = {};
  }

  template<typename WRITE>
  void Add(idx_t row, idx_t count, WRITE&& write) {
    if (count > std::numeric_limits<uint32_t>::max()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
        ERR_MSG("Lists larger than 2^32 elements are not supported"));
    }
    const auto offset = ListVector::GetListSize(_result);
    ListVector::Reserve(_result, offset + count);
    auto* const values = FlatVector::GetDataMutable<int64_t>(
                           ListVector::GetChildMutable(_result)) +
                         offset;
    for (idx_t from = 0; from < count;) {
      const auto size = std::min(count - from, VALUES_PER_CHECK - _unchecked);
      write(from, size, values + from);
      from += size;
      _unchecked += size;
      if (_unchecked == VALUES_PER_CHECK) {
        _state.InterruptCheck();
        _unchecked = 0;
      }
    }
    ListVector::SetListSize(_result, offset + count);
    _lists[row] = {offset, count};
  }

  void Add(idx_t row, const Series& series) {
    Add(row, series.count, [&](idx_t from, idx_t size, int64_t* values) {
      series.Write(from, size, values);
    });
  }

 private:
  Vector& _result;
  list_entry_t* _lists;
  ExpressionState& _state;
  idx_t _unchecked = 0;
};

template<size_t PARAMETERS, bool INCLUSIVE>
void IntegerRange(DataChunk& args, ExpressionState& state, Vector& result) {
  D_ASSERT(args.ColumnCount() == PARAMETERS);
  constexpr bool HAS_START = PARAMETERS > 1;
  constexpr bool HAS_STEP = PARAMETERS > 2;
  const auto columns = [&]<size_t... I>(std::index_sequence<I...>) {
    return std::array{VectorIterator<int64_t>{args.data[I]}...};
  }(std::make_index_sequence<PARAMETERS>{});
  const auto& starts = columns.front();
  const auto& ends = columns[HAS_START];
  const auto& steps = columns.back();
  SeriesLists lists{result, args.size(), state};
  for (idx_t row = 0; row < args.size(); ++row) {
    if (!ends[row].IsValid() || (HAS_START && !starts[row].IsValid()) ||
        (HAS_STEP && !steps[row].IsValid())) {
      lists.AddNull(row);
      continue;
    }
    lists.Add(row, Series::Of(HAS_START ? starts[row].GetValue() : 0,
                              ends[row].GetValue(),
                              HAS_STEP ? steps[row].GetValue() : 1, INCLUSIVE));
  }
}

template<typename STEP>
STEP StepOf(ExpressionState& state) {
  if constexpr (std::is_same_v<STEP, ZonedStep>) {
    return ZonedStep{&downCast<ICUDateFunc::BindData>(
      *downCast<BoundFunctionExpression>(state.expr).BindInfo())};
  } else {
    return STEP{nullptr};
  }
}

bool KeepsDirection(const interval_t& step) {
  const auto [least, most] =
    std::minmax<int64_t>({step.months, step.days, step.micros});
  return least >= 0 || most <= 0;
}

template<typename STEP, bool INCLUSIVE>
void TimestampRange(DataChunk& args, ExpressionState& state, Vector& result) {
  using T = STEP::Type;
  D_ASSERT(args.ColumnCount() == 3);
  const VectorIterator<T> starts{args.data[0]};
  const VectorIterator<T> ends{args.data[1]};
  const VectorIterator<interval_t> steps{args.data[2]};
  auto add = StepOf<STEP>(state);
  std::vector<int64_t> walked;
  SeriesLists lists{result, args.size(), state};
  for (idx_t row = 0; row < args.size(); ++row) {
    if (!starts[row].IsValid() || !ends[row].IsValid() ||
        !steps[row].IsValid()) {
      lists.AddNull(row);
      continue;
    }
    const T start = starts[row].GetValue();
    const SeriesEnd<T> end{ends[row].GetValue(), steps[row].GetValue(),
                           INCLUSIVE};
    const interval_t step = steps[row].GetValue();
    if (step == NO_STEP) {
      lists.Add(row, Series{});
      continue;
    }
    if (!start.IsFinite() || !end.end.IsFinite()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Interval infinite bounds not supported"));
    }
    if (const auto series =
          TryEvenSeries<STEP>(start, end.end, step, INCLUSIVE)) {
      lists.Add(row, *series);
      continue;
    }
    if (!KeepsDirection(step)) {
      CheckSeriesEnds(add, start, end, step, state);
    }
    walked.clear();
    for (auto value = start; !end.Reached(value); value = add(value, step)) {
      walked.push_back(value.value);
      if (walked.size() % SeriesLists::VALUES_PER_CHECK == 0) {
        state.InterruptCheck();
      }
    }
    lists.Add(row, walked.size(), [&](idx_t from, idx_t size, int64_t* values) {
      memcpy(values, walked.data() + from, size * sizeof(int64_t));
    });
  }
}

template<bool INCLUSIVE>
ScalarFunctionSet RangeFunctions() {
  ScalarFunctionSet set;
  const auto add = [&](const LogicalType& bound, const LogicalType& step,
                       idx_t parameters, scalar_function_t execute,
                       bind_scalar_function_t bind = nullptr) {
    ScalarFunction function({}, LogicalType::LIST(bound), std::move(execute),
                            bind);
    auto& signature = function.GetSignature();
    if (parameters > 1) {
      signature.AddParameter("start", bound);
    }
    signature.AddParameter("stop", bound);
    if (parameters > 2) {
      signature.AddParameter("step", step);
    }
    set.AddFunction(function);
  };
  add(LogicalType::BIGINT, LogicalType::BIGINT, 1, IntegerRange<1, INCLUSIVE>);
  add(LogicalType::BIGINT, LogicalType::BIGINT, 2, IntegerRange<2, INCLUSIVE>);
  add(LogicalType::BIGINT, LogicalType::BIGINT, 3, IntegerRange<3, INCLUSIVE>);
  add(LogicalType::TIMESTAMP, LogicalType::INTERVAL, 3,
      TimestampRange<TimestampStep, INCLUSIVE>);
  add(LogicalType::TIMESTAMP_TZ, LogicalType::INTERVAL, 3,
      TimestampRange<ZonedStep, INCLUSIVE>, ICUDateFunc::Bind);
  set.SetFallible();
  return set;
}

}  // namespace

ScalarFunctionSet ListRangeFun::GetFunctions() {
  return RangeFunctions<false>();
}

ScalarFunctionSet GenerateSeriesFun::GetFunctions() {
  return RangeFunctions<true>();
}

}  // namespace duckdb
