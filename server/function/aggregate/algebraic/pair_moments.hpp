////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <array>

#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/function/aggregate/sum_helpers.hpp"
#include "server/function/aggregate_function.hpp"

namespace duckdb {

struct PairMoments {
  uint64_t count = 0;
  double sum_y = 0;
  double sum_x = 0;
  double mean_y = 0;
  double mean_x = 0;
  double squares_y = 0;
  double squares_x = 0;
  double products = 0;

  static PairMoments MeansOf(const double* y, const double* x, idx_t rows);
  static PairMoments Of(const double* y, const double* x, idx_t rows);

  void Add(double y, double x) {
    const auto n = static_cast<double>(++count);
    sum_y += y;
    sum_x += x;
    const double dy = y - mean_y;
    const double dx = x - mean_x;
    mean_y += dy / n;
    mean_x += dx / n;
    const double square_y = dy * (y - mean_y);
    const double square_x = dx * (x - mean_x);
    squares_y += square_y;
    squares_x += square_x;
    products += dx * (y - mean_y);
  }
};

template<typename OP>
struct PairAggregate {
  static constexpr bool PLAIN_STATE = true;

  static bool IgnoreNull() { return true; }

  static PairMoments BatchMoments(const double* y, const double* x,
                                  idx_t rows) {
    return PairMoments::Of(y, x, rows);
  }

  template<typename STATE, typename>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData& input, idx_t count) {
    const auto once = OP::Moments(source);
    const PairMoments moments{
      .count = RepeatedStateValue::Multiply(once.count, count),
      .sum_y = RepeatedStateValue::Multiply(once.sum_y, count),
      .sum_x = RepeatedStateValue::Multiply(once.sum_x, count),
      .mean_y = once.mean_y,
      .mean_x = once.mean_x,
      .squares_y = RepeatedStateValue::Multiply(once.squares_y, count),
      .squares_x = RepeatedStateValue::Multiply(once.squares_x, count),
      .products = RepeatedStateValue::Multiply(once.products, count),
    };
    STATE repeated;
    OP::SetMoments(repeated, moments);
    OP::template Combine<STATE, OP>(repeated, target, input);
    CheckCombinedCount(moments.count, OP::Moments(target).count);
  }

  template<typename A_TYPE, typename B_TYPE, typename STATE, typename>
  static void Operation(STATE& state, const A_TYPE& y, const B_TYPE& x,
                        AggregateBinaryInput&) {
    auto moments = OP::Moments(state);
    moments.Add(y, x);
    OP::SetMoments(state, moments);
  }

  template<typename A_TYPE, typename B_TYPE, typename STATE>
  static void BatchUpdate(STATE& state, const A_TYPE* y, const B_TYPE* x,
                          const SelectionVector& ysel,
                          const SelectionVector& xsel,
                          const ValidityMask& yvalidity,
                          const ValidityMask& xvalidity, idx_t count,
                          AggregateInputData& aggr_input_data) {
    const auto add = [&](const double* batch_y, const double* batch_x,
                         idx_t rows) {
      STATE batch;
      OP::SetMoments(batch, OP::BatchMoments(batch_y, batch_x, rows));
      OP::template Combine<STATE, OP>(batch, state, aggr_input_data);
    };
    const bool all_valid =
      yvalidity.CannotHaveNull() && xvalidity.CannotHaveNull();
    if (all_valid && !ysel.IsSet() && !xsel.IsSet() && count > 0) {
      add(y, x, count);
      return;
    }
    std::array<double, STANDARD_VECTOR_SIZE> valid_y;
    std::array<double, STANDARD_VECTOR_SIZE> valid_x;
    for (idx_t first = 0; first < count; first += STANDARD_VECTOR_SIZE) {
      idx_t rows = 0;
      for (idx_t i = first;
           i < std::min<idx_t>(count, first + STANDARD_VECTOR_SIZE); i++) {
        const auto yidx = ysel.get_index(i);
        const auto xidx = xsel.get_index(i);
        valid_y[rows] = y[yidx];
        valid_x[rows] = x[xidx];
        rows += all_valid ||
                (yvalidity.RowIsValid(yidx) && xvalidity.RowIsValid(xidx));
      }
      if (rows > 0) {
        add(valid_y.data(), valid_x.data(), rows);
      }
    }
  }
};

template<typename STATE, typename OP, typename RESULT = double>
AggregateFunction MakePairAggregate() {
  auto result =
    AggregateFunction::BinaryAggregate<STATE, double, double, RESULT, OP>(
      LogicalType::DOUBLE, LogicalType::DOUBLE,
      PrimitiveToLogicalType<RESULT>());
  result.GetSignature().GetParameter(0).SetName("y");
  result.GetSignature().GetParameter(1).SetName("x");
  return result;
}

}  // namespace duckdb
