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
#include <cmath>

#include "iresearch/utils/compiler.hpp"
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
    const double rest_y = y - mean_y;
    const double rest_x = x - mean_x;
    const double square_y = dy * rest_y;
    const double square_x = dx * rest_x;
    squares_y += square_y;
    squares_x += square_x;
    products = std::isnan(rest_x) ? rest_x : products + dx * rest_y;
  }

  void Merge(const PairMoments& other) {
    if (count == 0) {
      *this = other;
      return;
    }
    if (other.count == 0) {
      return;
    }
    const auto own_rows = static_cast<double>(count);
    const auto other_rows = static_cast<double>(other.count);
    const auto rows = static_cast<double>(count + other.count);
    const double dy = other.mean_y - mean_y;
    const double dx = other.mean_x - mean_x;
    //  Schubert and Gertz SSDBM 2018, equation 21
    squares_y =
      other.squares_y + squares_y + dy * dy * other_rows * own_rows / rows;
    squares_x =
      other.squares_x + squares_x + dx * dx * other_rows * own_rows / rows;
    products =
      other.products + products + dx * dy * other_rows * own_rows / rows;
    mean_y = std::fma(other_rows / rows, dy, mean_y);
    mean_x = std::fma(other_rows / rows, dx, mean_x);
    sum_y += other.sum_y;
    sum_x += other.sum_x;
    count += other.count;
  }

  IRS_FORCE_INLINE void MergeRepeated(const PairMoments& other, idx_t times) {
    const PairMoments repeated{
      .count = RepeatedStateValue::Multiply(other.count, times),
      .sum_y = RepeatedStateValue::Multiply(other.sum_y, times),
      .sum_x = RepeatedStateValue::Multiply(other.sum_x, times),
      .mean_y = other.mean_y,
      .mean_x = other.mean_x,
      .squares_y = RepeatedStateValue::Multiply(other.squares_y, times),
      .squares_x = RepeatedStateValue::Multiply(other.squares_x, times),
      .products = RepeatedStateValue::Multiply(other.products, times),
    };
    Merge(repeated);
    CheckCombinedCount(repeated.count, count);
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

  template<typename A_TYPE, typename B_TYPE, typename STATE, typename>
  static void Operation(STATE& state, const A_TYPE& y, const B_TYPE& x,
                        AggregateBinaryInput&) {
    auto moments = OP::Moments(state);
    moments.Add(y, x);
    OP::SetMoments(state, moments);
  }

  template<typename STATE, typename>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    auto moments = OP::Moments(target);
    moments.Merge(OP::Moments(source));
    OP::SetMoments(target, moments);
  }

  template<typename STATE, typename>
  IRS_FORCE_INLINE static void RepeatedCombine(const STATE& source,
                                               STATE& target,
                                               AggregateInputData&,
                                               idx_t count) {
    auto moments = OP::Moments(target);
    moments.MergeRepeated(OP::Moments(source), count);
    OP::SetMoments(target, moments);
  }

  template<typename A_TYPE, typename B_TYPE, typename STATE>
  static void BatchUpdate(STATE& state, const A_TYPE* y, const B_TYPE* x,
                          const SelectionVector& ysel,
                          const SelectionVector& xsel,
                          const ValidityMask& yvalidity,
                          const ValidityMask& xvalidity, idx_t count,
                          AggregateInputData&) {
    const auto add = [&](const double* batch_y, const double* batch_x,
                         idx_t rows) {
      auto moments = OP::Moments(state);
      moments.Merge(OP::BatchMoments(batch_y, batch_x, rows));
      OP::SetMoments(state, moments);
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
