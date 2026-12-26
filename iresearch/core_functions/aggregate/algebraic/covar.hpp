////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

// COVAR_POP(y,x)

#include "iresearch/core_functions/aggregate/algebraic/batch_moments.hpp"
#include "iresearch/function/aggregate_function.hpp"

namespace duckdb {

struct CovarState {
  static constexpr const char* STATE_NAMES[] = {"count", "meanx", "meany",
                                                "co_moment"};
  using STATE_TYPE = StructStateType<uint64_t, double, double, double>;

  uint64_t count;
  double meanx;
  double meany;
  double co_moment;
};

struct CovarOperation {
  static constexpr bool PLAIN_STATE = true;

  template<typename A_TYPE, typename B_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const A_TYPE& y, const B_TYPE& x,
                        AggregateBinaryInput& idata) {
    // update running mean and d^2
    const double n = static_cast<double>(++(state.count));

    const double dx = (x - state.meanx);
    const double meanx = state.meanx + dx / n;

    const double dy = (y - state.meany);
    const double meany = state.meany + dy / n;

    //  Schubert and Gertz SSDBM 2018 (4.3)
    const double C = state.co_moment + dx * (y - meany);

    state.meanx = meanx;
    state.meany = meany;
    state.co_moment = C;
  }

  template<typename A_TYPE, typename B_TYPE, typename STATE>
  static void BatchUpdate(STATE& state, const A_TYPE* y, const B_TYPE* x,
                          const SelectionVector& ysel,
                          const SelectionVector& xsel,
                          const ValidityMask& yvalidity,
                          const ValidityMask& xvalidity, idx_t count,
                          AggregateInputData& aggr_input_data) {
    BatchMoments moments;
    moments.Compute(y, x, ysel, xsel, yvalidity, xvalidity, count);
    if (moments.count == 0) {
      return;
    }
    STATE chunk;
    chunk.count = moments.count;
    chunk.meanx = moments.mean_b;
    chunk.meany = moments.mean_a;
    chunk.co_moment = moments.co_moment;
    Combine<STATE, CovarOperation>(chunk, state, aggr_input_data);
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    if (target.count == 0) {
      target = source;
    } else if (source.count > 0) {
      const auto count = target.count + source.count;
      D_ASSERT(count >=
               target.count);  // This is a check that we are not overflowing
      const auto target_count = static_cast<double>(target.count);
      const auto source_count = static_cast<double>(source.count);
      const auto total_count = static_cast<double>(count);
      const auto meanx =
        (source_count * source.meanx + target_count * target.meanx) /
        total_count;
      const auto meany =
        (source_count * source.meany + target_count * target.meany) /
        total_count;

      //  Schubert and Gertz SSDBM 2018, equation 21
      const auto deltax = target.meanx - source.meanx;
      const auto deltay = target.meany - source.meany;
      target.co_moment =
        source.co_moment + target.co_moment +
        deltax * deltay * source_count * target_count / total_count;
      target.meanx = meanx;
      target.meany = meany;
      target.count = count;
    }
  }

  static bool IgnoreNull() { return true; }
};

struct CovarPopOperation : public CovarOperation {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
    } else {
      target = state.co_moment / state.count;
    }
  }
};

struct CovarSampOperation : public CovarOperation {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count < 2) {
      finalize_data.ReturnNull();
    } else {
      target = state.co_moment / (state.count - 1);
    }
  }
};

}  // namespace duckdb
