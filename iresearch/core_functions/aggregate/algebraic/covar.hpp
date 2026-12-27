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

#include "iresearch/core_functions/aggregate/algebraic/pair_moments.hpp"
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

struct CovarOperation : public PairAggregate<CovarOperation> {
  static PairMoments Moments(const CovarState& state) {
    return {.count = state.count,
            .mean_y = state.meany,
            .mean_x = state.meanx,
            .products = state.co_moment};
  }

  static void SetMoments(CovarState& state, const PairMoments& moments) {
    state.count = moments.count;
    state.meanx = moments.mean_x;
    state.meany = moments.mean_y;
    state.co_moment = moments.products;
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
