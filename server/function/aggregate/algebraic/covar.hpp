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

#pragma once

// COVAR_POP(y,x)

#include "server/function/aggregate/algebraic/pair_moments.hpp"
#include "server/function/aggregate_function.hpp"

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
