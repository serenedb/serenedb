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

#include <array>
#include <cmath>
#include <complex>

#include "iresearch/utils/debug/assert.hpp"
#include "server/function/aggregate/algebraic/pair_moments.hpp"
#include "server/function/aggregate_function.hpp"

namespace duckdb {

struct StddevState {
  static constexpr const char* STATE_NAMES[] = {"count", "mean", "dsquared"};
  using STATE_TYPE = StructStateType<uint64_t, double, double>;

  uint64_t count;   //  n
  double mean;      //  M1
  double dsquared;  //  M2
};

// Streaming approximate standard deviation using Welford's
// method, DOI: 10.2307/1266577
struct STDDevBaseOperation {
  static constexpr bool PLAIN_STATE = true;
  static constexpr bool EXACT_RUNS = false;

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    // update running mean and d^2
    state.count++;
    const double mean_differential = (input - state.mean) / state.count;
    const double new_mean = state.mean + mean_differential;
    const double dsquared_increment = (input - new_mean) * (input - state.mean);
    const double new_dsquared = state.dsquared + dsquared_increment;

    state.mean = new_mean;
    state.dsquared = new_dsquared;
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput&, idx_t count) {
    CombineStates(STATE{count, input, input - input}, state);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP, typename ROWS>
  static void ClusteredOp(STATE& state, const INPUT_TYPE* values,
                          AggregateUnaryInput&, const ROWS& rows) {
    if constexpr (ROWS::CONSECUTIVE && !ROWS::CAN_HAVE_NULL) {
      AddRun(state, values + rows[0], rows.count);
    } else {
      SDB_ASSERT(rows.count <= STANDARD_VECTOR_SIZE);
      std::array<INPUT_TYPE, STANDARD_VECTOR_SIZE> valid;
      AddRun(state, valid.data(), rows.CopyValid(values, valid.data()));
    }
  }

  template<typename STATE>
  static void CombineStates(const STATE& source, STATE& target) {
    if (target.count == 0) {
      target = source;
    } else if (source.count > 0) {
      const auto count = target.count + source.count;
      D_ASSERT(count >= target.count);
      const double target_count = static_cast<double>(target.count);
      const double source_count = static_cast<double>(source.count);
      const double total_count = static_cast<double>(count);
      const auto delta = source.mean - target.mean;
      const auto mean =
        std::fma(source_count / total_count, delta, target.mean);
      target.dsquared =
        source.dsquared + target.dsquared +
        delta * delta * source_count * target_count / total_count;
      target.mean = mean;
      target.count = count;
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    CombineStates(source, target);
  }

  static bool IgnoreNull() { return true; }

 private:
  template<typename STATE>
  static void AddRun(STATE& state, const double* values, idx_t count) {
    if (count == 0) {
      return;
    }
    const auto moments = PairMoments::Of(values, count);
    CombineStates(STATE{moments.count, moments.mean_x, moments.squares_x},
                  state);
  }
};

struct VarSampOperation : public STDDevBaseOperation {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count <= 1) {
      finalize_data.ReturnNull();
    } else {
      target = state.dsquared / (state.count - 1);
    }
  }
};

struct VarPopOperation : public STDDevBaseOperation {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
    } else {
      target = state.dsquared / state.count;
    }
  }
};

struct STDDevSampOperation : public STDDevBaseOperation {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count <= 1) {
      finalize_data.ReturnNull();
    } else {
      target = sqrt(state.dsquared / (state.count - 1));
    }
  }
};

struct STDDevPopOperation : public STDDevBaseOperation {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
    } else {
      target = sqrt(state.dsquared / state.count);
    }
  }
};

struct StandardErrorOfTheMeanOperation : public STDDevBaseOperation {
  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (state.count == 0) {
      finalize_data.ReturnNull();
    } else {
      target = sqrt(state.dsquared / state.count) / sqrt((state.count));
    }
  }
};

}  // namespace duckdb
