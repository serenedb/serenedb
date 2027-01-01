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

#include <cmath>
#include <complex>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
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
                                AggregateUnaryInput& unary_input, idx_t count) {
    for (idx_t i = 0; i < count; i++) {
      Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
    }
  }

  template<typename INPUT_TYPE, typename STATE_TYPE, bool ALL_VALID,
           bool DIRECT>
  static void ClusteredOpInternal(STATE_TYPE& state, const INPUT_TYPE* vals,
                                  const sel_t* sel, const SelectionVector& isel,
                                  const ValidityMask& validity, idx_t pos,
                                  idx_t end) {
    auto index = [&](idx_t k) {
      return DIRECT ? k : isel.get_index(sel ? sel[k] : k);
    };
    while (pos < end && !ALL_VALID && !validity.RowIsValidUnsafe(index(pos))) {
      pos++;
    }
    if (pos == end) {
      return;
    }
    const auto first = static_cast<double>(vals[index(pos)]);
    double offsets = 0;
    uint64_t count = 0;
    for (idx_t k = pos; k < end; k++) {
      auto idx = index(k);
      if (ALL_VALID || validity.RowIsValidUnsafe(idx)) {
        offsets += static_cast<double>(vals[idx]) - first;
        count++;
      }
    }
    const double mean = first + offsets / static_cast<double>(count);
    double dsquared = 0;
    for (idx_t k = pos; k < end; k++) {
      auto idx = index(k);
      if (ALL_VALID || validity.RowIsValidUnsafe(idx)) {
        const double delta = static_cast<double>(vals[idx]) - mean;
        dsquared += delta * delta;
      }
    }
    STATE_TYPE chunk;
    chunk.count = count;
    chunk.mean = mean;
    chunk.dsquared = dsquared;
    CombineStates(chunk, state);
  }

  template<typename INPUT_TYPE, typename STATE_TYPE, typename OP>
  static void ClusteredOp(STATE_TYPE& state, const INPUT_TYPE* vals,
                          AggregateUnaryInput&, const sel_t* sel,
                          const SelectionVector& isel,
                          const ValidityMask& validity, idx_t pos, idx_t end) {
    irs::ResolveFlags(
      {validity.CannotHaveNull(), !sel && !isel.IsSet()},
      [&]<bool ALL_VALID, bool DIRECT> IRS_FORCE_INLINE {
        ClusteredOpInternal<INPUT_TYPE, STATE_TYPE, ALL_VALID, DIRECT>(
          state, vals, sel, isel, validity, pos, end);
      });
  }

  template<typename STATE>
  static PairMoments Moments(const STATE& state) {
    return {
      .count = state.count, .mean_x = state.mean, .squares_x = state.dsquared};
  }

  template<typename STATE>
  static void CombineStates(const STATE& source, STATE& target) {
    auto moments = Moments(target);
    moments.Merge(Moments(source));
    target = {moments.count, moments.mean_x, moments.squares_x};
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    CombineStates(source, target);
  }

  template<typename STATE, typename OP>
  static void RepeatedCombine(const STATE& source, STATE& target,
                              AggregateInputData&, idx_t count) {
    auto moments = Moments(target);
    moments.MergeRepeated(Moments(source), count);
    target = {moments.count, moments.mean_x, moments.squares_x};
  }

  static bool IgnoreNull() { return true; }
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
