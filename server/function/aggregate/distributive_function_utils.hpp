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

#include <algorithm>
#include <array>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/function/set.hpp"

namespace duckdb {

template<idx_t BlockRows, typename F>
IRS_FORCE_INLINE void ForEachValidBlock(const sel_t* rows,
                                        const SelectionVector& sel,
                                        const ValidityMask& validity,
                                        idx_t begin, idx_t end, F&& f) {
  const bool in_place =
    !rows && (sel.IsSet() ? validity.CannotHaveNull()
                          : validity.CheckAllValid(end, begin));
  std::array<sel_t, STANDARD_VECTOR_SIZE> valid;
  while (begin != end) {
    const auto size = std::min<idx_t>(valid.size(), end - begin);
    const auto count =
      in_place ? size
               : validity.SelectValid(rows, sel, begin, size, valid.data());
    for (idx_t row = 0; row < count; row += BlockRows) {
      f(in_place ? sel.data() : valid.data(), in_place ? begin + row : row,
        std::min(BlockRows, count - row));
    }
    begin += size;
  }
}

struct ClusteredStateCopy {
  template<typename STATE>
  struct ClusteredLocalState {
    typedef STATE Type;
  };

  template<typename STATE>
  static void InitializeClusteredLocal(STATE& local, const STATE& state) {
    local = state;
  }

  template<typename STATE>
  static void FlushClusteredLocal(STATE& state, const STATE& local, bool) {
    state = local;
  }
};

template<auto INIT_VALUE>
struct ConstantInit {
  template<typename T>
  static constexpr T Value() {
    return T(INIT_VALUE);
  }
};

template<typename REDUCE_OP, typename INIT_OP>
struct EmptyValAggregate : public ClusteredStateCopy {
  static constexpr bool PLAIN_STATE = true;

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input) {
    local.is_set = true;
    using value_type = decltype(local.val);
    local.val =
      REDUCE_OP::template Operation<value_type>(local.val, value_type(input));
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input,
                                   idx_t count) {
    if (count != 0) {
      UpdateClusteredLocal(local, input);
    }
  }

  template<typename STATE>
  static void Initialize(STATE& state) {
    state.val = INIT_OP::template Value<decltype(state.val)>();
    state.is_set = false;
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    using value_type = decltype(target.val);
    target.val =
      REDUCE_OP::template Operation<value_type>(target.val, source.val);
    target.is_set = target.is_set || source.is_set;
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
      return;
    }
    target = state.val;
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput&) {
    UpdateClusteredLocal(state, input);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    for (idx_t i = 0; i < count; i++) {
      Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
    }
  }

  static bool IgnoreNull() { return true; }
};

struct CountFunctionBase {
  static AggregateFunction GetFunction();
};

struct FirstFunctionGetter {};

struct LastFunctionGetter {};

struct MinFunction {
  static AggregateFunction GetFunction();
};

struct MaxFunction {
  static AggregateFunction GetFunction();
};

}  // namespace duckdb
