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
#include <functional>
#include <optional>
#include <tuple>
#include <type_traits>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/executor/scalar.hpp"

namespace duckdb {

//! Wrappers that adapt different calling conventions to a uniform interface.
//! Each wrapper's Operation method takes: (FUN, ValidityMask&, idx_t, ARGS...)
struct VariadicLambdaWrapper {
  template<typename FUN, typename RESULT_TYPE, typename... ARGS>
  static inline RESULT_TYPE Operation(FUN& fun, ValidityMask& mask, idx_t idx,
                                      const ARGS&... args) {
    if constexpr (std::is_same<decltype(fun(args...)),
                               std::optional<RESULT_TYPE>>::value) {
      auto result = fun(args...);
      if (!result.has_value()) {
        mask.SetInvalid(idx);
        return RESULT_TYPE();
      }
      return result.value();
    } else {
      return fun(args...);
    }
  }
};

template<typename OP>
struct VariadicStandardOperatorWrapper {
  template<typename FUN, typename RESULT_TYPE, typename... ARGS>
  static inline RESULT_TYPE Operation(FUN& fun, ValidityMask& mask, idx_t idx,
                                      const ARGS&... args) {
    return OP::template Operation<ARGS..., RESULT_TYPE>(args...);
  }
};

template<typename RESULT_TYPE, typename FUN, typename... ARGS>
struct VariadicLambdaAdapter {
  static constexpr bool ADDS_NULLS =
    std::is_same<std::invoke_result_t<FUN&, const ARGS&...>,
                 std::optional<RESULT_TYPE>>::value;

  explicit VariadicLambdaAdapter(FUN& fun_p) : fun(fun_p) {}

  inline RESULT_TYPE Operation(ValidityMask& mask, idx_t idx,
                               const ARGS&... args) {
    return VariadicLambdaWrapper::template Operation<FUN, RESULT_TYPE, ARGS...>(
      fun, mask, idx, args...);
  }

  FUN& fun;
};

template<typename RESULT_TYPE, typename OP, typename... ARGS>
struct VariadicStandardAdapter {
  static constexpr bool ADDS_NULLS = false;

  inline RESULT_TYPE Operation(ValidityMask&, idx_t, const ARGS&... args) {
    return OP::template Operation<ARGS..., RESULT_TYPE>(args...);
  }
};

template<typename OP, typename... ARGS>
struct VariadicSelectAdapter {
  inline bool Operation(const ARGS&... args) { return OP::Operation(args...); }

  inline bool OperationNoNull(const ARGS&... args) {
    return Operation(args...);
  }
};

//! VariadicExecutor is the generic public facade over ScalarExecutor.
//! Template parameter ordering remains <RESULT_TYPE, INPUT_TYPES...>.
struct VariadicExecutor {
  using VectorRef = ScalarExecutor::VectorRef;

 private:
  template<typename... ARGS>
  static constexpr bool SpecializeFlat() {
    return sizeof...(ARGS) <= 3 && (... && std::is_arithmetic<ARGS>::value);
  }

  template<typename... ARGS>
  struct ExecutePolicy {
    static constexpr bool SPECIALIZE_FLAT = SpecializeFlat<ARGS...>();
    static constexpr bool SPECIALIZE_NULLABLE_GENERIC_SELECTIONS = false;
    static constexpr bool SPECIALIZE_NON_NULL_GENERIC_SELECTIONS = false;
    static constexpr bool PRESERVE_RESULT_VALIDITY = false;
  };

  template<typename... ARGS>
  struct SelectPolicy {
    static constexpr uint64_t SPECIALIZED_MASKS =
      SpecializeFlat<ARGS...>() ? 1 : 0;
    static constexpr uint64_t DIRECT_TRUE_FLAT_MASKS =
      sizeof...(ARGS) == 3 && SpecializeFlat<ARGS...>() ? uint64_t(1) << 6 : 0;
    static constexpr bool SPECIALIZE_OUTPUTS = true;
  };

  template<size_t N, size_t... Is>
  static std::array<VectorRef, N> MakeInputArrayImpl(
    DataChunk& input, std::index_sequence<Is...>) {
    return {{std::cref(input.data[Is])...}};
  }

  template<size_t N>
  static std::array<VectorRef, N> MakeInputArray(DataChunk& input) {
    D_ASSERT(input.ColumnCount() >= N);
    return MakeInputArrayImpl<N>(input, std::make_index_sequence<N>{});
  }

  template<size_t N>
  static idx_t CheckExecuteCount(const std::array<VectorRef, N>& inputs) {
    static_assert(N > 0, "VariadicExecutor requires at least one input");
    idx_t count = inputs[0].get().size();
    for (idx_t i = 1; i < N; i++) {
      if (inputs[i].get().size() != count) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG(
            "Mismatch in input vector sizes for VariadicExecutor - expected ",
            count, " rows but got ", inputs[i].get().size()));
      }
    }
    return count;
  }

 public:
  template<typename RESULT_TYPE, typename... ARGS, typename FUN>
  static void Execute(std::array<VectorRef, sizeof...(ARGS)> inputs,
                      Vector& result, FUN fun) {
    auto count = CheckExecuteCount(inputs);
    VariadicLambdaAdapter<RESULT_TYPE, FUN, ARGS...> adapter(fun);
    ScalarExecutor::Execute<ExecutePolicy<ARGS...>, RESULT_TYPE,
                            decltype(adapter), ARGS...>(inputs, result, count,
                                                        adapter);
  }

  template<typename RESULT_TYPE, typename... ARGS, typename FUN>
  static void Execute(DataChunk& input, Vector& result, FUN fun) {
    auto inputs = MakeInputArray<sizeof...(ARGS)>(input);
    VariadicLambdaAdapter<RESULT_TYPE, FUN, ARGS...> adapter(fun);
    ScalarExecutor::Execute<ExecutePolicy<ARGS...>, RESULT_TYPE,
                            decltype(adapter), ARGS...>(inputs, result,
                                                        input.size(), adapter);
  }

  template<typename RESULT_TYPE, typename OP, typename... ARGS>
  static void ExecuteStandard(std::array<VectorRef, sizeof...(ARGS)> inputs,
                              Vector& result) {
    auto count = CheckExecuteCount(inputs);
    VariadicStandardAdapter<RESULT_TYPE, OP, ARGS...> adapter;
    ScalarExecutor::Execute<ExecutePolicy<ARGS...>, RESULT_TYPE,
                            decltype(adapter), ARGS...>(inputs, result, count,
                                                        adapter);
  }

  template<typename OP, typename... ARGS>
  static idx_t Select(std::array<VectorRef, sizeof...(ARGS)> inputs,
                      const SelectionVector* sel, idx_t count,
                      SelectionVector* true_sel, SelectionVector* false_sel) {
    VariadicSelectAdapter<OP, ARGS...> adapter;
    return ScalarExecutor::Select<SelectPolicy<ARGS...>, decltype(adapter),
                                  ARGS...>(inputs, sel, count, true_sel,
                                           false_sel, adapter);
  }
};

}  // namespace duckdb
