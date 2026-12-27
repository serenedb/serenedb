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

#include <functional>

#include "iresearch/common/vector_operations/variadic_executor.hpp"

namespace duckdb {

struct TernaryExecutor {
  template<typename A_TYPE, typename B_TYPE, typename C_TYPE,
           typename RESULT_TYPE,
           typename FUN = std::function<RESULT_TYPE(A_TYPE, B_TYPE, C_TYPE)>>
  static void Execute(const Vector& a, const Vector& b, const Vector& c,
                      Vector& result, FUN fun) {
    std::array<VariadicExecutor::VectorRef, 3> inputs = {{a, b, c}};
    VariadicExecutor::Execute<RESULT_TYPE, A_TYPE, B_TYPE, C_TYPE>(inputs,
                                                                   result, fun);
  }

  template<typename A_TYPE, typename B_TYPE, typename C_TYPE,
           typename RESULT_TYPE, typename OP>
  static void ExecuteStandard(const Vector& a, const Vector& b, const Vector& c,
                              Vector& result) {
    std::array<VariadicExecutor::VectorRef, 3> inputs = {{a, b, c}};
    VariadicExecutor::ExecuteStandard<RESULT_TYPE, OP, A_TYPE, B_TYPE, C_TYPE>(
      inputs, result);
  }

  template<typename A_TYPE, typename B_TYPE, typename C_TYPE, typename OP>
  static RowMask Match(const Vector& a, const Vector& b, const Vector& c,
                       idx_t count) {
    const std::array<VariadicExecutor::VectorRef, 3> inputs = {{a, b, c}};
    return ScalarExecutor::Match<A_TYPE, B_TYPE, C_TYPE>(
      inputs, count, [](const A_TYPE& a, const B_TYPE& b, const C_TYPE& c) {
        return OP::Operation(a, b, c);
      });
  }
};

}  // namespace duckdb
