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
  static idx_t Select(const Vector& a, const Vector& b, const Vector& c,
                      optional_ptr<const SelectionVector> sel, idx_t count,
                      optional_ptr<SelectionVector> true_sel,
                      optional_ptr<SelectionVector> false_sel) {
    std::array<VariadicExecutor::VectorRef, 3> inputs = {{a, b, c}};
    return VariadicExecutor::Select<OP, A_TYPE, B_TYPE, C_TYPE>(
      inputs, sel.get(), count, true_sel.get(), false_sel.get());
  }
};

}  // namespace duckdb
