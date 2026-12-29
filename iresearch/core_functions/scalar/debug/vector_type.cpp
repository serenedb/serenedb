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

#include <magic_enum/magic_enum.hpp>

#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/core_functions/scalar/debug_functions.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

static void VectorTypeFunction(DataChunk& input, ExpressionState& state,
                               Vector& result) {
  result.SetVectorType(VectorType::CONSTANT_VECTOR);
  auto data = ConstantVector::GetData<string_t>(result);
  auto& heap = StringVector::GetStringHeap(result);
  data[0] =
    heap.AddString(magic_enum::enum_name(input.data[0].GetVectorType()));
}

ScalarFunction VectorTypeFun::GetFunction() {
  auto vector_type_fun =
    ScalarFunction({}, LogicalType::VARCHAR, VectorTypeFunction);
  vector_type_fun.GetSignature().AddParameter("col", LogicalType::ANY);
  vector_type_fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  vector_type_fun.SetStability(FunctionStability::VOLATILE);
  return vector_type_fun;
}

}  // namespace duckdb
