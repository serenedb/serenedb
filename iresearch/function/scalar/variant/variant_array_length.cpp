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

#include "iresearch/common/types/variant_iterator.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/function/scalar/variant_functions.hpp"
#include "iresearch/function/scalar/variant_path_function.hpp"

namespace duckdb {

static void WriteArrayLengthsResult(const std::optional<VariantNode>& node,
                                    VectorWriter<uint64_t>& length_writer) {
  if (!node) {
    length_writer.WriteNull();
    return;
  }
  if (node->GetTypeId() != VariantLogicalType::ARRAY) {
    length_writer.WriteValue(0);
    return;
  }

  length_writer.WriteValue(node->GetArrayChildren().size());
}

static void VariantArrayLengthFunction(DataChunk& input, ExpressionState& state,
                                       Vector& result) {
  VariantPathFunction::Execute<uint64_t>(input, state, result,
                                         WriteArrayLengthsResult);
}

ScalarFunctionSet VariantArrayLengthFun::GetFunctions() {
  return VariantPathFunction::CreateFunctionSet(
    "variant_array_length", VariantArrayLengthFunction, LogicalType::UBIGINT);
}

}  // namespace duckdb
