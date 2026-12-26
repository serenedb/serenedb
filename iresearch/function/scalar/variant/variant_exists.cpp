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

static void WriteExistsResult(const std::optional<VariantNode>& node,
                              VectorWriter<bool>& existence_writer) {
  if (!node) {
    existence_writer.WriteValue(false);
    return;
  }
  existence_writer.WriteValue(true);
}

static void VariantExistsFunction(DataChunk& input, ExpressionState& state,
                                  Vector& result) {
  VariantPathFunction::Execute<bool>(input, state, result, WriteExistsResult);
}

ScalarFunctionSet VariantExistsFun::GetFunctions() {
  return VariantPathFunction::CreateFunctionSet(
    "variant_exists", VariantExistsFunction, LogicalType::BOOLEAN, false);
}

}  // namespace duckdb
