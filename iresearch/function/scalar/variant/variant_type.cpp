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
#include "iresearch/function/scalar/variant_functions.hpp"
#include "iresearch/function/scalar/variant_path_function.hpp"

namespace duckdb {

static void WriteTypeResult(const std::optional<VariantNode>& node,
                            VectorWriter<string_t>& types_writer) {
  if (!node) {
    types_writer.WriteNull();
    return;
  }

  const auto type = node->GetTypeId();
  types_writer.WriteValue(string_t(magic_enum::enum_name(type)));
}

static void VariantTypeFunction(DataChunk& input, ExpressionState& state,
                                Vector& result) {
  VariantPathFunction::Execute<string_t>(input, state, result, WriteTypeResult);
}

ScalarFunctionSet VariantTypeFun::GetFunctions() {
  return VariantPathFunction::CreateFunctionSet(
    "variant_type", VariantTypeFunction, LogicalType::VARCHAR);
}

}  // namespace duckdb
