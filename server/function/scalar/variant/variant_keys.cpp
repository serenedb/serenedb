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

#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/function/scalar/variant/functions.hpp"
#include "server/function/scalar/variant/path_function.hpp"

namespace duckdb {

static void WriteKeysResult(
  const std::optional<VariantNode>& node,
  VectorWriter<VectorListType<string_t>>& list_writer) {
  if (!node) {
    list_writer.WriteNull();
    return;
  }
  if (node->GetTypeId() != VariantLogicalType::OBJECT) {
    list_writer.WriteList(0);
    return;
  }

  auto keys_writer = list_writer.WriteDynamicList();
  const SortedVariantObject children(node->GetObjectChildren());
  for (const auto& child : children.Keys()) {
    keys_writer.WriteElement().WriteValue(child.key);
  }
}

static void VariantKeysFunction(DataChunk& input, ExpressionState& state,
                                Vector& result) {
  VariantPathFunction::Execute<VectorListType<string_t>>(input, state, result,
                                                         WriteKeysResult);
}

ScalarFunctionSet VariantKeysFun::GetFunctions() {
  return VariantPathFunction::CreateFunctionSet(
    "variant_keys", VariantKeysFunction,
    LogicalType::LIST(LogicalType::VARCHAR));
}

}  // namespace duckdb
