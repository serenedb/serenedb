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

#include "iresearch/common/types/variant.hpp"
#include "iresearch/function/cast/variant/variant_json_writer.hpp"
#include "iresearch/function/scalar/variant_functions.hpp"
#include "iresearch/function/scalar/variant_path_function.hpp"

namespace duckdb {

class VariantStringWriter {
 public:
  explicit VariantStringWriter(VariantJSONWriter& json_writer,
                               std::string& error)
    : error(error), json_writer(json_writer) {}

  void operator()(const std::optional<VariantNode>& node,
                  VectorWriter<string_t>& string_writer) const {
    if (!node || node->IsNull() ||
        node->GetTypeId() == VariantLogicalType::VARIANT_NULL) {
      string_writer.WriteNull();
      return;
    }

    const auto type_id = node->GetTypeId();
    if (type_id == VariantLogicalType::VARCHAR) {
      string_writer.WriteValue(node->GetString());
      return;
    }

    const auto text =
      json_writer.WriteText(*node, string_writer.GetHeap(), error);
    if (!text) {
      throw SerializationException(error.c_str());
    }

    string_writer.WriteStringRef(*text);
  }

 private:
  std::string& error;
  VariantJSONWriter& json_writer;
};

static void VariantExtractStringFunction(DataChunk& input,
                                         ExpressionState& state,
                                         Vector& result) {
  std::string error;
  VariantJSONWriter json_writer(&state.GetContext());
  VariantPathFunction::Execute<string_t>(
    input, state, result, VariantStringWriter(json_writer, error));
}

ScalarFunctionSet VariantExtractStringFun::GetFunctions() {
  auto functions = VariantPathFunction::CreateFunctionSet(
    "variant_extract_string", VariantExtractStringFunction,
    LogicalType::VARCHAR, false);
  functions.SetFallible();
  return functions;
}

}  // namespace duckdb
