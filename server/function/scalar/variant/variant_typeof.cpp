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

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <string>

#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/function/scalar/variant/functions.hpp"

namespace duckdb {

static void VariantTypeofFunction(DataChunk& input, ExpressionState& state,
                                  Vector& result) {
  auto count = input.size();

  D_ASSERT(input.ColumnCount() == 1);
  D_ASSERT(input.data[0].GetType() == LogicalType::VARIANT());
  const VectorIterator<VectorVariantType> variants(input.data[0]);

  auto result_data = FlatVector::Writer<string_t>(result, count);
  for (idx_t i = 0; i < count; i++) {
    const auto variant = variants[i];
    const auto type = variant.GetTypeId();
    switch (type) {
      case VariantLogicalType::DECIMAL: {
        const auto decimal = variant.GetDecimalProperties();
        result_data.WriteValue(string_t(
          absl::StrCat("DECIMAL(", decimal.width, ", ", decimal.scale, ")")));
        break;
      }
      case VariantLogicalType::OBJECT: {
        const auto children =
          variant.GetObjectChildren(VariantIterationOrder::LEXICOGRAPHIC);
        const auto keys = absl::StrJoin(
          children.OrderedEntries(), ", ",
          [](std::string* out, const VariantObjectEntry<VariantNode>& entry) {
            absl::StrAppend(out, entry.key.AsView());
          });
        result_data.WriteValue(string_t(absl::StrCat("OBJECT(", keys, ")")));
        break;
      }
      case VariantLogicalType::ARRAY:
        result_data.WriteValue(string_t(
          absl::StrCat("ARRAY(", variant.GetArrayChildren().size(), ")")));
        break;
      default:
        result_data.WriteValue(string_t(magic_enum::enum_name(type)));
    }
  }
}

ScalarFunction VariantTypeofFun::GetFunction() {
  auto variant_type = LogicalType::VARIANT();
  auto res = ScalarFunction("variant_typeof", {}, LogicalType::VARCHAR,
                            VariantTypeofFunction);
  res.GetSignature().AddParameter("input_variant", variant_type);
  res.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return res;
}

}  // namespace duckdb
