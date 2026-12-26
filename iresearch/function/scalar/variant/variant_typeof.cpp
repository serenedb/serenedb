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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/function/scalar/variant_functions.hpp"
#include "iresearch/function/scalar/variant_utils.hpp"

namespace duckdb {

static bool IsPrimitiveType(VariantLogicalType type) {
  return type != VariantLogicalType::OBJECT &&
         type != VariantLogicalType::ARRAY;
}

static void VariantTypeofFunction(DataChunk& input, ExpressionState& state,
                                  Vector& result) {
  auto count = input.size();

  D_ASSERT(input.ColumnCount() == 1);
  const auto& variant_vec = input.data[0];
  D_ASSERT(variant_vec.GetType() == LogicalType::VARIANT());

  RecursiveUnifiedVectorFormat source_format;
  Vector::RecursiveToUnifiedFormat(variant_vec, source_format);

  UnifiedVariantVectorData variant(source_format);

  auto result_data = FlatVector::Writer<string_t>(result, count);
  for (idx_t i = 0; i < count; i++) {
    if (!variant.RowIsValid(i)) {
      result_data.WriteValue(string_t("VARIANT_NULL"));
      continue;
    }

    auto type = variant.GetTypeId(i, 0);

    if (IsPrimitiveType(type)) {
      if (type != VariantLogicalType::DECIMAL) {
        result_data.WriteValue(string_t(magic_enum::enum_name(type)));
      } else {
        auto decimal_data = VariantUtils::DecodeDecimalData(variant, i, 0);
        result_data.WriteValue(string_t(absl::StrCat(
          "DECIMAL(", decimal_data.width, ", ", decimal_data.scale, ")")));
      }
      continue;
    }

    auto nested_data = VariantUtils::DecodeNestedData(variant, i, 0);
    if (type == VariantLogicalType::OBJECT) {
      //! Find all the keys of the children of this object
      auto object_keys = VariantUtils::GetObjectKeys(variant, i, nested_data);
      absl::c_sort(object_keys);
      result_data.WriteValue(string_t(
        absl::StrCat("OBJECT(", absl::StrJoin(object_keys, ", "), ")")));
    } else {
      D_ASSERT(type == VariantLogicalType::ARRAY);
      result_data.WriteValue(
        string_t(absl::StrCat("ARRAY(", nested_data.child_count, ")")));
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
