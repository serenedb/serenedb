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

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "server/function/scalar/variant/functions.hpp"

namespace duckdb {

static void VariantNormalizeFunction(DataChunk& input, ExpressionState& state,
                                     Vector& result) {
  D_ASSERT(input.ColumnCount() == 1);
  VariantUtils::ToVariant(VariantIterator(input.data[0]), input.size(), result);
}

static std::unique_ptr<BaseStatistics> VariantNormalizeStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  // variant_normalize re-encodes the VARIANT in a canonical binary form, but
  // does not change any values
  return input.child_stats[0].ToUnique();
}

ScalarFunction VariantNormalizeFun::GetFunction() {
  auto variant_type = LogicalType::VARIANT();
  ScalarFunction fun("variant_normalize", {}, variant_type,
                     VariantNormalizeFunction, nullptr, VariantNormalizeStats);
  fun.GetSignature().AddParameter("input_variant", variant_type);
  fun.SetFallible();
  return fun;
}

}  // namespace duckdb
