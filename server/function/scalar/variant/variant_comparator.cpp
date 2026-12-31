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

#include <string>

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/types/variant/comparison.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/function/scalar/variant/functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

//! Encodes the *logical* value of a VARIANT into a byte-comparable sort key.
//! VARIANT is physically a STRUCT, but the generic create_sort_key encodes that
//! physical representation (which is reversible, so it can be used by
//! aggregates to store/decode values). For comparison / ordering we instead
//! encode the *logical* value of the variant - this encoding is intentionally
//! not reversible (e.g. all integer widths fold together). NULLs are propagated
//! into the result validity.
void CreateVariantComparator(const Vector& input, idx_t count, Vector& result) {
  auto variant = input.Values<VectorVariantType>();

  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto writer = FlatVector::Writer<string_t>(result, count);

  VariantKeyEncoder encoder;
  for (idx_t r = 0; r < count; r++) {
    auto root = variant[r];
    // a VARIANT is only NULL at the root via a genuine SQL NULL (never a
    // VARIANT_NULL value)
    if (root.IsNull()) {
      // propagate NULL so that NULL = NULL stays NULL and ORDER BY ... NULLS
      // FIRST/LAST is honored
      writer.WriteNull();
      continue;
    }
    // NULLs are handled via validity above, so no NULL/validity prefix byte is
    // needed in the key.
    const auto key = encoder.Encode(root);
    writer.WriteValue(string_t(key.data(), NumericCast<uint32_t>(key.size())));
  }
}

// variant_comparator produces a binary, byte-comparable sort key for a VARIANT
// value. It is used as a collation for VARIANT so that comparison / ordering /
// grouping all operate on the logical ordering of variant values (see
// VariantKeyEncoder). Unlike the create_sort_key scalar (which uses
// SPECIAL_HANDLING and encodes NULLs into the key), this function propagates
// NULL - this is required so that NULL = NULL stays NULL and ORDER BY ... NULLS
// FIRST/LAST is handled by the surrounding operator instead of being baked into
// the key.
void VariantComparatorFunction(DataChunk& input, ExpressionState& state,
                               Vector& result) {
  D_ASSERT(input.ColumnCount() == 1);
  CreateVariantComparator(input.data[0], input.size(), result);
}

//===--------------------------------------------------------------------===//
// Statistics Propagation
//===--------------------------------------------------------------------===//
// When the input VARIANT is fully shredded onto a single primitive type, every
// (non-NULL) value lives in the same comparator "bucket" - all of its sort keys
// share the type-rank prefix - and the values are bounded by the typed min/max
// of the shredded column. Because the comparator encoding is order-preserving,
// encoding the typed min/max with the exact same encoding yields valid min/max
// sort keys for the BLOB output: min/max are derived by running the real
// comparator (CreateVariantComparator) over a cast of the bound to VARIANT, so
// the derived bounds can never diverge from the runtime encoding. A root that
// resolves to NULL is always a genuine SQL NULL (VARIANT_NULL is reserved for
// nested values), so its NULL is propagated via validity and never lands in the
// primitive bucket.

//! Encode a single bound value into its comparator sort key by reusing the
//! exact comparator encoding.
bool TryEncodeBoundKey(ClientContext& context, const Value& bound,
                       std::string& result_key) {
  if (bound.IsNull()) {
    return false;
  }
  auto variant_value = bound.TryCastAs(context, LogicalType::VARIANT());
  if (!variant_value) {
    return false;
  }
  if (variant_value->IsNull()) {
    return false;
  }
  Vector input(LogicalType::VARIANT(), 1);
  input.SetValue(0, *variant_value);
  Vector sort_key(LogicalType::BLOB, 1);
  CreateVariantComparator(input, 1, sort_key);
  auto key = sort_key.GetValue(0);
  if (key.IsNull()) {
    return false;
  }
  result_key = StringValue::Get(key);
  return true;
}

//! Extract the lower/upper bound of the (primitive) typed stats as Values -
//! leaves a bound as NULL when it is not available.
void GetTypedBounds(const BaseStatistics& typed_stats, Value& min_bound,
                    Value& max_bound) {
  switch (typed_stats.GetStatsType()) {
    case StatisticsType::NUMERIC_STATS:
      if (NumericStats::HasMin(typed_stats)) {
        min_bound = NumericStats::Min(typed_stats);
      }
      if (NumericStats::HasMax(typed_stats)) {
        max_bound = NumericStats::Max(typed_stats);
      }
      break;
    case StatisticsType::STRING_STATS:
      // only VARCHAR has UTF-8 ordered min/max we can turn into valid
      // lower/upper bounds
      if (typed_stats.GetType().id() == LogicalTypeId::VARCHAR) {
        if (StringStats::HasMin(typed_stats)) {
          min_bound = StringStats::TryGetValidMin(typed_stats);
        }
        if (StringStats::HasMax(typed_stats)) {
          max_bound = StringStats::TryGetValidMax(typed_stats);
        }
      }
      break;
    default:
      break;
  }
}

std::unique_ptr<BaseStatistics> VariantComparatorStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& variant_stats = input.child_stats[0];
  // Keep the (loosest) validity baseline - the BLOB sort key is NULL only when
  // the input variant is a SQL NULL, but the input validity is not propagated
  // here: this code only narrows the value bounds, and over-claiming "cannot be
  // NULL" off of incomplete child stats would prune valid rows.
  auto result = BaseStatistics::CreateUnknown(input.expr.GetReturnType());

  if (variant_stats.GetStatsType() != StatisticsType::VARIANT_STATS ||
      !VariantStats::IsShredded(variant_stats)) {
    return result.ToUnique();
  }
  auto& shredded_stats = VariantStats::GetShreddedStats(variant_stats);
  if (!VariantShreddedStats::IsFullyShredded(shredded_stats)) {
    // values can live in the unshredded component with arbitrary type ranks -
    // no bucket
    return result.ToUnique();
  }
  auto& typed_stats = VariantStats::GetTypedStats(shredded_stats);
  if (typed_stats.GetType().IsNested()) {
    // only a primitive shredding maps every value into a single comparator
    // bucket
    return result.ToUnique();
  }

  Value min_bound, max_bound;
  GetTypedBounds(typed_stats, min_bound, max_bound);

  std::string min_key;
  if (TryEncodeBoundKey(context, min_bound, min_key)) {
    StringStats::SetMin(
      result, string_t(min_key.data(), NumericCast<uint32_t>(min_key.size())),
      StringStatsType::TRUNCATED_STATS);
  }
  std::string max_key;
  if (TryEncodeBoundKey(context, max_bound, max_key)) {
    StringStats::SetMax(
      result, string_t(max_key.data(), NumericCast<uint32_t>(max_key.size())),
      StringStatsType::TRUNCATED_STATS);
  }
  return result.ToUnique();
}

}  // namespace

ScalarFunction VariantComparatorFun::GetFunction() {
  auto variant_type = LogicalType::VARIANT();
  ScalarFunction function("variant_comparator", {}, LogicalType::BLOB,
                          VariantComparatorFunction);
  function.GetSignature().AddParameter("input_variant", variant_type);
  function.SetStatisticsCallback(VariantComparatorStats);
  return function;
}

}  // namespace duckdb
