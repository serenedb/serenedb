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

#include <magic_enum/magic_enum.hpp>
#include <string>
#include <variant>
#include <vector>

#include "iresearch/types/bit.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/types/variant/comparison.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/sort_key_strings.hpp"
#include "server/function/scalar/variant/functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

//===--------------------------------------------------------------------===//
// Variant Comparator Encoding
//===--------------------------------------------------------------------===//
// VARIANT is physically a STRUCT (keys/children/values/data), but ordering it
// by that physical representation does not match the logical ordering of the
// values it stores. Instead we traverse the variant and emit a sort key per
// value as [type-rank][value]. Sorting is performed by type first and value
// second. Object keys are processed in string-sorted order so that objects that
// only differ in key order (e.g. {'b': 10, 'a': 1} and {'a': 1, 'b': 10})
// compare equal.
//
// Types are grouped into "ranks": all numbers fold into a single NUMBER rank
// (compared by numeric value). Everything else keeps its own rank.
//
// The produced key is byte-comparable and self-contained - it is only ever
// compared against other variant_comparator outputs.

constexpr char LIST_DELIMITER = 0;
constexpr char OBJECT_ENTRY = 1;

template<typename OPERATOR>
void VariantEncodeString(string_t str, std::string& key) {
  const auto start = key.size();
  key.resize_and_overwrite(
    start + OPERATOR::GetEncodeLength(str), [&](char* data, size_t size) {
      OPERATOR::template Encode<false>(data_ptr_cast(data + start), str);
      return size;
    });
}

struct OpenValue {
  std::variant<VariantArrayIterator, VariantObjectIterator> children;
  idx_t next = 0;
};

bool EncodeVariantNode(const VariantNode& it, std::string& key,
                       std::vector<OpenValue>& open) {
  const auto type_id = it.GetTypeId();
  const auto comparison_type = GetVariantComparisonType(type_id);
  // write the type rank - this guarantees values are ordered by type first
  key.push_back(static_cast<char>(comparison_type));

  switch (comparison_type) {
    case VariantComparisonType::NULL_VALUE:
      // no payload - the rank fully describes the value
      break;
    case VariantComparisonType::BOOLEAN:
      key.push_back(type_id == VariantLogicalType::BOOL_TRUE ? 1 : 0);
      break;
    // all numbers fold into the NUMBER rank and compare by numeric value
    case VariantComparisonType::NUMBER:
      VariantAppendNumberKey(type_id, it, key);
      break;
    case VariantComparisonType::UUID:
      VariantAppendFixedKey(it.GetData<hugeint_t>(), key);
      break;
    // DATE and all (non-tz) TIMESTAMP precisions fold into the TIMESTAMP rank
    // and compare as the number of nanoseconds since the epoch (DATE compares
    // as midnight of that day, TIMESTAMP WITH TIME ZONE as its UTC instant).
    // int128 is used so that the conversion to nanoseconds is lossless across
    // the full range of each type. The type rank already separates the tz /
    // non-tz groups.
    case VariantComparisonType::TIMESTAMP:
      VariantAppendFixedKey(VariantGetTimestampValue(type_id, it), key);
      break;
    case VariantComparisonType::TIMESTAMP_TZ:
      VariantAppendFixedKey(VariantGetTimestampTZValue(type_id, it), key);
      break;
    // TIME precisions fold into the TIME rank and compare as nanoseconds since
    // midnight (fits in int64)
    case VariantComparisonType::TIME:
      VariantAppendFixedKey(VariantGetTimeValue(type_id, it), key);
      break;
    case VariantComparisonType::TIME_TZ:
      // TIME WITH TIME ZONE requires a dedicated byte-comparable transform
      VariantAppendFixedKey(it.GetData<dtime_tz_t>().sort_key(), key);
      break;
    case VariantComparisonType::INTERVAL:
      // normalize the interval so that equal intervals encode identically
      VariantAppendFixedKey(it.GetData<interval_t>().Normalize(), key);
      break;
    case VariantComparisonType::VARCHAR:
      VariantEncodeString<SortKeyVarcharOperator>(it.GetString(), key);
      break;
    case VariantComparisonType::BLOB:
    case VariantComparisonType::GEOMETRY:
    case VariantComparisonType::GEOGRAPHY:
      VariantEncodeString<SortKeyBlobOperator>(it.GetString(), key);
      break;
    case VariantComparisonType::BITSTRING: {
      // BIT is ordered by its logical bit sequence, not by its raw bytes -
      // expand each bit to a sort key byte (matching the
      // bitstring_byte_comparable collation), terminated so a shorter bitstring
      // (a prefix) sorts before a longer one
      auto bitstring = it.GetString();
      auto bit_length = Bit::BitLength(bitstring);
      for (idx_t bit_idx = 0; bit_idx < bit_length; bit_idx++) {
        key.push_back(static_cast<char>(Bit::SortKeyByte(bitstring, bit_idx)));
      }
      key.push_back(SortKeyWord::STRING_DELIMITER);
      break;
    }
    case VariantComparisonType::ARRAY:
      open.push_back({.children = it.GetArrayChildren()});
      return true;
    case VariantComparisonType::OBJECT:
      // process the children in string-sorted key order so that objects that
      // only differ in key order compare equal
      open.push_back({.children = it.GetObjectChildren(
                        VariantIterationOrder::LEXICOGRAPHIC)});
      return true;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Variant type ", magic_enum::enum_name(type_id),
                              " is not supported in variant_comparator"));
  }
  return false;
}

bool EncodeChildren(std::string& key, std::vector<OpenValue>& open) {
  auto& [children, next] = open.back();
  if (const auto* elements = std::get_if<VariantArrayIterator>(&children)) {
    while (next != elements->size()) {
      if (EncodeVariantNode((*elements)[next++], key, open)) {
        return false;
      }
    }
    return true;
  }
  const auto& entries =
    std::get<VariantObjectIterator>(children).OrderedEntries();
  while (next != entries.size()) {
    const auto& entry = entries[next++];
    key.push_back(OBJECT_ENTRY);
    VariantEncodeString<SortKeyVarcharOperator>(entry.key, key);
    if (EncodeVariantNode(entry.value, key, open)) {
      return false;
    }
  }
  return true;
}

void EncodeVariantValue(const VariantNode& root, std::string& key,
                        std::vector<OpenValue>& open) {
  EncodeVariantNode(root, key, open);
  while (!open.empty()) {
    if (EncodeChildren(key, open)) {
      open.pop_back();
      key.push_back(LIST_DELIMITER);
    }
  }
}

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

  //! reused growable buffer - the key is encoded once and then copied into the
  //! result vector
  std::string buffer;
  std::vector<OpenValue> open;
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
    // encode the key once into the (reused) buffer, then hand it to the writer
    // (which copies it). NULLs are handled via validity above, so no
    // NULL/validity prefix byte is needed in the key.
    buffer.clear();
    EncodeVariantValue(root, buffer, open);
    writer.WriteValue(
      string_t(buffer.data(), NumericCast<uint32_t>(buffer.size())));
  }
}

// variant_comparator produces a binary, byte-comparable sort key for a VARIANT
// value. It is used as a collation for VARIANT so that comparison / ordering /
// grouping all operate on the logical ordering of variant values (see
// EncodeVariantValue above). Unlike the create_sort_key scalar (which uses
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
