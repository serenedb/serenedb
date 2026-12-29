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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <span>

#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/variant/normalize.hpp"
#include "iresearch/types/variant/shredding.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/types/variant/visitor.hpp"
#include "iresearch/utils/error/binder_exception.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/variant.hpp"
#ifdef D_ASSERT_IS_ENABLED
#include "iresearch/types/value_operations.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#endif

namespace duckdb {
namespace {

struct VariantStatsVisitor {
  using result_type = void;

  static void VisitNull(VariantShreddingStats& stats,
                        idx_t stats_column_index) {
    return;
  }
  static void VisitBoolean(bool val, VariantShreddingStats& stats,
                           idx_t stats_column_index) {
    return;
  }

  static void VisitMetadata(VariantLogicalType type_id,
                            VariantShreddingStats& stats,
                            idx_t stats_column_index) {
    auto& column_stats = stats.GetColumnStats(stats_column_index);
    column_stats.SetType(type_id);
  }

  template<VariantLogicalType, typename T>
  static void VisitFixed(T, VariantShreddingStats&, idx_t) {}

  template<VariantLogicalType>
  static void VisitText(const string_t&, VariantShreddingStats&, idx_t) {}

  template<typename T>
  static void VisitDecimal(T val, uint32_t width, uint32_t scale,
                           VariantShreddingStats& stats,
                           idx_t stats_column_index) {
    auto& column_stats = stats.GetColumnStats(stats_column_index);

    auto decimal_count =
      column_stats
        .type_counts[static_cast<uint8_t>(VariantLogicalType::DECIMAL)];
    D_ASSERT(decimal_count);
    //! Visit is called after VisitMetadata, so even for the first DECIMAL
    //! value, count will already be 1
    decimal_count--;

    if (!decimal_count) {
      column_stats.decimal_width = width;
      column_stats.decimal_scale = scale;
      column_stats.decimal_consistent = true;
      return;
    }

    if (!column_stats.decimal_consistent) {
      return;
    }

    if (width != column_stats.decimal_width ||
        scale != column_stats.decimal_scale) {
      column_stats.decimal_consistent = false;
    }
  }

  static void VisitArray(const UnifiedVariantVectorData& variant, idx_t row,
                         const VariantNestedData& nested_data, idx_t depth,
                         VariantShreddingStats& stats,
                         idx_t stats_column_index) {
    auto& element_stats = stats.GetOrCreateElement(stats_column_index);
    auto index = element_stats.index;
    VariantVisitor<VariantStatsVisitor>::VisitArrayItems(
      variant, row, nested_data, depth, stats, index);
  }

  static void VisitObject(const UnifiedVariantVectorData& variant, idx_t row,
                          const VariantNestedData& nested_data, idx_t depth,
                          VariantShreddingStats& stats,
                          idx_t stats_column_index) {
    //! Then visit the fields in sorted order
    for (idx_t i = 0; i < nested_data.child_count; i++) {
      auto source_children_idx = nested_data.children_idx + i;

      //! Add the key of the field to the result
      auto keys_index = variant.GetKeysIndex(row, source_children_idx);
      auto& key = variant.GetKey(row, keys_index);

      auto& child_stats =
        stats.GetOrCreateField(stats_column_index, key.GetString());
      auto index = child_stats.index;

      //! Visit the child value
      auto values_index = variant.GetValuesIndex(row, source_children_idx);
      VariantVisitor<VariantStatsVisitor>::Visit(variant, row, values_index,
                                                 depth + 1, stats, index);
    }
  }
};

struct UnshreddedValue {
 public:
  UnshreddedValue(uint32_t value_index, uint32_t& target_value_index,
                  std::vector<uint32_t>&& children = {})
    : source_value_index(value_index),
      target_value_index(target_value_index),
      unshredded_children(std::move(children)) {}

 public:
  uint32_t source_value_index;
  uint32_t& target_value_index;
  std::vector<uint32_t> unshredded_children;
};

struct DuckDBVariantShredding : public VariantShredding {
 public:
  explicit DuckDBVariantShredding(idx_t count)
    : VariantShredding(), unshredded_values(count) {}
  ~DuckDBVariantShredding() override = default;

 public:
  void WriteVariantValues(UnifiedVariantVectorData& variant, Vector& result,
                          optional_ptr<const SelectionVector> sel,
                          optional_ptr<const SelectionVector> value_index_sel,
                          optional_ptr<const SelectionVector> result_sel,
                          idx_t count) override;
  void WriteVariantValues(UnifiedVariantVectorData& variant, Vector& result,
                          idx_t count);
  void AnalyzeVariantValues(UnifiedVariantVectorData& variant,
                            optional_ptr<Vector> untyped_values,
                            optional_ptr<const SelectionVector> sel,
                            optional_ptr<const SelectionVector> value_index_sel,
                            optional_ptr<const SelectionVector> result_sel,
                            VariantShreddingState& shredding_state,
                            idx_t count);

 public:
  //! For each row of the variant, the value_index(es) of the values to write to
  //! the 'unshredded' Vector
  std::vector<std::vector<UnshreddedValue>> unshredded_values;
};

}  // namespace

void VariantColumnStatsData::SetType(VariantLogicalType type) {
  type_counts[static_cast<uint8_t>(type)]++;
  total_count++;
}

VariantColumnStatsData& VariantShreddingStats::GetOrCreateElement(
  idx_t parent_index) {
  auto& parent_column = GetColumnStats(parent_index);

  idx_t element_stats = parent_column.element_stats;
  if (parent_column.element_stats == DConstants::INVALID_INDEX) {
    parent_column.element_stats = columns.size();
    element_stats = parent_column.element_stats;
    columns.emplace_back(element_stats);
  }
  return GetColumnStats(element_stats);
}

VariantColumnStatsData& VariantShreddingStats::GetOrCreateField(
  idx_t parent_index, const std::string& name) {
  auto& parent_column = columns[parent_index];
  auto it = parent_column.field_stats.find(name);

  idx_t field_stats;
  if (it == parent_column.field_stats.end()) {
    it = parent_column.field_stats.emplace(name, columns.size()).first;
    field_stats = it->second;
    columns.emplace_back(field_stats);
  } else {
    field_stats = it->second;
  }
  return GetColumnStats(field_stats);
}

VariantColumnStatsData& VariantShreddingStats::GetColumnStats(idx_t index) {
  D_ASSERT(columns.size() > index);
  return columns[index];
}

const VariantColumnStatsData& VariantShreddingStats::GetColumnStats(
  idx_t index) const {
  D_ASSERT(columns.size() > index);
  return columns[index];
}

static bool CanFlattenShreddedType(const LogicalType& type) {
  if (type.IsNested()) {
    // cannot flatten nested types
    return false;
  }
  return true;
}

static LogicalType SetShreddedType(const LogicalType& typed_value,
                                   bool fully_consistent) {
  if (fully_consistent && CanFlattenShreddedType(typed_value)) {
    // fully consistent and this is a primitive type - we can flatten the type
    // entirely
    return typed_value;
  }
  child_list_t<LogicalType> child_types;
  child_types.emplace_back("typed_value", typed_value);
  if (!fully_consistent) {
    child_types.emplace_back("untyped_value_index", LogicalType::UINTEGER);
  }
  return LogicalType::STRUCT(child_types);
}

bool VariantShreddingStats::GetShreddedTypeInternal(
  const VariantColumnStatsData& column, LogicalType& out_type,
  optional_idx parent_count, bool force_partial) const {
  if (parent_count.IsValid() && column.total_count > parent_count.GetIndex()) {
    throw InternalException(
      "Column count is larger than parent count - this should not be possible");
  }
  auto total_value_count =
    parent_count.IsValid() ? parent_count.GetIndex() : column.total_count;
  const auto null_count = column.type_counts[0];
  if (null_count == column.total_count) {
    //! All NULL, emit INT32
    auto fully_consistent = !force_partial && null_count == total_value_count;
    out_type = SetShreddedType(LogicalTypeId::INTEGER, fully_consistent);
    return true;
  }

  idx_t max_count = 0;
  uint8_t type_index = 0;
  //! Skip the 'VARIANT_NULL' type, we can't shred on NULL
  for (uint8_t i = 1; i < static_cast<uint8_t>(VariantLogicalType::ENUM_SIZE);
       i++) {
    if (i == static_cast<uint8_t>(VariantLogicalType::DECIMAL) &&
        !column.decimal_consistent) {
      //! Can't shred on DECIMAL, not consistent
      continue;
    }
    idx_t count = column.type_counts[i] + null_count;
    if (!max_count || count > max_count) {
      max_count = count;
      type_index = i;
    }
  }

  if (!max_count) {
    return false;
  }

  bool fully_consistent = !force_partial && max_count == total_value_count;
  if (type_index == static_cast<uint8_t>(VariantLogicalType::OBJECT)) {
    child_list_t<LogicalType> child_types;
    for (auto& entry : column.field_stats) {
      auto& child_column = GetColumnStats(entry.second);
      if (entry.first.empty()) {
        //! Do not include empty field names in the shredded type!
        continue;
      }
      LogicalType child_type;
      if (GetShreddedTypeInternal(child_column, child_type, total_value_count,
                                  force_partial)) {
        child_types.emplace_back(entry.first, child_type);
      }
    }
    if (child_types.empty()) {
      return false;
    }
    absl::c_sort(child_types, [](const auto& a, const auto& b) {
      return a.first.GetIdentifierName() < b.first.GetIdentifierName();
    });
    // always set objects as not being fully consistent
    fully_consistent = false;
    auto shredded_type = LogicalType::STRUCT(child_types);
    out_type = SetShreddedType(shredded_type, fully_consistent);
    return true;
  }
  if (type_index == static_cast<uint8_t>(VariantLogicalType::ARRAY)) {
    D_ASSERT(column.element_stats != DConstants::INVALID_INDEX);
    auto& element_column = GetColumnStats(column.element_stats);
    LogicalType element_type;
    if (!GetShreddedTypeInternal(element_column, element_type, optional_idx(),
                                 force_partial)) {
      return false;
    }
    auto shredded_type = LogicalType::LIST(element_type);
    out_type = SetShreddedType(shredded_type, fully_consistent);
    return true;
  }
  if (type_index == static_cast<uint8_t>(VariantLogicalType::DECIMAL)) {
    auto shredded_type =
      LogicalType::DECIMAL(static_cast<uint8_t>(column.decimal_width),
                           static_cast<uint8_t>(column.decimal_scale));
    out_type = SetShreddedType(shredded_type, fully_consistent);
    return true;
  }
  out_type = SetShreddedType(
    VariantTypes::ToSQL(static_cast<VariantLogicalType>(type_index)),
    fully_consistent);
  return true;
}

LogicalType VariantShreddingStats::GetShreddedType(bool force_partial) const {
  auto& root_column = GetColumnStats(0);

  child_list_t<LogicalType> child_types;
  child_types.emplace_back("unshredded", VariantShredding::GetUnshreddedType());
  LogicalType shredded_type;
  if (GetShreddedTypeInternal(root_column, shredded_type, optional_idx(),
                              force_partial)) {
    child_types.emplace_back("shredded", shredded_type);
  }
  return LogicalType::STRUCT(child_types);
}

void VariantShreddingStats::Update(const Vector& input, idx_t count) {
  RecursiveUnifiedVectorFormat recursive_format;
  Vector::RecursiveToUnifiedFormat(input, recursive_format);
  UnifiedVariantVectorData variant(recursive_format);

  for (idx_t i = 0; i < count; i++) {
    VariantVisitor<VariantStatsVisitor>::Visit(variant, i, 0, 0, *this,
                                               static_cast<idx_t>(0));
  }
}

static std::vector<uint32_t> UnshreddedObjectChildren(
  UnifiedVariantVectorData& variant, uint32_t row, uint32_t value_index,
  VariantShreddingState& shredding_state) {
  auto nested_data = VariantUtils::DecodeNestedData(variant, row, value_index);

  std::vector<uint32_t> unshredded_children;
  unshredded_children.reserve(nested_data.child_count);
  for (uint32_t i = 0; i < nested_data.child_count; i++) {
    auto keys_index = variant.GetKeysIndex(row, nested_data.children_idx + i);
    auto& key = variant.GetKey(row, keys_index);
    if (shredding_state.shredded_fields.contains(key.AsView())) {
      continue;
    }
    unshredded_children.emplace_back(i);
  }
  return unshredded_children;
}

//! ~~Write the unshredded values~~, also receiving the 'untyped_value_index'
//! Vector to populate Marking the rows that are shredded in the shredding state
void DuckDBVariantShredding::AnalyzeVariantValues(
  UnifiedVariantVectorData& variant, optional_ptr<Vector> untyped_values,
  optional_ptr<const SelectionVector> sel,
  optional_ptr<const SelectionVector> value_index_sel,
  optional_ptr<const SelectionVector> result_sel,
  VariantShreddingState& shredding_state, idx_t count) {
  //
  // auto &validity = FlatVector::ValidityMutable(value);
  uint32_t* untyped_data = nullptr;
  if (untyped_values) {
    untyped_data = FlatVector::GetDataMutable<uint32_t>(*untyped_values);
  }

  for (uint32_t i = 0; i < static_cast<uint32_t>(count); i++) {
    uint32_t value_index = 0;
    if (value_index_sel) {
      value_index = static_cast<uint32_t>(value_index_sel->get_index(i));
    }

    uint32_t row = i;
    if (sel) {
      row = static_cast<uint32_t>(sel->get_index(i));
    }

    uint32_t result_index = i;
    if (result_sel) {
      result_index = static_cast<uint32_t>(result_sel->get_index(i));
    }

    if (variant.RowIsValid(row) &&
        shredding_state.ValueIsShredded(variant, row, value_index)) {
      shredding_state.SetShredded(row, value_index, result_index);
      if (shredding_state.type.id() != LogicalTypeId::STRUCT) {
        //! Value is shredded, directly write a `NULL` to the 'value' if the
        //! type is not an OBJECT
        if (untyped_values) {
          FlatVector::ValidityMutable(*untyped_values).SetInvalid(result_index);
        }
        continue;
      }

      //! When the type is OBJECT, all excess fields would still need to be
      //! written to the 'value'
      auto unshredded_children =
        UnshreddedObjectChildren(variant, row, value_index, shredding_state);
      if (unshredded_children.empty()) {
        //! Fully shredded object
        if (untyped_values) {
          FlatVector::ValidityMutable(*untyped_values).SetInvalid(result_index);
        }
      } else {
        //! Deal with partially shredded objects
        if (!untyped_data) {
          throw InvalidInputException(
            "Failed to shred variant value - untyped_value was not set but "
            "inconsistent values were found");
        }
        unshredded_values[row].emplace_back(value_index,
                                            untyped_data[result_index],
                                            std::move(unshredded_children));
      }
      continue;
    }

    //! Deal with unshredded values
    if (!variant.RowIsValid(row) || variant.GetTypeId(row, value_index) ==
                                      VariantLogicalType::VARIANT_NULL) {
      //! NULL is reserved for NULL Variant values
      if (untyped_values) {
        FlatVector::ValidityMutable(*untyped_values).SetInvalid(result_index);
      }
    } else {
      if (!untyped_data) {
        throw InvalidInputException(
          "Failed to shred variant value - untyped_value was not set but "
          "inconsistent values were found");
      }
      unshredded_values[row].emplace_back(value_index,
                                          untyped_data[result_index]);
    }
  }
}

//! Receive a 'shredded' result Vector, consisting of the 'typed_value' and the
//! 'untyped_value_index' Vector
void DuckDBVariantShredding::WriteVariantValues(
  UnifiedVariantVectorData& variant, Vector& result,
  optional_ptr<const SelectionVector> sel,
  optional_ptr<const SelectionVector> value_index_sel,
  optional_ptr<const SelectionVector> result_sel, idx_t count) {
  std::reference_wrapper<Vector> typed_value_ref(result);
  optional_ptr<Vector> untyped_value_index;
  if (result.GetType().id() == LogicalTypeId::STRUCT) {
    // "typed_value", "untyped_value"
    auto& child_vectors = StructVector::GetEntries(result);
#ifdef D_ASSERT_IS_ENABLED
    auto& result_type = result.GetType();
    D_ASSERT(result_type.id() == LogicalTypeId::STRUCT);
    auto& child_types = StructType::GetChildTypes(result_type);
    D_ASSERT(child_types.size() == child_vectors.size());
#endif
    typed_value_ref = child_vectors[VariantStats::TYPED_VALUE_INDEX];
    if (child_vectors.size() > 1) {
      D_ASSERT(child_vectors.size() == 2);
      untyped_value_index = child_vectors[VariantStats::UNTYPED_VALUE_INDEX];
    }
  }
  auto& typed_value = typed_value_ref.get();

  VariantShreddingState shredding_state(typed_value.GetType(), count);
  AnalyzeVariantValues(variant, untyped_value_index, sel, value_index_sel,
                       result_sel, shredding_state, count);

  SelectionVector null_values;
  if (shredding_state.count) {
    WriteTypedValues(variant, typed_value, shredding_state.shredded_sel,
                     shredding_state.values_index_sel,
                     shredding_state.result_sel, shredding_state.count);
    //! Set the rows that aren't shredded to NULL
    idx_t sel_idx = 0;
    for (idx_t i = 0; i < count; i++) {
      auto original_index = result_sel ? result_sel->get_index(i) : i;
      if (sel_idx < shredding_state.count &&
          shredding_state.result_sel[sel_idx] == original_index) {
        sel_idx++;
        continue;
      }
      FlatVector::SetNull(typed_value, original_index, true);
    }
  } else {
    //! Set all rows of the typed_value to NULL, nothing is shredded on
    for (idx_t i = 0; i < count; i++) {
      FlatVector::SetNull(typed_value,
                          result_sel ? result_sel->get_index(i) : i, true);
    }
  }
}

void DuckDBVariantShredding::WriteVariantValues(
  UnifiedVariantVectorData& variant, Vector& result, idx_t count) {
  // write the top-level variant values
  WriteVariantValues(variant, result, nullptr, nullptr, nullptr, count);
  //! Propagate NULL values from the top-level input variant to the shredded
  //! child struct
  for (idx_t row = 0; row < count; row++) {
    if (!variant.RowIsValid(row)) {
      FlatVector::SetNull(result, row, true);
    }
  }
}

LogicalType VariantShredding::ForcedShreddingType(
  const std::string& type_name) {
  if (type_name.empty()) {
    return LogicalType::INVALID;
  }
  auto logical_type = LogicalType::FromText(type_name);

  TypeVisitor::Contains(logical_type, [](const LogicalType& type) {
    if (type.IsNested()) {
      if (type.id() != LogicalTypeId::STRUCT &&
          type.id() != LogicalTypeId::LIST) {
        throw InvalidInputException(
          "Shredding can consist of the nested types LIST (for ARRAY Variant "
          "values) "
          "or STRUCT (for OBJECT Variant values), not %s",
          type.ToString());
      }
      return false;
    }
    if (!VariantTypes::Has(type.id())) {
      throw InvalidInputException("Variants can not be shredded on type: %s",
                                  type.ToString());
    }
    return false;
  });

  return LogicalType::STRUCT(
    {{"unshredded", GetUnshreddedType()},
     {"shredded", VariantStats::GetShreddingType(logical_type)}});
}

void VariantShredding::ShredVariantData(const Vector& input, Vector& output,
                                        idx_t count) {
  RecursiveUnifiedVectorFormat recursive_format;
  Vector::RecursiveToUnifiedFormat(input, recursive_format);
  UnifiedVariantVectorData variant(recursive_format);

  auto& child_vectors = StructVector::GetEntries(output);

  //! First traverse the Variant to write the shredded values and collect the
  //! 'untyped_value_index'es
  DuckDBVariantShredding shredding(count);
  shredding.WriteVariantValues(variant, child_vectors[1], count);

  //! Now we can write the unshredded values
  auto& unshredded = child_vectors[0];
  VariantNormalizer::WriteRows(
    input, variant, count,
    [&](idx_t row) { return !shredding.unshredded_values[row].empty(); },
    [&](idx_t row, VariantNormalizerState& state) {
      for (auto& value : shredding.unshredded_values[row]) {
        value.target_value_index = state.values_size + 1;
        if (value.unshredded_children.empty()) {
          VariantVisitor<VariantNormalizer>::Visit(
            variant, row, value.source_value_index, 0, state);
          continue;
        }
        VariantNormalizer::WriteFields(
          variant, row,
          VariantUtils::DecodeNestedData(variant, row,
                                         value.source_value_index),
          value.unshredded_children, state);
      }
    },
    unshredded);

  if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    unshredded.SetVectorType(VectorType::CONSTANT_VECTOR);
    FlatVector::SetSize(unshredded, count_t(count));
  }

#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  Vector roundtrip_result(LogicalType::VARIANT(), count);
  VariantUtils::UnshredVariantData(output, roundtrip_result, count);

  for (idx_t i = 0; i < count; i++) {
    auto input_val = input.GetValue(i);
    auto roundtripped_val = roundtrip_result.GetValue(i);

    Vector input_vec(input_val, count_t(1));
    Vector roundtripped_vec(roundtripped_val, count_t(1));

    Vector normalized_input(LogicalType::VARIANT(), 1);
    Vector normalized_roundtrip(LogicalType::VARIANT(), 1);
    VariantNormalizer::Normalize(input_vec, normalized_input);
    VariantNormalizer::Normalize(roundtripped_vec, normalized_roundtrip);

    auto normalized_input_value = normalized_input.GetValue(0);
    auto normalized_roundtrip_value = normalized_roundtrip.GetValue(0);
    if (!ValueOperations::NotDistinctFrom(normalized_input_value,
                                          normalized_roundtrip_value)) {
      throw InternalException(
        "Shredding roundtrip verification failed for row: %d, expected: %s, "
        "actual: %s",
        i, input_val.ToString(), roundtripped_val.ToString());
    }
  }

#endif
}

void VariantShredding::DebugShred(Vector& variant, idx_t count) {
  D_ASSERT(variant.GetType().id() == LogicalTypeId::VARIANT);
  if (count == 0 || variant.GetVectorType() == VectorType::SHREDDED_VECTOR) {
    //! nothing to do (already shredded, or empty)
    return;
  }

  Vector materialized(LogicalType::VARIANT(), count);
  VectorOperations::Copy(variant, materialized, count, 0, 0);
  FlatVector::SetSize(materialized, count);
  variant.Reference(materialized);

  //! Derive the shredding schema from the *first* value only - subsequent
  //! values that don't match it will be partially shredded (i.e. fall back to
  //! the unshredded/overlay component)
  VariantShreddingStats stats;
  stats.Update(materialized, 1);
  //! force_partial keeps the overlay columns so that later values that don't
  //! match the first value's schema are partially shredded instead of failing
  //! to shred
  auto shredded_struct_type = stats.GetShreddedType(true);
  if (StructType::GetChildCount(shredded_struct_type) < 2) {
    //! the first value did not yield a shreddable type (only the 'unshredded'
    //! component) - leave as-is
    return;
  }

  //! Shred into a STRUCT(unshredded, shredded) and wrap it as a SHREDDED_VECTOR
  Vector shredded_struct(shredded_struct_type, count);
  ShredVariantData(variant, shredded_struct, count);
  FlatVector::SetSize(shredded_struct, count_t(count));
  variant.Shred(shredded_struct, count);
}

}  // namespace duckdb
