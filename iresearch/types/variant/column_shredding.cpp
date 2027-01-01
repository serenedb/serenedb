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
#include "iresearch/types/variant/builder.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/shredding.hpp"
#include "iresearch/types/variant/shredding_stats.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/variant.hpp"
#ifdef DEBUG
#include "iresearch/types/value_operations.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#endif

namespace duckdb {
namespace {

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
  explicit DuckDBVariantShredding(idx_t count) : unshredded_values(count) {}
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

struct ChosenFields {
  PlainVariantObject object;
  std::span<const uint32_t> chosen;

  idx_t size() const { return chosen.size(); }
  static constexpr bool IsMissing(idx_t) { return false; }
  const string_t& Key(idx_t position) const {
    return object.Key(chosen[position]);
  }
  PlainVariantNode Value(idx_t position) const {
    return object.Value(chosen[position]);
  }
};

struct UnshreddedSource {
  const UnifiedVariantVectorData& variant;
  std::span<std::vector<UnshreddedValue>> rows;
  VariantEmitter<VariantNode> emitter;
  VariantKeySorter key_sorter;

  bool Emit(idx_t row, VariantBuilder& builder) {
    for (auto& value : rows[row]) {
      value.target_value_index = builder.LocalValue() + 1;
      const PlainVariantNode source(variant, row, value.source_value_index);
      if (value.unshredded_children.empty()) {
        emitter.Emit(VariantNode(source), builder);
      } else {
        const ChosenFields fields{source.GetObjectChildren(),
                                  value.unshredded_children};
        const auto keys = key_sorter.Sort(fields, 0);
        builder.EmitObject(
          keys.size(), [&](idx_t i) { return keys[i].key; },
          [&](idx_t i) {
            emitter.Emit(VariantNode(fields.Value(keys[i].position)), builder);
          });
      }
    }
    return rows[row].empty();
  }
};

}  // namespace

static std::vector<uint32_t> UnshreddedObjectChildren(
  PlainVariantNode object, const VariantShreddingState& shredding_state) {
  const auto nested_data = object.GetNestedData();

  std::vector<uint32_t> unshredded_children;
  unshredded_children.reserve(nested_data.child_count);
  for (uint32_t i = 0; i < nested_data.child_count; i++) {
    const auto& key = object.GetChildKey(nested_data.children_idx + i);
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
  uint32_t* untyped_data = nullptr;
  if (untyped_values) {
    untyped_data = FlatVector::GetDataMutable<uint32_t>(*untyped_values);
  }

  const auto keep = [&](uint32_t row, uint32_t value_index,
                        uint32_t result_index, auto&&... children) {
    if (!untyped_data) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Failed to shred variant value - untyped_value was not set but "
                "inconsistent values were found"));
    }
    unshredded_values[row].emplace_back(value_index, untyped_data[result_index],
                                        std::move(children)...);
  };
  const bool is_object = shredding_state.type.id() == LogicalTypeId::STRUCT;
  for (idx_t i = 0; i < count; i++) {
    const auto value_index =
      value_index_sel ? static_cast<uint32_t>(value_index_sel->get_index(i))
                      : 0;
    const auto row = static_cast<uint32_t>(sel ? sel->get_index(i) : i);
    const auto result_index =
      static_cast<uint32_t>(result_sel ? result_sel->get_index(i) : i);

    if (variant.RowIsValid(row)) {
      const PlainVariantNode value(variant, row, value_index);
      if (shredding_state.ValueIsShredded(value)) {
        shredding_state.SetShredded(row, value_index, result_index);
        if (is_object) {
          //! When the type is OBJECT, all excess fields would still need to be
          //! written to the 'value'
          auto children = UnshreddedObjectChildren(value, shredding_state);
          if (!children.empty()) {
            keep(row, value_index, result_index, std::move(children));
            continue;
          }
        }
      } else if (value.GetTypeId() != VariantLogicalType::VARIANT_NULL) {
        keep(row, value_index, result_index);
        continue;
      }
    }
    if (untyped_values) {
      FlatVector::ValidityMutable(*untyped_values).SetInvalid(result_index);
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
#ifdef DEBUG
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

  WriteTypedOrNull(variant, typed_value, shredding_state, result_sel, count);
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
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Shredding can consist of the nested types LIST (for ARRAY "
                  "Variant values) or STRUCT (for OBJECT Variant values), not ",
                  type.ToString()));
      }
      return false;
    }
    if (!VariantTypes::Has(type.id())) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Variants can not be shredded on type: ", type.ToString()));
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
  UnshreddedSource source{variant, shredding.unshredded_values};
  BuildVariant(source, count, unshredded);

  if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    unshredded.SetVectorType(VectorType::CONSTANT_VECTOR);
    FlatVector::SetSize(unshredded, count_t(count));
  }

#ifdef DEBUG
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
    VariantUtils::ToVariant(VariantIterator(input_vec), 1, normalized_input);
    VariantUtils::ToVariant(VariantIterator(roundtripped_vec), 1,
                            normalized_roundtrip);

    auto normalized_input_value = normalized_input.GetValue(0);
    auto normalized_roundtrip_value = normalized_roundtrip.GetValue(0);
    if (!ValueOperations::NotDistinctFrom(normalized_input_value,
                                          normalized_roundtrip_value)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Shredding roundtrip verification failed for row: ", i,
                ", expected: ", input_val.ToString(),
                ", actual: ", roundtripped_val.ToString()));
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
