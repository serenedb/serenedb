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

#pragma once

#include "iresearch/types/decimal.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct VariantShreddingState {
 public:
  VariantShreddingState(const LogicalType& type, idx_t total_count,
                        VariantTypes::Set supported = ~VariantTypes::Set{0});

 public:
  IRS_FORCE_INLINE bool ValueIsShredded(PlainVariantNode value) const {
    const auto type_id = value.GetTypeId();
    return (variant_types & VariantTypes::SetOf(type_id)) &&
           (type_id != VariantLogicalType::DECIMAL ||
            DecimalIsShredded(value.GetDecimal()));
  }
  void AppendUnshreddedChildren(const PlainVariantObject& object,
                                irs::TrackedVector<uint32_t>& children) const;
  void SetShredded(uint32_t row, uint32_t values_index, uint32_t result_idx);

 public:
  //! The type the field is shredded on
  const LogicalType& type;
  //! The types of the values that are shredded on it
  VariantTypes::Set variant_types;
  irs::containers::FlatHashSet<std::string_view> shredded_fields;
  //! row that is shredded
  SelectionVector shredded_sel;
  //! 'values_index' of the shredded value
  SelectionVector values_index_sel;
  //! result row of the shredded value
  SelectionVector result_sel;
  //! The amount of rows that are shredded on
  idx_t count = 0;

 private:
  bool DecimalIsShredded(VariantDecimalData decimal) const;
};

struct VariantShredding {
 public:
  VariantShredding() {}
  virtual ~VariantShredding() = default;

 public:
  static LogicalType GetUnshreddedType() {
    return LogicalType::STRUCT(
      StructType::GetChildTypes(LogicalType::VARIANT()));
  }
  static LogicalType ForcedShreddingType(const std::string& type_name);
  static void ShredVariantData(const Vector& input, Vector& output,
                               idx_t count);
  //! Debug/verification helper: shred a (top-level) VARIANT vector in place,
  //! deriving the shredding schema from the first value (so inconsistent values
  //! become partially shredded). No-op if the vector is already shredded or the
  //! first value yields no shreddable type.
  static void DebugShred(Vector& variant, idx_t count);

 public:
  virtual void WriteVariantValues(
    UnifiedVariantVectorData& variant, Vector& result,
    optional_ptr<const SelectionVector> sel,
    optional_ptr<const SelectionVector> value_index_sel,
    optional_ptr<const SelectionVector> result_sel, idx_t count) = 0;

 protected:
  idx_t typed_value_index = VariantStats::TYPED_VALUE_INDEX;
  idx_t untyped_value_index = VariantStats::UNTYPED_VALUE_INDEX;

 protected:
  void WriteTypedValues(UnifiedVariantVectorData& variant, Vector& result,
                        const SelectionVector& sel,
                        const SelectionVector& value_index_sel,
                        const SelectionVector& result_sel, idx_t count);
  void WriteTypedOrNull(UnifiedVariantVectorData& variant, Vector& typed_value,
                        const VariantShreddingState& state,
                        optional_ptr<const SelectionVector> result_sel,
                        idx_t count);
  virtual void WriteMissingField(Vector& vector, idx_t index) {
    FlatVector::GetDataMutable<uint32_t>(vector)[index] = 0;
  }

 private:
  void WriteTypedObjectValues(UnifiedVariantVectorData& variant, Vector& result,
                              const SelectionVector& sel,
                              const SelectionVector& value_index_sel,
                              const SelectionVector& result_sel, idx_t count);
  void WriteTypedArrayValues(UnifiedVariantVectorData& variant, Vector& result,
                             const SelectionVector& sel,
                             const SelectionVector& value_index_sel,
                             const SelectionVector& result_sel, idx_t count);
  void WriteTypedPrimitiveValues(UnifiedVariantVectorData& variant,
                                 Vector& result, const SelectionVector& sel,
                                 const SelectionVector& value_index_sel,
                                 const SelectionVector& result_sel,
                                 idx_t count);
};

}  // namespace duckdb
