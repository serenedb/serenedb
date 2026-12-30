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
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct VariantColumnStatsData {
 public:
  explicit VariantColumnStatsData(idx_t index) : index(index) {}

 public:
  void SetType(VariantLogicalType type);

 public:
  //! The index in the 'columns' of the VariantShreddingStats
  idx_t index;
  //! Count of each variant type encountered
  idx_t type_counts[static_cast<uint8_t>(VariantLogicalType::ENUM_SIZE)] = {0};
  uint32_t decimal_width;
  uint32_t decimal_scale;
  bool decimal_consistent = false;

  idx_t total_count = 0;
  //! indices into the top-level 'columns' vector where the stats for the
  //! field/element live
  irs::TrackedFlatHashMap<std::string, idx_t> field_stats;
  idx_t element_stats = DConstants::INVALID_INDEX;
};

struct VariantShreddingStats {
 public:
  VariantShreddingStats() { columns.emplace_back(0); }

 public:
  VariantColumnStatsData& GetOrCreateElement(idx_t parent_index);
  VariantColumnStatsData& GetOrCreateField(idx_t parent_index,
                                           const std::string& name);

  VariantColumnStatsData& GetColumnStats(idx_t index);
  const VariantColumnStatsData& GetColumnStats(idx_t index) const;

 public:
  void Update(const Vector& input, idx_t count);
  //! If force_partial is set, every level keeps its 'untyped_value_index'
  //! (overlay) column even when the sampled values are fully consistent -
  //! allowing later inconsistent values to be partially shredded.
  LogicalType GetShreddedType(bool force_partial = false) const;

 private:
  bool GetShreddedTypeInternal(const VariantColumnStatsData& column,
                               LogicalType& out_type,
                               optional_idx parent_count = optional_idx(),
                               bool force_partial = false) const;

 private:
  //! Nested type analysis
  irs::TrackedVector<VariantColumnStatsData> columns;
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
  virtual void WriteMissingField(Vector& vector, idx_t index);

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

struct VariantShreddingState {
 public:
  explicit VariantShreddingState(const LogicalType& type, idx_t total_count);
  virtual ~VariantShreddingState() = default;

 public:
  bool ValueIsShredded(UnifiedVariantVectorData& variant, idx_t row,
                       uint32_t values_index);
  void AppendUnshreddedChildren(const UnifiedVariantVectorData& variant,
                                idx_t row, const VariantNestedData& nested,
                                irs::TrackedVector<uint32_t>& children) const;
  void SetShredded(uint32_t row, uint32_t values_index, uint32_t result_idx);
  virtual const irs::containers::FlatHashSet<VariantLogicalType>&
  GetVariantTypes() = 0;

 public:
  //! The type the field is shredded on
  const LogicalType& type;
  irs::containers::FlatHashSet<std::string_view> shredded_fields;
  //! row that is shredded
  SelectionVector shredded_sel;
  //! 'values_index' of the shredded value
  SelectionVector values_index_sel;
  //! result row of the shredded value
  SelectionVector result_sel;
  //! The amount of rows that are shredded on
  idx_t count = 0;
};

}  // namespace duckdb
