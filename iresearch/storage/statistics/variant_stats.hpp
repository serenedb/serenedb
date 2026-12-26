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

#pragma once

#include "iresearch/common/column_index.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/common/types/variant.hpp"
#include "iresearch/storage/storage_index.hpp"

namespace duckdb {

class BaseStatistics;
class Value;

enum class VariantStatsShreddingState : uint8_t {
  //! Uninitialized, not unshredded/shredded
  UNINITIALIZED,
  //! No shredding applied yet
  NOT_SHREDDED,
  //! Shredded consistently
  SHREDDED,
  //! Result from combining incompatible shreddings
  INCONSISTENT,
};

struct VariantStatsData {
  //! Whether the VARIANT is stored in shredded form
  VariantStatsShreddingState shredding_state;
};

struct VariantShreddedStats {
 public:
  static bool IsFullyShredded(const BaseStatistics& stats);
  static optional_ptr<const BaseStatistics> FindChildStats(
    const BaseStatistics& stats, const VariantPathComponent& component);
};

//! VARIANT as a type can hold arbitrarily typed values within the same column.
//! In storage, we apply shredding to the VARIANT column, this means that we
//! find the most common type among all these values. And for those values we
//! store them separately from the rest of the values, in a structured way (like
//! you would store any other column).
struct VariantStats {
 public:
  static constexpr idx_t TYPED_VALUE_INDEX = 0;
  static constexpr idx_t UNTYPED_VALUE_INDEX = 1;

 public:
  static void Construct(BaseStatistics& stats);

 public:
  static BaseStatistics CreateUnknown(LogicalType type);
  static BaseStatistics CreateEmpty(LogicalType type);
  static BaseStatistics CreateShredded(const LogicalType& shredded_type);
  //! Propagate statistics through a cast to VARIANT - builds fully-shredded
  //! VARIANT statistics describing a (possibly nested) non-variant value of
  //! `source_type` with statistics `child_stats`. Returns nullptr when the type
  //! can not be represented as a single consistent shredding.
  static std::unique_ptr<BaseStatistics> StatisticsPropagateToVariant(
    const LogicalType& source_type, const BaseStatistics& child_stats);

 public:
  //! Stats related to the 'unshredded' column, which holds all data that
  //! doesn't fit in the structure of the shredded column (if IsShredded())
  static void CreateUnshreddedStats(BaseStatistics& stats);
  static const BaseStatistics& GetUnshreddedStats(const BaseStatistics& stats);
  static BaseStatistics& GetUnshreddedStats(BaseStatistics& stats);

  //! Returns the typed_value stats of a shredded stats entry
  static const BaseStatistics& GetTypedStats(const BaseStatistics& stats);
  static const BaseStatistics& GetTypedStats(const BaseStatistics&& stats) =
    delete;

  //! Returns the untyped_value_index stats of a shredded stats entry - if there
  //! is any
  static optional_ptr<const BaseStatistics> GetUntypedStats(
    const BaseStatistics& stats);
  static optional_ptr<const BaseStatistics> GetUntypedStats(
    const BaseStatistics&& stats) = delete;

  static void SetUnshreddedStats(BaseStatistics& stats,
                                 const BaseStatistics& new_stats);
  static void MarkAsNotShredded(BaseStatistics& stats);

 public:
  //! Stats related to the 'shredded' column, which holds all structured data
  //! created during shredding Returns the LogicalType that represents the
  //! shredding as a single DuckDB LogicalType (i.e STRUCT(col1 VARCHAR))
  static LogicalType GetShreddedStructuredType(const BaseStatistics& stats);
  //! Wraps each level of structured_type in typed_value
  static LogicalType GetShreddingType(const LogicalType& structured_type);
  static void CreateShreddedStats(BaseStatistics& stats,
                                  const LogicalType& shredded_type);
  static bool IsShredded(const BaseStatistics& stats);
  //! Determine if a given path inside the variant stats is shredded
  static bool IsShredded(const BaseStatistics& stats,
                         const ColumnIndex& column_index);
  static const BaseStatistics& GetShreddedStats(const BaseStatistics& stats);
  static BaseStatistics& GetShreddedStats(BaseStatistics& stats);

  static void SetShreddedStats(BaseStatistics& stats,
                               const BaseStatistics& new_stats);

  static bool MergeShredding(const BaseStatistics& stats,
                             const BaseStatistics& other,
                             BaseStatistics& new_stats);
  static std::unique_ptr<BaseStatistics> WrapExtractedFieldAsVariant(
    const BaseStatistics& base_variant, const BaseStatistics& extracted_field);

 public:
  static void Serialize(const BaseStatistics& stats, Serializer& serializer);
  static void Deserialize(Deserializer& deserializer, BaseStatistics& base);

  static child_list_t<Value> ToStruct(const BaseStatistics& stats);

  static void Merge(BaseStatistics& stats, const BaseStatistics& other);
  static void Verify(const BaseStatistics& stats, const Vector& vector,
                     const SelectionVector& sel, idx_t count);
  static void Copy(BaseStatistics& stats, const BaseStatistics& other);
  static std::unique_ptr<BaseStatistics> PushdownExtract(
    const BaseStatistics& stats, const StorageIndex& index);

 private:
  static VariantStatsData& GetDataUnsafe(BaseStatistics& stats);
  static const VariantStatsData& GetDataUnsafe(const BaseStatistics& stats);
};

}  // namespace duckdb
