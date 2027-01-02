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

#include <optional>
#include <span>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/types/statistics/merge_type.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/types/storage_index.hpp"

namespace duckdb {

struct SelectionVector;

class Serializer;
class Deserializer;

class Vector;

enum class StatsInfo : uint8_t {
  CAN_HAVE_NULL_VALUES = 0,
  CANNOT_HAVE_NULL_VALUES = 1,
  CAN_HAVE_VALID_VALUES = 2,
  CANNOT_HAVE_VALID_VALUES = 3,
  CAN_HAVE_NULL_AND_VALID_VALUES = 4,
};

enum class StatisticsType : uint8_t {
  NUMERIC_STATS,
  STRING_STATS,
  LIST_STATS,
  STRUCT_STATS,
  BASE_STATS,
  ARRAY_STATS,
  GEOMETRY_STATS,
  VARIANT_STATS,
};

struct ExtraStatsData {
  virtual ~ExtraStatsData() = default;
};

class BaseStatistics {
  friend struct NumericStats;
  friend struct StringStats;
  friend struct StructStats;
  template<typename TYPE>
  friend struct ElementStats;
  friend struct GeometryStats;
  friend struct VariantStats;

 public:
  // disable copy constructors
  BaseStatistics(const BaseStatistics& other) = delete;
  BaseStatistics& operator=(const BaseStatistics&) = delete;
  //! enable move constructors
  BaseStatistics(BaseStatistics&& other) noexcept;
  BaseStatistics& operator=(BaseStatistics&&) noexcept;

 public:
  //! Creates a set of statistics for data that is unknown, i.e. "null_count"
  //! and "value_count" are unknown, etc This can be used in case nothing is
  //! known about the data - or can be used as a baseline when only a few things
  //! are known
  static BaseStatistics CreateUnknown(LogicalType type);
  //! Creates statistics for an empty database, i.e. "null_count" and
  //! "value_count" are 0, etc This is used when incrementally constructing
  //! statistics by constantly adding new values
  static BaseStatistics CreateEmpty(LogicalType type);

  StatisticsType GetStatsType() const { return GetStatsType(GetType()); }
  static StatisticsType GetStatsType(const LogicalType& type);

  bool CanHaveNull() const { return null_count != 0; }
  bool CanHaveNoNull() const { return value_count != 0; }

  void SetDistinctCount(idx_t count) { this->distinct_count = count; }

  bool IsConstant() const;

  const LogicalType& GetType() const { return type; }

  void Set(StatsInfo info);
  void CombineValidity(const BaseStatistics& left, const BaseStatistics& right);
  void CopyValidity(const BaseStatistics& stats);
  //! Set that the CURRENT level can have null values
  //! Note that this is not correct for nested types unless this information is
  //! propagated in a different manner Use Set(StatsInfo::CAN_HAVE_NULL_VALUES)
  //! in the general case
  void SetHasNullFast() { SetCanHaveNull(true); }
  //! Set that the CURRENT level can have valid values
  //! Note that this is not correct for nested types unless this information is
  //! propagated in a different manner Use Set(StatsInfo::CAN_HAVE_VALID_VALUES)
  //! in the general case
  void SetHasNoNullFast() { SetCanHaveNoNull(true); }
  void SetHasNull();
  void SetHasNoNull();

  optional_idx NullCount() const { return null_count; }
  optional_idx ValueCount() const { return value_count; }
  void SetCounts(optional_idx nulls, optional_idx values) {
    null_count = nulls;
    value_count = values;
  }
  void AddCounts(optional_idx nulls, optional_idx values,
                 std::optional<hugeint_t> sum = std::nullopt);

  static bool CanHaveSum(const LogicalType& type);
  std::optional<hugeint_t> Sum() const {
    return CanHaveNoNull() ? StoredSum() : hugeint_t(0);
  }
  void SetSum(std::optional<hugeint_t> sum);

  void Merge(const BaseStatistics& other,
             StatsMergeType merge_type = StatsMergeType::MERGE_STATS);

  void Copy(const BaseStatistics& other);
  bool HasAdditiveStatistics() const {
    return value_count.IsValid() && (Sum() || !CanHaveSum(type));
  }
  void ResetAdditiveStatistics();
  void SubtractAdditiveStatistics(const BaseStatistics& part);

  std::unique_ptr<BaseStatistics> PushdownExtract(
    const StorageIndex& index) const;
  BaseStatistics Copy() const;
  std::unique_ptr<BaseStatistics> ToUnique() const;
  void TakeType(const LogicalType& other);
  void CopyBase(const BaseStatistics& orig);

  void Serialize(Serializer& serializer) const;
  static BaseStatistics Deserialize(Deserializer& deserializer);

  //! Verify that a vector does not violate the statistics
  void Verify(const Vector& vector, const SelectionVector& sel, idx_t count,
              bool ignore_has_null = false) const;
  void Verify(const Vector& vector, idx_t count) const;

  Value ToStruct() const;
  std::string ToString() const { return ToStruct().ToString(); }

  idx_t GetDistinctCount() { return distinct_count; }
  static BaseStatistics FromConstant(const Value& input);

  template<typename T>
  void UpdateNumericStats(T new_value) {
    D_ASSERT(GetStatsType() == StatisticsType::NUMERIC_STATS);
    NumericStats::Update(stats_union.numeric_data, new_value);
  }

 private:
  BaseStatistics();
  explicit BaseStatistics(LogicalType type);

  static void Construct(BaseStatistics& stats, LogicalType type);

  void InitializeUnknown();
  void InitializeEmpty();
  void SetCanHaveNull(bool can_have_null) {
    null_count = can_have_null ? optional_idx() : optional_idx(0);
  }
  void SetCanHaveNoNull(bool can_have_no_null) {
    value_count = can_have_no_null ? optional_idx() : optional_idx(0);
  }
  std::optional<hugeint_t> StoredSum() const;

  static BaseStatistics CreateUnknownType(LogicalType type);
  static BaseStatistics CreateEmptyType(LogicalType type);
  static BaseStatistics FromConstantType(const Value& input);
  //! Statistics of a nested type, taking over the statistics already built for
  //! its children
  static BaseStatistics FromChildStats(LogicalType type,
                                       std::span<BaseStatistics> child_stats);

 private:
  //! The type of the logical segment
  LogicalType type = LogicalType::INVALID;
  optional_idx null_count;
  optional_idx value_count;
  //! estimate that one may have even if distinct_stats==nullptr
  idx_t distinct_count;
  //! Numeric and String stats
  union {
    //! Numeric stats data, for numeric stats
    NumericStatsData numeric_data;
    //! String stats data, for string stats
    StringStatsData string_data;
    //! Geometry stats data, for geometry stats
    GeometryStatsData geometry_data;
    //! Variant stats data, for variant stats
    VariantStatsData variant_data;
  } stats_union;
  //! Extra stats data, used for e.g. string data if required
  std::unique_ptr<ExtraStatsData> extra_data;
  //! Child stats (for LIST and STRUCT)
  std::unique_ptr<BaseStatistics[]> child_stats;
};

template<>
inline void BaseStatistics::UpdateNumericStats<list_entry_t>(
  list_entry_t new_value) {}

}  // namespace duckdb
