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

#include <optional>
#include <span>

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/storage/statistics/geometry_stats.hpp"
#include "iresearch/storage/statistics/numeric_stats.hpp"
#include "iresearch/storage/statistics/stats_merge_type.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/storage/statistics/variant_stats.hpp"
#include "iresearch/storage/storage_index.hpp"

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

enum class StatsTotal : uint8_t {
  NONE,
  VALUES,
  BYTES,
};

struct ExtraStatsData {
  virtual ~ExtraStatsData() = default;

  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }
};

class BaseStatistics {
  friend struct NumericStats;
  friend struct StringStats;
  friend struct StructStats;
  friend struct ListStats;
  friend struct ArrayStats;
  friend struct GeometryStats;
  friend struct VariantStats;

 public:
  ~BaseStatistics();
  // disable copy constructors
  BaseStatistics(const BaseStatistics& other) = delete;
  BaseStatistics& operator=(const BaseStatistics&) = delete;
  //! enable move constructors
  BaseStatistics(BaseStatistics&& other) noexcept;
  BaseStatistics& operator=(BaseStatistics&&) noexcept;

 public:
  //! Creates a set of statistics for data that is unknown, i.e. "has_null" is
  //! true, "has_no_null" is true, etc This can be used in case nothing is known
  //! about the data - or can be used as a baseline when only a few things are
  //! known
  static BaseStatistics CreateUnknown(LogicalType type);
  //! Creates statistics for an empty database, i.e. "has_null" is false,
  //! "has_no_null" is false, etc This is used when incrementally constructing
  //! statistics by constantly adding new values
  static BaseStatistics CreateEmpty(LogicalType type);

  StatisticsType GetStatsType() const;
  static StatisticsType GetStatsType(const LogicalType& type);

  bool CanHaveNull() const;
  bool CanHaveNoNull() const;

  void SetDistinctCount(idx_t distinct_count);

  bool IsConstant() const;

  const LogicalType& GetType() const { return type; }

  void Set(StatsInfo info);
  void CombineValidity(const BaseStatistics& left, const BaseStatistics& right);
  void CopyValidity(const BaseStatistics& stats);
  //! Set that the CURRENT level can have null values
  //! Note that this is not correct for nested types unless this information is
  //! propagated in a different manner Use Set(StatsInfo::CAN_HAVE_NULL_VALUES)
  //! in the general case
  inline void SetHasNullFast() { has_null = true; }
  //! Set that the CURRENT level can have valid values
  //! Note that this is not correct for nested types unless this information is
  //! propagated in a different manner Use Set(StatsInfo::CAN_HAVE_VALID_VALUES)
  //! in the general case
  inline void SetHasNoNullFast() { has_no_null = true; }
  void SetHasNull();
  void SetHasNoNull();

  optional_idx NullCount() const {
    return has_null && null_count == 0 ? optional_idx()
                                       : optional_idx(null_count);
  }
  void SetNullCount(idx_t count);

  static StatsTotal TotalOf(const LogicalType& type);
  std::optional<hugeint_t> Total() const {
    return has_total ? std::optional(stats_union.total) : std::nullopt;
  }
  void SetTotal(std::optional<hugeint_t> total) {
    D_ASSERT(!total || TotalOf(type) != StatsTotal::NONE);
    has_total = total.has_value();
    stats_union.total = total.value_or(hugeint_t(0));
  }
  void AddTotal(hugeint_t part);

  void Merge(const BaseStatistics& other,
             StatsMergeType merge_type = StatsMergeType::MERGE_STATS);

  void Copy(const BaseStatistics& other);
  bool HasAdditiveStatistics() const;
  void ResetAdditiveStatistics();
  void SubtractAdditiveStatistics(const BaseStatistics& part);

  std::unique_ptr<BaseStatistics> PushdownExtract(
    const StorageIndex& index) const;
  BaseStatistics Copy() const;
  std::unique_ptr<BaseStatistics> ToUnique() const;
  void CopyBase(const BaseStatistics& orig);

  void Serialize(Serializer& serializer) const;
  static BaseStatistics Deserialize(Deserializer& deserializer);

  //! Verify that a vector does not violate the statistics
  void Verify(const Vector& vector, const SelectionVector& sel, idx_t count,
              bool ignore_has_null = false) const;
  void Verify(const Vector& vector, idx_t count) const;

  Value ToStruct() const;
  std::string ToString() const;

  idx_t GetDistinctCount();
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
  //! Whether or not the segment can contain NULL values
  bool has_null;
  //! Whether or not the segment can contain values that are not null
  bool has_no_null;
  bool has_total;
  idx_t null_count;
  //! estimate that one may have even if distinct_stats==nullptr
  idx_t distinct_count;
  //! Numeric and String stats
  union {
    struct {
      union {
        //! Numeric stats data, for numeric stats
        NumericStatsData numeric_data;
        //! String stats data, for string stats
        StringStatsData string_data;
        //! Variant stats data, for variant stats
        VariantStatsData variant_data;
      };
      hugeint_t total;
    };
    //! Geometry stats data, for geometry stats
    GeometryStatsData geometry_data;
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
