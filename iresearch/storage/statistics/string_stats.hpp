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

#include <absl/base/attributes.h>

#include <optional>
#include <span>

#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/enums/filter_propagate_result.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/storage/statistics/stats_merge_type.hpp"

namespace duckdb {

class BaseStatistics;
struct SelectionVector;
class Vector;
class Value;
template<typename T>
struct StatsWriter;

enum class StringStatsType {
  NO_STATS,         // no min/max stats available at all
  EMPTY_STATS,      // min/max is empty
  EXACT_STATS,      // min/max is exact
  TRUNCATED_STATS,  // min/max is truncated, so the min/max values here might be
                    // wider than the values in the dataset
};

struct StringStatsData {
  constexpr static uint32_t CURRENT_MAX_STRING_MINMAX_SIZE = 12;
  constexpr static uint32_t MAXIMUM_MIN_STRING_LENGTH = (1 << 21U) - 1;

  //! The minimum value of the segment, potentially truncated depending on
  //! min_type
  string_t min;
  //! The maximum value of the segment, potentially truncated depending on
  //! max_type
  string_t max;
  //! Whether or not the column can contain unicode characters
  bool has_unicode;
  //! Whether or not the maximum string length is known
  bool has_max_string_length;
  //! The maximum string length in bytes
  uint32_t max_string_length;
  //! Whether or not the maximum string length is known
  bool has_min_string_length;
  //! The minimum string length in bytes
  uint32_t min_string_length;
  //! WHether or not the total string length is known
  bool has_total_string_length;
  //! The total (summed) length of all strings
  uint64_t total_string_length;
  //! Min stats type
  StringStatsType min_type;
  //! Max stats type
  StringStatsType max_type;

 public:
  bool HasMinStringLength() const;
};

struct StringStats {
  //! Unknown statistics - i.e. "has_unicode" is true, "max_string_length" is
  //! unknown, "min" is \0, max is \xFF
  static BaseStatistics CreateUnknown(LogicalType type);
  //! Empty statistics - i.e. "has_unicode" is false, "max_string_length" is 0,
  //! "min" is \xFF, max is \x00
  static BaseStatistics CreateEmpty(LogicalType type);
  //! Returns true if the stats has both a min and max value defined
  static bool HasMinMax(const BaseStatistics& stats);
  static bool HasMin(const BaseStatistics& stats);
  static bool HasMax(const BaseStatistics& stats);
  //! Whether or not the statistics have a maximum string length defined
  static bool HasMaxStringLength(const BaseStatistics& stats);
  //! Returns the maximum string length, or throws an exception if
  //! !HasMaxStringLength()
  static uint32_t MaxStringLength(const BaseStatistics& stats);
  //! Returns the minimum string length if it is known
  static optional_idx MinStringLength(const BaseStatistics& stats);
  //! Returns the total string length if known
  static optional_idx TotalStringLength(const BaseStatistics& stats);
  struct LengthRange {
    idx_t min;
    idx_t max;
  };
  static std::optional<LengthRange> TryGetLengthRange(
    const BaseStatistics& stats);
  static std::optional<LengthRange> TryGetCodePointRange(
    const BaseStatistics& stats);
  //! Whether or not the strings can contain unicode
  static bool CanContainUnicode(const BaseStatistics& stats);
  //! Returns the min value
  static std::string_view Min(
    const BaseStatistics& stats ABSL_ATTRIBUTE_LIFETIME_BOUND);
  //! Returns the max value
  static std::string_view Max(
    const BaseStatistics& stats ABSL_ATTRIBUTE_LIFETIME_BOUND);
  static std::string_view GetMinUnsafe(
    const BaseStatistics& stats ABSL_ATTRIBUTE_LIFETIME_BOUND);
  static std::string_view GetMaxUnsafe(
    const BaseStatistics& stats ABSL_ATTRIBUTE_LIFETIME_BOUND);
  //! Returns a valid UTF-8 lower bound for the min value, or NULL if stats have
  //! no min
  static Value TryGetValidMin(const BaseStatistics& stats);
  //! Returns a valid UTF-8 upper bound for the max value, or NULL if no finite
  //! bound exists
  static Value TryGetValidMax(const BaseStatistics& stats);

  //! Construct string stats from a constant
  static void FromConstant(BaseStatistics& stats, string_t input);

  static StringStatsType GetMinType(const BaseStatistics& stats);
  static StringStatsType GetMaxType(const BaseStatistics& stats);

  //! Sets the max string length
  static void SetMaxStringLength(BaseStatistics& stats, uint32_t length);

  static void Serialize(const BaseStatistics& stats, Serializer& serializer);
  static void Deserialize(Deserializer& deserializer, BaseStatistics& base);

  static child_list_t<Value> ToStruct(const BaseStatistics& stats);

  static FilterPropagateResult CheckZonemap(const BaseStatistics& stats,
                                            ExpressionType comparison_type,
                                            std::span<const Value> constants);
  static FilterPropagateResult CheckZonemap(const BaseStatistics& stats,
                                            ExpressionType comparison_type,
                                            string_t constant);
  static int8_t CompareStringStats(string_t input, string_t stats,
                                   StringStatsType type);
  static FilterPropagateResult CheckZonemap(string_t min,
                                            StringStatsType min_type,
                                            string_t max,
                                            StringStatsType max_type,
                                            ExpressionType comparison_type,
                                            string_t constant);

  static void SetMin(BaseStatistics& stats, const string_t& value,
                     StringStatsType type);
  static void SetMax(BaseStatistics& stats, const string_t& value,
                     StringStatsType type);
  static void Merge(BaseStatistics& stats, const BaseStatistics& other,
                    StatsMergeType merge_type = StatsMergeType::MERGE_STATS);
  static void Merge(BaseStatistics& stats, const StatsWriter<string_t>& other);
  static void Merge(BaseStatistics& stats, const StringStatsData& other_data,
                    StatsMergeType merge_type = StatsMergeType::MERGE_STATS);
  static void Verify(const BaseStatistics& stats, const Vector& vector,
                     const SelectionVector& sel, idx_t count);
  static void Copy(BaseStatistics& stats, const BaseStatistics& other);

 private:
  static StringStatsData& GetDataUnsafe(BaseStatistics& stats);
  static const StringStatsData& GetDataUnsafe(const BaseStatistics& stats);
  static string_t AssignString(BaseStatistics& stats, const string_t& input,
                               bool is_min);
  static void MergeStats(BaseStatistics& stats, string_t& target,
                         StringStatsType& target_type, const string_t& source,
                         StringStatsType source_type, bool is_min);
};

}  // namespace duckdb
