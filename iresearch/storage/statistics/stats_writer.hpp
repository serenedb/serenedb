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

#include <absl/base/internal/endian.h>

#include <limits>
#include <optional>
#include <type_traits>

#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/validity_range.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/main/error_manager.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/statistics/geometry_stats.hpp"
#include "iresearch/storage/statistics/numeric_stats.hpp"
#include "iresearch/storage/statistics/numeric_sum.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace duckdb {

struct BaseStatsWriter {
  void AddNulls(idx_t count = 1) { null_count += count; }
  void AddValues(idx_t count = 1) { value_count += count; }

  bool HasStats() const { return null_count != 0 || value_count != 0; }

  bool AnyValid() const { return value_count != 0; }

  void ClearBase() {
    null_count = 0;
    value_count = 0;
  }

  void MergeBase(BaseStatistics& other,
                 std::optional<hugeint_t> sum = std::nullopt) const {
    other.AddCounts(null_count, value_count, sum);
  }

 private:
  idx_t null_count = 0;
  idx_t value_count = 0;
};

template<typename T>
struct StatsWriter : public BaseStatsWriter {
  explicit StatsWriter(bool has_sum = false) {
    if (has_sum) {
      sum = 0;
    }
    Clear();
  }

  inline void Clear() {
    ClearBase();
    if (sum) {
      sum = 0;
    }
    if constexpr (std::is_floating_point_v<T>) {
      min = std::numeric_limits<T>::quiet_NaN();
    } else {
      min = NumericLimits<T>::Maximum();
    }
    max = NumericLimits<T>::Minimum();
  }

  void Update(T new_value) {
    AddValues();
    UpdateMinMax(new_value);
  }

  void AddRows(const T* values, const ValidityMask& validity, idx_t from,
               idx_t to) {
    const auto valid = CountValid(validity, from, to);
    AddValues(valid);
    AddNulls(to - from - valid);
    if constexpr (SUMMABLE<T>) {
      const auto part =
        sum ? SumOfValues(values, validity, from, to) : std::nullopt;
      if (!part || !Hugeint::TryAddInPlace(*sum, *part)) {
        sum.reset();
      }
    }
  }

  void AddRows(const Vector& rows) {
    AddRows(FlatVector::GetData<T>(rows), FlatVector::Validity(rows), 0,
            rows.size());
  }

  void UpdateMinMax(T new_value) {
    NumericStats::UpdateValue(new_value, min, max);
  }

  bool IsConstant() const { return NumericStats::IsConstant(min, max); }

  void Merge(BaseStatistics& target) const {
    MergeBase(target, sum);
    if (AnyValid()) {
      target.UpdateNumericStats<T>(min);
      target.UpdateNumericStats<T>(max);
    }
  }

 private:
  std::optional<hugeint_t> sum;
  T min;
  T max;
};

template<>
struct StatsWriter<void> : public BaseStatsWriter {
  explicit StatsWriter() { Clear(); }

  inline void Clear() { ClearBase(); }

  void Merge(BaseStatistics& target) const { MergeBase(target); }
};

//! Lexicographic compare of two 12-byte string prefixes that are zero-padded
//! past the string length, as the inline area of a string_t is. Returns <0, 0
//! or >0 like memcmp.
static inline int CompareInlineBytes(const_data_ptr_t a, const_data_ptr_t b) {
  const uint32_t a_prefix = Load<uint32_t>(a);
  const uint32_t b_prefix = Load<uint32_t>(b);
  if (a_prefix != b_prefix) {
    return absl::big_endian::ToHost32(a_prefix) <
               absl::big_endian::ToHost32(b_prefix)
             ? -1
             : 1;
  }
  const uint64_t a_rest = Load<uint64_t>(a + sizeof(uint32_t));
  const uint64_t b_rest = Load<uint64_t>(b + sizeof(uint32_t));
  if (a_rest != b_rest) {
    return absl::big_endian::ToHost64(a_rest) <
               absl::big_endian::ToHost64(b_rest)
             ? -1
             : 1;
  }
  return 0;
}

template<>
struct StatsWriter<string_t> : public BaseStatsWriter {
  friend struct StringStats;

  explicit StatsWriter(const LogicalType& type)
    : is_varchar(type.id() == LogicalTypeId::VARCHAR),
      is_geometry(type.id() == LogicalTypeId::GEOMETRY) {
    Clear();
  }

  inline void Clear() {
    ClearBase();
    total_string_length = 0;
    if (is_geometry) {
      geometry_stats.SetEmpty();
    } else {
      is_set = false;
      min_size = 0;
      max_size = 0;
      has_unicode = false;
      max_string_length = 0;
      min_string_length = StringStatsData::MAXIMUM_MIN_STRING_LENGTH;
    }
  }

  inline void Update(const string_t& value) {
    AddValues();
    if (is_geometry) {
      geometry_stats.Update(value);
      return;
    }
    auto data = const_data_ptr_cast(value.GetData());
    auto size = value.GetSize();
    // a string_t always has CURRENT_MAX_STRING_MINMAX_SIZE readable bytes at
    // its data pointer, zero-padded past the length when inlined, so min and
    // max are kept as zero-padded prefixes and compared as integers
    static_assert(
      StringStatsData::CURRENT_MAX_STRING_MINMAX_SIZE ==
        string_t::INLINE_LENGTH,
      "the string statistics prefix is the inline area of a string_t");
    if (is_set) {
      // the prefix compare covers the first min(size, min_size) bytes exactly
      // because the shorter side is zero-padded, and the length breaks a tie
      auto min_cmp = CompareInlineBytes(data, min);
      if (min_cmp < 0 || (min_cmp == 0 && size < min_size)) {
        memcpy(min, data, StringStatsData::CURRENT_MAX_STRING_MINMAX_SIZE);
        min_size = size;
      }
      auto max_cmp = CompareInlineBytes(data, max);
      if (max_cmp > 0 || (max_cmp == 0 && size > max_size)) {
        memcpy(max, data, StringStatsData::CURRENT_MAX_STRING_MINMAX_SIZE);
        max_size = size;
      }
    } else {
      memcpy(min, data, StringStatsData::CURRENT_MAX_STRING_MINMAX_SIZE);
      memcpy(max, data, StringStatsData::CURRENT_MAX_STRING_MINMAX_SIZE);
      min_size = size;
      max_size = size;
      is_set = true;
    }
    if (size > max_string_length) {
      max_string_length = UnsafeNumericCast<uint32_t>(size);
    }
    if (size < min_string_length) {
      min_string_length = UnsafeNumericCast<uint32_t>(size);
    }
    total_string_length += size;
    if (is_varchar && !has_unicode) {
      auto unicode = irs::utf8_utils::Analyze(const_char_ptr_cast(data), size);
      if (unicode == irs::utf8_utils::UnicodeType::Utf8) {
        has_unicode = true;
      } else if (unicode == irs::utf8_utils::UnicodeType::Invalid) {
        throw ErrorManager::InvalidUnicodeError(
          std::string_view(const_char_ptr_cast(data), size),
          "segment statistics update");
      }
    }
  }

  //! Update stats for a value that was already passed to Update - only additive
  //! stats need to be re-counted
  inline void UpdateRepeated(const string_t& value) {
    if (is_geometry) {
      Update(value);
      return;
    }
    AddValues();
    total_string_length += value.GetSize();
  }

  void Merge(BaseStatistics& other) const {
    MergeBase(other, Hugeint::Convert(total_string_length));
    if (is_geometry) {
      GeometryStats::GetDataUnsafe(other).Merge(geometry_stats);
    } else {
      StringStats::Merge(other, *this);
    }
  }

 private:
  data_t min[StringStatsData::CURRENT_MAX_STRING_MINMAX_SIZE];
  data_t max[StringStatsData::CURRENT_MAX_STRING_MINMAX_SIZE];
  idx_t min_size;
  idx_t max_size;
  bool is_set;
  bool has_unicode;
  uint32_t max_string_length;
  uint32_t min_string_length;
  idx_t total_string_length;
  bool is_varchar;
  bool is_geometry;
  GeometryStatsData geometry_stats;
};

}  // namespace duckdb
