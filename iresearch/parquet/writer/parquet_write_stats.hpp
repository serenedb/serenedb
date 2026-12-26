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

#include "iresearch/parquet/column_writer.hpp"
#include "iresearch/parquet/parquet_geometry.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace duckdb {

class ParquetWriter;

class ColumnWriterStatistics {
 public:
  virtual ~ColumnWriterStatistics();

  virtual bool HasStats();
  virtual std::string GetMin();
  virtual std::string GetMax();
  virtual std::string GetMinValue();
  virtual std::string GetMaxValue();
  virtual bool CanHaveNaN();
  virtual bool HasNaN();
  virtual idx_t GetNaNCount();
  virtual bool MinIsExact();
  virtual bool MaxIsExact();

  virtual bool HasGeoStats();
  virtual optional_ptr<GeometryStatsData> GetGeoStats();
  virtual void WriteGeoStats(ParquetWriter& writer,
                             duckdb_parquet::GeospatialStatistics& stats);

 public:
  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    D_ASSERT(dynamic_cast<const TARGET*>(this));
    return reinterpret_cast<const TARGET&>(*this);
  }
};

template<typename SRC, typename T, typename OP>
class NumericStatisticsState : public ColumnWriterStatistics {
 public:
  NumericStatisticsState()
    : min(NumericLimits<T>::Maximum()), max(NumericLimits<T>::Minimum()) {}

  T min;
  T max;

 public:
  bool HasStats() override { return min <= max; }

  std::string GetMin() override {
    return NumericLimits<SRC>::IsSigned() ? GetMinValue() : std::string();
  }
  std::string GetMax() override {
    return NumericLimits<SRC>::IsSigned() ? GetMaxValue() : std::string();
  }
  std::string GetMinValue() override {
    return HasStats() ? std::string(char_ptr_cast(&min), sizeof(T))
                      : std::string();
  }
  std::string GetMaxValue() override {
    return HasStats() ? std::string(char_ptr_cast(&max), sizeof(T))
                      : std::string();
  }
};

template<typename SRC, typename T, typename OP>
class FloatingPointStatisticsState : public NumericStatisticsState<SRC, T, OP> {
 public:
  idx_t nan_count = 0;

 public:
  bool CanHaveNaN() override { return true; }
  bool HasNaN() override { return nan_count != 0; }
  idx_t GetNaNCount() override { return nan_count; }
};

class StringStatisticsState : public ColumnWriterStatistics {
  static constexpr const idx_t MAX_STRING_STATISTICS_SIZE = 256;

 public:
  explicit StringStatisticsState(LogicalTypeId type = LogicalTypeId::VARCHAR)
    : type(type),
      has_stats(false),
      min_truncated(false),
      max_truncated(false),
      min(),
      max() {}

  LogicalTypeId type;
  bool has_stats;
  bool min_truncated;
  bool max_truncated;
  bool failed_truncate = false;
  std::string min;
  std::string max;

 public:
  bool HasStats() override { return has_stats; }

  void Update(const string_t& val) {
    if (failed_truncate) {
      return;
    }
    if (!has_stats || LessThan::Operation(val, string_t(min))) {
      if (val.GetSize() > MAX_STRING_STATISTICS_SIZE) {
        // string value exceeds our max string stats size - truncate
        min = TruncateMin(val, MAX_STRING_STATISTICS_SIZE);
        min_truncated = true;
      } else {
        min = val.AsView();
        min_truncated = false;
      }
    }
    if (!has_stats || GreaterThan::Operation(val, string_t(max))) {
      if (val.GetSize() > MAX_STRING_STATISTICS_SIZE) {
        // string value exceeds our max string stats size - truncate
        if (!TryTruncateMax(val, MAX_STRING_STATISTICS_SIZE, max)) {
          // we failed to truncate - this can happen in some edge cases
          // skip stats for this column
          failed_truncate = true;
          has_stats = false;
          min.clear();
          max.clear();
          return;
        }
        max_truncated = true;
      } else {
        max = val.AsView();
        max_truncated = false;
      }
    }
    has_stats = true;
  }

  std::string TruncateMin(string_t str, idx_t max_size) {
    // truncate a string for the min value
    // since 'AAA' < 'AAAA', we can just truncate the string
    D_ASSERT(str.GetSize() > max_size);
    if (type == LogicalTypeId::BLOB) {
      // for blobs - just truncate directly
      return std::string(str.GetData(), max_size);
    }
    D_ASSERT(type == LogicalTypeId::VARCHAR);
    // for varchar we need to truncate to a valid UTF8 string - so we need to
    // truncate to the last valid UTF8 byte
    auto str_data = str.GetData();
    for (; max_size > 0; max_size--) {
      if (!irs::utf8_utils::IsContinuation(str_data[max_size])) {
        break;
      }
    }
    return std::string(str_data, max_size);
  }

  bool TryTruncateMax(string_t str, idx_t max_size, std::string& result,
                      data_t max_byte) {
    auto data = const_data_ptr_cast(str.GetData());

    // find the last position in the string which we can increment for the
    // truncation if ALL characters are above the max byte we cannot truncate
    idx_t increment_pos;
    for (increment_pos = max_size; increment_pos > 0; increment_pos--) {
      idx_t str_idx = increment_pos - 1;
      if (data[str_idx] < max_byte) {
        // found the increment position
        break;
      }
    }
    if (increment_pos == 0) {
      // all characters are above the max byte - we cannot truncate - return
      // false
      return false;
    }
    // set up the result string - we don't care about anything after the
    // increment pos
    result = str.AsView().substr(0, increment_pos);
    // actually increment
    result[increment_pos - 1]++;
    return true;
  }

  bool TryTruncateMax(string_t str, idx_t max_size, std::string& result) {
    // truncate a string for the max value
    // since 'XXX' < 'XXXX', we need to "increment" a byte to get a correct max
    // value i.e. we need to generate 'XXY' as a string note that this is not
    // necessarily always possible
    D_ASSERT(str.GetSize() > max_size);
    if (type == LogicalTypeId::BLOB) {
      // for blobs we can always increment bytes - we just can't increment past
      // the max of a single byte (2^8)
      return TryTruncateMax(str, max_size, result, static_cast<data_t>(0xFF));
    }
    D_ASSERT(type == LogicalTypeId::VARCHAR);
    // for varchar the situation is more complex - we need to truncate to a
    // valid UTF8 string and increment for now we only increment ASCII
    // characters (characters below 0x7F)
    return TryTruncateMax(str, max_size, result, static_cast<data_t>(0x7F));
  }

  std::string GetMin() override { return GetMinValue(); }
  std::string GetMax() override { return GetMaxValue(); }
  std::string GetMinValue() override {
    return HasStats() ? min : std::string();
  }
  std::string GetMaxValue() override {
    return HasStats() ? max : std::string();
  }

  bool MinIsExact() override { return !min_truncated; }

  bool MaxIsExact() override { return !max_truncated; }
};

struct ParquetUUIDTargetType {
  static constexpr const idx_t PARQUET_UUID_SIZE = 16;
  data_t bytes[PARQUET_UUID_SIZE];
};

class UUIDStatisticsState : public ColumnWriterStatistics {
 public:
  bool has_stats = false;
  ParquetUUIDTargetType min;
  ParquetUUIDTargetType max;

 public:
  bool HasStats() override { return has_stats; }

  std::string GetMin() override { return GetMinValue(); }
  std::string GetMax() override { return GetMaxValue(); }
  std::string GetMinValue() override {
    return HasStats() ? std::string(char_ptr_cast(min.bytes),
                                    ParquetUUIDTargetType::PARQUET_UUID_SIZE)
                      : std::string();
  }
  std::string GetMaxValue() override {
    return HasStats() ? std::string(char_ptr_cast(max.bytes),
                                    ParquetUUIDTargetType::PARQUET_UUID_SIZE)
                      : std::string();
  }
};

class GeoStatisticsState final : public ColumnWriterStatistics {
 public:
  explicit GeoStatisticsState() : has_stats(false) { geo_stats.SetEmpty(); }

  bool has_stats;
  GeometryStatsData geo_stats;

 public:
  void Update(const string_t& val) {
    geo_stats.Update(val);
    has_stats = true;
  }
  bool HasGeoStats() override { return has_stats; }
  optional_ptr<GeometryStatsData> GetGeoStats() override { return geo_stats; }
  void WriteGeoStats(ParquetWriter& writer,
                     duckdb_parquet::GeospatialStatistics& stats) override;
};

}  // namespace duckdb
