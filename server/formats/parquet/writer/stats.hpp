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

#include <span>

#include "iresearch/types/limits.hpp"
#include "iresearch/utils/bits/min_max.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "server/formats/parquet/column_writer.hpp"
#include "server/formats/parquet/geometry.hpp"

namespace duckdb {

class ParquetWriter;

class ColumnWriterStatistics {
 public:
  virtual ~ColumnWriterStatistics() = default;

  virtual bool HasStats() { return false; }
  virtual std::string GetMin() { return GetMinValue(); }
  virtual std::string GetMax() { return GetMaxValue(); }
  virtual std::string GetMinValue() { return {}; }
  virtual std::string GetMaxValue() { return {}; }
  virtual bool CanHaveNaN() { return false; }
  virtual bool HasNaN() { return false; }
  virtual idx_t GetNaNCount() { return 0; }
  virtual bool MinIsExact() { return true; }
  virtual bool MaxIsExact() { return true; }

  virtual bool HasGeoStats() { return false; }
  virtual optional_ptr<GeometryStatsData> GetGeoStats() { return nullptr; }
  virtual void WriteGeoStats(ParquetWriter& writer,
                             duckdb_parquet::GeospatialStatistics& stats);
};

template<typename T>
class MinMaxStatistics : public ColumnWriterStatistics {
 public:
  explicit MinMaxStatistics(const T& highest = NumericLimits<T>::Maximum(),
                            const T& lowest = NumericLimits<T>::Minimum())
    : min(highest), max(lowest) {}

  T min;
  T max;

 public:
  void Update(std::span<const T> values) {
    irs::ExtendMinMax(min, max, values.size(),
                      [&](size_t i) -> const T& { return values[i]; });
  }

  bool HasStats() override { return !(max < min); }

  std::string GetMinValue() override {
    return HasStats() ? Encode(min) : std::string();
  }
  std::string GetMaxValue() override {
    return HasStats() ? Encode(max) : std::string();
  }

 private:
  static std::string Encode(const T& value) {
    return std::string(const_char_ptr_cast(&value), sizeof(T));
  }
};

template<typename OP, typename TGT>
class WideStatistics final : public ColumnWriterStatistics {
 public:
  void Update(std::span<const hugeint_t> values) {
    irs::ExtendMinMax(_min, _max, values.size(),
                      [&](size_t i) -> const hugeint_t& { return values[i]; });
  }

  bool HasStats() final { return _min <= _max; }
  std::string GetMinValue() final { return Encode(_min); }
  std::string GetMaxValue() final { return Encode(_max); }

 private:
  std::string Encode(hugeint_t value) {
    if (!HasStats()) {
      return {};
    }
    const auto encoded = OP::template Operation<hugeint_t, TGT>(value);
    return {const_char_ptr_cast(encoded.bytes), sizeof(encoded)};
  }

  hugeint_t _min = NumericLimits<hugeint_t>::Maximum();
  hugeint_t _max = NumericLimits<hugeint_t>::Minimum();
};

template<typename SRC, typename T>
class NumericStatisticsState : public MinMaxStatistics<T> {
 public:
  std::string GetMin() override {
    return NumericLimits<SRC>::IsSigned() ? this->GetMinValue() : std::string();
  }
  std::string GetMax() override {
    return NumericLimits<SRC>::IsSigned() ? this->GetMaxValue() : std::string();
  }
};

template<typename SRC, typename T>
class FloatingPointStatisticsState : public NumericStatisticsState<SRC, T> {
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
    : type(type) {}

  LogicalTypeId type;
  bool has_stats{false};
  bool min_truncated{false};
  bool max_truncated{false};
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
    const auto text = str.AsView();
    if (type == LogicalTypeId::VARCHAR) {
      max_size = irs::utf8_utils::CharacterStart(text, max_size);
    }
    return std::string{text.substr(0, max_size)};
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

  std::string GetMinValue() override {
    return HasStats() ? min : std::string();
  }
  std::string GetMaxValue() override {
    return HasStats() ? max : std::string();
  }

  bool MinIsExact() override { return !min_truncated; }

  bool MaxIsExact() override { return !max_truncated; }
};

class GeoStatisticsState final : public ColumnWriterStatistics {
 public:
  explicit GeoStatisticsState(GeometryModel model_p) : model(model_p) {
    geo_stats.SetEmpty();
  }

  bool has_stats{false};
  GeometryModel model;
  GeometryStatsData geo_stats;

 public:
  void Update(const string_t& val) {
    geo_stats.Update(val, model);
    has_stats = true;
  }
  bool HasGeoStats() override { return has_stats; }
  optional_ptr<GeometryStatsData> GetGeoStats() override { return geo_stats; }
  void WriteGeoStats(ParquetWriter& writer,
                     duckdb_parquet::GeospatialStatistics& stats) override;
};

}  // namespace duckdb
