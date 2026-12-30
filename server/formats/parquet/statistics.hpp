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

//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parquet_statistics.hpp
//
//
//===----------------------------------------------------------------------===/

#include <stdint.h>

#include <memory>
#include <string>
#include <vector>

#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb_parquet {

struct ColumnChunk;
struct ColumnMetaData;
struct FileMetaData;
struct SchemaElement;
struct Statistics;

}  // namespace duckdb_parquet
namespace duckdb {

class Allocator;
class TableFilter;
class ThriftFileTransport;
class ParquetReader;
enum class LogicalTypeId : uint8_t;

struct LogicalType;
struct ParquetColumnSchema;
class ResizeableBuffer;

enum class ParquetIntervalBloomFilterVersion : uint8_t {
  NONE,
  NORMALIZED_V1,
};

enum class ParquetBloomFilterHashStrategy : uint8_t {
  STANDARD,
  NORMALIZED_INTERVAL_V1,
};

struct ParquetStatisticsUtils {
  static constexpr const char* INTERVAL_BLOOM_FILTER_KEY =
    "duckdb.interval_bloom_filter";
  static constexpr const char* INTERVAL_BLOOM_FILTER_VALUE = "normalized-v1";

  static std::unique_ptr<BaseStatistics> TransformColumnStatistics(
    const ParquetColumnSchema& reader,
    const ArenaSpan<duckdb_parquet::ColumnChunk>& columns, bool can_have_nan);

  static std::unique_ptr<BaseStatistics> TransformParquetStatistics(
    const LogicalType& type, const ParquetColumnSchema& schema,
    const duckdb_parquet::Statistics& parquet_stats, bool can_have_nan,
    optional_ptr<const duckdb_parquet::ColumnChunk> column_chunk = nullptr);

  //! Whether the column can contain NaN values - uses nan_count if present,
  //! otherwise the can_have_nan option
  static bool CanHaveNaN(const duckdb_parquet::Statistics& parquet_stats,
                         bool can_have_nan);

  static Value ConvertValue(const LogicalType& type,
                            const ParquetColumnSchema& schema_ele,
                            std::string_view stats);

  static ParquetIntervalBloomFilterVersion GetIntervalBloomFilterVersion(
    const duckdb_parquet::FileMetaData& file_meta_data);

  static std::optional<ParquetBloomFilterHashStrategy>
  GetBloomFilterHashStrategy(
    const ParquetColumnSchema& schema,
    ParquetIntervalBloomFilterVersion interval_bloom_filter_version);

  static bool BloomFilterExcludes(const TableFilter& filter,
                                  const duckdb_parquet::ColumnChunk& column,
                                  ThriftFileTransport& transport,
                                  Allocator& allocator,
                                  const ParquetColumnSchema& schema,
                                  ParquetBloomFilterHashStrategy hash_strategy,
                                  const ParquetReader& reader,
                                  int16_t row_group_ordinal);

  static std::unique_ptr<BaseStatistics> CreateNumericStats(
    const LogicalType& type, const ParquetColumnSchema& schema_ele,
    const duckdb_parquet::Statistics& parquet_stats);

 private:
  static Value ConvertValueInternal(const LogicalType& type,
                                    const ParquetColumnSchema& schema_ele,
                                    std::string_view stats);
};

class ParquetBloomFilter {
  static constexpr idx_t MAXIMUM_SIZE = 128ULL * 1024 * 1024;

 public:
  ParquetBloomFilter(idx_t num_entries,
                     double bloom_filter_false_positive_ratio);
  ParquetBloomFilter(std::unique_ptr<ResizeableBuffer> data_p);
  void FilterInsert(uint64_t x);
  bool FilterCheck(uint64_t x);
  ResizeableBuffer* Get();

 private:
  std::unique_ptr<ResizeableBuffer> data;
  idx_t block_count;
};

// see https://github.com/apache/parquet-format/blob/master/BloomFilter.md

struct ParquetBloomBlock {
  struct ParquetBloomMaskResult {
    uint8_t bit_set[8] = {0};
  };

  uint32_t block[8] = {0};

  static bool check_bit(uint32_t& x, const uint8_t i) {
    D_ASSERT(i < 32);
    return (x >> i) & (uint32_t)1;
  }

  static void set_bit(uint32_t& x, const uint8_t i) {
    D_ASSERT(i < 32);
    x |= (uint32_t)1 << i;
    D_ASSERT(check_bit(x, i));
  }

  static ParquetBloomMaskResult Mask(uint32_t x) {
    static const uint32_t parquet_bloom_salt[8] = {
      0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
      0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U};
    ParquetBloomMaskResult result;
    for (idx_t i = 0; i < 8; i++) {
      result.bit_set[i] = (x * parquet_bloom_salt[i]) >> 27;
    }
    return result;
  }

  static void BlockInsert(ParquetBloomBlock& b, uint32_t x) {
    auto masked = Mask(x);
    for (idx_t i = 0; i < 8; i++) {
      set_bit(b.block[i], masked.bit_set[i]);
      D_ASSERT(check_bit(b.block[i], masked.bit_set[i]));
    }
  }

  static bool BlockCheck(ParquetBloomBlock& b, uint32_t x) {
    auto masked = Mask(x);
    for (idx_t i = 0; i < 8; i++) {
      if (!check_bit(b.block[i], masked.bit_set[i])) {
        return false;
      }
    }
    return true;
  }
};

}  // namespace duckdb
