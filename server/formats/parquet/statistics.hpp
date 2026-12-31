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
struct FileMetaData;
struct Statistics;

}  // namespace duckdb_parquet
namespace duckdb {

class Allocator;
class TableFilter;
class ThriftFileTransport;
class ParquetReader;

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
    const duckdb_parquet::Statistics& parquet_stats, bool can_have_nan = false);

 private:
  static Value ConvertValueInternal(const LogicalType& type,
                                    const ParquetColumnSchema& schema_ele,
                                    std::string_view stats);
};

// see https://github.com/apache/parquet-format/blob/master/BloomFilter.md
class ParquetBloomFilter {
  static constexpr idx_t MAXIMUM_SIZE = 128ULL * 1024 * 1024;

 public:
  static constexpr idx_t BLOCK_SIZE = 32;

  ParquetBloomFilter(idx_t num_entries,
                     double bloom_filter_false_positive_ratio);
  ParquetBloomFilter(std::unique_ptr<ResizeableBuffer> data_p);
  void FilterInsert(uint64_t hash);
  bool FilterCheck(uint64_t hash) const;
  ResizeableBuffer* Get() { return data.get(); }

 private:
  data_ptr_t BlockOf(uint64_t hash) const {
    return data->ptr + (((hash >> 32) * block_count) >> 32) * BLOCK_SIZE;
  }

  std::unique_ptr<ResizeableBuffer> data;
  idx_t block_count;
};

}  // namespace duckdb
