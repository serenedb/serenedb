//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parquet_statistics.hpp
//
//
//===----------------------------------------------------------------------===/

#pragma once

#include <stdint.h>
#include <string>

#include "iresearch/duckdb.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "parquet_types.h"
#include "iresearch/parquet/resizable_buffer.hpp"
#include "iresearch/common/assert.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types/value.hpp"
#include <memory>
#include <vector>

namespace duckdb_parquet {
struct ColumnChunk;
struct ColumnMetaData;
struct FileMetaData;
struct SchemaElement;
struct Statistics;
} // namespace duckdb_parquet

namespace duckdb {
class Allocator;
class TableFilter;
class ThriftFileTransport;
enum class LogicalTypeId : uint8_t;

struct LogicalType;
struct ParquetColumnSchema;
class ResizeableBuffer;

enum class ParquetIntervalBloomFilterVersion : uint8_t { NONE, NORMALIZED_V1 };

enum class ParquetBloomFilterHashStrategy : uint8_t { STANDARD, NORMALIZED_INTERVAL_V1 };

struct ParquetStatisticsUtils {
	static constexpr const char *INTERVAL_BLOOM_FILTER_KEY = "duckdb.interval_bloom_filter";
	static constexpr const char *INTERVAL_BLOOM_FILTER_VALUE = "normalized-v1";

	static std::unique_ptr<BaseStatistics> TransformColumnStatistics(const ParquetColumnSchema &reader,
	                                                            const ArenaSpan<duckdb_parquet::ColumnChunk> &columns,
	                                                            bool can_have_nan);

	static std::unique_ptr<BaseStatistics>
	TransformParquetStatistics(const LogicalType &type, const ParquetColumnSchema &schema,
	                           const duckdb_parquet::Statistics &parquet_stats, bool can_have_nan,
	                           optional_ptr<const duckdb_parquet::ColumnChunk> column_chunk = nullptr);

	//! Whether the column can contain NaN values - uses nan_count if present, otherwise the can_have_nan option
	static bool CanHaveNaN(const duckdb_parquet::Statistics &parquet_stats, bool can_have_nan);

	static Value ConvertValue(const LogicalType &type, const ParquetColumnSchema &schema_ele, std::string_view stats);

	static ParquetIntervalBloomFilterVersion
	GetIntervalBloomFilterVersion(const duckdb_parquet::FileMetaData &file_meta_data);

	static std::optional<ParquetBloomFilterHashStrategy>
	GetBloomFilterHashStrategy(const ParquetColumnSchema &schema,
	                           ParquetIntervalBloomFilterVersion interval_bloom_filter_version);

	static bool BloomFilterExcludes(const TableFilter &filter, const duckdb_parquet::ColumnMetaData &column_meta_data,
	                                ThriftFileTransport &transport, Allocator &allocator,
	                                const ParquetColumnSchema &schema, ParquetBloomFilterHashStrategy hash_strategy);

	static std::unique_ptr<BaseStatistics> CreateNumericStats(const LogicalType &type, const ParquetColumnSchema &schema_ele,
	                                                     const duckdb_parquet::Statistics &parquet_stats);

private:
	static Value ConvertValueInternal(const LogicalType &type, const ParquetColumnSchema &schema_ele,
	                                  std::string_view stats);
};

class ParquetBloomFilter {
public:
	ParquetBloomFilter(idx_t num_entries, double bloom_filter_false_positive_ratio);
	void FilterInsert(uint64_t hash);
	ResizeableBuffer *Get();

private:
	std::unique_ptr<ResizeableBuffer> data;
	idx_t block_count;
};

class ParquetBloomFilterReader {
public:
	ParquetBloomFilterReader(ThriftFileTransport &transport, idx_t start, idx_t size);
	bool FilterCheck(uint64_t hash);

private:
	ThriftFileTransport &transport;
	const idx_t start;
	const idx_t size;
	idx_t checks = 0;
};

} // namespace duckdb
