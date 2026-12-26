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

#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>
#include <stdint.h>

#include <atomic>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/column/column_data_scan_states.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/formats/block_codecs.hpp"
#include "iresearch/formats/copy_file_writer.hpp"
#include "iresearch/formats/field_ids.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/parquet/column_writer.hpp"
#include "iresearch/parquet/parquet_geometry.hpp"
#include "iresearch/parquet/parquet_shredding.hpp"
#include "iresearch/parquet/parquet_statistics.hpp"
#include "iresearch/parquet/thrift_compact_writer.hpp"
#include "iresearch/parquet/writer/parquet_write_stats.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/storage/arena_allocator.hpp"
#include "parquet_types.h"

namespace duckdb {

class FileSystem;
class FileOpener;
class ParquetEncryptionConfig;
class ParquetStatsAccumulator;
class Serializer;
class Deserializer;
class ColumnWriterStatistics;
struct CopyFunctionFileStatistics;
class ClientContext;
class GeoParquetFileMetadata;
class ParquetWriter;
class PhysicalOperator;
enum class GeoParquetVersion : uint8_t;

struct PreparedParquetLayout {
  std::vector<duckdb_parquet::SchemaElement> schema;
  ShreddingType shredding_types;
};

struct PreparedRowGroup {
  duckdb_parquet::RowGroup row_group;
  std::vector<std::unique_ptr<ColumnWriterState>> states;
  PreparedParquetLayout layout;
  std::shared_ptr<ArenaAllocator> arena;
};

struct ParquetBloomFilterEntry {
  std::unique_ptr<ParquetBloomFilter> bloom_filter;
  idx_t row_group_idx;
  idx_t column_idx;
};

enum class ParquetVersion : uint8_t {
  V1 = 1,  //! Excludes DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY,
           //! BYTE_STREAM_SPLIT
  V2 = 2,  //! Includes the encodings above
};

enum class TimeStampIsAdjustedToUTC : uint8_t {
  //! true if TZ, false if not
  AUTO,
  //! Always true
  ALWAYS_TRUE,
  //! Always false
  ALWAYS_FALSE,
};

class ParquetWriteTransformData {
 public:
  ParquetWriteTransformData(
    ClientContext& context, const std::vector<LogicalType>& types,
    std::vector<std::unique_ptr<Expression>> expressions);

 public:
  ColumnDataCollection& ApplyTransform(ColumnDataCollection& input);
  bool MatchesTypes(const std::vector<LogicalType>& other_types) const;

 private:
  //! The buffer to store the transformed chunks of a rowgroup
  ColumnDataCollection buffer;
  //! The types used to bind the expressions and initialize the buffer
  std::vector<LogicalType> types;
  //! The expression(s) to apply to the input chunk
  std::vector<std::unique_ptr<Expression>> expressions;
  //! The expression executor used to transform the input chunk
  ExpressionExecutor executor;
  //! The intermediate chunk to target the transform to
  DataChunk chunk;
};

struct ParquetWriteLocalState : public LocalFunctionData {
 public:
  explicit ParquetWriteLocalState(ClientContext& context,
                                  const std::vector<LogicalType>& types);

 public:
  ColumnDataCollection buffer;
  ColumnDataAppendState append_state;
  //! If any of the column writers require a transformation to a different
  //! shape, this will be initialized and used
  std::unique_ptr<ParquetWriteTransformData> transform_data;
};

struct ParquetWriteGlobalState final : public CopyFileGlobalState {
 public:
  ParquetWriteGlobalState();
  CopyFileWriter& File() final;
  void SetWrittenStatistics(CopyFunctionFileStatistics& statistics) final;

 public:
  std::unique_ptr<ParquetWriter> writer;
  optional_ptr<const PhysicalOperator> op;
  absl::Mutex lock;
  std::unique_ptr<ColumnDataCollection> combine_buffer;
  //! If any of the column writers require a transformation to a different
  //! shape, this will be initialized and used
  std::unique_ptr<ParquetWriteTransformData> transform_data;
};

struct ParquetWriterOptions {
  //! The file path to use for the written parquet file
  std::string file_name;
  //! Types of the columns
  std::vector<LogicalType> sql_types;
  //! Names of the columns
  std::vector<std::string> column_names;
  //! The compression codec to use for the written file
  duckdb_parquet::CompressionCodec::type codec;
  //! The field-ids to assign to the column(s) and their fields
  ChildFieldIDs field_ids;
  //! The mapping of name->type to shred VARIANT on, set explicitly by the user
  ShreddingType shredding_types;
  //! The encryption config for the file we're writing
  std::shared_ptr<ParquetEncryptionConfig> encryption_config;
  //! The maximum amount of items that can be put in a dictionary, per
  //! column/field
  optional_idx dictionary_size_limit;
  //! The maximum bytes of string-data to put into the dictionary, per
  //! column/field
  idx_t string_dictionary_page_size_limit;
  //! The maximum uncompressed size of a data page
  idx_t data_page_size_limit;
  //! Whether to use bloom filters or not
  bool enable_bloom_filters;
  //! Parquet version to use, higher versions enable more advanced compression
  //! modes
  ParquetVersion parquet_version;
  //! GEO Parquet version to use
  GeoParquetVersion geoparquet_version;
  //! Whether timestamp columns should be written as the INT96 type in the
  //! parquet file
  bool write_timestamp_as_int96;
  //! Whether to adjust timestamp values to UTC when writing
  TimeStampIsAdjustedToUTC timestamp_is_adjusted_to_utc;
  //! Maximum ratio of false-positives to allow in the written bloom filter
  double bloom_filter_false_positive_ratio;
  //! For the given 'codec', the compression level to use
  int64_t compression_level;
  //! Which columns should be marked as 'required' in the written parquet file
  std::vector<bool> not_null_columns;
};

class ParquetWriter {
 public:
  ParquetWriter(
    ClientContext& context, FileSystem& fs, ParquetWriterOptions&& options,
    const std::vector<std::pair<std::string, std::string>>& kv_metadata);
  ~ParquetWriter();

 public:
  void PrepareRowGroup(
    ColumnDataCollection& buffer, PreparedRowGroup& result,
    std::unique_ptr<ParquetWriteTransformData>& transform_data);
  void FlushRowGroup(PreparedRowGroup& row_group);
  void Flush(ColumnDataCollection& buffer,
             std::unique_ptr<ParquetWriteTransformData>& transform_data);
  void Finalize();

  static duckdb_parquet::Type::type DuckDBTypeToParquetType(
    const LogicalType& duckdb_type, bool write_timestamp_as_int96);
  void SetSchemaProperties(
    const LogicalType& duckdb_type, duckdb_parquet::SchemaElement& schema_ele,
    bool allow_geometry, ClientContext& context, bool write_timestamp_as_int96,
    TimeStampIsAdjustedToUTC timestamp_is_adjusted_to_utc);

  ClientContext& GetContext() { return context; }
  std::string_view KeepString(std::string_view value) {
    absl::MutexLock guard(arena_lock);
    return ArenaString(*arena, value);
  }
  template<typename T>
  void Append(ArenaSpan<T>& list, const T& value) {
    absl::MutexLock guard(arena_lock);
    list.push_back(*arena, value);
  }
  template<typename T>
  ArenaSpan<T> KeepList(const std::vector<T>& values) {
    absl::MutexLock guard(arena_lock);
    auto result = ArenaSpan<T>::Allocate(*arena, values.size());
    absl::c_copy(values, result.begin());
    return result;
  }
  duckdb_parquet::CompressionCodec::type GetCodec() { return options.codec; }
  duckdb_parquet::Type::type GetType(idx_t schema_idx) {
    return schema[schema_idx].type;
  }
  LogicalType GetSQLType(idx_t schema_idx) const {
    return options.sql_types[schema_idx];
  }
  idx_t GetTotalWritten() const { return batch->GetTotalWritten(); }
  CopyFileWriter& File() { return *file; }
  optional_idx DictionarySizeLimit() const {
    return options.dictionary_size_limit;
  }
  idx_t StringDictionaryPageSizeLimit() const {
    return options.string_dictionary_page_size_limit;
  }
  idx_t DataPageSizeLimit() const { return options.data_page_size_limit; }
  bool EnableBloomFilters() const { return options.enable_bloom_filters; }
  double BloomFilterFalsePositiveRatio() const {
    return options.bloom_filter_false_positive_ratio;
  }
  int64_t CompressionLevel() const { return options.compression_level; }
  BlockCompressorPool& Compressors() { return *compressors; }
  idx_t NumberOfRowGroups() const { return row_groups.size(); }
  ParquetVersion GetParquetVersion() const { return options.parquet_version; }
  GeoParquetVersion GetGeoParquetVersion() const {
    return options.geoparquet_version;
  }
  bool WriteTimestampAsInt96() const {
    return options.write_timestamp_as_int96;
  }
  TimeStampIsAdjustedToUTC TimestampIsAdjustedToUTC() const {
    return options.timestamp_is_adjusted_to_utc;
  }
  const std::string& GetFileName() const { return options.file_name; }
  void AnalyzeSchema(
    ColumnDataCollection& buffer,
    std::vector<std::unique_ptr<ColumnWriter>>& column_writers);

  template<typename T>
  uint32_t Write(const T& object) {
    const auto bytes = ThriftSerialize(object);
    return WriteData(const_data_ptr_cast(bytes.data()),
                     NumericCast<uint32_t>(bytes.size()));
  }
  uint32_t WriteData(const const_data_ptr_t buffer, const uint32_t buffer_size);
  template<typename T>
  std::unique_ptr<AsyncWriteBuffer> PrepareWrite(const T& object) {
    return PrepareWriteBytes(ThriftSerialize(object));
  }
  std::unique_ptr<AsyncWriteBuffer> PrepareWriteData(
    std::unique_ptr<AsyncWriteBuffer> buffer);
  uint32_t WriteData(std::unique_ptr<AsyncWriteBuffer> buffer);

  GeoParquetFileMetadata& GetGeoParquetData();

  static bool TryGetParquetType(
    const LogicalType& duckdb_type,
    optional_ptr<duckdb_parquet::Type::type> type = nullptr,
    bool write_timestamp_as_int96 = false);

  void BufferBloomFilter(idx_t col_idx,
                         std::unique_ptr<ParquetBloomFilter> bloom_filter);
  void SetWrittenStatistics(CopyFunctionFileStatistics& written_stats);
  void FlushColumnStats(idx_t col_idx, duckdb_parquet::ColumnChunk& chunk,
                        optional_ptr<ColumnWriterStatistics> writer_stats);
  void FlushNestedColumnStats(idx_t schema_idx, idx_t null_count,
                              idx_t num_values);
  void InitializePreprocessing(
    std::unique_ptr<ParquetWriteTransformData>& transform_data);
  void InitializeSchemaElements();

 private:
  void WriteFooter();
  std::unique_ptr<AsyncWriteBuffer> PrepareWriteBytes(std::string bytes);
  std::unique_ptr<AsyncWriteBuffer> PrepareEncrypted(const_data_ptr_t data,
                                                     idx_t size);
  void GatherWrittenStatistics(CopyFunctionFileStatistics& written_stats);
  void InitializeColumnOrders(idx_t unique_columns);
  void InitializeStatsUnifiers();
  void InitializeSchemaFromPreparedRowGroup(const PreparedRowGroup& prepared);
  void InitializeColumnWriters();
  idx_t InitializeColumnWriterSchemaIndices();
  PreparedParquetLayout ExportPreparedLayout() const;

  void VerifyPreparedRowGroup(const PreparedRowGroup& prepared) const;
#ifdef DEBUG
  idx_t LeafColumnWriterCounts() const;
#endif

 private:
  ClientContext& context;
  ParquetWriterOptions options;

  std::unique_ptr<CopyFileWriter> file;
  std::unique_ptr<CopyFileWriter::Batch> batch;
  duckdb_parquet::FileMetaData file_meta_data;
  std::vector<duckdb_parquet::SchemaElement> schema;
  std::vector<duckdb_parquet::RowGroup> row_groups;
  std::vector<duckdb_parquet::KeyValue> key_values;
  absl::Mutex lock;
  absl::Mutex arena_lock;
  std::shared_ptr<ArenaAllocator> arena;
  std::vector<std::shared_ptr<ArenaAllocator>> flushed_arenas;
  std::unique_ptr<BlockCompressorPool> compressors;

  std::vector<std::unique_ptr<ColumnWriter>> column_writers;

  std::unique_ptr<GeoParquetFileMetadata> geoparquet_data;
  std::vector<ParquetBloomFilterEntry> bloom_filters;

  std::unique_ptr<ParquetStatsAccumulator> stats_accumulator;
};

}  // namespace duckdb
namespace magic_enum {

template<>
constexpr customize::customize_t
customize::enum_name<duckdb::TimeStampIsAdjustedToUTC>(
  duckdb::TimeStampIsAdjustedToUTC value) noexcept {
  switch (value) {
    case duckdb::TimeStampIsAdjustedToUTC::ALWAYS_TRUE:
      return "TRUE";
    case duckdb::TimeStampIsAdjustedToUTC::ALWAYS_FALSE:
      return "FALSE";
    default:
      return default_tag;
  }
}

}  // namespace magic_enum
