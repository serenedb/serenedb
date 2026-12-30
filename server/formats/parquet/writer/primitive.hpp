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

#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <span>
#include <string>
#include <vector>

#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "parquet_types.h"
#include "server/formats/copy/async_file_writer.hpp"
#include "server/formats/parquet/column_writer.hpp"
#include "server/formats/parquet/statistics.hpp"
#include "server/formats/parquet/writer/stats.hpp"

namespace duckdb {

class ParquetWriter;
class Vector;
class WriteStream;
struct ParquetColumnSchema;
struct PrimitiveDictionaryTargetData;

struct PageInformation {
  idx_t offset = 0;
  idx_t row_count = 0;
  idx_t empty_count = 0;
  idx_t estimated_page_size = 0;
  idx_t null_count = 0;
};

struct PageWriteInformation {
  duckdb_parquet::PageHeader page_header;
  std::unique_ptr<MemoryStream> temp_writer;
  std::unique_ptr<ColumnWriterPageState> page_state;
  idx_t write_page_idx = 0;
  idx_t write_count = 0;
  idx_t max_write_count = 0;
  size_t compressed_size;
  data_ptr_t compressed_data;
  AllocatedData compressed_buf;
  std::unique_ptr<AsyncWriteBuffer> prepared_header;
  std::unique_ptr<AsyncWriteBuffer> prepared_payload;
};

class PrimitiveColumnWriterState : public ColumnWriterState {
 public:
  PrimitiveColumnWriterState(ParquetWriter& writer_p,
                             duckdb_parquet::RowGroup& row_group, idx_t col_idx)
    : writer(writer_p), row_group(row_group), col_idx(col_idx) {
    page_info.emplace_back();
  }
  ~PrimitiveColumnWriterState() override = default;

  ParquetWriter& writer;
  duckdb_parquet::RowGroup& row_group;
  idx_t col_idx;
  std::vector<PageInformation> page_info;
  std::vector<PageWriteInformation> write_info;
  std::unique_ptr<ColumnWriterStatistics> stats_state;
  idx_t current_page = 0;

  std::unique_ptr<ParquetBloomFilter> bloom_filter;
};

//! Base class for writing non-compound types (ex. numerics, strings)
class PrimitiveColumnWriter : public ColumnWriter {
 public:
  PrimitiveColumnWriter(ParquetWriter& writer,
                        ParquetColumnSchema&& column_schema,
                        std::vector<Identifier> schema_path)
    : ColumnWriter(writer, std::move(column_schema), std::move(schema_path)) {}
  ~PrimitiveColumnWriter() override = default;

  //! We limit the uncompressed page size to 100MB
  //! The max size in Parquet is 2GB, but we choose a more conservative limit
  static constexpr const idx_t MAX_UNCOMPRESSED_PAGE_SIZE = 104857600ULL;
  //! Dictionary pages must be below 2GB. Unlike data pages, there's only one
  //! dictionary page. For this reason we go with a much higher, but still a
  //! conservative upper bound of 1GB;
  static constexpr const idx_t MAX_UNCOMPRESSED_DICT_PAGE_SIZE = 1073741824ULL;

 public:
  std::unique_ptr<ColumnWriterState> InitializeWriteState(
    duckdb_parquet::RowGroup& row_group) override;
  void Prepare(ColumnWriterState& state, ColumnWriterState* parent,
               Vector& vector, idx_t count,
               bool vector_can_span_multiple_pages) override;
  void BeginWrite(ColumnWriterState& state) override;
  void Write(ColumnWriterState& state, Vector& vector, idx_t count) override;
  void PrepareWrite(ColumnWriterState& state) override;
  void FinalizeWrite(ColumnWriterState& state) override;
  idx_t FinalizeSchema(
    std::vector<duckdb_parquet::SchemaElement>& schemas) override;

 protected:
  static void WriteLevels(Allocator& allocator, WriteStream& temp_writer,
                          std::span<const uint16_t> levels, idx_t max_value,
                          idx_t start_offset, idx_t count,
                          optional_idx null_count = optional_idx());

  virtual duckdb_parquet::Encoding::type GetEncoding(
    PrimitiveColumnWriterState& state) {
    return Encoding::PLAIN;
  }

  void NextPage(PrimitiveColumnWriterState& state);
  void FlushPage(PrimitiveColumnWriterState& state);

  //! Initializes the state used to track statistics during writing. Only used
  //! for scalar types.
  virtual std::unique_ptr<ColumnWriterStatistics> InitializeStatsState() {
    return std::make_unique<ColumnWriterStatistics>();
  }

  //! Initialize the writer for a specific page. Only used for scalar types.
  virtual std::unique_ptr<ColumnWriterPageState> InitializePageState(
    PrimitiveColumnWriterState& state, idx_t page_idx) {
    return nullptr;
  }

  //! Flushes the writer for a specific page. Only used for scalar types.
  virtual void FlushPageState(WriteStream& temp_writer,
                              ColumnWriterPageState* state) {}

  //! Retrieves the row size of a vector at the specified location. Only used
  //! for scalar types.
  virtual idx_t GetRowSize(const Vector& vector, const idx_t index,
                           const PrimitiveColumnWriterState& state) const;
  //! Writes a (subset of a) vector to the specified serializer. Only used for
  //! scalar types.
  virtual void WriteVector(WriteStream& temp_writer,
                           ColumnWriterStatistics* stats,
                           ColumnWriterPageState* page_state, Vector& vector,
                           idx_t chunk_start, idx_t chunk_end) = 0;

  virtual bool HasDictionary(PrimitiveColumnWriterState& state_p) {
    return false;
  }
  //! The number of elements in the dictionary
  virtual idx_t DictionarySize(PrimitiveColumnWriterState& state_p);
  void WriteDictionary(PrimitiveColumnWriterState& state,
                       std::unique_ptr<MemoryStream> temp_writer,
                       idx_t row_count);
  void WriteDictionary(PrimitiveColumnWriterState& state,
                       PrimitiveDictionaryTargetData target_data,
                       idx_t row_count);
  virtual void FlushDictionary(PrimitiveColumnWriterState& state,
                               ColumnWriterStatistics* stats);

  void SetParquetStatistics(PrimitiveColumnWriterState& state,
                            duckdb_parquet::ColumnChunk& column);
  void RegisterToRowGroup(duckdb_parquet::RowGroup& row_group);
};

}  // namespace duckdb
