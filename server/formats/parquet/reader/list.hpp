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

#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/reader/templated.hpp"

namespace duckdb {

class ListColumnReader : public ColumnReader {
 public:
  static constexpr const PhysicalType TYPE = PhysicalType::LIST;

 public:
  ListColumnReader(const ParquetReader& reader,
                   const ParquetColumnSchema& schema,
                   std::unique_ptr<ColumnReader> child_column_reader_p);
  ColumnReader& GetChildReader() { return *child_column_reader; }

  idx_t Read(ColumnReaderInput& input, Vector& result) override;

  void ApplyPendingSkips(data_ptr_t define_out, data_ptr_t repeat_out) override;

  void InitializeRead(idx_t row_group_idx_p, idx_t row_group_num_rows,
                      const ArenaSpan<ColumnChunk>& columns,
                      ThriftFileTransport& transport_p) override {
    child_column_reader->InitializeRead(row_group_idx_p, row_group_num_rows,
                                        columns, transport_p);
  }

  idx_t GroupRowsAvailable() override {
    return child_column_reader->GroupRowsAvailable() + overflow_child_count;
  }

  void GatherColumnChunks(
    irs::containers::FlatHashSet<idx_t>& column_chunks) const override {
    child_column_reader->GatherColumnChunks(column_chunks);
  }

  void RegisterPrefetch(ThriftFileTransport& transport,
                        bool allow_merge) override {
    child_column_reader->RegisterPrefetch(transport, allow_merge);
  }

 protected:
  template<typename OP>
  idx_t ReadInternal(ColumnReaderInput& input, optional_ptr<Vector> result_out);

 private:
  std::unique_ptr<ColumnReader> child_column_reader;
  ResizeableBuffer child_defines;
  ResizeableBuffer child_repeats;
  uint8_t* child_defines_ptr;
  uint8_t* child_repeats_ptr;

  VectorCache read_cache;
  Vector read_vector;

  idx_t overflow_child_count{0};
};

}  // namespace duckdb
