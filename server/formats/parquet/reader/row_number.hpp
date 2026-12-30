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

#include <stdint.h>

#include <limits>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/reader/templated.hpp"

namespace duckdb_parquet {

struct ColumnChunk;

}  // namespace duckdb_parquet
namespace duckdb {

class ParquetReader;
class TableFilter;
class ThriftFileTransport;
class Vector;
struct ParquetColumnSchema;
struct SelectionVector;
struct TableFilterState;

//! Reads a file-absolute row number as a virtual column that's not actually
//! stored in the file
class RowNumberColumnReader : public ColumnReader {
 public:
  static constexpr const PhysicalType TYPE = PhysicalType::INT64;

 public:
  RowNumberColumnReader(const ParquetReader& reader,
                        const ParquetColumnSchema& schema)
    : ColumnReader(reader, schema) {}

 public:
  idx_t Read(ColumnReaderInput& input, Vector& result) override;
  void Filter(ColumnReaderInput& input, Vector& result,
              const TableFilter& filter, TableFilterState& filter_state,
              SelectionVector& sel, idx_t& approved_tuple_count,
              bool is_first_filter) override;

  void InitializeRead(idx_t row_group_idx_p, idx_t row_group_num_rows,
                      const ArenaSpan<ColumnChunk>& columns,
                      ThriftFileTransport& transport_p) override;

  void Skip(idx_t num_values) override { row_group_offset += num_values; }
  idx_t GroupRowsAvailable() override {
    return std::numeric_limits<idx_t>::max();
  }
  void GatherColumnChunks(irs::containers::FlatHashSet<idx_t>&) const override {
  }
  idx_t FileOffset() const override { return 0; }
  void RegisterPrefetch(ThriftFileTransport& transport,
                        bool allow_merge) override {}

 private:
  idx_t row_group_offset;
};

//! Reads the file-relative row group number as a virtual column that's not
//! actually stored in the file
class RowGroupColumnReader : public ColumnReader {
 public:
  static constexpr const PhysicalType TYPE = PhysicalType::INT64;

 public:
  RowGroupColumnReader(const ParquetReader& reader,
                       const ParquetColumnSchema& schema)
    : ColumnReader(reader, schema) {}

 public:
  idx_t Read(ColumnReaderInput& input, Vector& result) override;

  void InitializeRead(idx_t row_group_idx_p, idx_t row_group_num_rows,
                      const ArenaSpan<ColumnChunk>& columns,
                      ThriftFileTransport& transport_p) override {
    row_group_idx = row_group_idx_p;
  }

  void Skip(idx_t num_values) override {}
  idx_t GroupRowsAvailable() override {
    return std::numeric_limits<idx_t>::max();
  }
  void GatherColumnChunks(irs::containers::FlatHashSet<idx_t>&) const override {
  }
  idx_t FileOffset() const override { return 0; }
  void RegisterPrefetch(ThriftFileTransport& transport,
                        bool allow_merge) override {}

 private:
  //! The index of the row group currently being read
  idx_t row_group_idx = 0;
};

}  // namespace duckdb
