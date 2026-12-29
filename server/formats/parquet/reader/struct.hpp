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

class StructColumnReader : public ColumnReader {
 public:
  static constexpr const PhysicalType TYPE = PhysicalType::STRUCT;

 public:
  StructColumnReader(
    const ParquetReader& reader, const ParquetColumnSchema& schema,
    std::vector<std::unique_ptr<ColumnReader>> child_readers_p);

  std::vector<std::unique_ptr<ColumnReader>> child_readers;

 public:
  void InitializeRead(idx_t row_group_idx_p, idx_t row_group_num_rows,
                      const ArenaSpan<ColumnChunk>& columns,
                      ThriftFileTransport& transport_p) override;

  idx_t Read(ColumnReaderInput& input, Vector& result) override;

  void Skip(idx_t num_values) override;
  idx_t GroupRowsAvailable() override;
  void GatherColumnChunks(
    irs::containers::FlatHashSet<idx_t>& column_chunks) const override;
  void RegisterPrefetch(ThriftFileTransport& transport,
                        bool allow_merge) override;
};

}  // namespace duckdb
