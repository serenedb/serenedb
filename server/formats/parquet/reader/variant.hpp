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

#include "iresearch/vector/data_chunk.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/reader/templated.hpp"

namespace duckdb {

class VariantColumnReader : public ColumnReader {
 public:
  static constexpr const PhysicalType TYPE = PhysicalType::STRUCT;

 public:
  VariantColumnReader(
    ClientContext& context, const ParquetReader& reader,
    const ParquetColumnSchema& schema,
    std::vector<std::unique_ptr<ColumnReader>> child_readers_p)
    : VariantColumnReader(context, reader, schema, std::move(child_readers_p),
                          {}) {}
  VariantColumnReader(
    ClientContext& context, const ParquetReader& reader,
    const ParquetColumnSchema& schema,
    std::vector<std::unique_ptr<ColumnReader>> child_readers_p,
    const struct ColumnIndex& index);

  ClientContext& context;
  //! Optional: ColumnIndex used when pushing down extract to the scan
  const struct ColumnIndex index;
  //! Optional: Extract path distilled from 'index' (if set)
  const std::vector<VariantPathComponent> extract_path;
  std::vector<std::unique_ptr<ColumnReader>> child_readers;

 public:
  void InitializeRead(idx_t row_group_idx_p, idx_t row_group_num_rows,
                      const ArenaSpan<ColumnChunk>& columns,
                      ThriftFileTransport& transport_p) override;

  idx_t Read(ColumnReaderInput& input, Vector& result) override;

  std::unique_ptr<BaseStatistics> Stats(
    const duckdb_parquet::RowGroup& row_group, idx_t row_group_idx) override;

  void Skip(idx_t num_values) override;
  idx_t GroupRowsAvailable() override;
  void Convert(Vector& metadata, Vector& group, Vector& result, idx_t count);
  void PrepareChunk(DataChunk& chunk, idx_t& capacity,
                    std::span<const LogicalType> types, idx_t count);
  void GatherColumnChunks(
    irs::containers::FlatHashSet<idx_t>& column_chunks) const override;
  void RegisterPrefetch(ThriftFileTransport& transport,
                        bool allow_merge) override;
  static bool TypedValueLayoutToType(const LogicalType& typed_value,
                                     LogicalType& logical_type);

 protected:
  idx_t metadata_reader_idx;
  idx_t value_reader_idx;

  DataChunk intermediate_chunk;
  idx_t intermediate_capacity = 0;

  DataChunk shredded_chunk;
  idx_t shredded_capacity = 0;
};

}  // namespace duckdb
