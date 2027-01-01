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

#include <memory>
#include <string>
#include <vector>

#include "iresearch/utils/typedefs.hpp"
#include "server/formats/parquet/column_writer.hpp"
#include "server/formats/parquet/writer/primitive.hpp"
#include "server/formats/parquet/writer/stats.hpp"

namespace duckdb {

class ParquetWriter;
class Vector;
class WriteStream;
struct ParquetColumnSchema;

class BooleanColumnWriter : public PrimitiveColumnWriter {
 public:
  BooleanColumnWriter(ParquetWriter& writer,
                      ParquetColumnSchema&& column_schema,
                      std::vector<Identifier> schema_path_p)
    : PrimitiveColumnWriter(writer, std::move(column_schema),
                            std::move(schema_path_p)) {}
  ~BooleanColumnWriter() override = default;

 public:
  std::unique_ptr<ColumnWriterStatistics> InitializeStatsState() override;

  void WriteVector(WriteStream& temp_writer, ColumnWriterStatistics* stats_p,
                   ColumnWriterPageState* state_p, Vector& input_column,
                   idx_t chunk_start, idx_t chunk_end) override;

  std::unique_ptr<ColumnWriterPageState> InitializePageState(
    PrimitiveColumnWriterState& state, idx_t page_idx) override;
  void FlushPageState(WriteStream& temp_writer,
                      ColumnWriterPageState* state_p) override;

  idx_t GetRowSize(const Vector& vector, const idx_t index,
                   const PrimitiveColumnWriterState& state) const override {
    return sizeof(bool);
  }
};

}  // namespace duckdb
