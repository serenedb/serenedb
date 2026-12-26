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

#include <memory>
#include <string>
#include <vector>

#include "iresearch/common/typedefs.hpp"
#include "iresearch/parquet/writer/parquet_write_stats.hpp"
#include "iresearch/parquet/writer/primitive_column_writer.hpp"

namespace duckdb {

class ColumnWriterPageState;
class ParquetWriter;
class Vector;
class WriteStream;
struct ParquetColumnSchema;

class FixedDecimalColumnWriter : public PrimitiveColumnWriter {
 public:
  FixedDecimalColumnWriter(ParquetWriter& writer,
                           ParquetColumnSchema&& column_schema,
                           std::vector<Identifier> schema_path_p);
  ~FixedDecimalColumnWriter() override = default;

 public:
  std::unique_ptr<ColumnWriterStatistics> InitializeStatsState() override;

  void WriteVector(WriteStream& temp_writer, ColumnWriterStatistics* stats_p,
                   ColumnWriterPageState* page_state, Vector& input_column,
                   idx_t chunk_start, idx_t chunk_end) override;

  idx_t GetRowSize(const Vector& vector, const idx_t index,
                   const PrimitiveColumnWriterState& state) const override;
};

}  // namespace duckdb
