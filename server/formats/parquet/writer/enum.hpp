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

#include <memory>
#include <string>
#include <vector>

#include "iresearch/utils/typedefs.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/column_writer.hpp"
#include "server/formats/parquet/writer/primitive.hpp"
#include "server/formats/parquet/writer/stats.hpp"

namespace duckdb {

class EnumWriterPageState;
class ParquetWriter;
class Vector;
class WriteStream;
struct ParquetColumnSchema;

class EnumColumnWriter : public PrimitiveColumnWriter {
 public:
  EnumColumnWriter(ParquetWriter& writer, ParquetColumnSchema&& column_schema,
                   std::vector<Identifier> schema_path_p);
  ~EnumColumnWriter() override = default;

  std::unique_ptr<ColumnWriterState> InitializeWriteState(
    duckdb_parquet::RowGroup& row_group) override;
  std::unique_ptr<ColumnWriterStatistics> InitializeStatsState() override;

  void WriteVector(WriteStream& temp_writer, ColumnWriterStatistics* stats_p,
                   ColumnWriterPageState* page_state_p, Vector& input_column,
                   idx_t chunk_start, idx_t chunk_end) override;

  std::unique_ptr<ColumnWriterPageState> InitializePageState(
    PrimitiveColumnWriterState& state, idx_t page_idx) override;

  void FlushPageState(WriteStream& temp_writer,
                      ColumnWriterPageState* state_p) override;

  duckdb_parquet::Encoding::type GetEncoding(
    PrimitiveColumnWriterState& state) override {
    return Encoding::RLE_DICTIONARY;
  }

  bool HasDictionary(PrimitiveColumnWriterState& state) override {
    return true;
  }

  idx_t DictionarySize(PrimitiveColumnWriterState& state_p) override;

  void FlushDictionary(PrimitiveColumnWriterState& state,
                       ColumnWriterStatistics* stats_p) override;

  idx_t GetRowSize(const Vector& vector, const idx_t index,
                   const PrimitiveColumnWriterState& state) const override {
    return (bit_width + 7) / 8;
  }

 private:
  template<typename T>
  void WriteEnumInternal(WriteStream& temp_writer, Vector& input_column,
                         idx_t chunk_start, idx_t chunk_end,
                         EnumWriterPageState& page_state);

  uint32_t bit_width;
};

}  // namespace duckdb
