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

#include "iresearch/parquet/writer/boolean_column_writer.hpp"

#include <stdint.h>

#include <utility>

#include "iresearch/common/helper.hpp"
#include "iresearch/common/serializer/write_stream.hpp"
#include "iresearch/common/types/validity_mask.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/parquet/parquet_column_schema.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

class ParquetWriter;
class Vector;

class BooleanStatisticsState : public ColumnWriterStatistics {
 public:
  BooleanStatisticsState() : min(true), max(false) {}

  bool min;
  bool max;

 public:
  bool HasStats() override { return !(min && !max); }

  std::string GetMin() override { return GetMinValue(); }
  std::string GetMax() override { return GetMaxValue(); }
  std::string GetMinValue() override {
    return HasStats() ? std::string(const_char_ptr_cast(&min), sizeof(bool))
                      : std::string();
  }
  std::string GetMaxValue() override {
    return HasStats() ? std::string(const_char_ptr_cast(&max), sizeof(bool))
                      : std::string();
  }
};

class BooleanWriterPageState : public ColumnWriterPageState {
 public:
  uint8_t byte = 0;
  uint8_t byte_pos = 0;
};

BooleanColumnWriter::BooleanColumnWriter(ParquetWriter& writer,
                                         ParquetColumnSchema&& column_schema,
                                         std::vector<Identifier> schema_path_p)
  : PrimitiveColumnWriter(writer, std::move(column_schema),
                          std::move(schema_path_p)) {}

std::unique_ptr<ColumnWriterStatistics>
BooleanColumnWriter::InitializeStatsState() {
  return std::make_unique<BooleanStatisticsState>();
}

void BooleanColumnWriter::WriteVector(WriteStream& temp_writer,
                                      ColumnWriterStatistics* stats_p,
                                      ColumnWriterPageState* state_p,
                                      Vector& input_column, idx_t chunk_start,
                                      idx_t chunk_end) {
  auto& stats = downCast<BooleanStatisticsState>(*stats_p);
  auto& state = downCast<BooleanWriterPageState>(*state_p);
  const auto& mask = FlatVector::Validity(input_column);

  const auto* const ptr = FlatVector::GetData<bool>(input_column);
  if (stats.max && !stats.min && mask.CannotHaveNull()) {
    // Fast path: stats have already been set, and there's no NULLs
    for (idx_t r = chunk_start; r < chunk_end; r++) {
      const auto& val = ptr[r];
      state.byte |= val << state.byte_pos;
      if (++state.byte_pos == 8) {
        temp_writer.Write(state.byte);
        state.byte = 0;
        state.byte_pos = 0;
      }
    }
  } else {
    for (idx_t r = chunk_start; r < chunk_end; r++) {
      if (!mask.RowIsValid(r)) {
        continue;
      }
      const auto& val = ptr[r];

      stats.max |= val;
      stats.min &= val;
      state.byte |= val << state.byte_pos;

      if (++state.byte_pos == 8) {
        temp_writer.Write(state.byte);
        state.byte = 0;
        state.byte_pos = 0;
      }
    }
  }
}

std::unique_ptr<ColumnWriterPageState> BooleanColumnWriter::InitializePageState(
  PrimitiveColumnWriterState& state, idx_t page_idx) {
  return std::make_unique<BooleanWriterPageState>();
}

void BooleanColumnWriter::FlushPageState(WriteStream& temp_writer,
                                         ColumnWriterPageState* state_p) {
  auto& state = downCast<BooleanWriterPageState>(*state_p);
  if (state.byte_pos > 0) {
    temp_writer.Write<uint8_t>(state.byte);
    state.byte = 0;
    state.byte_pos = 0;
  }
}

idx_t BooleanColumnWriter::GetRowSize(
  const Vector& vector, const idx_t index,
  const PrimitiveColumnWriterState& state) const {
  return sizeof(bool);
}

}  // namespace duckdb
