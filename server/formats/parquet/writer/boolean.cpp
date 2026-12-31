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

#include "server/formats/parquet/writer/boolean.hpp"

#include <stdint.h>

#include <utility>

#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "server/formats/parquet/column_schema.hpp"

namespace duckdb {

class ParquetWriter;
class Vector;

class BooleanWriterPageState : public ColumnWriterPageState {
 public:
  uint8_t byte = 0;
  uint8_t byte_pos = 0;
};

std::unique_ptr<ColumnWriterStatistics>
BooleanColumnWriter::InitializeStatsState() {
  return std::make_unique<MinMaxStatistics<bool>>(true, false);
}

void BooleanColumnWriter::WriteVector(WriteStream& temp_writer,
                                      ColumnWriterStatistics* stats_p,
                                      ColumnWriterPageState* state_p,
                                      Vector& input_column, idx_t chunk_start,
                                      idx_t chunk_end) {
  auto& stats = downCast<MinMaxStatistics<bool>>(*stats_p);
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

}  // namespace duckdb
