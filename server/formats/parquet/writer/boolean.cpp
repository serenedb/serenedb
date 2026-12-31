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
#include "server/formats/parquet/encoding/bool_encoder.hpp"
#include "server/formats/parquet/writer/valid_batches.hpp"

namespace duckdb {

class ParquetWriter;
class Vector;

class BooleanWriterPageState : public ColumnWriterPageState {
 public:
  BoolEncoder encoder;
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
  auto& encoder = downCast<BooleanWriterPageState>(*state_p).encoder;
  ForEachValidBatch(FlatVector::Validity(input_column),
                    FlatVector::GetData<bool>(input_column), chunk_start,
                    chunk_end, [&](std::span<const bool> values) {
                      stats.Update(values);
                      encoder.Write(temp_writer, values);
                    });
}

std::unique_ptr<ColumnWriterPageState> BooleanColumnWriter::InitializePageState(
  PrimitiveColumnWriterState& state, idx_t page_idx) {
  return std::make_unique<BooleanWriterPageState>();
}

void BooleanColumnWriter::FlushPageState(WriteStream& temp_writer,
                                         ColumnWriterPageState* state_p) {
  downCast<BooleanWriterPageState>(*state_p).encoder.Finish(temp_writer);
}

}  // namespace duckdb
