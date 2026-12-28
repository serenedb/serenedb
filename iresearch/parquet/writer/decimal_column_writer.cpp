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

#include "iresearch/parquet/writer/decimal_column_writer.hpp"

#include <stdint.h>

#include <utility>

#include "iresearch/common/helper.hpp"
#include "iresearch/common/hugeint.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/serializer/write_stream.hpp"
#include "iresearch/common/types/decimal.hpp"
#include "iresearch/common/types/validity_mask.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/parquet/parquet_column_schema.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

class ColumnWriterPageState;
class ParquetWriter;
class Vector;

class FixedDecimalStatistics : public ColumnWriterStatistics {
 public:
  FixedDecimalStatistics()
    : min(NumericLimits<hugeint_t>::Maximum()),
      max(NumericLimits<hugeint_t>::Minimum()) {}

  hugeint_t min;
  hugeint_t max;

 public:
  std::string GetStats(hugeint_t& input) {
    data_t buffer[16];
    Decimal::EncodeBigEndian(input, sizeof(hugeint_t), buffer);
    return std::string(const_char_ptr_cast(buffer), 16);
  }

  bool HasStats() override { return min <= max; }

  void Update(const hugeint_t& val) {
    if (LessThan::Operation(val, min)) {
      min = val;
    }
    if (GreaterThan::Operation(val, max)) {
      max = val;
    }
  }

  std::string GetMin() override { return GetMinValue(); }
  std::string GetMax() override { return GetMaxValue(); }
  std::string GetMinValue() override {
    return HasStats() ? GetStats(min) : std::string();
  }
  std::string GetMaxValue() override {
    return HasStats() ? GetStats(max) : std::string();
  }
};

FixedDecimalColumnWriter::FixedDecimalColumnWriter(
  ParquetWriter& writer, ParquetColumnSchema&& column_schema,
  std::vector<Identifier> schema_path_p)
  : PrimitiveColumnWriter(writer, std::move(column_schema),
                          std::move(schema_path_p)) {}

std::unique_ptr<ColumnWriterStatistics>
FixedDecimalColumnWriter::InitializeStatsState() {
  return std::make_unique<FixedDecimalStatistics>();
}

void FixedDecimalColumnWriter::WriteVector(WriteStream& temp_writer,
                                           ColumnWriterStatistics* stats_p,
                                           ColumnWriterPageState* page_state,
                                           Vector& input_column,
                                           idx_t chunk_start, idx_t chunk_end) {
  auto& mask = FlatVector::ValidityMutable(input_column);
  auto* ptr = FlatVector::GetData<hugeint_t>(input_column);
  auto& stats = downCast<FixedDecimalStatistics>(*stats_p);

  data_t temp_buffer[16];
  for (idx_t r = chunk_start; r < chunk_end; r++) {
    if (mask.RowIsValid(r)) {
      stats.Update(ptr[r]);
      Decimal::EncodeBigEndian(ptr[r], sizeof(hugeint_t), temp_buffer);
      temp_writer.WriteData(temp_buffer, 16);
    }
  }
}

idx_t FixedDecimalColumnWriter::GetRowSize(
  const Vector& vector, const idx_t index,
  const PrimitiveColumnWriterState& state) const {
  return sizeof(hugeint_t);
}

}  // namespace duckdb
