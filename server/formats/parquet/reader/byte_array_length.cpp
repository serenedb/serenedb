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

#include "server/formats/parquet/reader/byte_array_length.hpp"

#include <limits>

#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/statistics.hpp"

namespace duckdb {

ByteArrayLengthColumnReader::ByteArrayLengthColumnReader(
  const ParquetReader& reader, const ParquetColumnSchema& schema)
  : ColumnReader(reader, schema),
    fixed_width_string_length(DConstants::INVALID_INDEX) {
  if (schema.parquet_type == Type::FIXED_LEN_BYTE_ARRAY) {
    fixed_width_string_length = schema.type_length;
  }
}

std::unique_ptr<BaseStatistics> ByteArrayLengthColumnReader::Stats(
  const duckdb_parquet::RowGroup& row_group, idx_t) {
  const auto& columns = row_group.columns;
  const auto column_index = ColumnIndex();
  if (column_index >= columns.size() ||
      !columns[column_index].__isset.meta_data ||
      !columns[column_index].meta_data.__isset.statistics) {
    return nullptr;
  }
  auto& column = columns[column_index];
  auto& statistics = column.meta_data.statistics;
  auto result = LengthStats(statistics, &column);
  if (statistics.__isset.null_count && statistics.null_count == 0) {
    result->Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
  }
  if (statistics.__isset.null_count &&
      statistics.null_count == column.meta_data.num_values) {
    result->Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
  }
  return result;
}

std::unique_ptr<BaseStatistics> ByteArrayLengthColumnReader::PageStats(
  const duckdb_parquet::Statistics& page_stats) const {
  return LengthStats(page_stats, nullptr);
}

std::unique_ptr<BaseStatistics> ByteArrayLengthColumnReader::LengthStats(
  const duckdb_parquet::Statistics& statistics,
  optional_ptr<const ColumnChunk> column) const {
  idx_t min_length = 0;
  idx_t max_length = std::numeric_limits<uint32_t>::max();
  if (fixed_width_string_length != DConstants::INVALID_INDEX) {
    min_length = max_length = fixed_width_string_length;
  } else {
    auto byte_arrays = ParquetStatisticsUtils::TransformParquetStatistics(
      LogicalType::BLOB, Schema(), statistics, false, column);
    if (const auto lengths = StringStats::TryGetLengthRange(*byte_arrays)) {
      min_length = lengths->min;
      max_length = lengths->max;
    }
  }
  auto result = NumericStats::CreateUnknown(LogicalType::BIGINT);
  NumericStats::SetMin(result, Value::BIGINT(NumericCast<int64_t>(min_length)));
  NumericStats::SetMax(result, Value::BIGINT(NumericCast<int64_t>(max_length)));
  return result.ToUnique();
}

void ByteArrayLengthColumnReader::Plain(
  std::shared_ptr<ResizeableBuffer>& plain_data, uint8_t* defines,
  idx_t num_values, idx_t result_offset, Vector& result) {
  PlainTemplated<int64_t, ByteArrayLengthValueConversion>(
    *plain_data, defines, num_values, result_offset, result);
}

void ByteArrayLengthColumnReader::PlainSkip(ByteBuffer& plain_data,
                                            uint8_t* defines,
                                            idx_t num_values) {
  PlainSkipTemplated<ByteArrayLengthValueConversion>(plain_data, defines,
                                                     num_values);
}

void ByteArrayLengthColumnReader::PlainSelect(
  std::shared_ptr<ResizeableBuffer>& plain_data, uint8_t* defines,
  idx_t num_values, Vector& result, const SelectionVector& sel, idx_t count,
  idx_t result_offset) {
  PlainSelectTemplated<int64_t, ByteArrayLengthValueConversion>(
    *plain_data, defines, num_values, result, sel, count, result_offset);
}

}  // namespace duckdb
