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

#include "iresearch/parquet/reader/row_number_column_reader.hpp"

#include "iresearch/common/enums/filter_propagate_result.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/parquet/parquet_reader.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/storage/statistics/numeric_stats.hpp"
#include "parquet_types.h"

namespace duckdb {

class TableFilter;
class Vector;
struct ParquetColumnSchema;
struct SelectionVector;
struct TableFilterState;

static FilterPropagateResult CheckRowNumberFilter(
  const TableFilter& filter, TableFilterState& filter_state, idx_t beg_row,
  idx_t end_row) {
  if (end_row <= beg_row) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  auto stats = NumericStats::CreateEmpty(LogicalType::ROW_TYPE);
  stats.SetHasNoNullFast();
  NumericStats::SetMin(stats, UnsafeNumericCast<row_t>(beg_row));
  NumericStats::SetMax(stats, UnsafeNumericCast<row_t>(end_row - 1));
  auto& expr_filter = ExpressionFilter::GetExpressionFilter(
    filter, "RowNumberColumnReader::Filter");
  return expr_filter.CheckStatistics(stats, filter_state);
}

//===--------------------------------------------------------------------===//
// Row NumberColumn Reader
//===--------------------------------------------------------------------===//
RowNumberColumnReader::RowNumberColumnReader(const ParquetReader& reader,
                                             const ParquetColumnSchema& schema)
  : ColumnReader(reader, schema) {}

void RowNumberColumnReader::InitializeRead(
  idx_t row_group_idx_p, idx_t row_group_num_rows,
  const ArenaSpan<ColumnChunk>& columns, ThriftFileTransport& transport_p) {
  row_group_offset = 0;
  auto& row_groups = reader.GetFileMetadata()->row_groups;
  for (idx_t i = 0; i < row_group_idx_p; i++) {
    row_group_offset += row_groups[i].num_rows;
  }
}

void RowNumberColumnReader::Filter(ColumnReaderInput& input, Vector& result,
                                   const TableFilter& filter,
                                   TableFilterState& filter_state,
                                   SelectionVector& sel,
                                   idx_t& approved_tuple_count,
                                   bool is_first_filter) {
  // check the row id stats if this filter has any chance of passing

  auto& num_values = input.num_values;
  auto prune_result = CheckRowNumberFilter(
    filter, filter_state, row_group_offset, row_group_offset + num_values);
  if (prune_result == FilterPropagateResult::FILTER_ALWAYS_FALSE) {
    // filter is always false - don't read anything
    approved_tuple_count = 0;
    Skip(num_values);
    return;
  }
  ColumnReader::Filter(input, result, filter, filter_state, sel,
                       approved_tuple_count, is_first_filter);
}

idx_t RowNumberColumnReader::Read(ColumnReaderInput& input, Vector& result) {
  auto& num_values = input.num_values;

  auto data_ptr = FlatVector::Writer<int64_t>(result, num_values);
  for (idx_t i = 0; i < num_values; i++) {
    data_ptr.WriteValue(UnsafeNumericCast<int64_t>(row_group_offset++));
  }
  return num_values;
}

//===--------------------------------------------------------------------===//
// Row Group Column Reader
//===--------------------------------------------------------------------===//
RowGroupColumnReader::RowGroupColumnReader(const ParquetReader& reader,
                                           const ParquetColumnSchema& schema)
  : ColumnReader(reader, schema) {}

void RowGroupColumnReader::InitializeRead(idx_t row_group_idx_p,
                                          idx_t row_group_num_rows,
                                          const ArenaSpan<ColumnChunk>& columns,
                                          ThriftFileTransport& transport_p) {
  row_group_idx = row_group_idx_p;
}

idx_t RowGroupColumnReader::Read(ColumnReaderInput& input, Vector& result) {
  auto& num_values = input.num_values;

  // the row group number is constant for all rows within a row group - emit a
  // constant vector
  result.SetVectorType(VectorType::CONSTANT_VECTOR);
  ConstantVector::GetData<uint64_t>(result)[0] =
    UnsafeNumericCast<uint64_t>(row_group_idx);
  return num_values;
}

}  // namespace duckdb
