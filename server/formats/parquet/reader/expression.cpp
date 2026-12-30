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

#include "server/formats/parquet/reader/expression.hpp"

#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/parquet/reader.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb_parquet {

struct ColumnChunk;

}  // namespace duckdb_parquet
namespace duckdb {

class ClientContext;

//===--------------------------------------------------------------------===//
// Expression Column Reader
//===--------------------------------------------------------------------===//
ExpressionColumnReader::ExpressionColumnReader(
  ClientContext& context_p,
  std::vector<std::unique_ptr<ColumnReader>> child_readers_p,
  std::unique_ptr<Expression> expr_p, const ParquetColumnSchema& schema_p)
  : ColumnReader(child_readers_p[0]->Reader(), schema_p),
    child_readers(std::move(child_readers_p)),
    expr(std::move(expr_p)),
    executor(context_p, expr.get()),
    context(context_p) {
  if (child_readers.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Can't instantiate an ExpressionColumnReader with 0 children"));
  }
  for (auto& child : child_readers) {
    if (child) {
      child->SetParent(*this);
    }
  }
  InitializeChunk();
}

ExpressionColumnReader::ExpressionColumnReader(
  ClientContext& context_p,
  std::vector<std::unique_ptr<ColumnReader>> child_readers_p,
  std::unique_ptr<Expression> expr_p,
  std::unique_ptr<ParquetColumnSchema> owned_schema_p)
  : ColumnReader(child_readers_p[0]->Reader(), *owned_schema_p),
    child_readers(std::move(child_readers_p)),
    expr(std::move(expr_p)),
    executor(context_p, expr.get()),
    owned_schema(std::move(owned_schema_p)),
    context(context_p) {
  if (child_readers.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Can't instantiate an ExpressionColumnReader with 0 children"));
  }
  for (auto& child : child_readers) {
    if (child) {
      child->SetParent(*this);
    }
  }
  InitializeChunk();
}

void ExpressionColumnReader::InitializeChunk() {
  std::vector<LogicalType> intermediate_types;
  for (auto& child_reader : child_readers) {
    intermediate_types.push_back(child_reader->Type());
  };
  intermediate_chunk.Initialize(reader.allocator, intermediate_types);
}

void ExpressionColumnReader::InitializeRead(
  idx_t row_group_idx_p, idx_t row_group_num_rows,
  const ArenaSpan<ColumnChunk>& columns, ThriftFileTransport& transport_p) {
  for (auto& child_reader : child_readers) {
    child_reader->InitializeRead(row_group_idx_p, row_group_num_rows, columns,
                                 transport_p);
  }
}

std::unique_ptr<BaseStatistics> ExpressionColumnReader::Stats(
  const duckdb_parquet::RowGroup& row_group, idx_t row_group_idx) {
  if (Schema().schema_type != ParquetColumnSchemaType::EXPRESSION) {
    return ColumnReader::Stats(row_group, row_group_idx);
  }
  std::vector<BaseStatistics> input_stats;
  input_stats.reserve(child_readers.size());
  for (auto& child_reader : child_readers) {
    auto child_stats = child_reader->Stats(row_group, row_group_idx);
    if (!child_stats) {
      return nullptr;
    }
    input_stats.push_back(child_stats->Copy());
  }
  return ExpressionFilter::TryGetExpressionStatistics(context, *expr,
                                                      input_stats);
}

static void ReverseSelectionVector(const SelectionVector& input,
                                   SelectionVector& output, idx_t input_count,
                                   idx_t result_count) {
  //! For an input selection vector: [5, 10],
  //! produce a new selection vector: [-, -, -, -, 0, -, -, -, -, 1]
  idx_t result_index = 0;
  idx_t last_index = 0;
  for (idx_t i = 0; i < input_count; i++) {
    idx_t value = input[i];
    last_index = i;
    if (value >= result_count) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Not enough room in the resulting selection vector (",
                input_count,
                ") to reverse the selection vector, encountered value: ", value,
                ", at index: ", i));
    }
    for (; result_index <= value; result_index++) {
      output[result_index] = last_index;
    }
  }
  //! Fill the remainder of the selection vector, to remove any uninitialized
  //! values
  for (; result_index < result_count; result_index++) {
    output[result_index] = last_index;
  }
}

void ExpressionColumnReader::Select(ColumnReaderInput& input, Vector& result,
                                    const SelectionVector& sel,
                                    idx_t approved_tuple_count) {
  intermediate_chunk.Reset();
  for (idx_t i = 0; i < child_readers.size(); i++) {
    auto& child_reader = child_readers[i];
    child_reader->Select(input, intermediate_chunk.data[i], sel,
                         approved_tuple_count);
  }
  intermediate_chunk.SetChildCardinality(input.num_values);
  if (input.num_values != approved_tuple_count) {
    for (auto& column : intermediate_chunk.data) {
      HideUndecodedRows(column);
    }
  }
  //! This executes the expression *and* applies the selection vector in the
  //! process
  executor.ExecuteExpression(intermediate_chunk, result, sel,
                             approved_tuple_count);
  if (input.num_values != approved_tuple_count) {
    //! Since the caller expects the rows to be in the spot they would have been
    //! in the input chunk We now have to reverse this selection ..
    SelectionVector inverted_sel(input.num_values);
    ReverseSelectionVector(sel, inverted_sel, approved_tuple_count,
                           input.num_values);
    result.Slice(inverted_sel, input.num_values);
  }
}

idx_t ExpressionColumnReader::Read(ColumnReaderInput& input, Vector& result) {
  intermediate_chunk.Reset();

  optional_idx amount;
  for (idx_t i = 0; i < child_readers.size(); i++) {
    auto& intermediate_vector = intermediate_chunk.data[i];
    auto& child_reader = child_readers[i];

    auto res = child_reader->Read(input, intermediate_vector);
    if (amount.IsValid() && res != amount.GetIndex()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("ExpressionColumnReader children Read calls "
                              "produced differing amounts (",
                              res, " and ", amount.GetIndex(), ")"));
    }
    amount = res;
  }

  // Execute the expression
  intermediate_chunk.SetChildCardinality(amount.GetIndex());
  executor.ExecuteExpression(intermediate_chunk, result);
  return amount.GetIndex();
}

void ExpressionColumnReader::Skip(idx_t num_values) {
  for (auto& child_reader : child_readers) {
    child_reader->Skip(num_values);
  }
}

}  // namespace duckdb
