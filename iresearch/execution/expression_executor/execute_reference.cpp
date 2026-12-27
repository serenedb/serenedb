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

#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

namespace duckdb {
namespace {

bool IsSelectionOfRows(const Vector& column) {
  return column.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
         DictionaryVector::DictionaryId(column).empty() &&
         !column.GetType().IsNested();
}

}  // namespace

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundReferenceExpression& expr, ExpressionExecutorState& root) {
  auto result = std::make_unique<ExpressionState>(expr, root);
  result->only_column = expr.Index();
  result->Finalize();
  auto& column_reads = root.column_reads;
  if (column_reads.size() <= expr.Index()) {
    column_reads.resize(expr.Index() + 1);
  }
  column_reads[expr.Index()].count++;
  return result;
}

void ExpressionExecutor::Execute(const BoundReferenceExpression& expr,
                                 ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  D_ASSERT(expr.Index() != DConstants::INVALID_INDEX);
  D_ASSERT(expr.Index() < chunk->ColumnCount());

  if (lazy_columns &&
      lazy_columns->Load(*chunk, expr.Index(), sel, count, result)) {
    return;
  }
  const auto& column = chunk->data[expr.Index()];
  if (sel) {
    result.Slice(column, *sel, count);
    return;
  }
  result.Reference(column);
  auto& reads = state->root.column_reads[expr.Index()];
  if (reads.count < 2 || !IsSelectionOfRows(column)) {
    return;
  }
  if (reads.run == state->root.run &&
      reads.selection == column.GetBufferRef()) {
    result.SetBuffer(reads.values);
    return;
  }
  result.Flatten();
  reads.run = state->root.run;
  reads.selection = column.GetBufferRef();
  reads.values = result.GetBufferRef();
}

}  // namespace duckdb
