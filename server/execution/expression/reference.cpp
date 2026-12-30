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

#include "server/planner/expression/reference.hpp"

#include "iresearch/vector/dictionary.hpp"
#include "server/execution/expression/executor.hpp"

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
  auto result = std::make_unique<ReferenceState>(expr, root);
  result->only_column = expr.Index();
  result->Finalize();
  const auto [first, is_first] =
    root.first_reads.try_emplace(expr.Index(), result.get());
  if (!is_first) {
    auto& gathered = first->second->gathered;
    if (!gathered) {
      gathered = std::make_shared<GatheredColumn>();
    }
    result->gathered = gathered;
  }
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
  const auto& column = Column(expr.Index());
  if (sel) {
    result.Slice(column, *sel, count);
    return;
  }
  result.Reference(column);
  auto* const gathered = downCast<ReferenceState>(*state).gathered.get();
  if (!gathered || !IsSelectionOfRows(column)) {
    return;
  }
  if (gathered->run == state->root.run &&
      gathered->selection == column.GetBufferRef()) {
    result.SetBuffer(gathered->values);
    return;
  }
  result.Flatten();
  gathered->run = state->root.run;
  gathered->selection = column.GetBufferRef();
  gathered->values = result.GetBufferRef();
}

}  // namespace duckdb
