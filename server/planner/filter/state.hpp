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

#include <memory>
#include <optional>

#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/filter_reorder.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/raw_predicates.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace duckdb {

std::unique_ptr<FilterExecutor> TryCreateFilterExecutor(
  const Expression& expression, FilterReorder reorder);

class ExpressionFilterExecutor final : public FilterExecutor {
 public:
  ExpressionFilterExecutor(ClientContext& context,
                           const Expression& expression_p)
    : expression(context, expression_p) {}

  idx_t FilterSelection(SelectionVector& sel, Vector& vector, idx_t scan_count,
                        idx_t& approved_tuple_count) final;
  bool FindEntries(TextLookup& lookup, irs::EntryRanges& out) final;
  bool FindNeedles(TextNeedles& out) final;

  ExpressionExecutor expression;

 private:
  const PatternNeedles& Pattern();

  bool needles_known = false;
  PatternNeedles needles;
  //! Scratch selections reused across FilterSelection calls: the result is
  //! repointed into the caller's selection, which is always consumed before
  //! this filter runs again.
  std::shared_ptr<SelectionData> result_scratch;
  std::shared_ptr<SelectionData> chunk_scratch;
};

struct ExpressionFilterState final : TableFilterState {
  static std::unique_ptr<TableFilterState> Initialize(
    ClientContext& context, const TableFilter& filter);

  ExpressionFilterState(ClientContext& context, const Expression& expression);

  ExpressionExecutor& Evaluator();

  ClientContext& context;
  const Expression& expression;

 private:
  std::unique_ptr<FilterExecutor> fast_executor;
  std::unique_ptr<ExpressionFilterExecutor> expression_executor;
  std::unique_ptr<ZonemapChecker> checker;
};

}  // namespace duckdb
