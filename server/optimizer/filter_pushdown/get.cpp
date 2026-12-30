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

#include "server/planner/operator/get.hpp"

#include <absl/algorithm/container.h>

#include <limits>
#include <ranges>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/in_clause_rewriter.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/search/filter_builder.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/empty_result.hpp"

namespace duckdb {

/**
 * When a BoundColumnRefExpression that's part of expr (a filter) arrives here,
 * its name will be set to the projection name i.e. "other" for SELECT col as
 * other. If CTE inlining optimizer collapses the CTE in WITH cte AS (SELECT col
 * AS other FROM reader()) SELECT * WHERE other > 0 FROM cte, reader() will get
 * a complex filter with "other" which doesn't exist. Rename the columns back to
 * their original names
 */
static void NormalizeColumnRefAliases(std::unique_ptr<Expression>& expr,
                                      const LogicalGet& get) {
  const std::vector<ColumnIndex>& column_ids = get.GetColumnIds();
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    expr, [&](auto& ref, auto&) {
      const ColumnBinding& binding = ref.Binding();
      if (binding.table_index != get.table_index ||
          binding.column_index >= column_ids.size()) {
        return;
      }
      const ColumnIndex& col_idx = column_ids[binding.column_index];
      if (!col_idx.HasPrimaryIndex()) {
        ref.SetAlias(Identifier(col_idx.GetFieldName()));
        return;
      }
      const idx_t primary = col_idx.GetPrimaryIndex();
      if (col_idx.IsVirtualColumn()) {
        if (const auto it = get.virtual_columns.find(primary);
            it != get.virtual_columns.end()) {
          ref.SetAlias(Identifier(it->second.name.GetIdentifierName()));
        }
      } else if (primary < get.names.size()) {
        ref.SetAlias(
          Identifier(col_idx.GetName(get.names[primary].GetIdentifierName())));
      }
    });
}

void FilterPushdown::PushdownBarrierFilters(
  LogicalGet& get, std::vector<std::unique_ptr<Filter>>& barrier_filters) {
  if (barrier_filters.empty() || !filters.empty()) {
    // nothing to push, or one of the other filters remains on top of the scan -
    // in that case the barrier filters have to stay on top as well, so that
    // they are evaluated after it
    return;
  }
  // only push into a scan that keeps the filter order - external scans may
  // evaluate a pushed-down expression against values (e.g. partition constants)
  // that no surviving row ever has
  if (!get.function.ordered_filter_pushdown) {
    return;
  }
  auto stuck_level = std::numeric_limits<idx_t>::max();
  std::erase_if(barrier_filters, [&](const std::unique_ptr<Filter>& filter) {
    if (filter->barrier_level <= stuck_level &&
        PushdownBarrierFilter(get, *filter)) {
      return true;
    }
    stuck_level = std::min(stuck_level, filter->barrier_level);
    return false;
  });
}

bool FilterPushdown::PushdownBarrierFilter(LogicalGet& get,
                                           const Filter& filter) {
  auto& expr = *filter.filter;
  if (expr.IsVolatile()) {
    return false;
  }
  // restrict this to single-column expressions - a multi-column expression is
  // only pushed down partially, and is then also used for zone map pruning
  std::vector<ColumnBinding> bindings;
  ExtractFilterBindings(expr, bindings);
  if (bindings.empty() ||
      absl::c_any_of(bindings, [&](const ColumnBinding& binding) {
        return binding != bindings[0];
      })) {
    return false;
  }
  // the scan runs all filters of a column together, so one of any two columns
  // has to be able to run completely before the other
  const auto column = bindings[0].column_index;
  const auto levels_of = [](const TableFilter& table_filter) {
    return ExpressionBarrier::LevelsOf(*ExpressionFilter::GetExpressionFilter(
                                          table_filter, "PushdownBarrierFilter")
                                          .expr);
  };
  auto lowest = filter.barrier_level;
  if (const auto same = get.table_filters.TryGetFilterByColumnIndex(column)) {
    lowest = std::min(lowest, levels_of(*same).lowest);
  }
  for (const auto& entry : get.table_filters) {
    if (entry.GetIndex() == column) {
      continue;
    }
    const auto other = levels_of(entry.Filter());
    if (other.highest > lowest && other.lowest < filter.barrier_level) {
      return false;
    }
  }
  return combiner.TryPushdownGenericExpression(get, expr) ==
         FilterPushdownResult::PUSHED_DOWN_FULLY;
}

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownGet(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_GET);
  auto& get = downCast<LogicalGet>(*op);

  for (auto& filter : filters) {
    NormalizeColumnRefAliases(filter->filter, get);
  }

  // hold back the barrier filters: they may only be pushed into the scan if
  // every other filter ends up in the scan as well, since a filter that remains
  // on top of the scan would otherwise run after them
  std::vector<std::unique_ptr<Filter>> barrier_filters;
  for (idx_t i = 0; i < filters.size(); i++) {
    if (!filters[i]->has_barrier) {
      continue;
    }
    barrier_filters.push_back(std::move(filters[i]));
    filters.erase(filters.begin() + i);
    i--;
  }
  auto restore_barrier_filters = [&] {
    filters.append_range(std::views::as_rvalue(barrier_filters));
    barrier_filters.clear();
  };
  auto push_remaining_filters = [&] {
    restore_barrier_filters();
    if (!get.function.pushdown_remaining_filter) {
      return;
    }
    idx_t kept = 0;
    auto stuck_level = std::numeric_limits<idx_t>::max();
    for (auto& filter : filters) {
      if (filter->barrier_level > stuck_level ||
          !get.function.pushdown_remaining_filter(get, filter->filter)) {
        stuck_level = std::min(stuck_level, filter->barrier_level);
        filters[kept++] = std::move(filter);
      }
    }
    filters.resize(kept);
  };

  bool has_parameters = false;
  if (get.function.pushdown_complex_filter || get.function.filter_pushdown) {
    // this scan supports some form of filter push-down
    // check if there are any parameters
    // if there are, the statement is re-bound on execution, with their values
    for (auto& filter : filters) {
      has_parameters = has_parameters || filter->filter->HasParameter();
    }
  }
  auto require_rebind = [&] {
    if (has_parameters) {
      optimizer.binder.SetAlwaysRequireRebind();
    }
  };
  const bool assigns_ordinality = get.ordinality_idx.IsValid();
  if (options.offers_scan_filters && get.function.pushdown_complex_filter &&
      !assigns_ordinality) {
    // for the remaining filters, check if we can push any of them into the scan
    // as well
    std::vector<std::unique_ptr<Expression>> expressions;
    expressions.reserve(filters.size());
    for (auto& filter : filters) {
      expressions.push_back(std::move(filter->filter));
    }
    filters.clear();

    get.function.pushdown_complex_filter(optimizer.context, get,
                                         get.bind_data.get(), expressions);

    if (!get.bind_data || !get.bind_data->ReadsParametersAtExecution()) {
      require_rebind();
    }
    if (expressions.empty()) {
      push_remaining_filters();
      return PushFinalFilters(std::move(op));
    }
    // re-generate the filters
    for (auto& expr : expressions) {
      auto f = std::make_unique<Filter>();
      f->filter = std::move(expr);
      f->ExtractBindings();
      filters.push_back(std::move(f));
    }
  } else if (options.offers_scan_filters) {
    require_rebind();
  }
  // Partial type-based filter pushdown is not implemented for table in-out
  // functions.
  const bool requires_partial_pushdown =
    !get.children.empty() && get.function.supports_pushdown_type;
  // WITH ORDINALITY numbers the rows the function emits, so pushing a filter
  // into the function would renumber the surviving rows rather than report
  // their original positions
  const bool keeps_scan_filters =
    get.table_filters.HasFilters() && !options.extends_scan_filters;
  if (keeps_scan_filters || !get.function.filter_pushdown ||
      requires_partial_pushdown || assigns_ordinality) {
    // these filters cannot be pushed into the scan: push a LogicalFilter on top
    push_remaining_filters();
    get.has_pending_filters |=
      keeps_scan_filters && !options.implied_by_join && !filters.empty();
    return FinishPushdown(std::move(op));
  }
  if (!filters.empty()) {
    get.filters_implied_by_join =
      options.implied_by_join && !get.table_filters.HasMultiColumnFilters();
  }
  if (PushFilters() == FilterResult::UNSATISFIABLE) {
    return std::make_unique<LogicalEmptyResult>(std::move(op));
  }

  auto& column_ids = get.GetColumnIds();
  const bool has_scan_filters =
    get.table_filters.HasFilters() || get.table_filters.HasMultiColumnFilters();
  //! We generate the table filters that will be executed during the table scan
  std::vector<FilterPushdownResult> pushdown_results;
  combiner.GenerateTableScanFilters(get.table_filters, column_ids,
                                    pushdown_results);

  GenerateFilters();

  for (idx_t i = pushdown_results.size(); i < filters.size(); ++i) {
    // any generated filters have not been pushed down yet
    pushdown_results.push_back(FilterPushdownResult::NO_PUSHDOWN);
  }
  // for any filters we did not manage to push into specialized table filters -
  // try to push them as a generic expression
  for (idx_t i = 0; i < filters.size(); ++i) {
    // get the previous pushdown result
    auto pushdown_result = pushdown_results[i];
    if (pushdown_result != FilterPushdownResult::NO_PUSHDOWN) {
      // this has already been (partially) pushed down - skip
      continue;
    }
    auto& expr = *filters[i]->filter;
    if (expr.IsVolatile() || sdb::connector::ContainsIndexOnlyPredicate(expr)) {
      continue;
    }
    // Keep expressions owned by InClauseRewriter in the logical plan so they
    // can become hash joins. Also skip throwing IN expressions: scan pushdown
    // loses short-circuit evaluation semantics.
    if (expr.GetExpressionType() == ExpressionType::COMPARE_IN &&
        (expr.CanThrow() || InClauseRewriter::HasRewritableInClause(expr))) {
      continue;
    }
    if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_OR &&
        downCast<BoundConjunctionExpression>(expr).GetChildren().size() == 2 &&
        combiner.TryPushdownOrClause(get.table_filters, column_ids, expr) !=
          FilterPushdownResult::NO_PUSHDOWN) {
      continue;
    }
    // Allow pushing down filters that can throw only if there is no other
    // filter that may guard them
    if (!expr.CanThrow() || (filters.size() == 1 && !has_scan_filters)) {
      pushdown_result = combiner.TryPushdownGenericExpression(get, expr);
      if (pushdown_result == FilterPushdownResult::PUSHED_DOWN_FULLY) {
        filters.erase(filters.begin() + i);
        pushdown_results.erase(pushdown_results.begin() + i);
        i--;
        continue;
      }
    }
    if (pushdown_result == FilterPushdownResult::NO_PUSHDOWN) {
      combiner.TryPushdownOrClause(get.table_filters, column_ids, expr);
    }
  }

  PushdownBarrierFilters(get, barrier_filters);
  if (has_scan_filters) {
    get.table_filters.RemoveRepeatedConjuncts();
  }
  push_remaining_filters();

  //! Now we try to pushdown the remaining filters to perform zonemap checking
  return FinishPushdown(std::move(op));
}

}  // namespace duckdb
