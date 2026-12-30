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

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/optimizer/filter_pushdown/combiner.hpp"
#include "server/optimizer/rule.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"

namespace duckdb {

class LogicalComparisonJoin;
class LogicalGet;
class Optimizer;

class FilterPushdown {
 public:
  enum class ProjectionMode : uint8_t {
    ALLOW_COMPUTED_EXPRESSIONS,
    REWRITE_COMPUTED_EXPRESSIONS,
    PRESERVE_COMPUTED_EXPRESSIONS,
  };

  struct Options {
    bool convert_mark_joins = true;
    bool implied_by_join = false;
    bool extends_scan_filters = false;
    bool offers_scan_filters = true;
    ProjectionMode projection_mode = ProjectionMode::ALLOW_COMPUTED_EXPRESSIONS;
  };

  explicit FilterPushdown(Optimizer& optimizer);
  FilterPushdown(Optimizer& optimizer, Options options);

  static bool ExtendScanFilters(Optimizer& optimizer,
                                std::unique_ptr<LogicalOperator>& op);

  //! Perform filter pushdown
  std::unique_ptr<LogicalOperator> Rewrite(std::unique_ptr<LogicalOperator> op);
  //! Return a reference to the client context (from the optimizer)
  ClientContext& GetContext();

  void CheckMarkToSemi(
    LogicalOperator& op,
    irs::containers::FlatHashSet<TableIndex>& referenced_bindings);

  //! Whether a filter carrying a barrier may be pushed through this operator -
  //! i.e. whether the operator is guaranteed not to remove any rows. A barred
  //! expression must never be evaluated on rows that an operator below it
  //! filters out.
  static bool BarrierCanPassThrough(LogicalOperatorType type);

  struct Filter {
    irs::containers::FlatHashSet<TableIndex> bindings;
    std::unique_ptr<Expression> filter;
    //! Whether the filter contains a barrier - see ExpressionBarrier
    bool has_barrier = false;
    //! The filter's level - see ExpressionBarrier
    idx_t barrier_level = 0;

    Filter() {}
    explicit Filter(std::unique_ptr<Expression> filter)
      : filter(std::move(filter)) {}

    void ExtractBindings();
    //! Recompute has_barrier after the filter expression has been created or
    //! rewritten
    void ExtractBarrier();
  };

 private:
  Optimizer& optimizer;
  FilterCombiner combiner;
  Options options;

  std::vector<std::unique_ptr<Filter>> filters;
  //! Push down a LogicalAggregate op
  std::unique_ptr<LogicalOperator> PushdownAggregate(
    std::unique_ptr<LogicalOperator> op);
  //! Push down a LogicalFilter op
  std::unique_ptr<LogicalOperator> PushdownFilter(
    std::unique_ptr<LogicalOperator> op);
  //! Push down a LogicalCrossProduct op
  std::unique_ptr<LogicalOperator> PushdownCrossProduct(
    std::unique_ptr<LogicalOperator> op);
  //! Push down a join operator
  std::unique_ptr<LogicalOperator> PushdownJoin(
    std::unique_ptr<LogicalOperator> op);
  //! Push down a LogicalProjection op
  std::unique_ptr<LogicalOperator> PushdownProjection(
    std::unique_ptr<LogicalOperator> op);
  //! Split a projection so filters can reuse computed outputs without forcing
  //! all expressions to be evaluated early
  std::unique_ptr<LogicalOperator> SplitProjection(
    std::unique_ptr<LogicalOperator> op,
    std::vector<std::unique_ptr<Expression>> split_expressions);
  std::unique_ptr<LogicalOperator> PushdownExpansion(
    std::unique_ptr<LogicalOperator> op, TableIndex generated);
  //! Push down a LogicalSetOperation op
  std::unique_ptr<LogicalOperator> PushdownSetOperation(
    std::unique_ptr<LogicalOperator> op);
  //! Push down a LogicalGet op
  std::unique_ptr<LogicalOperator> PushdownGet(
    std::unique_ptr<LogicalOperator> op);
  //! Push the barrier filters into a LogicalGet, if all the other filters were
  //! pushed into the scan as well
  void PushdownBarrierFilters(
    LogicalGet& get, std::vector<std::unique_ptr<Filter>>& barrier_filters);
  bool PushdownBarrierFilter(LogicalGet& get, const Filter& filter);
  //! Push down a LogicalLimit op
  std::unique_ptr<LogicalOperator> PushdownLimit(
    std::unique_ptr<LogicalOperator> op);
  //! Push down a LogicalWindow op
  std::unique_ptr<LogicalOperator> PushdownWindow(
    std::unique_ptr<LogicalOperator> op);
  std::unique_ptr<LogicalOperator> PushdownRecursiveCTE(
    std::unique_ptr<LogicalOperator> op);
  void SimplifyNullSafeSemiJoinConditions(LogicalComparisonJoin& join);
  //! Push down a LogicalSecureView op
  std::unique_ptr<LogicalOperator> PushdownSecureView(
    std::unique_ptr<LogicalOperator> op);
  template<typename F>
  std::vector<std::unique_ptr<Expression>> ExtractFilters(F&& predicate) {
    std::vector<std::unique_ptr<Expression>> result;
    std::erase_if(filters, [&](const std::unique_ptr<Filter>& filter) {
      if (!predicate(std::as_const(*filter))) {
        return false;
      }
      result.push_back(std::move(filter->filter));
      return true;
    });
    return result;
  }
  // Pushdown an inner join
  std::unique_ptr<LogicalOperator> PushdownInnerJoin(
    std::unique_ptr<LogicalOperator> op,
    irs::containers::FlatHashSet<TableIndex>& left_bindings,
    irs::containers::FlatHashSet<TableIndex>& right_bindings);
  // Pushdown a left join
  std::unique_ptr<LogicalOperator> PushdownLeftJoin(
    std::unique_ptr<LogicalOperator> op,
    irs::containers::FlatHashSet<TableIndex>& left_bindings,
    irs::containers::FlatHashSet<TableIndex>& right_bindings);

  // Pushdown an outer join
  std::unique_ptr<LogicalOperator> PushdownOuterJoin(
    std::unique_ptr<LogicalOperator> op,
    irs::containers::FlatHashSet<TableIndex>& left_bindings,
    irs::containers::FlatHashSet<TableIndex>& right_bindings);
  std::unique_ptr<LogicalOperator> PushdownSemiAntiJoin(
    std::unique_ptr<LogicalOperator> op);
  std::unique_ptr<LogicalOperator> PushdownFlippedJoin(
    std::unique_ptr<LogicalOperator> op,
    irs::containers::FlatHashSet<TableIndex>& left_bindings,
    irs::containers::FlatHashSet<TableIndex>& right_bindings);
  // Pushdown a mark join
  std::unique_ptr<LogicalOperator> PushdownMarkJoin(
    std::unique_ptr<LogicalOperator> op,
    irs::containers::FlatHashSet<TableIndex>& left_bindings,
    irs::containers::FlatHashSet<TableIndex>& right_bindings);
  // Pushdown a single join
  std::unique_ptr<LogicalOperator> PushdownSingleJoin(
    std::unique_ptr<LogicalOperator> op,
    irs::containers::FlatHashSet<TableIndex>& left_bindings,
    irs::containers::FlatHashSet<TableIndex>& right_bindings);

  // AddLogicalFilter used to add an extra LogicalFilter at this level,
  // because in some cases, some expressions can not be pushed down.
  std::unique_ptr<LogicalOperator> AddLogicalFilter(
    std::unique_ptr<LogicalOperator> op,
    std::vector<std::unique_ptr<Expression>> expressions);
  //! Push any remaining filters into a LogicalFilter at this level
  std::unique_ptr<LogicalOperator> PushFinalFilters(
    std::unique_ptr<LogicalOperator> op);
  // Finish pushing down at this operator, creating a LogicalFilter to store any
  // of the stored filters and recursively pushing down into its children (if
  // any)
  std::unique_ptr<LogicalOperator> FinishPushdown(
    std::unique_ptr<LogicalOperator> op);
  void RewriteChild(LogicalOperator& op, idx_t child_idx);
  //! Adds a filter to the set of filters. Returns FilterResult::UNSATISFIABLE
  //! if the subtree should be stripped, or FilterResult::SUCCESS otherwise

  FilterResult AddFilter(std::unique_ptr<Expression> expr);
  FilterResult RewriteAndAddFilter(std::unique_ptr<Expression> expr,
                                   bool require_infallible);
  //! Extract filter bindings to compare them with expressions in an operator
  //! and determine if the filter can be pushed down
  void ExtractFilterBindings(const Expression& expr,
                             std::vector<ColumnBinding>& bindings);
  //! Generate filters from the current set of filters stored in the
  //! FilterCombiner
  void GenerateFilters();
  //! if there are filters in this FilterPushdown node, push them into the
  //! combiner. Returns FilterResult::UNSATISFIABLE if the subtree should be
  //! stripped, or FilterResult::SUCCESS otherwise
  FilterResult PushFilters();
  static bool AgreesOnEqualValues(const Expression& expr);

  template<typename OP, typename F>
  static bool ReferencesExpression(OP& op, const Expression& filter,
                                   F&& predicate) {
    return ExpressionIterator::AnyExpression<BoundColumnRefExpression>(
      filter, [&](const BoundColumnRefExpression& colref) {
        D_ASSERT(colref.Depth() == 0);
        return predicate(op.GetExpression(colref.Binding()));
      });
  }
  template<typename OP>
  static bool ReferencesVolatileExpression(OP& op, const Expression& filter) {
    return ReferencesExpression(
      op, filter, [](const Expression& expr) { return expr.IsVolatile(); });
  }
  template<typename OP>
  static bool ReferencesComputedExpression(OP& op, const Expression& filter) {
    return ReferencesExpression(op, filter, [](const Expression& expr) {
      return expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF;
    });
  }
};

}  // namespace duckdb
