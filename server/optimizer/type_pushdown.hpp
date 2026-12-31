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
#include <vector>

#include "iresearch/types/projection_index.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class ClientContext;

struct GetFilter {
  ExpressionFilter& filter;
  ProjectionIndex column;
  std::unique_ptr<Expression> expr;
};

struct GetAnalysis {
  LogicalGet& get;
  /**
   * for CAST(col), mapping of "col scan index" -> "expression".
   * "expression" is nullptr iff column is used with a different expression
   * or without expression in the query plan.
   */
  irs::containers::FlatHashMap<ProjectionIndex, const Expression*> col_to_expr;
  irs::containers::FlatHashSet<ProjectionIndex> worth_pushing;
  std::vector<GetFilter> filters;

  idx_t StorageIndex(ProjectionIndex idx) const {
    return get.GetColumnIds()[idx].GetPrimaryIndex();
  }
};

using Analyses = irs::containers::FlatHashMap<TableIndex, GetAnalysis>;

/*
 * SELECT CAST(col AS T) FROM '*.csv' yields a PROJECTION CAST(col) -> GET (csv)
 * plan. PROJECTION's "col" table_index is 1, GET's table_index is 0.
 * So we want to track original table_index for GET in case column is found
 * in filter we failed to push down (i.e. WHERE CAST(col AS T) > 0) as well as
 * projection's table_index.
 *
 * So we keep a mapping of
 *
 * "projection table index" to "projection operator".
 *
 * to resolve this.
 * For simplicity, current implementation is limited to one level i.e.
 * PROJECTION -> GET (i.e. read from VIEW) is pushed down but VIEW->VIEW->GET
 * or VIEW->CTE->GET is not.
 *
 * Storing a pointer is fine because the plan outlives the optimizer pass.
 */
using Projections =
  irs::containers::FlatHashMap<TableIndex, LogicalProjection*>;

/**
 * Collect CAST(col) expressions. If "col" is used without CAST in "plan",
 * record in "analyses.conflicts"
 */
struct CastCollect final : LogicalOperatorVisitor {
  static constexpr bool CASTS = true;

  Analyses& analyses;
  const Projections& projections;
  // Casts that are direct outputs of a clean projection over a GET. Only these
  // can be pushed; a nested cast may push down a different value.
  // See test/sql/copy/csv/auto/test_large_integer_detection.test
  irs::containers::FlatHashSet<const Expression*> top_level_casts;

  CastCollect(Analyses& analyses, const Projections& projections)
    : analyses(analyses), projections(projections) {}
  void VisitOperator(LogicalOperator& op) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr, std::unique_ptr<Expression>* ptr) override;
  std::unique_ptr<Expression> VisitReplace(
    BoundFunctionExpression& expr, std::unique_ptr<Expression>* ptr) override;
};

/*
 * For "col" in columns collected by CastCollect or ScalarFnCollect, replace
 * CAST(col) or fn(col) to "col" if "col" doesn't have conflicting usage. Update
 * return types for bound columns and logical projections referencing this
 * column.
 */
struct PushdownReplace final : LogicalOperatorVisitor {
  Analyses& analyses;
  const Projections& projections;
  const bool casts;

  PushdownReplace(Analyses& analyses, const Projections& projections,
                  bool casts)
    : analyses(analyses), projections(projections), casts(casts) {}
  void VisitOperator(LogicalOperator& op) final;
  std::unique_ptr<Expression> VisitReplace(
    BoundColumnRefExpression& expr, std::unique_ptr<Expression>* ptr) final;
  std::unique_ptr<Expression> VisitReplace(
    BoundFunctionExpression& expr, std::unique_ptr<Expression>* ptr) final;
};

void FindGetsAndProjections(
  LogicalOperator& op, Analyses& analyses, Projections& projections, bool casts,
  optional_ptr<const LogicalOperator> parent = nullptr);

struct GetBinding {
  GetAnalysis& analysis;
  // Column index within LogicalGet
  ProjectionIndex column_index;
  // If column binding was part of a projection, this is non-nullptr
  LogicalProjection* projection;
  // If column binding was part of projection, column index within
  // LogicalProjection wrapping a LogicalGet
  ProjectionIndex projection_column_index;
};

/*
 * Given a column binding, resolve it to a GET and a GET's column scan index.
 * Returns nullopt for virtual columns and columns which are neither part of
 * GET nor part of PROJECTION wrapping a GET.
 */
std::optional<GetBinding> Resolve(ColumnBinding binding, Analyses& analyses,
                                  const Projections& projections);

void KeepColumn(ColumnBinding column, Analyses& analyses,
                const Projections& projections);
void KeepColumns(LogicalOperator& op, Analyses& analyses,
                 const Projections& projections);
void CollectGetFilters(LogicalOperatorVisitor& collect, GetAnalysis& analysis,
                       ClientContext& context, bool casts);
void ReplaceGetFilters(LogicalOperatorVisitor& replace, GetAnalysis& analysis);
std::string PushedColumnName(const Expression& expr, const Identifier& column);

template<typename Collect>
std::unique_ptr<LogicalOperator> PushdownOptimize(
  ClientContext& context, std::unique_ptr<LogicalOperator> op) {
  Analyses analyses;
  Projections projections;
  FindGetsAndProjections(*op, analyses, projections, Collect::CASTS);
  if (analyses.empty()) {
    return op;
  }
  Collect collect(analyses, projections);
  collect.VisitOperator(*op);
  KeepColumns(*op, analyses, projections);
  for (auto& [_, analysis] : analyses) {
    if (!analysis.get.function.projection_pushdown_keeps_filters) {
      CollectGetFilters(collect, analysis, context, Collect::CASTS);
    }
  }

  bool any_pushed = false;
  for (auto& [_, analysis] : analyses) {
    auto& get = analysis.get;
    irs::containers::FlatHashMap<idx_t, idx_t> listed;
    bool pushed = false;
    for (auto& [column_index, expr] : analysis.col_to_expr) {
      if (!expr) {  // Conflict for column
        continue;
      }
      if (listed.empty()) {
        for (auto& column : get.GetColumnIds()) {
          listed[column.GetPrimaryIndex()]++;
        }
      }
      const auto storage_index = analysis.StorageIndex(column_index);
      TableFunctionProjectionExpressionInput input{get, *expr, column_index};
      if (analysis.worth_pushing.contains(column_index) &&
          listed[storage_index] == 1 &&
          get.function.projection_expression_pushdown(context, input)) {
        get.has_pushed_projection = true;
        get.returned_types[storage_index] = expr->GetReturnType();
        if (!Collect::CASTS &&
            !get.function.projection_pushdown_keeps_filters) {
          get.names[storage_index] =
            Identifier(PushedColumnName(*expr, get.names[storage_index]));
        }
        pushed = true;
      } else {  // failed to push down expression, can't replace it
        expr = nullptr;
      }
    }
    if (pushed && !get.types.empty()) {
      get.ResolveOperatorTypes();
    }
    any_pushed |= pushed;
  }

  if (any_pushed) {
    PushdownReplace replace(analyses, projections, Collect::CASTS);
    for (auto& [_, analysis] : analyses) {
      ReplaceGetFilters(replace, analysis);
    }
    replace.VisitOperator(*op);
  }
  return op;
}

class TypePushdown {
 public:
  explicit TypePushdown(ClientContext& context) : context(context) {}
  inline std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op) {
    return PushdownOptimize<CastCollect>(context, std::move(op));
  }

 private:
  ClientContext& context;
};

bool CanPushdownColumn(const GetAnalysis& analysis, ProjectionIndex idx);

}  // namespace duckdb
