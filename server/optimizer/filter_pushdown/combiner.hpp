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

#include <absl/functional/function_ref.h>

#include <functional>
#include <map>
#include <span>

#include "iresearch/types/column_index.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/types/value_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/set.hpp"

namespace duckdb {

class LogicalGet;
class Optimizer;

enum class ValueComparisonResult {
  PRUNE_LEFT,
  PRUNE_RIGHT,
  UNSATISFIABLE_CONDITION,
  PRUNE_NOTHING,
};
enum class FilterResult {
  UNSATISFIABLE,
  SUCCESS,
  UNSUPPORTED,
};
enum class FilterPushdownResult {
  NO_PUSHDOWN,
  PUSHED_DOWN_PARTIALLY,
  PUSHED_DOWN_FULLY,
};

//! The FilterCombiner combines several filters and generates a logically
//! equivalent set that is more efficient Amongst others: (1) it prunes obsolete
//! filter conditions: i.e. [X > 5 and X > 7] => [X > 7] (2) it generates new
//! filters for expressions in the same equivalence set: i.e. [X = Y and X =
//! 500] => [Y = 500] (3) it prunes branches that have unsatisfiable filters:
//! i.e. [X = 5 AND X > 6] => FALSE, prune branch
class FilterCombiner {
 public:
  explicit FilterCombiner(ClientContext& context) : context(context) {}
  explicit FilterCombiner(Optimizer& optimizer);

  ClientContext& context;

 public:
  struct ExpressionValueInformation {
    Value constant;
    ExpressionType comparison_type;
  };

  FilterResult AddFilter(std::unique_ptr<Expression> expr);
  //! Splits on AND and adds each conjunct
  FilterResult AddConjuncts(std::unique_ptr<Expression> expr);

  //! Returns whether or not a set of integral values is a dense range (i.e. 1,
  //! 2, 3, 4, 5) If this returns true - this sorts "in_list" as a side-effect
  static bool IsDenseRange(std::vector<Value>& in_list);

  void GenerateFilters(
    absl::FunctionRef<void(std::unique_ptr<Expression> filter)> callback);
  bool HasFilters();
  void GenerateEquivalentFilters(
    const Expression& filter,
    absl::FunctionRef<void(std::unique_ptr<Expression> filter)> callback);
  void GenerateTableScanFilters(
    TableFilterSet& table_filters, const std::vector<ColumnIndex>& column_ids,
    std::vector<FilterPushdownResult>& pushdown_results);

  FilterPushdownResult TryPushdownGenericExpression(LogicalGet& get,
                                                    Expression& expr);
  //! A filter over several columns that the scan only uses to skip rows
  static std::unique_ptr<ExpressionFilter> CreatePruningFilter(
    const LogicalGet& get, const Expression& expr,
    std::span<const ColumnBinding> columns);
  FilterPushdownResult TryPushdownOrClause(
    TableFilterSet& table_filters, const std::vector<ColumnIndex>& column_ids,
    Expression& expr);

 private:
  struct ConstantComparisonIndex {
    bool valid = false;
    std::optional<ExpressionValueInformation> equal;
    std::optional<ExpressionValueInformation> lower;
    std::optional<ExpressionValueInformation> upper;
    value_set_t not_equal;
  };
  struct StoredExpression {
    std::unique_ptr<Expression> expr;
    idx_t place = 0;
    optional_idx equivalence_set;
    std::vector<ExpressionValueInformation> written_constants;
    ConstantComparisonIndex written_index;
  };
  struct RemainingFilter {
    std::unique_ptr<Expression> expr;
    idx_t place = 0;
  };

  FilterResult AddFilter(Expression& expr);
  FilterResult AddBoundComparisonFilter(Expression& expr);
  FilterResult AddTransitiveFilters(BoundFunctionExpression& comparison,
                                    bool is_root);
  FilterResult AddRemainingTransitiveFilter(const Expression& expr,
                                            bool is_root);
  std::unique_ptr<Expression> FindTransitiveFilter(const Expression& expr);
  StoredExpression& GetNode(const Expression& expr);
  idx_t GetEquivalenceSet(StoredExpression& node);
  FilterResult AddConstantComparison(idx_t equivalence_set,
                                     ExpressionValueInformation info);
  static FilterResult AddConstantComparison(
    std::vector<ExpressionValueInformation>& info_list,
    ConstantComparisonIndex& index, ExpressionValueInformation info);
  void GenerateConstantFilters(
    const Expression& node,
    const std::vector<ExpressionValueInformation>& constants, bool derived,
    absl::FunctionRef<void(std::unique_ptr<Expression> filter)> callback);

  FilterPushdownResult TryPushdownConstantFilter(
    TableFilterSet& table_filters, const std::vector<ColumnIndex>& column_ids,
    column_t column_id, std::vector<ExpressionValueInformation>& info_list);
  FilterPushdownResult TryPushdownExpression(
    TableFilterSet& table_filters, const std::vector<ColumnIndex>& column_ids,
    Expression& expr);
  FilterPushdownResult TryPushdownPrefixFilter(
    TableFilterSet& table_filters, const std::vector<ColumnIndex>& column_ids,
    Expression& expr);
  FilterPushdownResult TryPushdownLikeFilter(
    TableFilterSet& table_filters, const std::vector<ColumnIndex>& column_ids,
    Expression& expr);
  FilterPushdownResult TryPushdownInFilter(
    TableFilterSet& table_filters, const std::vector<ColumnIndex>& column_ids,
    Expression& expr);
  FilterPushdownResult TryPushdownTemporalCastFilter(
    TableFilterSet& table_filters, const std::vector<ColumnIndex>& column_ids,
    Expression& expr);
  void TryPushdownRelaxedFilter(
    TableFilterSet& table_filters, const std::vector<ColumnIndex>& column_ids,
    std::vector<FilterPushdownResult>& pushdown_results, column_t expr_id,
    std::vector<ExpressionValueInformation>& info_list);

 private:
  //! The place of the filter that is being added among the written ones
  idx_t place = 0;
  std::vector<RemainingFilter> remaining_filters;

  irs::containers::NodeHashMap<ExpressionKey<Expression>, StoredExpression>
    stored_expressions;
  std::map<idx_t, std::vector<ExpressionValueInformation>> constant_values;
  std::map<idx_t, std::vector<std::reference_wrapper<StoredExpression>>>
    equivalence_map;
  idx_t set_index = 0;

  irs::containers::NodeHashMap<idx_t, ConstantComparisonIndex> constant_indexes;
};

}  // namespace duckdb
