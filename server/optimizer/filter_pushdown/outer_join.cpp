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

#include <functional>
#include <span>

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression_nullability.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/set_operation.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

//! A representation of a coalesce expression that removes unnecessary usages of
//! `coalesce` in its arguments when such usages don't affect the final value of
//! the expression.
//! E.g. `coalesce(a, coalesce(b, c))` is equivalent to `coalesce(a, b, c)` so
//! that similarly, with some abuse of notation,
//! `FlattenedCoalesce::Of({a, coalesce(b, c)}) == FlattenedCoalesce.Of({a, b,
//! c})`
struct FlattenedCoalesce {
 public:
  std::vector<ExpressionKey<Expression>> args;

  bool operator==(const FlattenedCoalesce& other) const = default;

  template<typename H>
  friend H AbslHashValue(H state, const FlattenedCoalesce& coalesce) {
    return H::combine(std::move(state), coalesce.args);
  }

  static FlattenedCoalesce Of(
    std::span<const std::reference_wrapper<const Expression>> expressions) {
    FlattenedCoalesce result;
    for (const Expression& expr : expressions) {
      result.AddArgs(expr);
    }
    return result;
  }

 private:
  void AddArgs(const Expression& expr) {
    if (expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
      ExpressionIterator::EnumerateChildren(
        expr, [&](const Expression& arg) { AddArgs(arg); });
    } else {
      args.emplace_back(expr);
    }
  }
};

static bool ContainsCoalesce(const expression_set_t& coalesce_exprs,
                             const Expression& expr) {
  return expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE &&
         coalesce_exprs.contains(ExpressionKey(expr));
}

//! Replace all occurrences of `exprs_to_replace` in `expr` with
//! `replacement_expr`
static std::unique_ptr<Expression> ReplaceIn(
  std::unique_ptr<Expression> expr, const expression_set_t& exprs_to_replace,
  const Expression& replacement_expr) {
  ExpressionIterator::EnumerateExpression(
    expr, [&](std::unique_ptr<Expression>& sub_expr) {
      if (ContainsCoalesce(exprs_to_replace, *sub_expr)) {
        sub_expr = replacement_expr.Copy();
      }
    });

  return expr;
}

static bool PushDownFiltersOnCoalescedEqualJoinKeys(
  Optimizer& optimizer, std::vector<std::unique_ptr<Filter>>& filters,
  std::vector<JoinCondition>& join_conditions,
  absl::FunctionRef<void(std::unique_ptr<Expression> filter)> pushdown_left,
  absl::FunctionRef<void(std::unique_ptr<Expression> filter)> pushdown_right) {
  // Generate set of all possible coalesced join keys expressions to later
  // discover filters on such expressions which are candidates for pushdown
  irs::containers::FlatHashMap<FlattenedCoalesce,
                               std::reference_wrapper<const JoinCondition>>
    join_cond_by_coalesced_join_keys;

  for (auto& cond : join_conditions) {
    if (cond.IsComparison() &&
        cond.GetComparisonType() == ExpressionType::COMPARE_EQUAL) {
      auto& left = cond.GetLHS();
      auto& right = cond.GetRHS();
      join_cond_by_coalesced_join_keys.emplace(
        FlattenedCoalesce::Of({left, right}), cond);
      join_cond_by_coalesced_join_keys.emplace(
        FlattenedCoalesce::Of({right, left}), cond);
    }
  }

  if (join_cond_by_coalesced_join_keys.empty()) {
    return false;
  }

  bool has_applied_pushdown = false;
  for (idx_t i = 0; i < filters.size(); i++) {
    auto& filter = filters[i]->filter;
    if (filter->IsVolatile() || filter->CanThrow()) {
      continue;
    }

    expression_set_t coalesce_exprs_to_replace;
    const JoinCondition* join_cond_ptr = nullptr;
    const auto can_push = [&](this const auto& self, const Expression& expr,
                              const Expression* parent) -> bool {
      if (expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
        const auto it =
          join_cond_by_coalesced_join_keys.find(FlattenedCoalesce::Of({expr}));
        if (it != join_cond_by_coalesced_join_keys.end()) {
          const auto* cond = &it->second.get();
          if (join_cond_ptr && join_cond_ptr != cond) {
            return false;
          }
          const auto& type = expr.GetReturnType();
          if (parent && TypeVisitor::EqualValuesCanDiffer(type) &&
              !AgreesOnEqualArgument(optimizer.context, *parent, type)) {
            return false;
          }
          join_cond_ptr = cond;
          coalesce_exprs_to_replace.emplace(expr);
          return true;
        }
      }
      bool leaf = true;
      return ExpressionIterator::AllChild(expr,
                                          [&](const Expression& child) {
                                            leaf = false;
                                            return self(child, &expr);
                                          }) &&
             (!leaf || expr.IsScalar());
    };
    if (!can_push(*filter, nullptr) || !join_cond_ptr) {
      continue;
    }

    auto left_filter = ReplaceIn(filter->Copy(), coalesce_exprs_to_replace,
                                 join_cond_ptr->GetLHS());
    auto right_filter = ReplaceIn(filter->Copy(), coalesce_exprs_to_replace,
                                  join_cond_ptr->GetRHS());
    bool recheck = false;
    const auto safe = [&](const Expression& key, const Expression& pushed) {
      if (ExpressionBecomesNull(key, [](const auto&) { return true; })) {
        return true;
      }
      recheck = true;
      return coalesce_exprs_to_replace.size() == 1 &&
             FilterRemovesNull(optimizer, pushed, filters[i]->bindings);
    };
    if (!safe(join_cond_ptr->GetLHS(), *left_filter) ||
        !safe(join_cond_ptr->GetRHS(), *right_filter)) {
      continue;
    }
    pushdown_left(std::move(left_filter));
    pushdown_right(std::move(right_filter));
    has_applied_pushdown = true;
    if (!recheck) {
      filters.erase(filters.begin() + i);
      i--;
    }
  }

  return has_applied_pushdown;
}

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownOuterJoin(
  std::unique_ptr<LogicalOperator> op) {
  if (filters.empty() ||
      op->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return FinishPushdown(std::move(op));
  }

  auto& join = downCast<LogicalComparisonJoin>(*op);
  D_ASSERT(join.join_type == JoinType::OUTER);

  FilterPushdown left_pushdown(optimizer, options);
  FilterPushdown right_pushdown(optimizer, options);
  auto has_applied_pushdown = PushDownFiltersOnCoalescedEqualJoinKeys(
    optimizer, filters, join.conditions,
    [&](std::unique_ptr<Expression> filter) {
      left_pushdown.AddFilter(std::move(filter));
    },
    [&](std::unique_ptr<Expression> filter) {
      right_pushdown.AddFilter(std::move(filter));
    });

  if (!has_applied_pushdown) {
    return FinishPushdown(std::move(op));
  }

  left_pushdown.GenerateFilters();
  right_pushdown.GenerateFilters();
  left_pushdown.RewriteChild(*op, 0);
  right_pushdown.RewriteChild(*op, 1);
  return PushFinalFilters(std::move(op));
}

}  // namespace duckdb
