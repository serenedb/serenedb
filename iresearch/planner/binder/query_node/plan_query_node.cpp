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

#include "iresearch/parser/query_node.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/operator/logical_distinct.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> Binder::VisitQueryNode(
  std::span<std::unique_ptr<BoundResultModifier>> modifiers,
  std::unique_ptr<LogicalOperator> root) {
  D_ASSERT(root);
  for (auto& mod : modifiers) {
    switch (mod->type) {
      case ResultModifierType::DISTINCT_MODIFIER: {
        auto& bound = downCast<BoundDistinctModifier>(*mod);
        if (bound.target_distincts.empty()) {
          break;
        }
        auto distinct = std::make_unique<LogicalDistinct>(
          std::move(bound.target_distincts), bound.distinct_type);
        distinct->AddChild(std::move(root));
        root = std::move(distinct);
        break;
      }
      case ResultModifierType::ORDER_MODIFIER: {
        auto& bound = downCast<BoundOrderModifier>(*mod);
        if (root->type == LogicalOperatorType::LOGICAL_DISTINCT) {
          auto& distinct = downCast<LogicalDistinct>(*root);
          if (distinct.distinct_type == DistinctType::DISTINCT_ON) {
            auto order_by = std::make_unique<BoundOrderModifier>();
            for (auto& order_node : bound.orders) {
              order_by->orders.push_back(order_node.Copy());
            }
            distinct.order_by = std::move(order_by);
          }
        }
        auto order = std::make_unique<LogicalOrder>(std::move(bound.orders));
        order->AddChild(std::move(root));
        root = std::move(order);
        break;
      }
      case ResultModifierType::LIMIT_MODIFIER: {
        auto& bound = downCast<BoundLimitModifier>(*mod);
        auto limit = std::make_unique<LogicalLimit>(
          std::move(bound.limit_val), std::move(bound.offset_val));
        limit->AddChild(std::move(root));
        root = std::move(limit);
        break;
      }
      default:
        throw BinderException("Unimplemented modifier type!");
    }
  }
  return root;
}

}  // namespace duckdb
