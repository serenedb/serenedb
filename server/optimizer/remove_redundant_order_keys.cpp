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

#include "server/optimizer/remove_redundant_order_keys.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/window/boundaries_state.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/expression_binder/base_select.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/unique_keys.hpp"

namespace duckdb {
namespace {

bool ReadsOrderValues(const BoundWindowExpression& wexpr) {
  return wexpr.GetExpressionType() == ExpressionType::WINDOW_FILL ||
         WindowBoundariesState::HasPrecedingRange(wexpr) ||
         WindowBoundariesState::HasFollowingRange(wexpr);
}

std::vector<ColumnBinding> KeyColumns(
  std::span<const std::unique_ptr<Expression>> keys) {
  std::vector<ColumnBinding> columns;
  columns.reserve(keys.size());
  for (const auto& key : keys) {
    AddKeyColumns(*key, columns);
  }
  return columns;
}

void RemoveOrderKeys(LogicalOperator& input,
                     const std::vector<ColumnBinding>& partitions,
                     std::vector<BoundOrderByNode>& orders) {
  if (orders.size() < 2) {
    return;
  }
  FunctionalDependencies prefix;
  prefix.AddKey(*orders[0].expression);
  idx_t kept = 1;
  for (idx_t i = 1; i < orders.size(); i++) {
    if (prefix.IsDependent(*orders[i].expression)) {
      continue;
    }
    prefix.AddKey(*orders[i].expression);
    if (kept != i) {
      orders[kept] = std::move(orders[i]);
    }
    kept++;
  }
  orders.erase(orders.begin() + kept, orders.end());

  const auto are_unique = [&](const idx_t count) {
    auto keys = partitions;
    for (const auto& order : std::span(orders).first(count)) {
      AddKeyColumns(*order.expression, keys);
    }
    return KeysAreUnique(input, std::move(keys), true);
  };
  if (kept < 2 || !are_unique(kept - 1)) {
    return;
  }
  idx_t needed = 1;
  while (!are_unique(needed)) {
    needed++;
  }
  orders.erase(orders.begin() + needed, orders.end());
}

void RemovePartitionKeys(LogicalOperator& input,
                         std::vector<std::unique_ptr<Expression>>& partitions) {
  FunctionalDependencies others;
  for (const auto& partition : partitions) {
    others.AddKey(*partition);
  }
  idx_t kept = 0;
  for (idx_t i = 0; i < partitions.size(); i++) {
    others.Remove(*partitions[i]);
    if (others.IsDependent(*partitions[i])) {
      continue;
    }
    others.AddKey(*partitions[i]);
    if (kept != i) {
      partitions[kept] = std::move(partitions[i]);
    }
    kept++;
  }
  partitions.erase(partitions.begin() + kept, partitions.end());

  if (partitions.size() < 2 ||
      !KeysAreUnique(input, KeyColumns(partitions), true)) {
    return;
  }
  const auto unique_alone =
    absl::c_find_if(partitions, [&](const std::unique_ptr<Expression>& key) {
      return KeysAreUnique(input, KeyColumns({&key, 1}), true);
    });
  if (unique_alone != partitions.end()) {
    std::swap(partitions.front(), *unique_alone);
    partitions.resize(1);
    return;
  }
  for (idx_t i = partitions.size(); i-- > 0;) {
    auto key = std::move(partitions[i]);
    partitions.erase(partitions.begin() + i);
    if (!KeysAreUnique(input, KeyColumns(partitions), true)) {
      partitions.insert(partitions.begin() + i, std::move(key));
    }
  }
}

void RemoveWindowKeys(LogicalOperator& input, BoundWindowExpression& window) {
  auto& partitions = window.PartitionsMutable();
  auto& orders = window.OrderByMutable();
  RemovePartitionKeys(input, partitions);
  RemoveOrderKeys(input, KeyColumns(partitions), orders);
  if (partitions.empty() || orders.size() != 1 || ReadsOrderValues(window)) {
    return;
  }
  FunctionalDependencies partition;
  for (const auto& key : partitions) {
    partition.AddKey(*key);
  }
  if (partition.IsDependent(*orders[0].expression)) {
    orders.clear();
  }
}

}  // namespace

void RemoveRedundantOrderKeys(LogicalOperator& plan) {
  LogicalOperatorVisitor::EnumerateOperators(plan, [](LogicalOperator& op) {
    if (op.type == LogicalOperatorType::LOGICAL_ORDER_BY) {
      RemoveOrderKeys(*op.children[0], {}, downCast<LogicalOrder>(op).orders);
    } else if (op.type == LogicalOperatorType::LOGICAL_WINDOW) {
      for (auto& window : op.expressions) {
        RemoveWindowKeys(*op.children[0],
                         downCast<BoundWindowExpression>(*window));
      }
    }
  });
}

}  // namespace duckdb
