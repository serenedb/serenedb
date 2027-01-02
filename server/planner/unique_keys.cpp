////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/planner/unique_keys.hpp"

#include <absl/algorithm/container.h>

#include <functional>
#include <iterator>
#include <optional>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/table_columns.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/window.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/set_operation.hpp"
#include "server/planner/operator/window.hpp"
#include "server/planner/relation/plan.hpp"

namespace duckdb {

std::vector<column_binding_set_t> GetUniqueKeys(LogicalGet& get) {
  std::vector<column_binding_set_t> result;
  const auto* table = get.GetTable();
  if (!table || !get.children.empty() || get.GetColumnIds().empty()) {
    return result;
  }
  irs::containers::FlatHashMap<idx_t, ColumnBinding> column_bindings;
  for (auto& binding : get.GetColumnBindings()) {
    auto& column_index = get.GetColumnIndex(binding);
    if (!column_index.HasPrimaryIndex() || column_index.HasChildren() ||
        column_index.IsVirtualColumn()) {
      continue;
    }
    column_bindings.emplace(column_index.GetPrimaryIndex(), binding);
  }
  const sdb::connector::NotNullColumns not_null{table->constraints};
  for (const auto& key : sdb::connector::KeysOf(*get.relation)) {
    if (key.deferrable) {
      continue;
    }
    column_binding_set_t bindings;
    const bool usable = absl::c_all_of(key.columns, [&](uint32_t column) {
      const auto entry = column_bindings.find(column);
      if (entry == column_bindings.end() ||
          (!key.primary && !not_null.Has(table->columns[column].oid))) {
        return false;
      }
      bindings.insert(entry->second);
      return true;
    });
    if (usable && !bindings.empty()) {
      result.push_back(std::move(bindings));
    }
  }
  return result;
}

namespace {

std::optional<ColumnBinding> GetColumnAtMostOne(const Expression& condition) {
  if (!BoundComparisonExpression::IsComparison(condition) ||
      condition.GetExpressionType() !=
        ExpressionType::COMPARE_LESSTHANOREQUALTO) {
    return std::nullopt;
  }
  auto& comparison = downCast<BoundFunctionExpression>(condition);
  auto& column = BoundComparisonExpression::Left(comparison);
  const auto* value = BoundConstantExpression::TryGetNotNull(
    BoundComparisonExpression::Right(comparison), LogicalTypeId::BIGINT);
  if (column.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
      !value || value->GetValue<int64_t>() != 1) {
    return std::nullopt;
  }
  return downCast<BoundColumnRefExpression>(column).Binding();
}

void CollectColumnsAtMostOne(const LogicalFilter& filter,
                             std::vector<ColumnBinding>& columns) {
  for (auto& expression : filter.expressions) {
    if (const auto column = GetColumnAtMostOne(*expression)) {
      columns.push_back(*column);
    }
  }
}

bool GroupsAreCovered(const LogicalAggregate& aggregate,
                      const std::vector<ColumnBinding>& keys) {
  if (!aggregate.HasOneGrouping() || !aggregate.GroupsByAll()) {
    return false;
  }
  for (auto group : ProjectionIndex::GetIndexes(aggregate.groups.size())) {
    if (!absl::c_linear_search(keys,
                               ColumnBinding(aggregate.group_index, group))) {
      return false;
    }
  }
  return true;
}

bool PartitionIsCovered(const LogicalWindow& window,
                        const ColumnBinding row_number,
                        const std::vector<ColumnBinding>& keys) {
  if (row_number.table_index != window.window_index) {
    return false;
  }
  auto& expression = downCast<BoundWindowExpression>(
    *window.expressions[row_number.column_index]);
  return expression.GetExpressionType() == ExpressionType::WINDOW_ROW_NUMBER &&
         expression.ArgOrders().empty() &&
         absl::c_all_of(
           expression.Partitions(),
           [&](const std::unique_ptr<Expression>& partition) {
             return partition->GetExpressionType() ==
                      ExpressionType::BOUND_COLUMN_REF &&
                    absl::c_linear_search(
                      keys,
                      downCast<BoundColumnRefExpression>(*partition).Binding());
           });
}

bool NumbersEveryRow(const LogicalWindow& window, const ColumnBinding column) {
  if (column.table_index != window.window_index) {
    return false;
  }
  auto& expression =
    downCast<BoundWindowExpression>(*window.expressions[column.column_index]);
  return expression.GetExpressionType() == ExpressionType::WINDOW_ROW_NUMBER &&
         expression.ArgOrders().empty() && expression.Partitions().empty();
}

std::vector<ColumnBinding> KeysOf(LogicalOperator& op,
                                  const std::vector<ColumnBinding>& keys) {
  std::vector<ColumnBinding> result;
  absl::c_copy_if(op.GetColumnBindings(), std::back_inserter(result),
                  [&](const ColumnBinding column) {
                    return absl::c_linear_search(keys, column);
                  });
  return result;
}

std::optional<ColumnBinding> GetComparedColumn(const Expression& operand) {
  const auto& column = BoundCastExpression::BelowCasts(
    operand, BoundCastExpression::KeepsValuesDistinct);
  if (column.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return std::nullopt;
  }
  return downCast<BoundColumnRefExpression>(column).Binding();
}

JoinType GetJoinType(const LogicalOperator& op) {
  return op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT
           ? JoinType::INNER
           : downCast<LogicalComparisonJoin>(op).join_type;
}

template<typename F>
void AddEqualColumns(const LogicalOperator& op, idx_t side, F&& is_fixed,
                     std::vector<ColumnBinding>& keys) {
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return;
  }
  for (auto& condition : downCast<LogicalComparisonJoin>(op).conditions) {
    if (!condition.IsEquality()) {
      continue;
    }
    auto& operand = side == 0 ? condition.GetLHS() : condition.GetRHS();
    auto& other = side == 0 ? condition.GetRHS() : condition.GetLHS();
    if (const auto column = GetComparedColumn(operand);
        column && is_fixed(other)) {
      keys.push_back(*column);
    }
  }
}

bool AreUnique(LogicalOperator& op, std::vector<ColumnBinding> keys,
               bool trace_sources, idx_t& joins_left);

bool JoinedRowsAreUnique(LogicalOperator& op,
                         const std::vector<ColumnBinding>& keys,
                         idx_t& joins_left) {
  StackDepth::Check();
  if (joins_left == 0) {
    return false;
  }
  joins_left--;
  const auto is_unique = [&](const idx_t side) {
    auto& child = *op.children[side];
    return AreUnique(child, KeysOf(child, keys), true, joins_left);
  };
  const auto has_one_partner = [&](const idx_t side) {
    auto& other = *op.children[1 - side];
    auto fixed = KeysOf(other, keys);
    AddEqualColumns(
      op, 1 - side, [](const Expression&) { return true; }, fixed);
    return AreUnique(other, std::move(fixed), true, joins_left);
  };
  const auto type = GetJoinType(op);
  switch (type) {
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::MARK:
    case JoinType::SINGLE:
      return is_unique(0);
    case JoinType::INNER:
    case JoinType::LEFT:
      return has_one_partner(0) &&
             (is_unique(0) ||
              (type == JoinType::INNER && has_one_partner(1) && is_unique(1)));
    default:
      return false;
  }
}

bool JoinDetermines(LogicalOperator& op, const std::vector<ColumnBinding>& keys,
                    const ColumnBinding column) {
  const auto is_output = [&](idx_t side) {
    return absl::c_linear_search(op.children[side]->GetColumnBindings(),
                                 column);
  };
  const auto is_determined = [&](idx_t side) {
    return [&op, side, keys_of_side = KeysOf(*op.children[side], keys)](
             const Expression& operand) {
      return KeysDetermine(*op.children[side], keys_of_side, operand);
    };
  };
  const auto join_type = GetJoinType(op);
  if (is_output(0)) {
    if (join_type == JoinType::RIGHT || join_type == JoinType::OUTER) {
      return false;
    }
    auto fixed = KeysOf(*op.children[0], keys);
    if (join_type == JoinType::INNER) {
      AddEqualColumns(op, 0, is_determined(1), fixed);
    }
    return KeysDetermine(*op.children[0], fixed, column);
  }
  if (!is_output(1)) {
    return false;
  }
  if (join_type == JoinType::INNER) {
    auto fixed = KeysOf(*op.children[1], keys);
    AddEqualColumns(op, 1, is_determined(0), fixed);
    return KeysDetermine(*op.children[1], fixed, column);
  }
  if (join_type != JoinType::LEFT && join_type != JoinType::SINGLE) {
    return false;
  }
  std::vector<ColumnBinding> fixed;
  AddEqualColumns(op, 1, is_determined(0), fixed);
  return fixed.size() ==
           downCast<LogicalComparisonJoin>(op).conditions.size() &&
         KeysDetermine(*op.children[1], fixed, column);
}

bool ReturnsSeries(const LogicalGet& get) {
  const auto& name = get.function.GetName().GetIdentifierName();
  return !get.GetTable() && get.children.empty() &&
         get.projected_input.empty() &&
         (name == "range" || name == "generate_series");
}

bool AreUnique(LogicalOperator& op, std::vector<ColumnBinding> keys,
               const bool trace_sources, idx_t& joins_left) {
  std::vector<ColumnBinding> at_most_one;
  std::reference_wrapper<LogicalOperator> current = op;
  while (true) {
    auto& node = current.get();
    switch (node.type) {
      case LogicalOperatorType::LOGICAL_PROJECTION: {
        auto& projection = downCast<LogicalProjection>(node);
        const auto computed = std::erase_if(keys, [&](ColumnBinding& key) {
          return !projection.RebindToInput(key);
        });
        if (computed > 0 && !trace_sources) {
          return false;
        }
        std::erase_if(at_most_one, [&](ColumnBinding& column) {
          return !projection.RebindToInput(column);
        });
        break;
      }
      case LogicalOperatorType::LOGICAL_FILTER:
        CollectColumnsAtMostOne(downCast<LogicalFilter>(node), at_most_one);
        break;
      case LogicalOperatorType::LOGICAL_ORDER_BY:
      case LogicalOperatorType::LOGICAL_SECURE_VIEW:
        break;
      case LogicalOperatorType::LOGICAL_WINDOW: {
        auto& window = downCast<LogicalWindow>(node);
        if (absl::c_any_of(keys,
                           [&](const ColumnBinding column) {
                             return NumbersEveryRow(window, column);
                           }) ||
            absl::c_any_of(at_most_one, [&](const ColumnBinding column) {
              return PartitionIsCovered(window, column, keys);
            })) {
          return true;
        }
        if (!trace_sources) {
          return false;
        }
        break;
      }
      case LogicalOperatorType::LOGICAL_LIMIT:
        if (!trace_sources) {
          return false;
        }
        break;
      case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
        if (!trace_sources) {
          return false;
        }
        current = *node.children[1];
        continue;
      case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
        return GroupsAreCovered(downCast<LogicalAggregate>(node), keys);
      case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
        return trace_sources && JoinedRowsAreUnique(node, keys, joins_left);
      case LogicalOperatorType::LOGICAL_GET:
        if (trace_sources && ReturnsSeries(downCast<LogicalGet>(node))) {
          return absl::c_any_of(keys, [&](const ColumnBinding column) {
            return column.table_index == downCast<LogicalGet>(node).table_index;
          });
        }
        return absl::c_any_of(GetUniqueKeys(downCast<LogicalGet>(node)),
                              [&](const column_binding_set_t& unique) {
                                return absl::c_all_of(
                                  unique, [&](const ColumnBinding column) {
                                    return absl::c_linear_search(keys, column);
                                  });
                              });
      default:
        return false;
    }
    current = *node.children[0];
  }
}

}  // namespace

bool KeysAreUnique(LogicalOperator& op, std::vector<ColumnBinding> keys,
                   const bool trace_sources) {
  static constexpr idx_t MOST_CHECKED_JOINS = 128;
  idx_t joins_left = MOST_CHECKED_JOINS;
  return AreUnique(op, std::move(keys), trace_sources, joins_left);
}

bool KeysDetermine(LogicalOperator& op, const std::vector<ColumnBinding>& keys,
                   const Expression& expr) {
  return !expr.IsVolatile() &&
         !ExpressionIterator::AnyExpression<BoundColumnRefExpression>(
           expr, [&](const BoundColumnRefExpression& column) {
             return !KeysDetermine(op, keys, column.Binding());
           });
}

bool KeysDetermine(LogicalOperator& op, const std::vector<ColumnBinding>& keys,
                   const ColumnBinding column) {
  StackDepth::Check();
  if (absl::c_linear_search(keys, column)) {
    return true;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      auto& projection = downCast<LogicalProjection>(op);
      std::vector<ColumnBinding> inputs;
      for (auto key : keys) {
        if (projection.RebindToInput(key)) {
          inputs.push_back(key);
        }
      }
      return KeysDetermine(*op.children[0], inputs,
                           *projection.expressions[column.column_index]);
    }
    case LogicalOperatorType::LOGICAL_WINDOW:
      if (column.table_index == downCast<LogicalWindow>(op).window_index) {
        return KeysAreUnique(op, keys, true);
      }
      [[fallthrough]];
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_LIMIT:
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
      return KeysDetermine(*op.children[0], keys, column);
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      return JoinDetermines(op, keys, column);
    default:
      return KeysAreUnique(op, keys, true);
  }
}

bool MatchesAtMostOneRow(LogicalComparisonJoin& join, const idx_t side,
                         const bool trace_sources) {
  std::vector<ColumnBinding> keys;
  AddEqualColumns(join, side, [](const Expression&) { return true; }, keys);
  return KeysAreUnique(*join.children[side], std::move(keys), trace_sources);
}

bool RepeatsMatter(const LogicalOperator& op, const idx_t child,
                   const bool matter_above) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      return !downCast<LogicalAggregate>(op).IgnoresDuplicates();
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_UNNEST:
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      return matter_above;
    case LogicalOperatorType::LOGICAL_GET:
      return matter_above || downCast<LogicalGet>(op).function.stability !=
                               FunctionStability::CONSISTENT;
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
      return downCast<LogicalSetOperation>(op).setop_all;
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      const auto type = downCast<LogicalJoin>(op).join_type;
      return OutputsSide(type, child) &&
             (matter_above || type == JoinType::SINGLE);
    }
    default:
      return true;
  }
}

const LogicalOperator& SourceOfRows(const LogicalOperator& op) {
  std::reference_wrapper<const LogicalOperator> current = op;
  while (current.get().type == LogicalOperatorType::LOGICAL_PROJECTION ||
         current.get().type == LogicalOperatorType::LOGICAL_FILTER) {
    current = *current.get().children[0];
  }
  return current;
}

}  // namespace duckdb
