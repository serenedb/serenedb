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

#include "iresearch/planner/subquery/unseen_empty_rows.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <map>
#include <optional>
#include <string_view>
#include <vector>

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression_nullability.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/planner/operator/logical_dependent_join.hpp"
#include "iresearch/planner/subquery/has_volatile_expressions.hpp"
#include "iresearch/planner/unique_keys.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

using repeaters_t = std::vector<std::reference_wrapper<LogicalOperator>>;

struct EmptyRow {
  column_binding_set_t nulls;
  column_binding_set_t not_true;
  bool covers_all_rows = true;
  bool can_repeat = false;
  repeaters_t repeaters;

  bool IsSingle() const { return !can_repeat && repeaters.empty(); }

  EmptyRow WithoutColumns() const {
    return {.covers_all_rows = covers_all_rows,
            .can_repeat = can_repeat,
            .repeaters = repeaters};
  }

  bool IsNull(const Expression& expr) const {
    return ExpressionBecomesNull(
      expr, [&](const BoundColumnRefExpression& column) {
        return column.Depth() == 0 && nulls.contains(column.Binding());
      });
  }

  bool IsNotTrue(const Expression& expr) const {
    const auto is_not_true = [&](const Expression& child) {
      return IsNotTrue(child);
    };
    switch (expr.GetExpressionType()) {
      case ExpressionType::BOUND_COLUMN_REF: {
        auto& column = downCast<BoundColumnRefExpression>(expr);
        return IsNull(expr) ||
               (column.Depth() == 0 && not_true.contains(column.Binding()));
      }
      case ExpressionType::CONJUNCTION_AND:
        return ExpressionIterator::AnyChild(expr, is_not_true);
      case ExpressionType::CONJUNCTION_OR:
        return !ExpressionIterator::AnyChild(expr, std::not_fn(is_not_true));
      case ExpressionType::OPERATOR_IS_NOT_NULL:
        return ExpressionIterator::AnyChild(
          expr, [&](const Expression& child) { return IsNull(child); });
      default:
        return IsNull(expr);
    }
  }

  bool HasNulls(const std::vector<ColumnBinding>& columns) const {
    return absl::c_all_of(columns, [&](const ColumnBinding& column) {
      return nulls.contains(column);
    });
  }
};

enum class Effect : uint8_t {
  NONE,
  PASSES,
  SHOWS,
};

bool ReturnsAtMostOneRow(const LogicalOperator& op) {
  auto& source = SourceOfRows(op);
  if (source.type == LogicalOperatorType::LOGICAL_LIMIT) {
    auto& limit = downCast<LogicalLimit>(source).limit_val;
    return limit.Type() == LimitNodeType::CONSTANT_VALUE &&
           limit.GetConstantValue() <= 1;
  }
  return PlanReturnsExactlyOneRow(source);
}

bool ReadsAny(const Expression& expr, const repeaters_t& inputs) {
  return ExpressionIterator::AnyExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& column) {
      return column.Depth() == 0 &&
             absl::c_any_of(inputs, [&](LogicalOperator& input) {
               return absl::c_linear_search(input.GetColumnBindings(),
                                            column.Binding());
             });
    });
}

class EqualColumns {
 public:
  void Add(const Expression& expr) {
    if (expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
      return;
    }
    auto& comparison = downCast<BoundFunctionExpression>(expr);
    Add(BoundComparisonExpression::Left(comparison),
        BoundComparisonExpression::Right(comparison));
  }

  void Add(const Expression& left, const Expression& right) {
    AddColumn(left, right);
    AddColumn(right, left);
  }

  void FixRepeaters(repeaters_t& repeaters) const {
    const auto is_fixed = [&](LogicalOperator& input) {
      const auto columns = input.GetColumnBindings();
      std::vector<ColumnBinding> fixed;
      for (auto& [column, value] : values) {
        if (absl::c_linear_search(columns, column) &&
            !ReadsAny(value.get(), repeaters)) {
          fixed.push_back(column);
        }
      }
      return !fixed.empty() && KeysAreUnique(input, std::move(fixed));
    };
    for (auto found = absl::c_find_if(repeaters, is_fixed);
         found != repeaters.end();
         found = absl::c_find_if(repeaters, is_fixed)) {
      repeaters.erase(found);
    }
  }

 private:
  void AddColumn(const Expression& column, const Expression& value) {
    if (column.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
        downCast<BoundColumnRefExpression>(column).Depth() == 0) {
      values.emplace_back(downCast<BoundColumnRefExpression>(column).Binding(),
                          value);
    }
  }

  std::vector<
    std::pair<ColumnBinding, std::reference_wrapper<const Expression>>>
    values;
};

bool IsRepeatable(LogicalOperator& op) {
  bool result = true;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expr) {
      result = result && !(*expr)->IsVolatile() && !(*expr)->HasSubquery();
    });
  return result;
}

bool RejectsRow(const LogicalJoin& join, const EmptyRow& row) {
  if (join.type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
    return row.IsNotTrue(*downCast<LogicalAnyJoin>(join).condition);
  }
  if (join.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    auto& condition = downCast<LogicalDependentJoin>(join).condition;
    if (condition && row.IsNotTrue(*condition)) {
      return true;
    }
  }
  return absl::c_any_of(
    downCast<LogicalComparisonJoin>(join).conditions,
    [&](const JoinCondition& condition) {
      if (!condition.IsComparison()) {
        return row.IsNotTrue(condition.GetJoinExpression());
      }
      return !ComparisonAcceptsNulls(condition.GetComparisonType()) &&
             (row.IsNull(condition.GetLHS()) || row.IsNull(condition.GetRHS()));
    });
}

void AddRepeater(LogicalOperator& other, EmptyRow& row) {
  if (!ReturnsAtMostOneRow(other)) {
    row.repeaters.emplace_back(other);
  }
}

void AddRepeater(const LogicalJoin& join, LogicalOperator& other,
                 const bool keeps_unmatched_row, EmptyRow& row) {
  if (ReturnsAtMostOneRow(other)) {
    return;
  }
  EqualColumns equal_columns;
  if (join.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    for (auto& condition : downCast<LogicalComparisonJoin>(join).conditions) {
      if (condition.IsComparison() &&
          condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL) {
        equal_columns.Add(condition.GetLHS(), condition.GetRHS());
      }
    }
  }
  if (keeps_unmatched_row) {
    repeaters_t added{other};
    equal_columns.FixRepeaters(added);
    row.repeaters.insert(row.repeaters.end(), added.begin(), added.end());
    return;
  }
  row.repeaters.emplace_back(other);
  equal_columns.FixRepeaters(row.repeaters);
}

bool SkipsRow(const BoundAggregateExpression& aggregate, const EmptyRow& row) {
  static constexpr std::array<std::string_view, 24> SKIP_NULLS = {
    "any_value",     "arg_max",
    "arg_min",       "avg",
    "bit_and",       "bit_or",
    "bit_xor",       "bool_and",
    "bool_or",       "count",
    "max",           "median",
    "min",           "mode",
    "quantile_cont", "quantile_disc",
    "stddev",        "stddev_pop",
    "stddev_samp",   "string_agg",
    "sum",           "sum_no_overflow",
    "var_pop",       "var_samp"};
  if (aggregate.GetFilter() && row.IsNotTrue(*aggregate.GetFilter())) {
    return true;
  }
  const auto& arguments = aggregate.GetChildren();
  if (row.covers_all_rows && aggregate.PropagatesNullValues()) {
    return absl::c_any_of(arguments,
                          [&](const std::unique_ptr<Expression>& expr) {
                            return row.IsNull(*expr);
                          });
  }
  return !arguments.empty() && row.IsNull(*arguments[0]) &&
         absl::c_linear_search(
           SKIP_NULLS, aggregate.Function().GetName().GetIdentifierName());
}

std::optional<ColumnBinding> FindColumnSortedLast(const LogicalLimit& limit,
                                                  const EmptyRow& row) {
  auto& input = *limit.children[0];
  if (input.type != LogicalOperatorType::LOGICAL_ORDER_BY ||
      limit.offset_val.Type() != LimitNodeType::UNSET) {
    return std::nullopt;
  }
  auto& order = downCast<LogicalOrder>(input).orders[0];
  if (order.null_order != OrderByNullType::NULLS_LAST ||
      order.expression->GetExpressionType() !=
        ExpressionType::BOUND_COLUMN_REF ||
      !row.IsNull(*order.expression)) {
    return std::nullopt;
  }
  return downCast<BoundColumnRefExpression>(*order.expression).Binding();
}

class EmptyRowTracer {
 public:
  EmptyRowTracer(ClientContext& context, LogicalDependentJoin& join,
                 absl::FunctionRef<bool(LogicalOperator&)> is_correlated)
    : context(context), join(join), is_correlated(is_correlated) {
    Collect(*join.children[1]);
  }

  aggregate_set_t FindUnseen() const;

 private:
  struct Node {
    std::reference_wrapper<LogicalOperator> op;
    optional_idx consumer;
    idx_t child = 0;
  };
  using reached_rows_t = std::map<idx_t, EmptyRow>;

  idx_t Collect(LogicalOperator& op);
  bool IsUnseen(idx_t position, EmptyRow row) const;
  void ReadCTE(const LogicalCTE& cte, const EmptyRow& row,
               reached_rows_t& reached) const;
  bool CanThrow(const Expression& expr, const EmptyRow& row) const;
  bool AnyCanThrow(LogicalOperator& op, const EmptyRow& row) const;
  bool PropagatesNullValues(LogicalProjection& projection) const;
  bool PropagatesNullValues(idx_t position) const;
  bool ConsumersCanFail(idx_t position) const;
  bool HasNullValue(const LogicalDependentJoin& op, const EmptyRow& row) const;
  Effect Publish(LogicalOperator& op, EmptyRow& row) const;
  Effect Pass(LogicalOperator& op, idx_t child, EmptyRow& row) const;
  Effect PassFilter(LogicalFilter& filter, EmptyRow& row) const;
  Effect PassProjection(LogicalProjection& projection, EmptyRow& row) const;
  Effect PassAggregate(LogicalAggregate& aggregate, EmptyRow& row) const;
  Effect PassUnnest(LogicalUnnest& unnest, EmptyRow& row) const;
  Effect PassSetOperation(LogicalOperator& op, idx_t child,
                          EmptyRow& row) const;
  Effect PassLimit(LogicalLimit& limit, EmptyRow& row) const;
  Effect PassValues(LogicalExpressionGet& values, EmptyRow& row) const;
  Effect PassJoin(LogicalJoin& op, idx_t child, EmptyRow& row) const;
  Effect PassOuterJoin(LogicalJoin& op, idx_t child, bool rejects,
                       EmptyRow& row) const;

  ClientContext& context;
  LogicalDependentJoin& join;
  absl::FunctionRef<bool(LogicalOperator&)> is_correlated;
  std::vector<Node> nodes;
  irs::containers::NodeHashMap<TableIndex, std::vector<idx_t>> cte_readers;
};

idx_t EmptyRowTracer::Collect(LogicalOperator& op) {
  StackDepth::Check();
  std::vector<idx_t> children;
  children.reserve(op.children.size());
  for (auto& child : op.children) {
    children.push_back(Collect(*child));
  }
  const auto position = nodes.size();
  for (idx_t child = 0; child < children.size(); child++) {
    nodes[children[child]].consumer = position;
    nodes[children[child]].child = child;
  }
  nodes.push_back({.op = op});
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    cte_readers[downCast<LogicalCTERef>(op).cte_index].push_back(position);
  }
  return position;
}

std::optional<EmptyRow> RowOverNoInput(const LogicalAggregate& aggregate) {
  EmptyRow row;
  for (auto group : ProjectionIndex::GetIndexes(aggregate.groups.size())) {
    row.nulls.emplace(aggregate.group_index, group);
  }
  for (idx_t i = 0; i < aggregate.expressions.size(); i++) {
    auto& expression =
      downCast<BoundAggregateExpression>(*aggregate.expressions[i]);
    if (expression.IsVolatile()) {
      return std::nullopt;
    }
    if (expression.IsNullWithoutRows()) {
      row.nulls.emplace(aggregate.aggregate_index, ProjectionIndex(i));
    }
  }
  return row;
}

aggregate_set_t EmptyRowTracer::FindUnseen() const {
  aggregate_set_t result;
  for (idx_t position = 0; position < nodes.size(); position++) {
    auto& op = nodes[position].op.get();
    if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
      continue;
    }
    auto& aggregate = downCast<LogicalAggregate>(op);
    auto row = RowOverNoInput(aggregate);
    if (row && PropagatesNullValues(position) &&
        !(join.reads_unkeyed_columns && ConsumersCanFail(position)) &&
        IsUnseen(position, std::move(*row))) {
      result.insert(&aggregate);
    }
  }
  return result;
}

void MergeRow(std::map<idx_t, EmptyRow>& reached, idx_t position,
              EmptyRow row) {
  const auto [entry, is_new] = reached.try_emplace(position, std::move(row));
  if (is_new) {
    return;
  }
  auto& merged = entry->second;
  merged.can_repeat = !merged.IsSingle() || !row.IsSingle();
  merged.repeaters.clear();
  if (merged.covers_all_rows && row.covers_all_rows) {
    merged.nulls.merge(row.nulls);
    merged.not_true.merge(row.not_true);
    return;
  }
  merged.covers_all_rows = false;
  absl::erase_if(merged.nulls, [&](const ColumnBinding& column) {
    return !row.nulls.contains(column);
  });
  absl::erase_if(merged.not_true, [&](const ColumnBinding& column) {
    return !row.not_true.contains(column);
  });
}

EmptyRow MapColumns(const EmptyRow& row, const std::vector<ColumnBinding>& from,
                    const std::vector<ColumnBinding>& to) {
  auto result = row.WithoutColumns();
  for (idx_t i = 0; i < std::min(from.size(), to.size()); i++) {
    if (row.nulls.contains(from[i])) {
      result.nulls.insert(to[i]);
    }
    if (row.not_true.contains(from[i])) {
      result.not_true.insert(to[i]);
    }
  }
  return result;
}

void EmptyRowTracer::ReadCTE(const LogicalCTE& cte, const EmptyRow& row,
                             reached_rows_t& reached) const {
  const auto readers = cte_readers.find(cte.table_index);
  if (readers == cte_readers.end()) {
    return;
  }
  const auto columns = cte.children[0]->GetColumnBindings();
  for (const auto reader : readers->second) {
    MergeRow(
      reached, reader,
      MapColumns(row, columns, nodes[reader].op.get().GetColumnBindings()));
  }
}

bool EmptyRowTracer::IsUnseen(const idx_t position, EmptyRow row) const {
  reached_rows_t reached;
  reached.emplace(position, std::move(row));
  while (!reached.empty()) {
    auto current = reached.extract(reached.begin());
    const auto& node = nodes[current.key()];
    if (!node.consumer.IsValid()) {
      if (Pass(join, 1, current.mapped()) != Effect::NONE) {
        return false;
      }
      continue;
    }
    auto& consumer = nodes[node.consumer.GetIndex()].op.get();
    if (consumer.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
        node.child == 0) {
      ReadCTE(downCast<LogicalCTE>(consumer), current.mapped(), reached);
      continue;
    }
    switch (Pass(consumer, node.child, current.mapped())) {
      case Effect::NONE:
        break;
      case Effect::PASSES:
        MergeRow(reached, node.consumer.GetIndex(),
                 std::move(current.mapped()));
        break;
      case Effect::SHOWS:
        return false;
    }
  }
  return true;
}

bool EmptyRowTracer::CanThrow(const Expression& expr,
                              const EmptyRow& row) const {
  return ExpressionCanThrow(
    context, expr,
    [&](const BoundColumnRefExpression& column) { return row.IsNull(column); });
}

bool EmptyRowTracer::AnyCanThrow(LogicalOperator& op,
                                 const EmptyRow& row) const {
  bool result = false;
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expr) {
      result = result || CanThrow(**expr, row);
    });
  return result;
}

bool AreNullWithoutRows(const LogicalAggregate& aggregate) {
  return absl::c_all_of(
    aggregate.expressions, [](const std::unique_ptr<Expression>& expr) {
      return !expr->IsVolatile() &&
             downCast<BoundAggregateExpression>(*expr).IsNullWithoutRows();
    });
}

bool EmptyRowTracer::PropagatesNullValues(LogicalProjection& projection) const {
  auto& input = *projection.children[0];
  EmptyRow row;
  const auto columns = input.GetColumnBindings();
  row.nulls.insert(columns.begin(), columns.end());
  if (input.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
    return false;
  }
  const bool reads_all = &projection != join.children[1].get() || !join.value;
  const auto outputs = projection.GetColumnBindings();
  for (idx_t i = 0; i < outputs.size(); i++) {
    if (!reads_all &&
        !ExpressionIterator::AnyExpression<BoundColumnRefExpression>(
          *join.value, [&](const BoundColumnRefExpression& column) {
            return column.Binding() == outputs[i];
          })) {
      continue;
    }
    auto& expr = *projection.expressions[i];
    if (expr.IsVolatile() || !row.IsNull(expr) || CanThrow(expr, row)) {
      return false;
    }
  }
  return true;
}

bool EmptyRowTracer::PropagatesNullValues(idx_t position) const {
  if (join.any_join || !AreNullWithoutRows(downCast<LogicalAggregate>(
                         nodes[position].op.get()))) {
    return false;
  }
  while (nodes[position].consumer.IsValid()) {
    const auto child = nodes[position].child;
    position = nodes[position].consumer.GetIndex();
    auto& op = nodes[position].op.get();
    switch (op.type) {
      case LogicalOperatorType::LOGICAL_FILTER:
        if (absl::c_any_of(op.expressions,
                           [](const std::unique_ptr<Expression>& expr) {
                             return expr->IsVolatile() || expr->CanThrow();
                           })) {
          return false;
        }
        break;
      case LogicalOperatorType::LOGICAL_PROJECTION:
        if (!PropagatesNullValues(downCast<LogicalProjection>(op))) {
          return false;
        }
        break;
      case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
        auto& aggregate = downCast<LogicalAggregate>(op);
        if (aggregate.removes_duplicates) {
          return true;
        }
        if (!AreNullWithoutRows(aggregate)) {
          return false;
        }
        break;
      }
      case LogicalOperatorType::LOGICAL_ORDER_BY: {
        const auto consumer = nodes[position].consumer;
        if (!consumer.IsValid() || nodes[consumer.GetIndex()].op.get().type !=
                                     LogicalOperatorType::LOGICAL_LIMIT) {
          return true;
        }
        break;
      }
      case LogicalOperatorType::LOGICAL_UNION:
      case LogicalOperatorType::LOGICAL_EXCEPT:
      case LogicalOperatorType::LOGICAL_INTERSECT:
      case LogicalOperatorType::LOGICAL_GET:
        return true;
      case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
        return false;
      case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
        if (child == 1 && is_correlated(*op.children[0])) {
          return false;
        }
        break;
      case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
        if (child == 1) {
          return false;
        }
        break;
      default:
        break;
    }
  }
  if (join.join_type != JoinType::SINGLE) {
    return join.join_type != JoinType::INNER;
  }
  EmptyRow no_row;
  const auto columns = join.children[1]->GetColumnBindings();
  no_row.nulls.insert(columns.begin(), columns.end());
  return HasNullValue(join, no_row);
}

bool EmptyRowTracer::HasNullValue(const LogicalDependentJoin& op,
                                  const EmptyRow& row) const {
  return op.value && row.IsNull(*op.value) && !CanThrow(*op.value, row);
}

bool EmptyRowTracer::ConsumersCanFail(idx_t position) const {
  while (nodes[position].consumer.IsValid()) {
    position = nodes[position].consumer.GetIndex();
    auto& op = nodes[position].op.get();
    if ((op.type != LogicalOperatorType::LOGICAL_PROJECTION &&
         op.type != LogicalOperatorType::LOGICAL_FILTER) ||
        AnyCanThrow(op, {})) {
      return true;
    }
  }
  return false;
}

Effect EmptyRowTracer::Publish(LogicalOperator& op, EmptyRow& row) const {
  const auto bindings = op.GetColumnBindings();
  const column_binding_set_t published(bindings.begin(), bindings.end());
  const auto is_hidden = [&](const ColumnBinding& column) {
    return !published.contains(column);
  };
  absl::erase_if(row.nulls, is_hidden);
  absl::erase_if(row.not_true, is_hidden);
  return row.nulls.empty() && row.not_true.empty() ? Effect::SHOWS
                                                   : Effect::PASSES;
}

Effect EmptyRowTracer::PassFilter(LogicalFilter& filter, EmptyRow& row) const {
  const auto rejects = [&](const std::unique_ptr<Expression>& expr) {
    return row.IsNotTrue(*expr) && !CanThrow(*expr, row);
  };
  if (absl::c_any_of(filter.expressions, rejects)) {
    return Effect::NONE;
  }
  if (AnyCanThrow(filter, row)) {
    return Effect::SHOWS;
  }
  EqualColumns equal_columns;
  for (auto& expression : filter.expressions) {
    equal_columns.Add(*expression);
  }
  equal_columns.FixRepeaters(row.repeaters);
  return Publish(filter, row);
}

Effect EmptyRowTracer::PassProjection(LogicalProjection& projection,
                                      EmptyRow& row) const {
  if (AnyCanThrow(projection, row)) {
    return Effect::SHOWS;
  }
  const auto outputs = projection.GetColumnBindings();
  auto projected = row.WithoutColumns();
  for (idx_t i = 0; i < outputs.size(); i++) {
    auto& expression = *projection.expressions[i];
    if (row.IsNull(expression)) {
      projected.nulls.insert(outputs[i]);
    } else if (row.IsNotTrue(expression)) {
      projected.not_true.insert(outputs[i]);
    }
  }
  row = std::move(projected);
  return Publish(projection, row);
}

Effect EmptyRowTracer::PassAggregate(LogicalAggregate& aggregate,
                                     EmptyRow& row) const {
  if (aggregate.grouping_sets.size() > 1 ||
      !aggregate.grouping_functions.empty() || AnyCanThrow(aggregate, row)) {
    return Effect::SHOWS;
  }
  const bool skips_row = absl::c_all_of(
    aggregate.expressions, [&](const std::unique_ptr<Expression>& expr) {
      return SkipsRow(downCast<BoundAggregateExpression>(*expr), row);
    });
  if (aggregate.groups.empty()) {
    return skips_row ? Effect::NONE : Effect::SHOWS;
  }
  auto grouped = row.WithoutColumns();
  for (auto group : ProjectionIndex::GetIndexes(aggregate.groups.size())) {
    if (row.IsNull(*aggregate.groups[group])) {
      grouped.nulls.emplace(aggregate.group_index, group);
    }
  }
  for (idx_t i = 0; skips_row && i < aggregate.expressions.size(); i++) {
    if (downCast<BoundAggregateExpression>(*aggregate.expressions[i])
          .IsNullWithoutRows()) {
      grouped.nulls.emplace(aggregate.aggregate_index, ProjectionIndex(i));
    }
  }
  row = std::move(grouped);
  return Publish(aggregate, row);
}

Effect EmptyRowTracer::PassUnnest(LogicalUnnest& unnest, EmptyRow& row) const {
  if (AnyCanThrow(unnest, row)) {
    return Effect::SHOWS;
  }
  if (absl::c_all_of(unnest.expressions,
                     [&](const std::unique_ptr<Expression>& expr) {
                       return row.IsNull(*expr);
                     })) {
    return Effect::NONE;
  }
  row.can_repeat = true;
  return Publish(unnest, row);
}

Effect EmptyRowTracer::PassSetOperation(LogicalOperator& op, const idx_t child,
                                        EmptyRow& row) const {
  row = MapColumns(row, op.children[child]->GetColumnBindings(),
                   op.GetColumnBindings());
  row.covers_all_rows = false;
  row.can_repeat = true;
  return Publish(op, row);
}

Effect EmptyRowTracer::PassLimit(LogicalLimit& limit, EmptyRow& row) const {
  if (!row.covers_all_rows) {
    const auto column = FindColumnSortedLast(limit, row);
    if (!column) {
      return Effect::SHOWS;
    }
    row.nulls = {*column};
    row.not_true.clear();
  }
  if (limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE &&
      limit.limit_val.GetConstantValue() <= 1) {
    row.can_repeat = false;
    row.repeaters.clear();
  }
  return Publish(limit, row);
}

Effect EmptyRowTracer::PassValues(LogicalExpressionGet& values,
                                  EmptyRow& row) const {
  if (AnyCanThrow(values, row)) {
    return Effect::SHOWS;
  }
  const auto columns = values.GetColumnBindings();
  auto emitted = row.WithoutColumns();
  emitted.can_repeat = emitted.can_repeat || values.expressions.size() > 1;
  for (idx_t i = 0; i < columns.size(); i++) {
    if (absl::c_all_of(values.expressions, [&](const auto& expressions) {
          return row.IsNull(*expressions[i]);
        })) {
      emitted.nulls.insert(columns[i]);
    }
  }
  row = std::move(emitted);
  return Publish(values, row);
}

Effect EmptyRowTracer::PassOuterJoin(LogicalJoin& op, const idx_t child,
                                     const bool rejects, EmptyRow& row) const {
  auto& other = *op.children[1 - child];
  const bool is_single = op.join_type == JoinType::SINGLE;
  const bool keeps_row = op.join_type == JoinType::OUTER ||
                         (op.join_type == JoinType::RIGHT) == (child == 1);
  if (!keeps_row) {
    const bool is_like_no_row =
      row.HasNulls(op.children[child]->GetColumnBindings()) ||
      (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN &&
       HasNullValue(downCast<LogicalDependentJoin>(op), row));
    if (rejects || (is_like_no_row && row.IsSingle())) {
      return Effect::NONE;
    }
    if (is_single && !row.IsSingle()) {
      return Effect::SHOWS;
    }
    AddRepeater(other, row);
    return Publish(op, row);
  }
  if (op.join_type == JoinType::OUTER) {
    row.can_repeat = true;
  } else if (rejects) {
    const auto columns = other.GetColumnBindings();
    row.nulls.insert(columns.begin(), columns.end());
  } else if (!is_single) {
    AddRepeater(op, other, keeps_row, row);
  }
  return Publish(op, row);
}

Effect EmptyRowTracer::PassJoin(LogicalJoin& op, const idx_t child,
                                EmptyRow& row) const {
  auto& other = *op.children[1 - child];
  if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN && child == 0 &&
      HasVolatileExpressionsIgnoringError(other)) {
    return Effect::SHOWS;
  }
  const bool rejects = RejectsRow(op, row);
  if (!rejects &&
      (AnyCanThrow(op, row) ||
       (op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN && child == 1))) {
    return Effect::SHOWS;
  }
  switch (op.join_type) {
    case JoinType::INNER:
      if (rejects) {
        return Effect::NONE;
      }
      AddRepeater(op, other, false, row);
      return Publish(op, row);
    case JoinType::LEFT:
    case JoinType::RIGHT:
    case JoinType::OUTER:
    case JoinType::SINGLE:
      return PassOuterJoin(op, child, rejects, row);
    case JoinType::SEMI:
      if (rejects) {
        return Effect::NONE;
      }
      return child == 0 ? Publish(op, row) : Effect::SHOWS;
    case JoinType::ANTI:
      if (child == 0) {
        return Publish(op, row);
      }
      return rejects ? Effect::NONE : Effect::SHOWS;
    case JoinType::MARK:
      if (rejects) {
        row.not_true.emplace(op.mark_index, ProjectionIndex(0));
      } else if (child == 1) {
        return Effect::SHOWS;
      }
      if (child == 1) {
        row.can_repeat = !ReturnsAtMostOneRow(other);
        row.repeaters.clear();
      }
      return Publish(op, row);
    default:
      return Effect::SHOWS;
  }
}

Effect EmptyRowTracer::Pass(LogicalOperator& op, const idx_t child,
                            EmptyRow& row) const {
  if (!IsRepeatable(op)) {
    return Effect::SHOWS;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_FILTER:
      return PassFilter(downCast<LogicalFilter>(op), row);
    case LogicalOperatorType::LOGICAL_PROJECTION:
      return PassProjection(downCast<LogicalProjection>(op), row);
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      return PassAggregate(downCast<LogicalAggregate>(op), row);
    case LogicalOperatorType::LOGICAL_UNNEST:
      return PassUnnest(downCast<LogicalUnnest>(op), row);
    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
      return PassSetOperation(op, child, row);
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      return AnyCanThrow(op, row) ? Effect::SHOWS : Publish(op, row);
    case LogicalOperatorType::LOGICAL_WINDOW:
      return row.covers_all_rows && !AnyCanThrow(op, row) ? Publish(op, row)
                                                          : Effect::SHOWS;
    case LogicalOperatorType::LOGICAL_LIMIT:
      return PassLimit(downCast<LogicalLimit>(op), row);
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
      return PassValues(downCast<LogicalExpressionGet>(op), row);
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
      return Publish(op, row);
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      AddRepeater(*op.children[1 - child], row);
      return Publish(op, row);
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
      return PassJoin(downCast<LogicalJoin>(op), child, row);
    default:
      return Effect::SHOWS;
  }
}

}  // namespace

aggregate_set_t FindAggregatesWithUnseenEmptyRow(
  ClientContext& context, LogicalDependentJoin& join,
  absl::FunctionRef<bool(LogicalOperator&)> is_correlated) {
  return EmptyRowTracer(context, join, is_correlated).FindUnseen();
}

}  // namespace duckdb
