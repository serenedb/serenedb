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

#include "server/planner/operator/projection.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/result_modifier.hpp"

namespace duckdb {

LogicalProjection::LogicalProjection(
  TableIndex table_index, std::vector<std::unique_ptr<Expression>> select_list)
  : LogicalOperator(LogicalOperatorType::LOGICAL_PROJECTION,
                    std::move(select_list)),
    table_index(table_index) {}

LogicalProjection::LogicalProjection(
  TableIndex table_index, std::vector<std::unique_ptr<Expression>> select_list,
  std::unique_ptr<LogicalOperator> child)
  : LogicalProjection(table_index, std::move(select_list)) {
  children.push_back(std::move(child));
}

static std::vector<std::unique_ptr<Expression>> IdentityExpressions(
  LogicalOperator& child) {
  auto bindings = child.GetColumnBindings();
  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.reserve(bindings.size());
  for (idx_t i = 0; i < bindings.size(); i++) {
    expressions.push_back(
      std::make_unique<BoundColumnRefExpression>(child.types[i], bindings[i]));
  }
  return expressions;
}

std::unique_ptr<LogicalProjection> LogicalProjection::CreateIdentity(
  TableIndex table_index, std::unique_ptr<LogicalOperator> child) {
  child->ResolveOperatorTypes();
  return std::make_unique<LogicalProjection>(
    table_index, IdentityExpressions(*child), std::move(child));
}

std::unique_ptr<LogicalProjection> LogicalProjection::CreateResolvedIdentity(
  TableIndex table_index, std::unique_ptr<LogicalOperator> child) {
  auto projection = std::make_unique<LogicalProjection>(
    table_index, IdentityExpressions(*child));
  projection->types = child->types;
  projection->children.push_back(std::move(child));
  return projection;
}

bool LogicalProjection::RebindToInput(Expression& expression) const {
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    auto& column = downCast<BoundColumnRefExpression>(expression);
    const auto binding = column.Binding();
    if (column.Depth() != 0 || binding.table_index != table_index ||
        binding.column_index.GetIndex() >= expressions.size()) {
      return false;
    }
    const auto& source = *expressions[binding.column_index.GetIndex()];
    if (source.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
        source.GetReturnType() != column.GetReturnType()) {
      return false;
    }
    const auto& input = downCast<BoundColumnRefExpression>(source);
    if (input.Depth() != 0) {
      return false;
    }
    column.BindingMutable() = input.Binding();
    return true;
  }
  bool is_rebound = true;
  ExpressionIterator::EnumerateChildren(expression, [&](Expression& child) {
    is_rebound = is_rebound && RebindToInput(child);
  });
  return is_rebound;
}

std::vector<ColumnBinding> LogicalProjection::GetColumnBindings() {
  return GenerateColumnBindings(table_index, expressions.size());
}

void LogicalProjection::ResolveTypes() {
  for (auto& expr : expressions) {
    types.push_back(expr->GetReturnType());
  }
}

std::vector<TableIndex> LogicalProjection::GetTableIndex() const {
  return std::vector<TableIndex>{table_index};
}

std::string LogicalProjection::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat(LogicalOperator::GetName(), " #", table_index.index);
  }
#endif
  return LogicalOperator::GetName();
}

const Expression& LogicalProjection::GetExpression(
  ColumnBinding binding) const {
  if (binding.table_index != table_index) {
    throw InternalException(
      "LogicalProjection::GetExpression - table index mismatch");
  }
  return *expressions[binding.column_index];
}

const Expression& LogicalProjection::GetExpression(
  ProjectionIndex proj_index) const {
  return GetExpression(ColumnBinding(table_index, proj_index));
}

optional_ptr<LogicalProjection> LogicalProjection::Writable(
  optional_ptr<LogicalOperator> op) {
  if (!op || op->type != LogicalOperatorType::LOGICAL_PROJECTION) {
    return nullptr;
  }
  auto& projection = downCast<LogicalProjection>(*op);
  if (projection.ReachesCastPushdown()) {
    return nullptr;
  }
  return projection;
}

bool LogicalProjection::TryLiftAboveSort(
  std::vector<BoundOrderByNode>& orders) const {
  const auto is_column = [](const Expression& expression) {
    return expression.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF;
  };
  const auto key_input =
    [&](const BoundOrderByNode& order) -> const Expression* {
    if (!is_column(*order.expression)) {
      return nullptr;
    }
    const auto binding =
      downCast<BoundColumnRefExpression>(*order.expression).Binding();
    if (binding.table_index != table_index ||
        !is_column(GetExpression(binding))) {
      return nullptr;
    }
    return &GetExpression(binding);
  };
  if (absl::c_any_of(
        orders,
        [&](const BoundOrderByNode& order) { return !key_input(order); }) ||
      absl::c_any_of(expressions,
                     [](const std::unique_ptr<Expression>& expr) {
                       return expr->IsVolatile();
                     }) ||
      absl::c_all_of(expressions, [&](const std::unique_ptr<Expression>& expr) {
        return is_column(*expr);
      })) {
    return false;
  }
  for (auto& order : orders) {
    order.expression = key_input(order)->Copy();
  }
  return true;
}

bool LogicalProjection::IsComputed(const Expression& expression) {
  const auto expression_class = expression.GetExpressionClass();
  return expression_class != ExpressionClass::BOUND_COLUMN_REF &&
         expression_class != ExpressionClass::BOUND_CONSTANT;
}

bool LogicalProjection::TryInline(optional_ptr<LogicalOperator> op,
                                  std::span<std::unique_ptr<Expression>> inputs,
                                  TableIndex table) {
  return TryInline(op, inputs, [&](const BoundColumnRefExpression& ref) {
    const auto& binding = ref.Binding();
    const auto column = binding.column_index.GetIndex();
    return binding.table_index == table && column < inputs.size()
             ? optional_idx(column)
             : optional_idx();
  });
}

bool LogicalProjection::TryInlineChild(LogicalOperator& op) {
  if (op.type != LogicalOperatorType::LOGICAL_PROJECTION ||
      op.children[0]->type != LogicalOperatorType::LOGICAL_PROJECTION) {
    return false;
  }
  auto& child = downCast<LogicalProjection>(*op.children[0]);
  if (!TryInline(op, child.expressions, child.table_index)) {
    return false;
  }
  op.children[0] = std::move(child.children[0]);
  return true;
}

bool LogicalProjection::TryInlineChild(
  LogicalOperator& op,
  const irs::containers::FlatHashSet<TableIndex>& children) {
  return op.children.size() == 1 &&
         op.children[0]->type == LogicalOperatorType::LOGICAL_PROJECTION &&
         children.contains(
           downCast<LogicalProjection>(*op.children[0]).table_index) &&
         TryInlineChild(op);
}

/**
 * A GET reachable through a single-child chain of projections. A join or any
 * other multi-child operator breaks the chain.
 *
 * LOGICAL_FILTER also breaks the chain. In SELECT CAST/TRY_CAST(x) WHERE g(x)
 * we can't push down cast if g(x) isn't pushed. If g(x) filters some rows
 * on which cast would fail, the query passed by default but fails if cast is
 * pushed and runs before g(x).
 *
 * See tests/sqllogic/any/duck/copy/csv/test_insert_into_types.test (cast not
 * pushed past a join)
 */
bool LogicalProjection::ReachesCastPushdown() const {
  for (const LogicalOperator* op = children[0].get();;
       op = op->children[0].get()) {
    if (op->type == LogicalOperatorType::LOGICAL_GET) {
      return downCast<LogicalGet>(*op).function.TakesPushedCasts();
    }
    if (op->type != LogicalOperatorType::LOGICAL_PROJECTION) {
      return false;
    }
  }
}

}  // namespace duckdb
