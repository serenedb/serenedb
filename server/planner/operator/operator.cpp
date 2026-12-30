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

#include "server/planner/operator/operator.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/containers/bitset.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/execution/explain/tree_renderer/tree_renderer.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/column_binding_map.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/expression_get.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/order.hpp"

namespace duckdb {

LogicalOperator::LogicalOperator(LogicalOperatorType type)
  : type(type), has_estimated_cardinality(false), estimated_cardinality(0) {}

LogicalOperator::LogicalOperator(
  LogicalOperatorType type,
  std::vector<std::unique_ptr<Expression>> expressions)
  : type(type),
    has_estimated_cardinality(false),
    expressions(std::move(expressions)),
    estimated_cardinality(0) {}

LogicalOperator::~LogicalOperator() = default;

std::vector<ColumnBinding> LogicalOperator::GetColumnBindings() {
  return {ColumnBinding(TableIndex(), ProjectionIndex(0))};
}

optional_ptr<LogicalOperator> LogicalOperator::GetBindingChild() {
  return nullptr;
}

void LogicalOperator::DeriveColumnBindings(
  std::vector<ColumnBinding>& bindings) {}

std::vector<ColumnBinding> LogicalOperator::GetDerivedColumnBindings() {
  std::vector<std::reference_wrapper<LogicalOperator>> chain;
  std::reference_wrapper<LogicalOperator> source = *this;
  for (auto child = GetBindingChild(); child;
       child = source.get().GetBindingChild()) {
    chain.push_back(source);
    source = *child;
  }
  D_ASSERT(!chain.empty());
  auto bindings = source.get().GetColumnBindings();
  for (const auto op : std::views::reverse(chain)) {
    op.get().DeriveColumnBindings(bindings);
  }
  return bindings;
}

TableIndex LogicalOperator::GetRootIndex() {
  auto bindings = GetColumnBindings();
  if (bindings.empty()) {
    throw InternalException("Empty bindings in GetRootIndex");
  }
  auto root_index = bindings[0].table_index;
  for (idx_t i = 1; i < bindings.size(); i++) {
    if (bindings[i].table_index != root_index) {
      throw InternalException("GetRootIndex - multiple column bindings found");
    }
  }
  return root_index;
}
void LogicalOperator::SetParamsEstimatedCardinality(
  InsertionOrderPreservingMap<std::string>& result) const {
  if (has_estimated_cardinality) {
    result[RenderTreeNode::ESTIMATED_CARDINALITY] =
      absl::StrCat(estimated_cardinality);
  }
}

void LogicalOperator::SetParamsEstimatedCardinality(
  InsertionOrderPreservingMap<ExplainValue>& result) const {
  if (has_estimated_cardinality) {
    result[RenderTreeNode::ESTIMATED_CARDINALITY] =
      absl::StrCat(estimated_cardinality);
  }
}

InsertionOrderPreservingMap<ExplainValue> LogicalOperator::ParamsToValue()
  const {
  InsertionOrderPreservingMap<ExplainValue> result;
  for (auto& entry : ParamsToString()) {
    result[entry.first] = std::move(entry.second);
  }
  return result;
}

void LogicalOperator::SetEstimatedCardinality(idx_t _estimated_cardinality) {
  estimated_cardinality = _estimated_cardinality;
  has_estimated_cardinality = true;
}

void LogicalOperator::CopyEstimateFrom(const LogicalOperator& other) {
  if (other.has_estimated_cardinality) {
    SetEstimatedCardinality(other.estimated_cardinality);
  }
}

void LogicalOperator::PutOnTopOf(std::unique_ptr<LogicalOperator> child) {
  CopyEstimateFrom(*child);
  children.push_back(std::move(child));
}

// LCOV_EXCL_START
std::string LogicalOperator::ColumnBindingsToString(
  const std::vector<ColumnBinding>& bindings) {
  return absl::StrCat("{", absl::StrJoin(bindings, ", ", ToStringFormatter()),
                      "}");
}

// LCOV_EXCL_STOP

std::string LogicalOperator::GetName() const {
  return std::string(LogicalOperatorToString(type));
}

InsertionOrderPreservingMap<std::string> LogicalOperator::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["Expressions"] =
    absl::StrJoin(expressions, "\n", ExpressionNameFormatter());
  SetParamsEstimatedCardinality(result);
  return result;
}

bool LogicalOperator::HasOwnSideEffects() const {
  switch (type) {
    case LogicalOperatorType::LOGICAL_INSERT:
    case LogicalOperatorType::LOGICAL_UPDATE:
    case LogicalOperatorType::LOGICAL_DELETE:
    case LogicalOperatorType::LOGICAL_MERGE_INTO:
    case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
      return true;
    default:
      return false;
  }
}

bool LogicalOperator::HasSideEffects() const {
  StackDepth::Check();
  if (HasOwnSideEffects()) {
    return true;
  }
  for (auto& child : children) {
    if (child && child->HasSideEffects()) {
      return true;
    }
  }
  return false;
}

bool LogicalOperator::IsDML() const {
  switch (type) {
    case LogicalOperatorType::LOGICAL_INSERT:
    case LogicalOperatorType::LOGICAL_UPDATE:
    case LogicalOperatorType::LOGICAL_DELETE:
    case LogicalOperatorType::LOGICAL_MERGE_INTO:
      return true;
    default:
      return false;
  }
}

bool LogicalOperator::HasOwnVolatileExpressions() const {
  return LogicalOperatorVisitor::AnyExpression(
    *this,
    [](const Expression& expression) { return expression.IsVolatile(); });
}

bool LogicalOperator::HasVolatileExpressions() const {
  StackDepth::Check();
  if (HasOwnVolatileExpressions()) {
    return true;
  }
  for (auto& child : children) {
    if (child && child->HasVolatileExpressions()) {
      return true;
    }
  }
  return false;
}

bool LogicalOperator::ReturnsOneRow(
  const std::vector<TableIndex>& one_row_ctes) const {
  StackDepth::Check();
  switch (type) {
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
      return true;
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      return downCast<LogicalAggregate>(*this).groups.empty();
    case LogicalOperatorType::LOGICAL_PROJECTION:
      return children[0]->ReturnsOneRow(one_row_ctes);
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
      return downCast<LogicalExpressionGet>(*this).expressions.size() == 1 &&
             children[0]->ReturnsOneRow(one_row_ctes);
    case LogicalOperatorType::LOGICAL_LIMIT: {
      auto& limit = downCast<LogicalLimit>(*this);
      const auto is_constant = [](const BoundLimitNode& node, idx_t value) {
        return node.Type() == LimitNodeType::CONSTANT_VALUE &&
               node.GetConstantValue() == value;
      };
      return is_constant(limit.limit_val, 1) &&
             (limit.offset_val.Type() == LimitNodeType::UNSET ||
              is_constant(limit.offset_val, 0)) &&
             children[0]->ReturnsOneRow(one_row_ctes);
    }
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      return children[0]->ReturnsOneRow(one_row_ctes) &&
             children[1]->ReturnsOneRow(one_row_ctes);
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
      auto ctes = one_row_ctes;
      if (children[0]->ReturnsOneRow(ctes)) {
        ctes.push_back(downCast<LogicalMaterializedCTE>(*this).table_index);
      }
      return children[1]->ReturnsOneRow(ctes);
    }
    case LogicalOperatorType::LOGICAL_CTE_REF:
      return absl::c_linear_search(one_row_ctes,
                                   downCast<LogicalCTERef>(*this).cte_index);
    default:
      return false;
  }
}

void LogicalOperator::ResolveOperatorTypes() {
  StackDepth::Check();
  // first resolve child types
  for (auto& child : children) {
    child->ResolveOperatorTypes();
  }
  // now resolve the types for this operator
  ResolveOwnTypes();
}

void LogicalOperator::ResolveOwnTypes() {
  types.clear();
  ResolveTypes();
  D_ASSERT(types.size() == GetColumnBindings().size());
}

std::vector<ColumnBinding> LogicalOperator::GenerateColumnBindings(
  TableIndex table_idx, idx_t column_count) {
  std::vector<ColumnBinding> result;
  result.reserve(column_count);
  for (idx_t i = 0; i < column_count; i++) {
    result.emplace_back(table_idx, ProjectionIndex(i));
  }
  return result;
}

std::vector<LogicalType> LogicalOperator::MapTypes(
  const std::vector<LogicalType>& types,
  const std::vector<ProjectionIndex>& projection_map) {
  if (projection_map.empty()) {
    return types;
  } else {
    std::vector<LogicalType> result_types;
    result_types.reserve(projection_map.size());
    for (auto index : projection_map) {
      result_types.push_back(types[index]);
    }
    return result_types;
  }
}

void LogicalOperator::KeepBindings(std::vector<ProjectionIndex>& projection_map,
                                   LogicalOperator& child,
                                   std::span<const ColumnBinding> bindings) {
  const column_binding_set_t added(bindings.begin(), bindings.end());
  const auto child_bindings = child.GetColumnBindings();
  irs::DynamicBitset kept{child_bindings.size()};
  for (const auto index : projection_map) {
    kept.set(index.GetIndex());
  }
  size_t found = 0;
  for (idx_t i = 0; i < child_bindings.size(); i++) {
    if (added.contains(child_bindings[i])) {
      ++found;
      if (!kept.test(i)) {
        projection_map.emplace_back(i);
      }
    }
  }
  SDB_ENSURE(found >= added.size(), "a column to keep isn't in the child");
}

std::vector<ColumnBinding> LogicalOperator::MapBindings(
  const std::vector<ColumnBinding>& bindings,
  const std::vector<ProjectionIndex>& projection_map) {
  if (projection_map.empty()) {
    return bindings;
  } else {
    std::vector<ColumnBinding> result_bindings;
    result_bindings.reserve(projection_map.size());
    for (auto index : projection_map) {
      result_bindings.push_back(bindings[index]);
    }
    return result_bindings;
  }
}

std::string LogicalOperator::ToString(optional_ptr<ClientContext> context,
                                      const ProfilerPrintFormat& format) const {
  auto renderer = context ? TreeRenderer::CreateRenderer(*context, format)
                          : TreeRenderer::CreateRenderer(format);
  if (!renderer) {
    // formats without output (e.g. "no_output") render nothing
    return std::string();
  }
  StringTreeRenderer ss;
  auto tree = RenderTree::CreateRenderTree(*this);
  renderer->ToStream(*tree, ss);
  return ss.str();
}

void LogicalOperator::Verify(ClientContext& context) {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  // verify expressions
  for (idx_t expr_idx = 0; expr_idx < expressions.size(); expr_idx++) {
    auto str = expressions[expr_idx]->ToString();
    // verify that we can (correctly) copy this expression
    auto copy = expressions[expr_idx]->Copy();
    auto original_hash = expressions[expr_idx]->Hash();
    auto copy_hash = copy->Hash();
    // copy should be identical to original
    D_ASSERT(expressions[expr_idx]->ToString() == copy->ToString());
    D_ASSERT(original_hash == copy_hash);
    D_ASSERT(Expression::Equals(expressions[expr_idx], copy));

    for (idx_t other_idx = 0; other_idx < expr_idx; other_idx++) {
      // comparison with other expressions
      auto other_hash = expressions[other_idx]->Hash();
      bool expr_equal =
        Expression::Equals(expressions[expr_idx], expressions[other_idx]);
      if (original_hash != other_hash) {
        // if the hashes are not equal the expressions should not be equal
        // either
        D_ASSERT(!expr_equal);
      }
    }
    D_ASSERT(!str.empty());
  }
  D_ASSERT(!ToString().empty());
  for (auto& child : children) {
    child->Verify(context);
  }
#endif
}

void LogicalOperator::AddChild(std::unique_ptr<LogicalOperator> child) {
  D_ASSERT(child);
  children.push_back(std::move(child));
}

idx_t LogicalOperator::EstimateCardinality(ClientContext& context) {
  // simple estimator, just take the max of the children
  if (has_estimated_cardinality) {
    return estimated_cardinality;
  }
  idx_t max_cardinality = 0;
  for (auto& child : children) {
    max_cardinality =
      std::max(child->EstimateCardinality(context), max_cardinality);
  }
  has_estimated_cardinality = true;
  estimated_cardinality = max_cardinality;
  return estimated_cardinality;
}

std::vector<TableIndex> LogicalOperator::GetTableIndex() const {
  return std::vector<TableIndex>{};
}

std::unique_ptr<LogicalOperator> LogicalOperator::Copy() const {
  return nullptr;
}

std::unique_ptr<LogicalOperator> LogicalOperator::WithChildren(
  std::unique_ptr<LogicalOperator> copy) const {
  StackDepth::Check();
  copy->children.reserve(children.size());
  for (const auto& child : children) {
    auto child_copy = child->Copy();
    if (!child_copy) {
      return nullptr;
    }
    copy->children.push_back(std::move(child_copy));
  }
  return copy;
}

}  // namespace duckdb
