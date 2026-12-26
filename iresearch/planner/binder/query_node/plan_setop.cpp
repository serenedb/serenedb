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

#include "iresearch/function/table/read_csv.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/operator/logical_set_operation.hpp"
#include "iresearch/planner/query_node/bound_set_operation_node.hpp"

namespace duckdb {

// Optionally push a PROJECTION operator
std::unique_ptr<LogicalOperator> Binder::CastLogicalOperatorToTypes(
  const std::vector<LogicalType>& source_types,
  const std::vector<LogicalType>& target_types,
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op);
  D_ASSERT(source_types.size() == target_types.size());
  auto node = op.get();
  if (source_types == target_types) {
    bool has_cast = false;
    if (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
      for (auto& expression : node->expressions) {
        if (BoundCastExpression::IsCast(*expression)) {
          has_cast = true;
          break;
        }
      }
    }
    if (!has_cast) {
      return op;
    }
  }
  if (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    D_ASSERT(node->expressions.size() == source_types.size());
    // add the casts to the selection list
    for (idx_t i = 0; i < target_types.size(); i++) {
      if (source_types[i] != target_types[i]) {
        // differing types, have to add a cast
        auto cur_alias = node->expressions[i]->GetAlias();
        node->expressions[i] = BoundCastExpression::AddCastToType(
          *this, std::move(node->expressions[i]), target_types[i]);
        node->expressions[i]->SetAlias(cur_alias);
      }
    }
    return op;
  } else {
    if (source_types == target_types) {
      return op;
    }
    // found a non-projection operator
    // push a new projection containing the casts

    // fetch the set of column bindings
    auto setop_columns = op->GetColumnBindings();
    D_ASSERT(setop_columns.size() == source_types.size());

    // now generate the expression list
    std::vector<std::unique_ptr<Expression>> select_list;
    for (idx_t i = 0; i < target_types.size(); i++) {
      std::unique_ptr<Expression> result =
        std::make_unique<BoundColumnRefExpression>(source_types[i],
                                                   setop_columns[i]);
      if (source_types[i] != target_types[i]) {
        // add a cast only if the source and target types are not equivalent
        result = BoundCastExpression::AddCastToType(*this, std::move(result),
                                                    target_types[i]);
      }
      select_list.push_back(std::move(result));
    }
    auto projection = std::make_unique<LogicalProjection>(
      GenerateTableIndex(), std::move(select_list));
    projection->children.push_back(std::move(op));
    return std::move(projection);
  }
}

std::unique_ptr<LogicalOperator> Binder::CreatePlan(
  BoundSetOperationNode& node) {
  // create actual logical ops for setops
  LogicalOperatorType logical_type = LogicalOperatorType::LOGICAL_INVALID;
  switch (node.setop_type) {
    case SetOperationType::UNION:
    case SetOperationType::UNION_BY_NAME:
      logical_type = LogicalOperatorType::LOGICAL_UNION;
      break;
    case SetOperationType::EXCEPT:
      logical_type = LogicalOperatorType::LOGICAL_EXCEPT;
      break;
    case SetOperationType::INTERSECT:
      logical_type = LogicalOperatorType::LOGICAL_INTERSECT;
      break;
    default:
      throw InternalException(
        "Unsupported logical operator type for set-operation");
  }
  // Generate the logical plan for the children of the set operation

  D_ASSERT(node.bound_children.size() >= 2);
  std::vector<std::unique_ptr<LogicalOperator>> children;
  for (auto& child : node.bound_children) {
    // construct the logical plan for the child node
    auto child_node = std::move(child.plan);
    // push casts for the target types
    child_node = CastLogicalOperatorToTypes(child.types, node.types,
                                            std::move(child_node));
    children.push_back(std::move(child_node));
  }
  auto root = std::make_unique<LogicalSetOperation>(
    node.setop_index, node.types.size(), std::move(children), logical_type,
    node.setop_all);
  return VisitQueryNode(node.modifiers, std::move(root));
}

}  // namespace duckdb
