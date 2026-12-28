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

#include "iresearch/optimizer/projection_pullup.hpp"

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_join.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

void ProjectionPullup::PopParents(const LogicalOperator& op) {
  // pop back elements until the last operator in the stack is THIS operator
  while (!parents.empty() && &parents.back().get() != &op) {
    parents.pop_back();
  }
  // then pop THIS operator back, and stop
  if (!parents.empty()) {
    parents.pop_back();
  }
}

optional_ptr<LogicalOperator> ProjectionPullup::FindParent(
  LogicalOperator& target, LogicalOperator& current) {
  if (&current == &target) {
    return nullptr;
  }
  for (auto& child : current.children) {
    if (child.get() == &target) {
      return &current;
    }
    if (child) {
      auto result = FindParent(target, *child);
      if (result) {
        return result;
      }
    }
  }
  return nullptr;
}

void ProjectionPullup::OptimizeBelow(
  std::unique_ptr<LogicalOperator>& projection,
  optional_ptr<const std::vector<ColumnBinding>> child_bindings) {
  ProjectionPullup next(optimizer, projection);
  next.path.push_back(projection);
  next.known_output_of = projection->children[0].get();
  next.known_output = child_bindings;
  next.Optimize(projection->children[0]);
}

static bool IsChildOf(const LogicalOperator& child,
                      const LogicalOperator& parent) {
  for (auto& candidate : parent.children) {
    if (candidate.get() == &child) {
      return true;
    }
  }
  return false;
}

void ProjectionPullup::ReplaceAbove(ColumnBindingReplacer& replacer,
                                    LogicalOperator& replaced) {
  AncestorBindingReplacer ancestors(replacer);
  std::reference_wrapper<LogicalOperator> below(replaced);
  for (idx_t path_idx = path.size(); path_idx > 0; path_idx--) {
    auto& above = *path[path_idx - 1].get();
    if (above.type == LogicalOperatorType::LOGICAL_SECURE_VIEW ||
        !IsChildOf(below, above)) {
      replacer.VisitOperator(*root);
      return;
    }
    if (!ancestors.Replace(above)) {
      break;
    }
    below = above;
  }
  ancestors.Verify(*root, replaced);
}

void ProjectionPullup::InsertProjectionBelowOp(
  std::unique_ptr<LogicalOperator>& op, std::unique_ptr<LogicalOperator>& child,
  bool reads_by_position) {
  if (child->type != LogicalOperatorType::LOGICAL_PROJECTION) {
#ifdef D_ASSERT_IS_ENABLED
    if (DUCKDB_DEBUG_VERIFY_ENABLED()) {
      const auto resolved_types = child->types;
      child->ResolveOperatorTypes();
      D_ASSERT(resolved_types == child->types);
    }
#endif
    auto proj_index = optimizer.binder.GenerateTableIndex();
    std::vector<ColumnBinding> child_bindings;
    if (known_output && known_output_of == op.get() &&
        op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
        child.get() == op->children[1].get()) {
      child_bindings = *known_output;
      D_ASSERT(child_bindings == child->GetColumnBindings());
    } else {
      child_bindings = child->GetColumnBindings();
    }
    std::vector<std::unique_ptr<Expression>> expressions;
    expressions.reserve(child_bindings.size());
    for (idx_t col_idx = 0; col_idx < child_bindings.size(); col_idx++) {
      expressions.push_back(std::make_unique<BoundColumnRefExpression>(
        child->types[col_idx], child_bindings[col_idx]));
    }
    auto new_projection =
      std::make_unique<LogicalProjection>(proj_index, std::move(expressions));
    if (child->has_estimated_cardinality) {
      new_projection->SetEstimatedCardinality(child->estimated_cardinality);
    }
    new_projection->children.push_back(std::move(child));
    child = std::move(new_projection);

    if (!reads_by_position) {
      ColumnBindingReplacer replacer;
      replacer.replacement_bindings.reserve(child_bindings.size());
      for (idx_t col_idx = 0; col_idx < child_bindings.size(); col_idx++) {
        replacer.replacement_bindings.emplace_back(
          child_bindings[col_idx],
          ColumnBinding(proj_index, ProjectionIndex(col_idx)));
      }
      replacer.stop_operator = child.get();
      D_ASSERT(&path.back().get() == &op);
      ReplaceAbove(replacer, *child);
    }
    OptimizeBelow(child, child_bindings);
    return;
  }
  OptimizeBelow(child, nullptr);
}

void ProjectionPullup::ClearProjectionMapsAbove() {
  for (idx_t path_idx = path.size() - 1; path_idx > 0; path_idx--) {
    auto& above = *path[path_idx - 1].get();
    if (above.type == LogicalOperatorType::LOGICAL_PROJECTION ||
        above.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
      return;
    }
    for (idx_t child_index = 0; child_index < above.children.size();
         child_index++) {
      if (auto projection_map = GetProjectionMap(above, child_index)) {
        projection_map->clear();
      }
    }
  }
}

static bool RemovesDuplicates(const LogicalOperator& op) {
  return op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
         downCast<LogicalAggregate>(op).removes_duplicates;
}

void ProjectionPullup::PullUpColrefProjection(
  std::unique_ptr<LogicalOperator>& op, LogicalProjection& proj,
  std::vector<ColumnBinding>& proj_bindings) {
  if (RemovesDuplicates(*proj.children[0])) {
    ProjectionPullup next(optimizer, root, path);
    next.Optimize(proj.children[0]);
    return;
  }
  ColumnBindingReplacer replacer;
  for (idx_t i = 0; i < proj.expressions.size(); i++) {
    auto& colref = downCast<BoundColumnRefExpression>(*proj.expressions[i]);
    replacer.replacement_bindings.emplace_back(proj_bindings[i],
                                               colref.Binding());
  }

  replacer.stop_operator = proj.children[0];
  replacer.VisitOperator(*root);

  ClearProjectionMapsAbove();

  // Re-run optimization after removing this projection.
  // Binding rewrites can make parent projections redundant, and without
  // another pass they would not be eliminated.
  auto child = std::move(op->children[0]);
  op = std::move(child);
  Optimize(op);

  return;
}
void ProjectionPullup::PullUpNonColrefProjection(
  std::unique_ptr<LogicalOperator>& op, LogicalProjection& proj,
  std::vector<ColumnBinding>& proj_bindings, idx_t pull_up_to_here) {
  // Not all expressions are colrefs. We can pull up instead of removing
  for (idx_t i = 0; i < parents.size(); i++) {
    LogicalOperator& parent_op = parents[i].get();

    // Do not pull non-colref expressions through outer joins.
    // non-colref expressions on the nullable side of a LEFT/RIGHT/OUTER JOIN
    // must not be pulled above the join. If pulled up, expressions (e.g
    // COALESCE) evaluate after the join and return non-null for unmatched rows
    // instead of null.
    if (parent_op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
        parent_op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN ||
        parent_op.type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
      auto& join = downCast<LogicalJoin>(parent_op);
      if (join.type == LogicalOperatorType::LOGICAL_ASOF_JOIN ||
          join.join_type == JoinType::LEFT ||
          join.join_type == JoinType::RIGHT ||
          join.join_type == JoinType::OUTER) {
        // Recurse into child without pulling up
        ProjectionPullup next(optimizer, root, path);
        next.Optimize(proj.children[0]);
        return;
      }
    }
  }

  LogicalOperator& insert_at_node =
    parents[parents.size() - pull_up_to_here].get();

  // FIXME: this can be done faster/better
  auto parent_of_insert = FindParent(insert_at_node, *root);

  // Prepare the column binding replacer once
  ColumnBindingReplacer replacer;
  for (idx_t i = 0; i < proj.expressions.size(); i++) {
    if (proj.expressions[i]->GetExpressionType() ==
        ExpressionType::BOUND_COLUMN_REF) {
      auto& colref = downCast<BoundColumnRefExpression>(*proj.expressions[i]);
      replacer.replacement_bindings.emplace_back(proj_bindings[i],
                                                 colref.Binding());
    }
  }
  for (idx_t i = 0; i < pull_up_to_here; i++) {
    replacer.VisitOperator(parents[i].get());
  }
  replacer.replacement_bindings.clear();

  ClearProjectionMapsAbove();

  // actually pull up the projection
  insert_at_node.ResolveOperatorTypes();
  auto insert_bindings = insert_at_node.GetColumnBindings();
  const auto insert_types = insert_at_node.types;

  column_binding_set_t existing_bindings(proj_bindings.begin(),
                                         proj_bindings.end());
  auto projection_to_move = std::move(op);
  op = std::move(projection_to_move->children[0]);
  projection_to_move->has_estimated_cardinality =
    insert_at_node.has_estimated_cardinality;
  projection_to_move->estimated_cardinality =
    insert_at_node.estimated_cardinality;

  idx_t next_col = proj.expressions.size();
  for (idx_t i = 0; i < insert_bindings.size(); i++) {
    if (existing_bindings.find(insert_bindings[i]) == existing_bindings.end()) {
      proj.expressions.push_back(std::make_unique<BoundColumnRefExpression>(
        insert_types[i], insert_bindings[i]));
      replacer.replacement_bindings.emplace_back(
        insert_bindings[i],
        ColumnBinding(proj.table_index, ProjectionIndex(next_col)));
      next_col++;
    }
  }
  replacer.stop_operator = &insert_at_node;
  replacer.VisitOperator(*root);

  // Find where to rewire the plan
  if (!parent_of_insert) {
    projection_to_move->children[0] = std::move(root);
    root = std::move(projection_to_move);
  } else {
    for (auto& child_ptr : parent_of_insert->children) {
      if (child_ptr.get() == &insert_at_node) {
        projection_to_move->children[0] = std::move(child_ptr);
        child_ptr = std::move(projection_to_move);
        break;
      }
    }
  }
}

static bool HasJoinBelow(const LogicalOperator& op) {
  const auto* below = &op;
  while (below->children.size() == 1) {
    below = below->children[0].get();
  }
  return below->children.size() > 1;
}

static bool CanFailOn(
  const Expression& expr,
  const column_binding_map_t<std::unique_ptr<Expression>>& projection_map) {
  bool reads_projection = false;
  if (expr.CanThrow()) {
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      expr, [&](const BoundColumnRefExpression& column) {
        reads_projection |= projection_map.contains(column.Binding());
      });
  }
  return reads_projection;
}

void ProjectionPullup::CanPullThrough(
  column_binding_map_t<std::unique_ptr<Expression>>& projection_map,
  bool keeps_failing_filters, bool& can_pull_through) {
  // if expressions in the projections are colrefs, we can always pull it up
  // if it's not a colref, we can pull it up only if it does not appear in the
  // operator enumerate expressions
  for (idx_t i = parents.size(); i > 0; i--) {
    idx_t parent_idx = i - 1;
    LogicalOperator& parent_op = parents[parent_idx].get();
    can_pull_through = true;

    LogicalOperatorVisitor::EnumerateExpressions(
      parent_op, [&](std::unique_ptr<Expression>* expr) {
        if (keeps_failing_filters && CanFailOn(**expr, projection_map)) {
          can_pull_through = false;
          return;
        }
        ExpressionIterator::EnumerateExpression(
          *expr, [&](std::unique_ptr<Expression>& child_expr) {
            if (child_expr->GetExpressionClass() !=
                ExpressionClass::BOUND_COLUMN_REF) {
              return;
            }

            auto& colref = downCast<BoundColumnRefExpression>(*child_expr);
            auto entry = projection_map.find(colref.Binding());

            if (entry == projection_map.end()) {
              return;
            }

            // This parent references a projection output
            // If that output is NOT a simple column ref, we cannot pull through
            if (entry->second->GetExpressionClass() !=
                ExpressionClass::BOUND_COLUMN_REF) {
              can_pull_through = false;
            }
          });
      });

    if (!can_pull_through) {
      break;
    }
  }
}

void ProjectionPullup::Optimize(std::unique_ptr<LogicalOperator>& op) {
  VisitOperator(op);
}

void ProjectionPullup::VisitOperator(std::unique_ptr<LogicalOperator>& op) {
  if (!path.empty() && &path.back().get() == &op) {
    VisitPathOperator(op);
    return;
  }
  path.push_back(op);
  VisitPathOperator(op);
  path.pop_back();
}

void ProjectionPullup::VisitPathOperator(std::unique_ptr<LogicalOperator>& op) {
  StackDepth::Check();
  switch (op->type) {
    // These operators depend on column order.
    // If their immediate child is a projection, keep it and recurse into the
    // projection's child. If no projection is present, insert one, then recurse
    // into the newly added projection's child.
    case LogicalOperatorType::LOGICAL_INTERSECT:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_UNION: {
      for (auto& child : op->children) {
        InsertProjectionBelowOp(op, child, true);
      }
      return;
    }
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
    case LogicalOperatorType::LOGICAL_CTE_REF:
    case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
    case LogicalOperatorType::LOGICAL_PIVOT: {
      for (auto& child : op->children) {
        InsertProjectionBelowOp(op, child, false);
      }
      return;
    }
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& join = downCast<LogicalJoin>(*op);
      if (join.join_type == JoinType::MARK ||
          join.join_type == JoinType::SINGLE) {
        break;  // bail
      }

      // We can pull through this operator, add it to the stack
      parents.push_back(*op);
      if (join.join_type == JoinType::SEMI ||
          join.join_type == JoinType::ANTI) {
        // LHS: can pull through
        VisitChild(join, 0);

        // RHS: Cannot pull through. Add a projection "barrier"
        InsertProjectionBelowOp(op, join.children[1], false);
      } else {
        // All other joins: recurse normally on both sides
        VisitChild(join, 0);
        VisitChild(join, 1);
      }

      PopParents(*op);
      return;
    }
    case LogicalOperatorType::LOGICAL_FILTER: {
      // We can pull through this operator, add it to the stack
      parents.push_back(*op);

      // Recurse
      VisitChild(*op, 0);

      PopParents(*op);
      return;
    }
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      auto& proj = downCast<LogicalProjection>(*op);
      auto proj_bindings = proj.GetColumnBindings();
      // Check if all expressions are simple column refs
      // Cannot pull this projection up safely if any expression is not a column
      // ref
      bool all_column_refs = true;
      column_binding_map_t<std::unique_ptr<Expression>> projection_map;
      for (idx_t i = 0; i < proj.expressions.size(); i++) {
        projection_map[proj_bindings[i]] = proj.expressions[i]->Copy();
        if (proj.expressions[i]->GetExpressionType() !=
            ExpressionType::BOUND_COLUMN_REF) {
          all_column_refs = false;
        }
        if (proj.expressions[i]->IsVolatile() ||
            proj.expressions[i]->CanThrow()) {
          ProjectionPullup next(optimizer, root, path);
          next.Optimize(proj.children[0]);
          return;  // bail
        }
      }

      bool can_pull_through = true;

      // if expressions in the projections are colrefs, we can always pull it up
      // if it's not a colref, we can pull it up only if it does not appear in
      // the operator enumerate expressions
      idx_t pull_up_to_here = parents.size();
      CanPullThrough(projection_map, HasJoinBelow(proj), can_pull_through);

      // Partial pullup is intentionally not implemented.
      // Pulling a projection only partially up could leave it in an
      // intermediate state between operators. This would reduce the
      // opportunities for join reordering without providing any benefit.
      if (!can_pull_through) {
        // Recurse into child;
        ProjectionPullup next(optimizer, root, path);
        next.Optimize(proj.children[0]);
        return;
      }

      // after the loop we figured out how far we can pull it up
      // If we can pull up, replace bindings along parents and remove this
      // projection
      if (pull_up_to_here > 0) {
        // Do not remove projections above UNNEST. The projection above the
        // unnest extracts just the required fields. Removing it forces all
        // other operators to carry the full struct, eventually causing the
        // memory blowup.
        if (op->children[0]->type == LogicalOperatorType::LOGICAL_UNNEST) {
          parents.push_back(*op);
          Optimize(op->children[0]);
          PopParents(*op);
          return;
        }
        if (all_column_refs) {
          PullUpColrefProjection(op, proj, proj_bindings);
          return;
        }
        PullUpNonColrefProjection(op, proj, proj_bindings, pull_up_to_here);
        return;
      }

      // Recurse on child
      Optimize(op->children[0]);
      PopParents(*op);
      return;
    }
    default: {
      break;
    }
  }

  // Create new optimizer for child (start fresh without any state)
  ProjectionPullup next(optimizer, root, path);
  next.VisitOperatorChildren(*op);
}

}  // namespace duckdb
