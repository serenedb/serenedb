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

#include "server/parser/query_node/recursive_cte.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/generic/common.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression_map.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/recursive_cte.hpp"
#include "server/planner/operator/set_operation.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {
namespace {

bool HasUntypedNull(const LogicalType& type) {
  return TypeVisitor::Contains(type, LogicalTypeId::SQLNULL);
}

bool IsStringLiteral(const LogicalOperator& branch, idx_t column) {
  if (branch.type == LogicalOperatorType::LOGICAL_LIMIT) {
    return IsStringLiteral(*branch.children[0], column);
  }
  return branch.type == LogicalOperatorType::LOGICAL_PROJECTION &&
         ExpressionBinder::GetExpressionReturnType(*branch.expressions[column])
             .id() == LogicalTypeId::STRING_LITERAL;
}

LogicalType WidenColumn(ClientContext& context, const LogicalType& first,
                        const BoundStatement& second, idx_t column) {
  if (!HasUntypedNull(first) && IsStringLiteral(*second.plan, column)) {
    return first;
  }
  return LogicalType::ForceMaxLogicalType(context, first, second.types[column]);
}

}  // namespace

BoundStatement Binder::BindNode(RecursiveCTENode& statement) {
  // first recursively visit the recursive CTE operations
  // the left side is visited first and is added to the BindContext of the right
  // side
  D_ASSERT(statement.left);
  D_ASSERT(statement.right);

  auto is_using_key = !statement.key_targets.empty();

  auto ctename = statement.ctename;
  auto union_all = statement.union_all;
  auto setop_index = GenerateTableIndex();

  auto left_binder = Binder::CreateBinder(context, this);
  auto left = left_binder->BindNode(*statement.left);

  BoundStatement result;
  std::vector<std::unique_ptr<Expression>> key_targets, payload_aggregates;

  // names are picked from the LHS, unless aliases are explicitly specified
  const auto names = AliasColumnNames(ctename, NamesOf(left), statement.aliases,
                                      0, "WITH query");
  result.sources = left.sources;
  NameColumns(result, names);
  NotePositions(left.sources, statement.aliases.size());

  // Add bindings of left side to temporary CTE bindings context
  const QualifiedName recurring{"recurring", ctename};
  const auto add_ctes = [&](Binder& binder,
                            const std::vector<LogicalType>& last_types,
                            const std::vector<LogicalType>& all_types) {
    const auto add = [&](QualifiedName name,
                         const std::vector<LogicalType>& types) {
      auto binding = std::make_unique<CTEBinding>(
        std::move(name), types, names, setop_index, CTEType::CAN_BE_REFERENCED);
      binding->sources = left.sources;
      binder.bind_context.AddCTEBinding(std::move(binding));
    };
    add(ctename, last_types);
    add(recurring, all_types);
  };

  std::vector<LogicalType> internal_types = left.types;
  if (absl::c_any_of(left.types, HasUntypedNull)) {
    const auto types_binder = Binder::CreateBinder(context, this);
    add_ctes(*types_binder, left.types, left.types);
    const auto later = types_binder->BindNode(*statement.right->Copy());
    for (idx_t i = 0; i < left.types.size() && i < later.types.size(); i++) {
      if (HasUntypedNull(left.types[i])) {
        internal_types[i] = WidenColumn(context, left.types[i], later, i);
      }
    }
  }
  result.types = internal_types;

  // This allows the right side to reference the CTE recursively
  bind_context.AddBinding(std::make_unique<Binding>(
    BindingType::BASE, ctename, result.types, names, setop_index));

  // Create temporary binder to bind expressions
  auto aggregate_binder = Binder::CreateBinder(context, this);
  aggregate_binder->FinishSubqueryBind();
  std::unique_ptr<irs::pg::SqlErrorData> error;
  FunctionBinder function_binder(*aggregate_binder);
  aggregate_binder->bind_context.AddBinding(std::make_unique<Binding>(
    BindingType::BASE, ctename, result.types, names, setop_index));
  ExpressionBinder expression_binder(*aggregate_binder, context);

  // Set contains column indices that are already bound
  irs::containers::FlatHashSet<ProjectionIndex> key_references;
  irs::containers::FlatHashMap<ProjectionIndex, std::unique_ptr<Expression>>
    payload_references;
  // Temporary copy of return types that we can modify without having a conflict
  // with binding the aggregates
  std::vector<LogicalType> return_types = result.types;

  // Bind specified keys to the referenced column
  for (auto& expr : statement.key_targets) {
    if (expr->GetExpressionType() == ExpressionType::COLUMN_REF) {
      if (expr->HasAlias()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("In USING KEY, only direct calls to an "
                                "aggregate function can have an alias."),
                        CURSOR_POS(*expr));
      }

      auto bound_expr = expression_binder.Bind(expr);
      if (bound_expr->GetExpressionClass() !=
          ExpressionClass::BOUND_COLUMN_REF) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG(
            "'", expr->ToString(),
            "' can't be used in the USING KEY clause.\nIt has to be either a "
            "column name as a key or a direct call to an aggregate function."),
          CURSOR_POS(*expr));
      }
      auto& bound_ref = downCast<BoundColumnRefExpression>(*bound_expr);

      auto column_index = bound_ref.Binding().column_index;
      if (payload_references.contains(column_index)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
          ERR_MSG("Column ",
                  SQLQuotedIdentifier::ToString(result.names[column_index]),
                  " cannot be used as both key and aggregate in USING KEY "
                  "clause.\nTry using an alias for the aggregation."),
          CURSOR_POS(*expr));
      }
      if (!key_references.insert(column_index).second) {
        continue;
      }

      key_targets.push_back(std::move(bound_expr));
    } else if (expr->GetExpressionType() == ExpressionType::FUNCTION) {
      auto& func_expr = downCast<FunctionExpression>(*expr);

      if (func_expr.Filter()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG(
            "FILTER clause is not yet supported for aggregates in USING KEY"),
          CURSOR_POS(*func_expr.Filter()));
      }

      if (!func_expr.OrderBy()->orders.empty()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG(
            "ORDER BY clause is not yet supported for aggregates in USING KEY"),
          CURSOR_POS(func_expr));
      }

      if (func_expr.Distinct()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("DISTINCT is not yet supported for aggregates in USING KEY"),
          CURSOR_POS(func_expr));
      }

      const auto found =
        FindFunctions(func_expr.GetQualifiedName(), func_expr.reference, {},
                      func_expr.GetQueryLocation());
      if (!found.function ||
          found.function->header.kind != sdb::catalog::Kind::Aggregate) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG(
            "'", expr->ToString(),
            "' can't be used in the USING KEY clause.\nIt has to be either a "
            "column name as a key or a direct call to an aggregate function."),
          CURSOR_POS(*expr));
      }
      if (auto recorder = GetRecorder()) {
        recorder->Found(func_expr.node, *found.function);
      }
      auto& functions =
        found.function->As<sdb::catalog::AggregateDefinition>().functions;

      std::vector<LogicalType> aggregation_input_types;
      std::vector<std::unique_ptr<Expression>> bound_children;

      // Bind the children of the aggregate function
      for (auto& child : func_expr.GetArgumentsMutable()) {
        // the aggregates are evaluated on the rows of the CTE, where nothing
        // plans a subquery, so it is rejected before binding, and once more
        // after it for one that a macro expands to
        if (child.GetExpression().HasSubquery()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG(
              "Subqueries are not yet supported for aggregates in USING KEY"),
            CURSOR_POS(child.GetExpression()));
        }
        auto bound_child = expression_binder.Bind(child.GetExpressionMutable());
        if (bound_child->HasSubquery()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
            ERR_MSG(
              "Subqueries are not yet supported for aggregates in USING KEY"),
            CURSOR_POS(*bound_child));
        }
        aggregation_input_types.push_back(bound_child->GetReturnType());
        bound_children.push_back(std::move(bound_child));
      }

      ProjectionIndex aggregate_idx;
      // If user provided an alias, prioritize that.
      // Otherwise, we try to infer the target column from the first argument
      if (func_expr.HasAlias()) {
        const auto column = FindListed(names.bound, func_expr.GetAlias());
        if (!column) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
            ERR_MSG("Could not find column with name ",
                    SQLQuotedIdentifier::ToString(func_expr.GetAlias()),
                    " to bind aggregate to."),
            CURSOR_POS(*expr));
        }
        aggregate_idx = ProjectionIndex(column.position);
      } else {
        if (bound_children.empty() || bound_children[0]->GetExpressionType() !=
                                        ExpressionType::BOUND_COLUMN_REF) {
          // No alias and no way to infer target column through first argument
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                          ERR_MSG("In USING KEY, an aggregate must either have "
                                  "a column reference or an alias."),
                          CURSOR_POS(*expr));
        }
        aggregate_idx = downCast<BoundColumnRefExpression>(*bound_children[0])
                          .Binding()
                          .column_index;
      }

      // Find the best matching aggregate function
      auto best_function_idx = function_binder.BindFunction(
        found.function->header.name, functions, aggregation_input_types, error);
      if (!best_function_idx.IsValid()) {
        error->errmsg.insert(0, "No matching aggregate function\n");
        irs::ThrowSqlError(std::move(*error));
      }
      // Found a matching function, bind it as an aggregate
      const auto& best_function =
        functions.GetFunctionByOffset(best_function_idx.GetIndex());
      auto aggregate = function_binder.BindAggregateFunction(
        best_function, std::move(bound_children), nullptr,
        AggregateType::NON_DISTINCT);
      if (func_expr.ExportState()) {
        aggregate = ExportAggregateFunction::Bind(std::move(aggregate));
      }

      const auto [payload, is_new] =
        payload_references.try_emplace(aggregate_idx, std::move(aggregate));
      if (!is_new) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
          ERR_MSG("Column ",
                  SQLQuotedIdentifier::ToString(result.names[aggregate_idx]),
                  " referenced multiple times in USING KEY clause.\nTry using "
                  "an alias for one of the aggregates."),
          CURSOR_POS(func_expr));
      }

      if (key_references.contains(aggregate_idx)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
          ERR_MSG("Column ",
                  SQLQuotedIdentifier::ToString(result.names[aggregate_idx]),
                  " cannot be used as both key and aggregate in USING KEY "
                  "clause.\nTry using an alias for the aggregation."),
          CURSOR_POS(func_expr));
      }

      return_types[aggregate_idx] = payload->second->GetReturnType();
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG(
          "'", expr->ToString(),
          "' can't be used in the USING KEY clause.\nIt has to be either a "
          "column name as a key or a direct call to an aggregate function."),
        CURSOR_POS(*expr));
    }
  }

  if (key_targets.empty() && !payload_references.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("USING KEY clause requires at least one key column."));
  }

  // Now that we have finished binding all aggregates, we can update the
  // operator types
  result.types = std::move(return_types);

  // If we have key targets, then all the other columns must be aggregated
  if (!key_targets.empty()) {
    // Bind every column that is neither referenced as a key nor by an aggregate
    // to a LAST aggregate
    for (idx_t i = 0; i < left.types.size(); i++) {
      if (key_references.find(ProjectionIndex(i)) == key_references.end()) {
        auto payload_entry = payload_references.find(ProjectionIndex(i));
        if (payload_entry == payload_references.end()) {
          // Create a new bound column reference for the missing columns
          std::vector<std::unique_ptr<Expression>> first_children;
          auto bound = std::make_unique<BoundColumnRefExpression>(
            result.types[i], ColumnBinding(setop_index, ProjectionIndex(i)));
          first_children.push_back(std::move(bound));

          // Create a last aggregate for the newly bound column reference
          auto last_fun = GetBuiltinAggregateFunction(context, LastFun::Name,
                                                      {result.types[i]});
          auto first_aggregate = function_binder.BindAggregateFunction(
            std::move(last_fun), std::move(first_children), nullptr,
            AggregateType::NON_DISTINCT);

          payload_aggregates.push_back(std::move(first_aggregate));
        } else {
          payload_aggregates.push_back(std::move(payload_entry->second));
        }
      }
    }
  }

  auto right_binder = Binder::CreateBinder(context, this);
  add_ctes(*right_binder,
           is_using_key && !union_all ? result.types : internal_types,
           result.types);
  auto right = right_binder->BindNode(*statement.right);
  for (auto& c : left_binder->correlated_columns) {
    right_binder->AddCorrelatedColumn(c);
  }

  // move the correlated expressions from the child binders to this binder
  MoveCorrelatedExpressions(*left_binder);
  MoveCorrelatedExpressions(*right_binder);

  // now both sides have been bound we can resolve types
  if (left.types.size() != right.types.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("Set operations can only apply to expressions with "
                            "the same number of result columns"));
  }

  if (!statement.modifiers.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("FIXME: bind modifiers in recursive CTE"));
  }

  // Generate the logical plan for the left and right sides of the set operation
  left_binder->is_outside_flattened = is_outside_flattened;
  right_binder->is_outside_flattened = is_outside_flattened;

  auto recurring_binding = right_binder->GetCTEBinding(recurring);
  bool ref_recurring = recurring_binding && recurring_binding->IsReferenced();
  auto cte_binding = right_binder->GetCTEBinding(ctename);
  bool ref_cte = cte_binding && cte_binding->IsReferenced();
  const bool is_plain_union = !ref_cte && !ref_recurring && !is_using_key;
  if (is_plain_union) {
    for (idx_t i = 0; i < internal_types.size(); i++) {
      internal_types[i] = WidenColumn(context, internal_types[i], right, i);
    }
    result.types = internal_types;
  }

  auto left_node = std::move(left.plan);
  auto right_node = std::move(right.plan);

  // for both the left and right sides, cast them to the same types
  left_node = CastLogicalOperatorToTypes(left.types, internal_types,
                                         std::move(left_node));
  right_node = CastLogicalOperatorToTypes(right.types, internal_types,
                                          std::move(right_node));

  // Check if there is a reference to the recursive or recurring table, if not
  // create a set operator.
  if (!ref_cte && !ref_recurring) {
    if (is_plain_union) {
      result.plan = std::make_unique<LogicalSetOperation>(
        setop_index, internal_types.size(), std::move(left_node),
        std::move(right_node), LogicalOperatorType::LOGICAL_UNION, true);
      if (!union_all) {
        BoundDistinctModifier distinct;
        distinct.distinct_type = DistinctType::DISTINCT;
        distinct.target_distincts =
          BindDistinctColumns(setop_index, names.bound, internal_types);
        result.plan = PlanDistinct(distinct, nullptr, std::move(result.plan));
      }
      return result;
    }
    auto add_branch = [&](std::unique_ptr<LogicalOperator> node,
                          int32_t branch) {
      std::vector<std::unique_ptr<Expression>> expressions;
      expressions.reserve(internal_types.size() + 1);
      AppendColumnRefs(expressions, node->GetColumnBindings(), internal_types);
      expressions.push_back(
        std::make_unique<BoundConstantExpression>(Value::INTEGER(branch)));
      auto projection = std::make_unique<LogicalProjection>(
        GenerateTableIndex(), std::move(expressions));
      projection->AddChild(std::move(node));
      return std::unique_ptr<LogicalOperator>(std::move(projection));
    };
    left_node = add_branch(std::move(left_node), 0);
    right_node = add_branch(std::move(right_node), 1);
    auto root = std::make_unique<LogicalSetOperation>(
      setop_index, internal_types.size() + 1, std::move(left_node),
      std::move(right_node), LogicalOperatorType::LOGICAL_UNION, true);
    for (auto& payload : payload_aggregates) {
      auto order_bys = std::make_unique<BoundOrderModifier>();
      order_bys->orders.emplace_back(
        OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
        std::make_unique<BoundColumnRefExpression>(
          LogicalType::INTEGER,
          ColumnBinding(setop_index, ProjectionIndex(internal_types.size()))));
      auto& aggregate = downCast<BoundAggregateExpression>(*payload);
      aggregate.GetOrderBysMutable() = std::move(order_bys);
      if (aggregate.StateExportMode() ==
          AggregateStateExportMode::STATE_EXPORT) {
        payload = ExportAggregateFunction::Bind(
          downCast<BoundAggregateExpression>(std::move(payload)));
      }
    }

    auto group_index = GenerateTableIndex();
    auto aggregate_index = GenerateTableIndex();
    irs::containers::FlatHashMap<ProjectionIndex, ProjectionIndex>
      group_bindings;
    irs::containers::FlatHashMap<ProjectionIndex, ProjectionIndex>
      collated_group_bindings;
    for (idx_t group_idx = 0; group_idx < key_targets.size(); group_idx++) {
      auto& group = downCast<BoundColumnRefExpression>(*key_targets[group_idx]);
      const auto column_index = group.Binding().column_index;
      const auto group_type = group.GetReturnType();
      auto uncollated_group = key_targets[group_idx]->Copy();
      if (ExpressionBinder::PushCollation(context, key_targets[group_idx],
                                          group_type,
                                          CollationType::EQUALITY_COLLATIONS)) {
        std::vector<std::unique_ptr<Expression>> first_children;
        first_children.push_back(std::move(uncollated_group));
        FunctionBinder function_binder(*this);
        auto first_fun =
          GetBuiltinAggregateFunction(context, FirstFun::Name, {group_type});
        auto first = function_binder.BindAggregateFunction(
          std::move(first_fun), std::move(first_children));
        first->SetAlias("__collated_group");
        collated_group_bindings[column_index] =
          ProjectionIndex(payload_aggregates.size());
        payload_aggregates.push_back(std::move(first));
      } else {
        group_bindings[column_index] = ProjectionIndex(group_idx);
      }
    }
    auto aggregate = std::make_unique<LogicalAggregate>(
      group_index, aggregate_index, std::move(payload_aggregates));
    aggregate->groups = std::move(key_targets);
    aggregate->AddChild(std::move(root));

    std::vector<std::unique_ptr<Expression>> projections;
    projections.reserve(result.types.size());
    idx_t payload_idx = 0;
    for (idx_t column_idx = 0; column_idx < result.types.size(); column_idx++) {
      auto group_entry = group_bindings.find(ProjectionIndex(column_idx));
      auto collated_group_entry =
        collated_group_bindings.find(ProjectionIndex(column_idx));
      if (group_entry != group_bindings.end()) {
        projections.push_back(std::make_unique<BoundColumnRefExpression>(
          result.types[column_idx],
          ColumnBinding(group_index, group_entry->second)));
      } else if (collated_group_entry != collated_group_bindings.end()) {
        projections.push_back(std::make_unique<BoundColumnRefExpression>(
          result.types[column_idx],
          ColumnBinding(aggregate_index, collated_group_entry->second)));
      } else {
        result.types[column_idx] =
          aggregate->expressions[payload_idx]->GetReturnType();
        projections.push_back(std::make_unique<BoundColumnRefExpression>(
          result.types[column_idx],
          ColumnBinding(aggregate_index, ProjectionIndex(payload_idx++))));
      }
    }
    auto projection = std::make_unique<LogicalProjection>(
      GenerateTableIndex(), std::move(projections));
    projection->AddChild(std::move(aggregate));
    result.plan = std::move(projection);
  } else {
    auto root = std::make_unique<LogicalRecursiveCTE>(
      ctename, setop_index, result.types.size(), union_all,
      std::move(key_targets), std::move(left_node), std::move(right_node));
    root->ref_recurring = ref_recurring;
    root->internal_types = std::move(internal_types);
    root->payload_aggregates = std::move(payload_aggregates);
    result.plan = std::move(root);
  }
  return result;
}

}  // namespace duckdb
