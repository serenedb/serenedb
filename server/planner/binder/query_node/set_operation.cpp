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

#include "server/parser/query_node/set_operation.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <utility>

#include "iresearch/utils/containers/indexes.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/overloads.hpp"
#include "server/parser/expression/collate.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/expression_map.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression_binder/order.hpp"
#include "server/planner/expression_binder/select_bind_state.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/query_node/select.hpp"
#include "server/planner/query_node/set_operation.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

struct SetOpAliasGatherer {
 public:
  explicit SetOpAliasGatherer(SelectBindState& bind_state_p)
    : bind_state(bind_state_p) {}

  void GatherAliases(BoundStatement& stmt,
                     const std::vector<idx_t>& reorder_idx);
  void GatherSetOpAliases(SetOperationType setop_type,
                          const std::vector<Identifier>& names,
                          std::vector<BoundStatement>& bound_children,
                          const std::vector<idx_t>& reorder_idx);

 private:
  SelectBindState& bind_state;
};

namespace {

const Value* TextConstant(const BoundStatement& child, idx_t column) {
  const auto& plan = *child.plan;
  if (plan.type != LogicalOperatorType::LOGICAL_PROJECTION ||
      plan.expressions.size() != child.types.size()) {
    return nullptr;
  }
  const auto argument = ArgumentTypeOf({}, *plan.expressions[column]);
  return argument.type->id() == LogicalTypeId::STRING_LITERAL ? argument.untyped
                                                              : nullptr;
}

class SetOpColumn {
 public:
  explicit SetOpColumn(ClientContext& context) : _context(context) {}

  void Add(const BoundStatement& child, idx_t column) {
    if (const auto* constant = TextConstant(child, column)) {
      _constants.push_back(constant);
    } else {
      Combine(child.types[column]);
    }
  }

  LogicalType Type() {
    const bool gives_type = _type.id() != LogicalTypeId::INVALID &&
                            _type.id() != LogicalTypeId::SQLNULL;
    if (!_constants.empty() &&
        (!gives_type || !absl::c_all_of(_constants, [&](const Value* constant) {
          return ReadsAs(_context, *constant, _type);
        }))) {
      Combine(LogicalType::VARCHAR);
    }
    return _type;
  }

 private:
  void Combine(const LogicalType& type) {
    _type = _type.id() == LogicalTypeId::INVALID
              ? type
              : LogicalType::ForceMaxLogicalType(_context, _type, type);
  }

  ClientContext& _context;
  LogicalType _type;
  std::vector<const Value*> _constants;
};

void NumberUnnamedColumns(std::vector<Identifier>& names) {
  idx_t count = 0;
  for (auto& name : names) {
    if (name.GetIdentifierName() == BaseExpression::ANONYMOUS_COLUMN_NAME &&
        count++ != 0) {
      name = Identifier(absl::StrCat(kRepeatedColumn, name.GetIdentifierName(),
                                     ":", count - 1));
    }
  }
}

std::vector<Identifier> NumberedNames(const BoundStatement& stmt) {
  auto names = stmt.names;
  for (idx_t i = 0; i < stmt.sources.size(); i++) {
    if (stmt.sources[i].key.StartsWith(kRepeatedColumn)) {
      names[i] = stmt.sources[i].key;
    }
  }
  return names;
}

}  // namespace

void SetOpAliasGatherer::GatherAliases(BoundStatement& stmt,
                                       const std::vector<idx_t>& reorder_idx) {
  if (stmt.extra_info.setop_type != SetOperationType::NONE) {
    GatherSetOpAliases(stmt.extra_info.setop_type, NumberedNames(stmt),
                       stmt.extra_info.bound_children, reorder_idx);
    return;
  }

  SDB_ASSERT(reorder_idx.size() == stmt.names.size());
  for (idx_t i = 0; i < stmt.names.size(); i++) {
    const bool renamed =
      i < stmt.sources.size() && !stmt.sources[i].key.empty();
    bind_state.alias_map.Add(renamed ? stmt.sources[i].key : stmt.names[i],
                             reorder_idx[i]);
  }
  // check if the expression matches one of the expressions in the original
  // expression list
  auto& select_list = stmt.extra_info.original_expressions;
  for (idx_t i = 0; i < select_list.size(); i++) {
    auto& expr = select_list[i];
    if (!expr) {
      continue;
    }
    idx_t index = reorder_idx[i];
    // now check if the node is already in the set of expressions
    auto expr_entry = bind_state.projection_map.find(*expr);
    if (expr_entry != bind_state.projection_map.end()) {
      // the node is in there
      // repeat the same as with the alias: if there is an ambiguity we insert
      // "-1"
      if (expr_entry->second != index) {
        bind_state.projection_map[*expr] = DConstants::INVALID_INDEX;
      }
    } else {
      // not in there yet, just place it in there
      bind_state.projection_map[*expr] = index;
    }
  }
}

void SetOpAliasGatherer::GatherSetOpAliases(
  SetOperationType setop_type, const std::vector<Identifier>& stmt_names,
  std::vector<BoundStatement>& bound_children,
  const std::vector<idx_t>& reorder_idx) {
  // create new reorder index
  if (setop_type == SetOperationType::UNION_BY_NAME) {
    auto& setop_names = stmt_names;
    // for UNION BY NAME - create a new re-order index
    identifier_map_t<idx_t> reorder_map;
    for (idx_t col_idx = 0; col_idx < setop_names.size(); ++col_idx) {
      reorder_map[setop_names[col_idx]] = reorder_idx[col_idx];
    }

    // use new reorder index
    for (auto& child : bound_children) {
      std::vector<idx_t> new_reorder_idx;
      auto& child_names = child.names;
      for (auto& col_name : child_names) {
        auto entry = reorder_map.find(col_name);
        if (entry == reorder_map.end()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG(
              "SetOp - Column name not found in reorder_map in UNION BY NAME"));
        }
        new_reorder_idx.push_back(entry->second);
      }
      GatherAliases(child, new_reorder_idx);
    }
  } else {
    for (auto& child : bound_children) {
      GatherAliases(child, reorder_idx);
    }
  }
}

static void GatherAliases(BoundSetOperationNode& root,
                          std::vector<BoundStatement>& child_statements,
                          SelectBindState& bind_state) {
  SetOpAliasGatherer gatherer(bind_state);
  auto reorder_idx = irs::Indexes<idx_t>(root.names.size());
  gatherer.GatherSetOpAliases(root.setop_type, root.names, child_statements,
                              reorder_idx);
}

void Binder::BuildUnionByNameInfo(BoundSetOperationNode& result) {
  D_ASSERT(result.setop_type == SetOperationType::UNION_BY_NAME);
  std::vector<identifier_map_t<ProjectionIndex>> node_name_maps;
  identifier_set_t global_name_set;

  // Build a name_map to use to check if a name exists
  // We throw a binder exception if two same name in the SELECT list
  D_ASSERT(result.names.empty());
  for (auto& child : result.bound_children) {
    auto& child_names = child.names;
    // `?column?` is the placeholder for a column the user did not name, so
    // several of them are not a duplicate-name conflict: they only need
    // distinct keys to line up positionally
    NumberUnnamedColumns(child_names);
    child_names = SpellLike(result.names, std::move(child_names));
    identifier_map_t<ProjectionIndex> node_name_map;
    for (idx_t i = 0; i < child_names.size(); ++i) {
      auto& col_name = child_names[i];
      if (node_name_map.find(col_name) != node_name_map.end()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
          ERR_MSG("UNION (ALL) BY NAME operation doesn't support duplicate "
                  "names in the SELECT list - the name \"",
                  col_name.GetIdentifierName(), "\" occurs multiple times"));
      }
      if (global_name_set.find(col_name) == global_name_set.end()) {
        // column is not yet present in the result
        result.names.emplace_back(col_name);
        global_name_set.insert(col_name);
      }
      node_name_map[col_name] = ProjectionIndex(i);
    }
    node_name_maps.push_back(std::move(node_name_map));
  }

  idx_t new_size = result.names.size();
  bool need_reorder = false;

  // construct the return type of each of the columns
  for (idx_t i = 0; i < new_size; ++i) {
    auto& col_name = result.names[i];
    SetOpColumn column(context);
    for (idx_t child_idx = 0; child_idx < result.bound_children.size();
         ++child_idx) {
      auto& child_name_map = node_name_maps[child_idx];
      // check if the column exists in this child node
      auto entry = child_name_map.find(col_name);
      if (entry == child_name_map.end()) {
        need_reorder = true;
      } else {
        auto col_idx_in_child = entry->second;
        column.Add(result.bound_children[child_idx], col_idx_in_child);
        if (i != col_idx_in_child) {
          // the column exists - but the children are out-of-order, so we need
          // to re-order anyway
          need_reorder = true;
        }
      }
    }
    result.types.push_back(column.Type());
  }

  if (!need_reorder) {
    // if all columns in the children of the set-operations are identical we
    // don't need to re-order at all skip adding expressions entirely
    return;
  }
  // If reorder is required, generate the expressions for each node
  std::vector<std::vector<std::unique_ptr<Expression>>> reorder_expressions;
  reorder_expressions.resize(result.bound_children.size());
  for (idx_t i = 0; i < new_size; ++i) {
    auto& col_name = result.names[i];
    for (idx_t child_idx = 0; child_idx < result.bound_children.size();
         ++child_idx) {
      auto& child = result.bound_children[child_idx];
      auto& child_name_map = node_name_maps[child_idx];
      // check if the column exists in this child node
      auto entry = child_name_map.find(col_name);
      std::unique_ptr<Expression> expr;
      if (entry == child_name_map.end()) {
        // the column does not exist - push a `NULL`
        expr =
          std::make_unique<BoundConstantExpression>(Value(result.types[i]));
      } else {
        // the column exists - reference it
        auto col_idx_in_child = entry->second;
        auto& child_col_type = child.types[col_idx_in_child];
        auto root_idx = child.plan->GetRootIndex();
        expr = std::make_unique<BoundColumnRefExpression>(
          child_col_type, ColumnBinding(root_idx, col_idx_in_child));
      }
      reorder_expressions[child_idx].push_back(std::move(expr));
    }
  }
  // now push projections for each node
  for (idx_t child_idx = 0; child_idx < result.bound_children.size();
       ++child_idx) {
    auto& child = result.bound_children[child_idx];
    auto& child_reorder_expressions = reorder_expressions[child_idx];
    // if we have re-order expressions push a projection
    std::vector<LogicalType> child_types;
    for (auto& expr : child_reorder_expressions) {
      child_types.push_back(expr->GetReturnType());
    }
    child.plan = std::make_unique<LogicalProjection>(
      GenerateTableIndex(), std::move(child_reorder_expressions),
      std::move(child.plan));
    child.types = std::move(child_types);
  }
}

static bool IsPositionalOrderExpression(const ParsedExpression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::POSITIONAL_REFERENCE) {
    return true;
  }
  int64_t index;
  return expr.GetExpressionClass() == ExpressionClass::CONSTANT &&
         downCast<ConstantExpression>(expr).GetLiteral().TryGetInt64(index);
}

static bool ModifiersReferenceColumns(const SetOperationNode& statement) {
  for (auto& modifier : statement.modifiers) {
    switch (modifier->type) {
      case ResultModifierType::DISTINCT_MODIFIER:
        if (!downCast<DistinctModifier>(*modifier)
               .distinct_on_targets.empty()) {
          return true;
        }
        break;
      case ResultModifierType::ORDER_MODIFIER:
        for (auto& order : downCast<OrderModifier>(*modifier).orders) {
          if (!IsPositionalOrderExpression(*order.expression)) {
            return true;
          }
        }
        break;
      case ResultModifierType::LIMIT_MODIFIER:
        break;
      default:
        return true;
    }
  }
  return false;
}

static void GatherSetOpBinders(
  std::vector<BoundStatement>& children,
  std::vector<std::shared_ptr<Binder>>& binders,
  std::vector<std::reference_wrapper<Binder>>& result) {
  for (auto& child_binder : binders) {
    result.emplace_back(*child_binder);
  }
  for (auto& child_node : children) {
    GatherSetOpBinders(child_node.extra_info.bound_children,
                       child_node.extra_info.child_binders, result);
  }
}

// whether an ORDER BY expression of a set operation can be resolved against the
// select lists of its leaves
static bool SetOpProvidesOrderExpression(const ParsedExpression& expr,
                                         const QueryNode& node) {
  if (node.type == QueryNodeType::SET_OPERATION_NODE) {
    for (auto& child : downCast<SetOperationNode>(node).children) {
      if (SetOpProvidesOrderExpression(expr, *child)) {
        return true;
      }
    }
    return false;
  }
  if (node.type != QueryNodeType::SELECT_NODE) {
    return true;
  }
  for (auto& select_expr : downCast<SelectNode>(node).select_list) {
    if (select_expr->Equals(expr)) {
      return true;
    }
  }
  return false;
}

static bool OrderExpressionIsSimple(const ParsedExpression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF:
    case ExpressionClass::POSITIONAL_REFERENCE:
    case ExpressionClass::CONSTANT:
    case ExpressionClass::PARAMETER:
    case ExpressionClass::STAR:
      return true;
    case ExpressionClass::COLLATE:
      return OrderExpressionIsSimple(downCast<CollateExpression>(expr).Child());
    default:
      return false;
  }
}

// ORDER BY expressions over the columns of a set operation (e.g. "ORDER BY col
// IS NULL, col") cannot be pushed into every child; they are evaluated over the
// result instead by binding SELECT * FROM (set operation) ORDER BY ...
static bool SetOpNeedsOrderWrap(const SetOperationNode& statement) {
  for (auto& modifier : statement.modifiers) {
    if (modifier->type != ResultModifierType::ORDER_MODIFIER) {
      continue;
    }
    for (auto& order : downCast<OrderModifier>(*modifier).orders) {
      if (!OrderExpressionIsSimple(*order.expression) &&
          !SetOpProvidesOrderExpression(*order.expression, statement)) {
        return true;
      }
    }
  }
  return false;
}

static std::unique_ptr<SelectNode> WrapSetOpForOrdering(
  const SetOperationNode& statement) {
  auto inner = statement.Copy();
  auto& inner_setop = downCast<SetOperationNode>(*inner);
  auto outer = std::make_unique<SelectNode>();
  std::vector<std::unique_ptr<ResultModifier>> inner_modifiers;
  for (auto& modifier : inner_setop.modifiers) {
    if (modifier->type == ResultModifierType::DISTINCT_MODIFIER) {
      inner_modifiers.push_back(std::move(modifier));
    } else {
      outer->modifiers.push_back(std::move(modifier));
    }
  }
  inner_setop.modifiers = std::move(inner_modifiers);
  auto subquery = std::make_unique<SelectStatement>();
  subquery->node = std::move(inner);
  outer->select_list.push_back(std::make_unique<StarExpression>());
  outer->from_table = std::make_unique<SubqueryRef>(std::move(subquery));
  return outer;
}

static std::vector<ColumnSource> SourcesByName(
  const BoundSetOperationNode& node) {
  std::vector<ColumnSource> sources;
  if (absl::c_all_of(node.bound_children, [](const BoundStatement& child) {
        return child.sources.empty();
      })) {
    return sources;
  }
  sources.resize(node.names.size());
  for (idx_t i = 0; i < node.names.size(); i++) {
    for (auto& child : node.bound_children) {
      const auto name = absl::c_find(child.names, node.names[i]);
      if (name != child.names.end()) {
        if (!child.sources.empty()) {
          sources[i] =
            child.sources[static_cast<idx_t>(name - child.names.begin())];
        }
        break;
      }
    }
  }
  return sources;
}

BoundStatement Binder::BindNode(SetOperationNode& statement) {
  if (SetOpNeedsOrderWrap(statement)) {
    auto wrapped = WrapSetOpForOrdering(statement);
    return BindNode(*wrapped);
  }
  BoundSetOperationNode result;
  const absl::Cleanup keep_scans = [&] {
    for (auto& child : result.bound_children) {
      Reads().Keep(std::move(child.plan));
    }
  };
  result.setop_type = statement.setop_type;
  result.setop_all = statement.setop_all;

  // first recursively visit the set operations
  // all children have an independent BindContext and Binder
  result.setop_index = GenerateTableIndex();
  if (statement.children.size() < 2) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Set Operations must have at least 2 children"));
  }
  if (statement.children.size() != 2 &&
      statement.setop_type != SetOperationType::UNION &&
      statement.setop_type != SetOperationType::UNION_BY_NAME) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Set Operation type must have exactly 2 children - "
                            "except for UNION/UNION_BY_NAME"));
  }
  for (auto& child : statement.children) {
    auto child_binder = Binder::CreateBinder(context, this);
    auto child_node = child_binder->BindNode(*child);
    MoveCorrelatedExpressions(*child_binder);
    result.bound_children.push_back(std::move(child_node));
    result.child_binders.push_back(std::move(child_binder));
  }

  SelectBindState bind_state;
  if (result.setop_type == SetOperationType::UNION_BY_NAME) {
    // UNION BY NAME - merge the columns from all sides
    BuildUnionByNameInfo(result);
    bind_state.sources = SourcesByName(result);
  } else {
    // UNION ALL BY POSITION - the columns of both sides must match exactly
    result.names = result.bound_children[0].names;
    bind_state.sources = result.bound_children[0].sources;
    auto result_columns = result.bound_children[0].types.size();
    for (idx_t i = 1; i < result.bound_children.size(); ++i) {
      if (result.bound_children[i].types.size() != result_columns) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("Set operations can only apply to expressions "
                                "with the same number of result columns"));
      }
    }

    for (idx_t i = 0; i < result_columns; i++) {
      SetOpColumn column(context);
      for (auto& child : result.bound_children) {
        column.Add(child, i);
      }
      result.types.push_back(column.Type());
    }
  }

  if (!statement.setop_all) {
    statement.modifiers.insert(statement.modifiers.begin(),
                               std::make_unique<DistinctModifier>());
    if (statement.setop_type == SetOperationType::UNION ||
        statement.setop_type == SetOperationType::UNION_BY_NAME) {
      result.setop_all = true;
    }
  }

  if (!statement.modifiers.empty()) {
    // handle the ORDER BY/DISTINCT clauses
    std::vector<std::reference_wrapper<Binder>> binders;
    if (ModifiersReferenceColumns(statement)) {
      GatherSetOpBinders(result.bound_children, result.child_binders, binders);
      GatherAliases(result, result.bound_children, bind_state);
    } else {
      binders.emplace_back(*result.child_binders[0]);
    }

    // now we perform the actual resolution of the ORDER BY/DISTINCT expressions
    OrderBinder order_binder(binders, bind_state);
    PrepareModifiers(order_binder, statement, result);
  }

  for (idx_t i = 0; i < result.names.size(); i++) {
    if (result.names[i].StartsWith(kRepeatedColumn)) {
      bind_state.sources.resize(result.names.size());
      auto& source = bind_state.sources[i];
      source.name = Identifier(BaseExpression::ANONYMOUS_COLUMN_NAME);
      source.key = std::exchange(result.names[i], source.name);
    }
  }

  // finally bind the types of the ORDER/DISTINCT clause expressions
  BindModifiers(result, result.setop_index, result.names, result.types,
                bind_state);

  BoundStatement result_statement;
  result_statement.types = result.types;
  result_statement.names = result.names;
  result_statement.sources = std::move(bind_state.sources);
  result_statement.plan = CreatePlan(result);
  result_statement.extra_info.setop_type = statement.setop_type;
  result_statement.extra_info.bound_children = std::move(result.bound_children);
  result_statement.extra_info.child_binders = std::move(result.child_binders);
  return result_statement;
}

}  // namespace duckdb
