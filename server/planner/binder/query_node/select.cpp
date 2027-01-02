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

#include "server/parser/query_node/select.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <utility>

#include "iresearch/types/limits.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/positional_reference.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/expression_map.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/query_node/debug_order_verification.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/expanded.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/subquery.hpp"
#include "server/planner/expression_binder/column_alias.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/planner/expression_binder/group.hpp"
#include "server/planner/expression_binder/having.hpp"
#include "server/planner/expression_binder/order.hpp"
#include "server/planner/expression_binder/qualify.hpp"
#include "server/planner/expression_binder/select.hpp"
#include "server/planner/expression_binder/select_bind_state.hpp"
#include "server/planner/expression_binder/where.hpp"
#include "server/planner/operator/sample.hpp"
#include "server/planner/query_node/select.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

std::unique_ptr<Expression> Binder::BindOrderExpression(
  OrderBinder& order_binder, std::unique_ptr<ParsedExpression> expr) {
  // we treat the distinct list as an ORDER BY
  auto bound_expr = order_binder.Bind(std::move(expr));
  if (!bound_expr) {
    // DISTINCT ON non-integer constant
    // remove the expression from the DISTINCT ON list
    return nullptr;
  }
  D_ASSERT(bound_expr->GetExpressionType() == ExpressionType::VALUE_CONSTANT);
  return bound_expr;
}

BoundLimitNode Binder::BindLimitValue(
  OrderBinder& order_binder, std::unique_ptr<ParsedExpression> limit_val,
  LimitValueType value_type, bool is_offset) {
  auto new_binder = Binder::CreateBinder(context, this);
  ExpressionBinder expr_binder(*new_binder, context);
  bool is_percentage = value_type == LimitValueType::PERCENTAGE;
  auto target_type = is_percentage ? LogicalType::DOUBLE : LogicalType::BIGINT;
  expr_binder.target_type = target_type;
  auto original_limit = limit_val->Copy();
  auto expr = expr_binder.Bind(limit_val);
  if (expr->HasSubquery()) {
    if (!order_binder.HasExtraList()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Subquery in LIMIT/OFFSET not supported in set operation"),
        CURSOR_POS(*expr));
    }
    auto bound_limit =
      order_binder.CreateExtraReference(std::move(original_limit));
    if (is_percentage) {
      return BoundLimitNode::ExpressionPercentage(std::move(bound_limit));
    } else {
      return BoundLimitNode::ExpressionValue(std::move(bound_limit));
    }
  }
  if (expr->IsFoldable()) {
    //! this is a constant
    auto val = ExpressionExecutor::EvaluateScalar(context, *expr)
                 .CastAs(context, target_type);
    if (is_percentage) {
      D_ASSERT(!is_offset);
      double percentage_val;
      if (val.IsNull()) {
        percentage_val = 100.0;
      } else {
        percentage_val = val.GetValue<double>();
      }
      if (Value::IsNan(percentage_val) || percentage_val < 0 ||
          percentage_val > 100) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE),
          ERR_MSG("Limit percent out of range, should be between 0% and 100%"),
          CURSOR_POS(*expr));
      }
      return BoundLimitNode::ConstantPercentage(percentage_val);
    } else {
      int64_t constant_val;
      if (val.IsNull()) {
        constant_val = is_offset ? 0 : std::numeric_limits<int64_t>::max();
      } else {
        constant_val = val.GetValue<int64_t>();
      }
      if (constant_val < 0) {
        THROW_SQL_ERROR(
          ERR_CODE(is_offset ? ERRCODE_INVALID_ROW_COUNT_IN_RESULT_OFFSET_CLAUSE
                             : ERRCODE_INVALID_ROW_COUNT_IN_LIMIT_CLAUSE),
          ERR_MSG("LIMIT/OFFSET cannot be negative"), CURSOR_POS(*expr));
      }
      return BoundLimitNode::ConstantValue(constant_val);
    }
  }
  if (!new_binder->correlated_columns.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
                    ERR_MSG("Correlated columns not supported in LIMIT/OFFSET"),
                    CURSOR_POS(*expr));
  }
  // move any correlated columns to this binder
  MoveCorrelatedExpressions(*new_binder);
  if (is_percentage) {
    return BoundLimitNode::ExpressionPercentage(std::move(expr));
  } else {
    return BoundLimitNode::ExpressionValue(std::move(expr));
  }
}

std::unique_ptr<BoundResultModifier> Binder::BindLimit(
  OrderBinder& order_binder, LimitModifier& limit_mod) {
  auto result = std::make_unique<BoundLimitModifier>();
  if (limit_mod.limit) {
    result->limit_val = BindLimitValue(order_binder, std::move(limit_mod.limit),
                                       limit_mod.limit_type, false);
  }
  if (limit_mod.offset) {
    result->offset_val =
      BindLimitValue(order_binder, std::move(limit_mod.offset),
                     LimitValueType::ROW_COUNT, true);
  }
  return std::move(result);
}

void Binder::PrepareModifiers(OrderBinder& order_binder, QueryNode& statement,
                              BoundQueryNode& result) {
  for (auto& mod : statement.modifiers) {
    std::unique_ptr<BoundResultModifier> bound_modifier;
    switch (mod->type) {
      case ResultModifierType::DISTINCT_MODIFIER: {
        auto& distinct = downCast<DistinctModifier>(*mod);
        auto bound_distinct = std::make_unique<BoundDistinctModifier>();
        bound_distinct->distinct_type = distinct.distinct_on_targets.empty()
                                          ? DistinctType::DISTINCT
                                          : DistinctType::DISTINCT_ON;
        order_binder.SetQueryComponent("DISTINCT ON");
        auto& order_binders = order_binder.GetBinders();
        expression_set_t targets;
        for (auto& distinct_on_target : distinct.distinct_on_targets) {
          std::vector<std::unique_ptr<ParsedExpression>> target_list;
          order_binders[0].get().ExpandStarExpression(
            std::move(distinct_on_target), target_list);
          for (auto& target : target_list) {
            auto expr = BindOrderExpression(order_binder, std::move(target));
            if (expr && targets.emplace(*expr).second) {
              bound_distinct->target_distincts.push_back(std::move(expr));
            }
          }
        }
        order_binder.SetQueryComponent();

        bound_modifier = std::move(bound_distinct);
        break;
      }
      case ResultModifierType::ORDER_MODIFIER: {
        auto& order = downCast<OrderModifier>(*mod);
        auto bound_order = std::make_unique<BoundOrderModifier>();
        D_ASSERT(!order.orders.empty());
        auto& order_binders = order_binder.GetBinders();
        if (order.orders.size() == 1 &&
            order.orders[0].expression->GetExpressionType() ==
              ExpressionType::STAR) {
          auto& star = downCast<StarExpression>(*order.orders[0].expression);
          if (star.ExcludeList().empty() && star.ReplaceList().empty() &&
              !star.Expression() && !StarExpression::IsRow(star)) {
            // ORDER BY ALL
            // replace the order list with the all elements in the SELECT list
            const auto [type, nulls] = ResolveOrder(order.orders[0]);
            bound_order->orders.emplace_back(
              type, nulls,
              std::make_unique<BoundConstantExpression>(Value("ALL")));
            bound_modifier = std::move(bound_order);
            break;
          }
        }
        if (ArmedDebugOrderVerification() ==
            DebugOrderVerification::CREATE_SORT_KEY) {
          // When this verification is enabled, replace ORDER BY x, y with ORDER
          // BY create_sort_key(x, y) note that we don't enable this during
          // actual verification since it doesn't always work e.g. it breaks
          // EXPLAIN output on queries
          bool can_replace = true;
          for (auto& order_node : order.orders) {
            if (order_node.expression->GetExpressionType() ==
                ExpressionType::VALUE_CONSTANT) {
              // we cannot replace the sort key when we order by literals (e.g.
              // ORDER BY 1, 2`
              can_replace = false;
              break;
            }
          }
          if (!order_binder.HasExtraList()) {
            // we can only do the replacement when we can order by elements that
            // are not in the selection list
            can_replace = false;
          }
          if (can_replace) {
            std::vector<std::unique_ptr<ParsedExpression>> sort_key_parameters;
            for (auto& order_node : order.orders) {
              const auto [type, nulls] = ResolveOrder(order_node);
              sort_key_parameters.push_back(std::move(order_node.expression));
              sort_key_parameters.push_back(ConstantExpression::String(
                absl::StrCat(magic_enum::enum_name(type), " ",
                             magic_enum::enum_name(nulls))));
            }
            order.orders.clear();
            auto create_sort_key = FunctionExpression::Builtin(
              "create_sort_key", std::move(sort_key_parameters));
            order.orders.emplace_back(OrderType::ASCENDING,
                                      OrderByNullType::NULLS_LAST,
                                      std::move(create_sort_key));
          }
        }
        for (auto& order_node : order.orders) {
          const auto [type, nulls] = ResolveOrder(order_node);
          std::vector<std::unique_ptr<ParsedExpression>> order_list;
          order_binders[0].get().ExpandStarExpression(
            std::move(order_node.expression), order_list);
          for (auto& order_expr : order_list) {
            auto bound_expr =
              BindOrderExpression(order_binder, std::move(order_expr));
            if (!bound_expr) {
              continue;
            }
            bound_order->orders.emplace_back(type, nulls,
                                             std::move(bound_expr));
          }
        }
        if (!bound_order->orders.empty()) {
          bound_modifier = std::move(bound_order);
        }
        break;
      }
      case ResultModifierType::LIMIT_MODIFIER:
        bound_modifier = BindLimit(order_binder, downCast<LimitModifier>(*mod));
        break;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unsupported result modifier"));
    }
    if (bound_modifier) {
      result.modifiers.push_back(std::move(bound_modifier));
    }
  }
}

static std::unique_ptr<Expression> CreateOrderExpression(
  std::unique_ptr<Expression> expr, const std::vector<Identifier>& names,
  const std::vector<LogicalType>& sql_types, TableIndex table_index,
  ProjectionIndex index) {
  if (index >= sql_types.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
      ERR_MSG("ORDER term out of range - should be between 1 and ",
              sql_types.size()),
      CURSOR_POS(*expr));
  }
  Identifier alias;
  if (index < names.size()) {
    alias = names[index];
  } else {
    alias = expr->GetAlias();
  }
  auto result = std::make_unique<BoundColumnRefExpression>(
    std::move(alias), sql_types[index], ColumnBinding(table_index, index));
  return std::move(result);
}

static std::unique_ptr<Expression> FinalizeBindOrderExpression(
  std::unique_ptr<Expression> expr, TableIndex table_index,
  const std::vector<Identifier>& names,
  const std::vector<LogicalType>& sql_types,
  const SelectBindState& bind_state) {
  auto& constant = downCast<BoundConstantExpression>(*expr);
  switch (constant.GetValue().type().id()) {
    case LogicalTypeId::UBIGINT: {
      // index
      auto index = UBigIntValue::Get(constant.GetValue());
      return CreateOrderExpression(std::move(expr), names, sql_types,
                                   table_index,
                                   bind_state.GetFinalIndex(index));
    }
    case LogicalTypeId::VARCHAR: {
      // ORDER BY ALL
      return nullptr;
    }
    case LogicalTypeId::STRUCT: {
      auto& target = constant.GetValue();
      auto& values = StructValue::GetChildren(target);
      const auto number = UBigIntValue::Get(values[0]);
      const auto collation = StringValue::Get(values[1]);
      const auto index =
        StructType::GetChildName(target.type(), 0) == OrderBinder::kPosition
          ? ProjectionIndex(bind_state.PlaceOf(number))
          : bind_state.GetFinalIndex(number);
      auto result = CreateOrderExpression(std::move(expr), names, sql_types,
                                          table_index, index);
      if (!collation.empty()) {
        if (sql_types[index].id() != LogicalTypeId::VARCHAR) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
            ERR_MSG("COLLATE can only be applied to varchar columns"),
            CURSOR_POS(*result));
        }
        result->SetReturnType(
          LogicalType::VARCHAR_COLLATION(sql_types[index], collation));
      }
      return result;
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unknown type in FinalizeBindOrderExpression"));
  }
}

static void AssignReturnType(std::unique_ptr<Expression>& expr,
                             TableIndex table_index,
                             const std::vector<Identifier>& names,
                             const std::vector<LogicalType>& sql_types,
                             const SelectBindState& bind_state) {
  if (!expr) {
    return;
  }
  if (expr->GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
    expr = FinalizeBindOrderExpression(std::move(expr), table_index, names,
                                       sql_types, bind_state);
  }
  if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return;
  }
  auto& bound_colref = downCast<BoundColumnRefExpression>(*expr);
  bound_colref.SetReturnType(sql_types[bound_colref.Binding().column_index]);
}

void Binder::BindModifiers(BoundQueryNode& result, TableIndex table_index,
                           const std::vector<Identifier>& names,
                           const std::vector<LogicalType>& sql_types,
                           const SelectBindState& bind_state) {
  for (auto& bound_mod : result.modifiers) {
    switch (bound_mod->type) {
      case ResultModifierType::DISTINCT_MODIFIER: {
        auto& distinct = downCast<BoundDistinctModifier>(*bound_mod);
        auto& targets = distinct.target_distincts;
        if (distinct.distinct_type == DistinctType::DISTINCT) {
          targets.reserve(names.size());
          for (idx_t i = 0; i < names.size(); i++) {
            targets.push_back(std::make_unique<BoundColumnRefExpression>(
              names[i], sql_types[i],
              ColumnBinding(table_index, ProjectionIndex(i))));
          }
        } else {
          for (auto& expr : targets) {
            expr = FinalizeBindOrderExpression(std::move(expr), table_index,
                                               names, sql_types, bind_state);
            D_ASSERT(expr);
          }
        }
        for (auto& expr : targets) {
          ExpressionBinder::PushCollation(context, expr, expr->GetReturnType(),
                                          CollationType::EQUALITY_COLLATIONS);
        }
        break;
      }
      case ResultModifierType::LIMIT_MODIFIER: {
        auto& limit = downCast<BoundLimitModifier>(*bound_mod);
        AssignReturnType(limit.limit_val.GetExpression(), table_index, names,
                         sql_types, bind_state);
        AssignReturnType(limit.offset_val.GetExpression(), table_index, names,
                         sql_types, bind_state);
        break;
      }
      case ResultModifierType::ORDER_MODIFIER: {
        auto& order = downCast<BoundOrderModifier>(*bound_mod);
        bool order_by_all = false;
        for (auto& order_node : order.orders) {
          auto& expr = order_node.expression;
          expr = FinalizeBindOrderExpression(std::move(expr), table_index,
                                             names, sql_types, bind_state);
          if (!expr) {
            order_by_all = true;
          }
        }
        if (order_by_all) {
          D_ASSERT(order.orders.size() == 1);
          auto order_type = order.orders[0].type;
          auto null_order = order.orders[0].null_order;
          order.orders.clear();
          for (idx_t i = 0; i < sql_types.size(); i++) {
            auto expr = std::make_unique<BoundColumnRefExpression>(
              sql_types[i], ColumnBinding(table_index, ProjectionIndex(i)));
            if (i < names.size()) {
              expr->SetAlias(names[i]);
            }
            order.orders.emplace_back(order_type, null_order, std::move(expr));
          }
        }
        for (auto& order_node : order.orders) {
          auto& expr = order_node.expression;
          if (ArmedDebugOrderVerification() ==
                DebugOrderVerification::VARIANT &&
              expr->GetReturnType().id() != LogicalTypeId::VARIANT) {
            // when this verification is enabled, cast every ORDER BY expression
            // to VARIANT (the PushCollation below then routes ordering through
            // the VARIANT comparator) to verify it produces the same ordering
            // as the regular comparison. We do this on the *bound* expression
            // so alias / positional / GROUP BY ALL resolution is unaffected.
            order_node.expression = BoundCastExpression::AddCastToType(
              *this, std::move(order_node.expression), LogicalType::VARIANT());
          }
          ExpressionBinder::PushCollation(
            context, order_node.expression,
            order_node.expression->GetReturnType());
        }
        break;
      }
      default:
        break;
    }
  }
}

BoundStatement Binder::BindNode(SelectNode& statement) {
  D_ASSERT(statement.from_table);

  // first bind the FROM table statement
  auto from = std::move(statement.from_table);
  from_level = active_binders.size();
  auto from_table = Bind(*from);
  return BindSelectNode(statement, std::move(from_table));
}

void Binder::BindWhereStarExpression(std::unique_ptr<ParsedExpression>& expr) {
  // expand any expressions in the upper AND recursively
  if (expr->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    auto& conj = downCast<ConjunctionExpression>(*expr);
    for (auto& child : conj.GetChildrenMutable()) {
      BindWhereStarExpression(child);
    }
    return;
  }
  if (expr->GetExpressionType() == ExpressionType::STAR) {
    auto& star = downCast<StarExpression>(*expr);
    if (!star.IsColumns()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("STAR expression is not allowed in the WHERE "
                              "clause. Use COLUMNS(*) instead."),
                      CURSOR_POS(star));
    }
  }
  // expand the stars for this expression
  std::vector<std::unique_ptr<ParsedExpression>> new_conditions;
  ExpandStarExpression(std::move(expr), new_conditions);
  if (new_conditions.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("COLUMNS expansion resulted in empty set of columns"));
  }

  // set up an AND conjunction between the expanded conditions
  expr = ConjunctionExpression::Conjoin(std::move(new_conditions));
}

void Binder::NormalizeFilterStarExpression(ParsedExpression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
    auto& function = downCast<FunctionExpression>(expr);
    if (function.Filter()) {
      BindWhereStarExpression(function.FilterMutable());
    }
  } else if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
    auto& window = downCast<WindowExpression>(expr);
    if (window.Filter()) {
      BindWhereStarExpression(window.FilterMutable());
    }
  }

  ParsedExpressionIterator::EnumerateChildren(
    expr,
    [&](ParsedExpression& child) { NormalizeFilterStarExpression(child); });
}

void Binder::NormalizeFilterStarExpressions(SelectNode& statement) {
  for (auto& select_element : statement.select_list) {
    NormalizeFilterStarExpression(*select_element);
  }

  for (auto& modifier : statement.modifiers) {
    switch (modifier->type) {
      case ResultModifierType::DISTINCT_MODIFIER: {
        auto& distinct = downCast<DistinctModifier>(*modifier);
        for (auto& target : distinct.distinct_on_targets) {
          NormalizeFilterStarExpression(*target);
        }
        break;
      }
      case ResultModifierType::ORDER_MODIFIER: {
        auto& order = downCast<OrderModifier>(*modifier);
        for (auto& order_node : order.orders) {
          NormalizeFilterStarExpression(*order_node.expression);
        }
        break;
      }
      default:
        break;
    }
  }

  if (statement.having) {
    NormalizeFilterStarExpression(*statement.having);
  }
  if (statement.qualify) {
    NormalizeFilterStarExpression(*statement.qualify);
  }
}

static void NameAfterSubquery(const BoundSelectNode& node,
                              const Expression& expr, Identifier& name) {
  if (name.GetIdentifierName() != BaseExpression::ANONYMOUS_COLUMN_NAME) {
    return;
  }
  const auto* part = &expr;
  if (part->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    const auto& column = downCast<BoundColumnRefExpression>(*part).Binding();
    if (column.table_index != node.group_index) {
      return;
    }
    part = node.groups.group_expressions[column.column_index].get();
  }
  part = &BoundCastExpression::BelowCasts(*part);
  if (part->GetExpressionClass() != ExpressionClass::BOUND_SUBQUERY) {
    return;
  }
  const auto& subquery = downCast<BoundSubqueryExpression>(*part);
  if (subquery.GetSubqueryType() == SubqueryType::SCALAR) {
    name = subquery.Subquery().names[0];
  }
}

const Expression* BoundSelectNode::AliasedBy(const Expression& expr) const {
  if (!lateral_index.IsValid() ||
      expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
    return nullptr;
  }
  const auto& column = downCast<BoundColumnRefExpression>(expr);
  return column.Depth() == 0 && column.Binding().table_index == lateral_index
           ? select_list[column.Binding().column_index.GetIndex()].get()
           : nullptr;
}

void InlineLateralAliases(std::unique_ptr<Expression>& expr,
                          const BoundSelectNode& node) {
  if (!node.lateral_index.IsValid()) {
    return;
  }
  if (const auto* source = node.AliasedBy(*expr)) {
    if (source->IsVolatile()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Alias ", SQLQuotedIdentifier::ToString(source->GetAlias()),
                " referenced - but the expression has side effects. This is "
                "not yet supported."),
        CURSOR_POS(*expr));
    }
    if (source->HasSubquery()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Alias ", SQLQuotedIdentifier::ToString(source->GetAlias()),
                " referenced in a SELECT clause - but the expression has a "
                "subquery. This is not yet supported."),
        CURSOR_POS(*expr));
    }
    expr = source->Copy();
    InlineLateralAliases(expr, node);
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      InlineLateralAliases(child, node);
    });
}

static void RefuseAggregatesAndWindows(const Expression& group,
                                       const BoundSelectNode& node) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    group, [&](const BoundColumnRefExpression& column) {
      const auto& binding = column.Binding();
      if (binding.table_index == node.aggregate_index) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_GROUPING_ERROR),
          ERR_MSG("Cannot mix aggregates with non-aggregated columns!"),
          CURSOR_POS(group));
      }
      if (binding.table_index == node.window_index) {
        RefuseAggregatesAndWindows(*node.windows[binding.column_index], node);
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_WINDOWING_ERROR),
                        ERR_MSG("Cannot group on a window clause"),
                        CURSOR_POS(group));
      }
    });
}

IRS_NO_INLINE std::vector<bool> Binder::NameSelectList(
  SelectNode& statement, BoundSelectNode& result) {
  // visit the select list and expand any "*" statements
  auto& bind_state = result.bind_state;
  auto& sources = bind_state.sources;
  std::vector<std::unique_ptr<ParsedExpression>> new_select_list;
  ExpandStarExpressions(statement.select_list, new_select_list, sources);

  if (new_select_list.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("SELECT list is empty after resolving * expressions!"));
  }
  statement.select_list = std::move(new_select_list);

  const bool has_modifiers = !statement.modifiers.empty();
  const bool has_groups = !statement.groups.group_expressions.empty();
  std::vector<bool> has_alias(statement.select_list.size(), false);
  for (idx_t i = 0; i < statement.select_list.size(); i++) {
    auto& expr = statement.select_list[i];
    const bool from_star = !sources.empty() && !sources[i].name.empty();
    result.names.push_back(from_star ? sources[i].name
                                     : Identifier(expr->GetColumnName()));
    const bool positional =
      expr->GetExpressionType() == ExpressionType::POSITIONAL_REFERENCE &&
      expr->GetAlias().empty();
    ExpressionBinder::QualifyColumnNames(*this, expr);
    has_alias[i] = !expr->GetAlias().empty();
    if (!from_star) {
      if (positional) {
        result.names[i] =
          bind_context.GetColumnDisplayName(*bind_context.PositionToColumn(
            downCast<PositionalReferenceExpression>(*expr)));
      } else {
        result.names[i] =
          bind_context.ShownName(*expr, std::move(result.names[i]));
      }
    }
    if (!from_star && GetRecorder() && expr->node == 0 &&
        expr->GetExpressionType() == ExpressionType::COLUMN_REF) {
      if (auto source =
            bind_context.SourceOf(downCast<ColumnRefExpression>(*expr));
          source.node != 0) {
        sources.resize(statement.select_list.size());
        source.name = result.names[i];
        source.key.clear();
        sources[i] = std::move(source);
      }
    }
    if (result.names[i].StartsWith(kHiddenColumn)) {
      sources.resize(statement.select_list.size());
      sources[i].name = Identifier(
        result.names[i].GetIdentifierName().substr(kHiddenColumn.size()));
      sources[i].key = std::exchange(result.names[i], sources[i].name);
    }
    auto& key = !sources.empty() && !sources[i].key.empty() ? sources[i].key
                : has_alias[i]                              ? expr->GetAlias()
                                                            : result.names[i];
    const bool has_key = !key.StartsWith(kHiddenColumn);
    if (has_key && has_alias[i]) {
      bind_state.alias_map.Set(key, i);
    } else if (has_key && (has_modifiers || has_groups) &&
               !bind_state.name_map.Add(key, i)) {
      const auto known = bind_state.name_map.FindExactly(key).position;
      if (known != DConstants::INVALID_INDEX &&
          !statement.select_list[known]->Equals(*expr)) {
        bind_state.name_map.Set(key, DConstants::INVALID_INDEX);
      }
    }
    if (has_modifiers) {
      bind_state.projection_map[ExpressionKey(*expr)] = i;
    }
    if (has_modifiers || has_alias[i] || !expr->HasSubquery()) {
      bind_state.original_expressions.push_back(expr->Copy());
    } else {
      bind_state.original_expressions.push_back(nullptr);
    }
  }
  result.column_count = statement.select_list.size();
  return has_alias;
}

void Binder::ExpandRowsInGroups(GroupByNode& groups) {
  auto& expressions = groups.group_expressions;
  if (absl::c_none_of(expressions, [](const auto& expression) {
        return StarExpression::IsRow(*expression);
      })) {
    return;
  }
  std::vector<std::unique_ptr<ParsedExpression>> expanded;
  std::vector<idx_t> begins;
  for (auto& expression : expressions) {
    begins.push_back(expanded.size());
    if (StarExpression::IsRow(*expression)) {
      ExpandStarExpression(std::move(expression), expanded);
    } else {
      expanded.push_back(std::move(expression));
    }
  }
  begins.push_back(expanded.size());
  for (auto& set : groups.grouping_sets) {
    GroupingSet columns;
    for (const auto group : set) {
      for (auto i = begins[group]; i < begins[group + 1]; ++i) {
        columns.insert(ProjectionIndex(i));
      }
    }
    set = std::move(columns);
  }
  expressions = std::move(expanded);
}

IRS_NO_INLINE void Binder::QualifyGroups(SelectNode& statement,
                                         BoundSelectNode& result) {
  ExpandRowsInGroups(statement.groups);
  auto& bind_state = result.bind_state;
  const auto names_output = [&](const ParsedExpression& group) {
    if (group.GetExpressionType() != ExpressionType::COLUMN_REF) {
      return false;
    }
    auto& column = downCast<ColumnRefExpression>(group);
    auto& name = column.GetColumnName();
    if (column.IsQualified() || bind_context.Knows(name)) {
      return false;
    }
    return bind_state.FindOutputExactly(*this, column) ||
           (bind_context
              .OtherSpelling({.name = name}, column.GetQueryLocation())
              .empty() &&
            bind_state.FindOutput(*this, column));
  };
  for (idx_t i = 0; i < statement.groups.group_expressions.size(); i++) {
    auto& grp = statement.groups.group_expressions[i];
    if (!names_output(*grp)) {
      ExpressionBinder::QualifyColumnNames(*this, grp);
    }

    GroupBinder::ReplaceSelectRef(*this, statement, bind_state,
                                  ProjectionIndex(i), grp);

    // set up a mapping of expression -> group index so we can map expressions
    // in the select list / having to groups
    auto grp_copy = grp->Copy();
    bind_state.group_map[*grp_copy] = ProjectionIndex(i);
    bind_state.unbound_groups.push_back(std::move(grp_copy));
  }
}

IRS_NO_INLINE void Binder::BindWhere(SelectNode& statement,
                                     BoundSelectNode& result) {
  ColumnAliasBinder alias_binder(result.bind_state);
  WhereBinder where_binder(*this, context, alias_binder);
  std::unique_ptr<ParsedExpression> condition =
    std::move(statement.where_clause);
  auto where_clause = where_binder.Bind(condition);
  result.from_table.plan =
    PlanFilter(std::move(where_clause), std::move(result.from_table.plan));
}

IRS_NO_INLINE void Binder::BindGroups(SelectNode& statement,
                                      BoundSelectNode& result) {
  auto& bind_state = result.bind_state;
  auto& group_expressions = statement.groups.group_expressions;
  GroupBinder group_binder(*this, context, result, bind_state);
  for (idx_t i = 0; i < group_expressions.size(); i++) {
    // bind the groups
    LogicalType group_type;
    auto unbound_expr = group_expressions[i]->Copy();
    auto bound_expr = group_binder.Bind(group_expressions[i], &group_type);
    if (bound_expr->GetExpressionType() == ExpressionType::BOUND_EXPANDED) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("UNNEST of struct cannot be used in GROUP BY clause"),
        CURSOR_POS(*bound_expr));
    }
    D_ASSERT(bound_expr->GetReturnType().id() != LogicalTypeId::INVALID);

    // find out whether the expression contains a subquery, it can't be copied
    // if so
    bool contains_subquery = bound_expr->HasSubquery();
    // the group and the first(x) aggregate below are separate expression trees,
    // so we need our own copy - it must be made before pushing the collation,
    // which can replace the expression
    std::unique_ptr<Expression> uncollated_expr =
      contains_subquery ? nullptr : bound_expr->Copy();

    // push a potential collation, if necessary
    bool requires_collation = ExpressionBinder::PushCollation(
      context, bound_expr, group_type, CollationType::EQUALITY_COLLATIONS);
    if (requires_collation) {
      if (contains_subquery) {
        uncollated_expr = group_binder.Bind(unbound_expr);
      }
      // if there is a collation on a group x, we should group by the collated
      // expr, but also push a first(x) aggregate in case x is selected
      // (uncollated)

      auto function =
        FunctionBinder{*this}.BindFirst(std::move(uncollated_expr));
      function->SetAlias("__collated_group");

      auto collated_idx =
        ColumnBinding::PushExpression(result.aggregates, std::move(function));
      bind_state.collated_groups[ProjectionIndex(i)] = collated_idx;
    }
    result.groups.group_expressions.push_back(std::move(bound_expr));
  }
}

IRS_NO_INLINE void Binder::BindHaving(SelectNode& statement,
                                      BoundSelectNode& result) {
  HavingBinder having_binder(*this, context, result,
                             statement.aggregate_handling);
  ExpressionBinder::QualifyColumnNames(having_binder, statement.having);
  result.having = having_binder.Bind(statement.having);
}

IRS_NO_INLINE std::vector<BoundColumnReferenceInfo> Binder::BindQualify(
  SelectNode& statement, BoundSelectNode& result) {
  if (statement.aggregate_handling == AggregateHandling::FORCE_AGGREGATES) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Combining QUALIFY with GROUP BY ALL is not supported yet"));
  }
  QualifyBinder qualify_binder(*this, context, result);
  result.qualify = qualify_binder.Bind(statement.qualify);
  if (!qualify_binder.HasBoundColumns()) {
    return {};
  }
  if (qualify_binder.BoundAggregates()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_GROUPING_ERROR),
      ERR_MSG("Cannot mix aggregates with non-aggregated columns!"));
  }
  return qualify_binder.GetBoundColumns();
}

IRS_NO_INLINE std::vector<LogicalType> Binder::BindSelectList(
  SelectBinder& select_binder, SelectNode& statement, BoundSelectNode& result,
  const std::vector<bool>& has_alias) {
  auto& bind_state = result.bind_state;
  auto& sources = bind_state.sources;
  // if we expand select-list expressions, e.g., via UNNEST, then we need to
  // possibly adjust the column index of the already bound ORDER BY modifiers,
  // and not only set their types
  std::vector<idx_t> group_by_all_indexes;
  std::vector<Identifier> new_names;
  std::vector<ColumnSource> new_sources;
  std::vector<LogicalType> internal_sql_types;
  const bool keeps_sources =
    !sources.empty() &&
    (GetRecorder() || absl::c_any_of(sources, [](const ColumnSource& source) {
       return !source.key.empty();
     }));

  for (idx_t i = 0; i < statement.select_list.size(); i++) {
    idx_t unnest_count = result.unnests.SelectList().size();
    LogicalType result_type;
    auto expr =
      select_binder.Bind(statement.select_list[i], &result_type, true);
    bool is_original_column = i < result.column_count;
    bool can_group_by_all =
      statement.aggregate_handling == AggregateHandling::FORCE_AGGREGATES &&
      is_original_column;
    result.bound_column_count++;

    if (expr->GetExpressionType() == ExpressionType::BOUND_EXPANDED) {
      if (!is_original_column) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG(
            "UNNEST of struct cannot be used in ORDER BY/DISTINCT ON clause"),
          CURSOR_POS(*expr));
      }
      if (statement.aggregate_handling == AggregateHandling::FORCE_AGGREGATES) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("UNNEST of struct cannot be combined with GROUP BY ALL"),
          CURSOR_POS(*expr));
      }

      auto& expanded = downCast<BoundExpandedExpression>(*expr);
      auto& struct_expressions = expanded.GetChildrenMutable();
      if (struct_expressions.empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("UNNEST of an empty struct is not supported"),
                        CURSOR_POS(*expr));
      }

      for (auto& struct_expr : struct_expressions) {
        new_names.emplace_back(struct_expr->GetName());
        result.types.push_back(struct_expr->GetReturnType());
        internal_sql_types.push_back(struct_expr->GetReturnType());
        result.select_list.push_back(std::move(struct_expr));
      }
      if (keeps_sources) {
        new_sources.resize(new_names.size());
      }
      bind_state.AddExpandedColumn(struct_expressions.size());
      continue;
    }

    if (i < has_alias.size() && has_alias[i] && expr->IsVolatile()) {
      bind_state.SetExpressionIsVolatile(i);
    }
    if (expr->HasSubquery()) {
      bind_state.SetExpressionHasSubquery(i);
    }
    if (is_original_column && !has_alias[i]) {
      NameAfterSubquery(result, *expr, result.names[i]);
    }
    bind_state.AddRegularColumn();

    if (can_group_by_all && result.unnests.SelectList().size() > unnest_count) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Cannot group on an UNNEST or UNLIST clause"),
                      CURSOR_POS(*expr));
    }
    if (can_group_by_all && select_binder.HasBoundColumns()) {
      if (select_binder.BoundAggregates()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_GROUPING_ERROR),
          ERR_MSG("Cannot mix aggregates with non-aggregated columns!"),
          CURSOR_POS(*expr));
      }
      // we are forcing aggregates, and the node has columns bound
      // this entry becomes a group
      InlineLateralAliases(expr, result);
      RefuseAggregatesAndWindows(*expr, result);
      group_by_all_indexes.push_back(i);
    }

    result.select_list.push_back(std::move(expr));
    if (is_original_column) {
      new_names.push_back(std::move(result.names[i]));
      result.types.push_back(result_type);
      if (keeps_sources) {
        new_sources.push_back(std::move(sources[i]));
      }
    }
    internal_sql_types.push_back(result_type);

    if (can_group_by_all) {
      select_binder.ResetBindings();
    }
  }

  // push the GROUP BY ALL expressions into the group set
  for (auto& group_by_all_index : group_by_all_indexes) {
    auto& expr = result.select_list[group_by_all_index];
    auto& return_type = expr->GetReturnType();
    auto group_proj_idx = ColumnBinding::PushExpression(
      result.groups.group_expressions, std::move(expr));
    auto group_ref = std::make_unique<BoundColumnRefExpression>(
      return_type, ColumnBinding(result.group_index, group_proj_idx));
    expr = std::move(group_ref);
    if (const auto& written =
          bind_state.original_expressions[group_by_all_index]) {
      auto group = written->Copy();
      bind_state.group_map[*group] = group_proj_idx;
      bind_state.unbound_groups.push_back(std::move(group));
    }
  }
  if (statement.having &&
      statement.aggregate_handling == AggregateHandling::FORCE_AGGREGATES) {
    BindHaving(statement, result);
  }
  std::set<ProjectionIndex> group_by_all_indexes_set;
  if (!group_by_all_indexes.empty()) {
    idx_t num_set_indexes = result.groups.group_expressions.size();
    for (idx_t i = 0; i < num_set_indexes; i++) {
      group_by_all_indexes_set.emplace(i);
    }
    D_ASSERT(result.groups.grouping_sets.empty());
    result.groups.grouping_sets.push_back(group_by_all_indexes_set);
  }
  result.column_count = new_names.size();
  result.names = std::move(new_names);
  result.need_prune = result.select_list.size() > result.column_count;
  sources = std::move(new_sources);
  return internal_sql_types;
}

[[noreturn]] IRS_NO_INLINE static void ThrowUngrouped(
  const BoundColumnReferenceInfo& column, AggregateHandling handling) {
  const auto name = SQLQuotedIdentifier::ToString(column.name);
  if (handling == AggregateHandling::FORCE_AGGREGATES) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_GROUPING_ERROR),
      ERR_MSG("column ", name,
              " must appear in the GROUP BY clause or must be part of an "
              "aggregate function.\n"
              "GROUP BY ALL will only group entries in the SELECT list. Add it "
              "to the SELECT list or GROUP BY this entry explicitly."),
      CURSOR_POS(column.query_location));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_GROUPING_ERROR),
    ERR_MSG("column ", name,
            " must appear in the GROUP BY clause or must be part of an "
            "aggregate function.\n"
            "Either add it to the GROUP BY list, or use ANY_VALUE(",
            name, ") if the exact value of ", name, " is not important."),
    CURSOR_POS(column.query_location));
}

BoundStatement Binder::BindSelectNode(SelectNode& statement,
                                      BoundStatement&& from_table) {
  D_ASSERT(from_table.plan);
  D_ASSERT(!statement.from_table);
  auto result_ptr = std::make_unique<BoundSelectNode>();
  auto& result = *result_ptr;
  result.projection_index = GenerateTableIndex();
  result.group_index = GenerateTableIndex();
  result.aggregate_index = GenerateTableIndex();
  result.groupings_index = GenerateTableIndex();
  result.window_index = GenerateTableIndex();
  result.prune_index = GenerateTableIndex();

  result.from_table = std::move(from_table);
  const absl::Cleanup keep_scans = [&] {
    Reads().Keep(std::move(result.from_table.plan));
  };
  // bind the sample clause
  if (statement.sample) {
    result.from_table.plan = std::make_unique<LogicalSample>(
      std::move(statement.sample), std::move(result.from_table.plan));
  }

  // do this before column expansion to preserve FILTER semantics,
  // without normalization the enclosing expression would be duplicated once per
  // column
  NormalizeFilterStarExpressions(statement);

  const auto has_alias = NameSelectList(statement, result);

  if (statement.where_clause) {
    // bind any star expressions in the WHERE clause
    BindWhereStarExpression(statement.where_clause);
  }
  QualifyGroups(statement, result);

  if (statement.qualify) {
    ExpressionBinder::QualifyColumnNames(*this, statement.qualify);
  }

  // prepare binding of all the result modifiers; including DISTINCT and ORDER
  // BY targets
  {
    OrderBinder order_binder({*this}, statement, result.bind_state);
    PrepareModifiers(order_binder, statement, result);
  }

  // first visit the WHERE clause
  // the WHERE clause happens before the GROUP BY, PROJECTION or HAVING clauses
  if (statement.where_clause) {
    BindWhere(statement, result);
  }
  if (!statement.groups.group_expressions.empty()) {
    BindGroups(statement, result);
  }
  result.groups.grouping_sets = std::move(statement.groups.grouping_sets);

  if (statement.having &&
      statement.aggregate_handling != AggregateHandling::FORCE_AGGREGATES) {
    BindHaving(statement, result);
  }
  std::vector<BoundColumnReferenceInfo> bound_columns;
  if (statement.qualify) {
    bound_columns = BindQualify(statement, result);
  }

  // after that, we bind to the SELECT list
  result.lateral_aliases_by_value = true;
  SelectBinder select_binder(*this, context, result);

  const auto sql_types =
    BindSelectList(select_binder, statement, result, has_alias);

  // in the normal select binder, we bind columns as if there is no aggregation
  // i.e. in the query [SELECT i, SUM(i) FROM integers;] the "i" will be bound
  // as a normal column since we have an aggregation, we need to either (1)
  // throw an error, or (2) wrap the column in a FIRST() aggregate we choose the
  // former one [CONTROVERSIAL: this is the PostgreSQL behavior]
  if (!result.groups.group_expressions.empty() || !result.aggregates.empty() ||
      statement.having || !result.groups.grouping_sets.empty()) {
    if (statement.aggregate_handling ==
        AggregateHandling::NO_AGGREGATES_ALLOWED) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Aggregates cannot be present in a Project relation!"));
    }
    if (select_binder.HasBoundColumns()) {
      ThrowUngrouped(select_binder.GetBoundColumns()[0],
                     statement.aggregate_handling);
    }
    if (!bound_columns.empty()) {
      ThrowUngrouped(bound_columns[0], statement.aggregate_handling);
    }
  }

  // QUALIFY clause requires at least one window function to be specified in at
  // least one of the SELECT column list or the filter predicate of the QUALIFY
  // clause
  if (statement.qualify && result.windows.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WINDOWING_ERROR),
                    ERR_MSG("at least one window function must appear in the "
                            "SELECT column or QUALIFY clause"));
  }

  // now that the SELECT list is bound, we set the types of DISTINCT/ORDER BY
  // expressions
  BindModifiers(result, result.projection_index, result.names, sql_types,
                result.bind_state);

  BoundStatement result_statement;
  result_statement.types = result.types;
  result_statement.names = result.names;
  result_statement.sources = std::move(result.bind_state.sources);
  result_statement.plan = CreatePlan(result);
  result_statement.extra_info.original_expressions =
    std::move(result.bind_state.original_expressions);
  return result_statement;
}

}  // namespace duckdb
