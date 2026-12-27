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

#include <absl/strings/str_cat.h>

#include <utility>

#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/scalar/generic_common.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_binder/base_select_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

void FunctionalDependencies::AddValue(const Expression& expression) {
  dependencies[expression.Hash()].push_back({expression, true});
}

void FunctionalDependencies::AddKey(const Expression& expression) {
  const bool same_value =
    !TypeVisitor::EqualValuesCanDiffer(expression.GetReturnType());
  dependencies[expression.Hash()].push_back({expression, same_value});
}

void FunctionalDependencies::Remove(const Expression& expression) {
  auto entry = dependencies.find(expression.Hash());
  D_ASSERT(entry != dependencies.end());
  auto& candidates = entry->second;
  for (idx_t i = 0; i < candidates.size(); i++) {
    if (RefersToSameObject(candidates[i].expression.get(), expression)) {
      candidates.erase(candidates.begin() + i);
      break;
    }
  }
  if (candidates.empty()) {
    dependencies.erase(entry);
  }
}

bool FunctionalDependencies::IsDependent(const Expression& expression) const {
  if (expression.IsVolatile()) {
    return false;
  }
  Dependence dependence;
  Visit(expression, dependence);
  return dependence.equal;
}

hash_t FunctionalDependencies::Visit(const Expression& expression,
                                     Dependence& dependence) const {
  bool has_children = false;
  bool same_children = true;
  auto hash = expression.Hash([&](const Expression& child) {
    has_children = true;
    Dependence child_dependence;
    auto child_hash = Visit(child, child_dependence);
    same_children = same_children && child_dependence.same_value;
    return child_hash;
  });
  const bool is_computed =
    has_children ? same_children : expression.IsFoldable();
  dependence = {.equal = is_computed, .same_value = is_computed};
  if (is_computed) {
    return hash;
  }
  auto entry = dependencies.find(hash);
  if (entry != dependencies.end()) {
    for (auto& known : entry->second) {
      if (expression.Equals(known.expression)) {
        dependence = {.equal = true, .same_value = known.same_value};
        break;
      }
    }
  }
  return hash;
}

bool BaseSelectBinder::IsFunctionallyDependent(
  const std::unique_ptr<Expression>& expr,
  const std::vector<std::reference_wrapper<Expression>>& deps) {
  FunctionalDependencies dependencies;
  for (auto& dep : deps) {
    dependencies.AddValue(dep.get());
  }
  return dependencies.IsDependent(*expr);
}

static Value NegatePercentileValue(const Value& v, const bool desc) {
  if (v.IsNull()) {
    return v;
  }

  const auto frac = v.GetValue<double>();
  if (frac < 0 || frac > 1) {
    throw BinderException(
      "PERCENTILEs can only take parameters in the range [0, 1]");
  }

  if (!desc) {
    return v;
  }

  // A zero fraction has no sign to negate (-0 == 0), which would drop the
  // descending order. Emit a negative zero so the sign survives to the
  // aggregate bind data.
  if (frac == 0) {
    return Value::DOUBLE(-0.0);
  }

  const auto& type = v.type();
  switch (type.id()) {
    case LogicalTypeId::DECIMAL: {
      // Negate DECIMALs as DECIMAL.
      const auto integral = IntegralValue::Get(v);
      const auto width = DecimalType::GetWidth(type);
      const auto scale = DecimalType::GetScale(type);
      switch (type.InternalType()) {
        case PhysicalType::INT16:
          return Value::DECIMAL(Cast::Operation<hugeint_t, int16_t>(-integral),
                                width, scale);
        case PhysicalType::INT32:
          return Value::DECIMAL(Cast::Operation<hugeint_t, int32_t>(-integral),
                                width, scale);
        case PhysicalType::INT64:
          return Value::DECIMAL(Cast::Operation<hugeint_t, int64_t>(-integral),
                                width, scale);
        case PhysicalType::INT128:
          return Value::DECIMAL(-integral, width, scale);
        default:
          throw InternalException("Unknown DECIMAL type");
      }
    }
    default:
      // Everything else can just be a DOUBLE
      return Value::DOUBLE(-v.GetValue<double>());
  }
}

static void NegatePercentileFractions(ClientContext& context,
                                      std::unique_ptr<Expression>& bound,
                                      bool desc) {
  if (!bound->IsFoldable()) {
    return;
  }

  Value value = ExpressionExecutor::EvaluateScalar(context, *bound);
  if (value.type().id() == LogicalTypeId::LIST && !value.IsNull()) {
    std::vector<Value> values;
    for (const auto& element_val : ListValue::GetChildren(value)) {
      values.push_back(NegatePercentileValue(element_val, desc));
    }
    if (values.empty()) {
      throw BinderException("Empty list in percentile not allowed");
    }
    bound = std::make_unique<BoundConstantExpression>(Value::LIST(values));
  } else {
    bound = std::make_unique<BoundConstantExpression>(
      NegatePercentileValue(value, desc));
  }
}

BindResult BaseSelectBinder::BindAggregate(FunctionExpression& aggr,
                                           const sdb::catalog::Object& func,
                                           idx_t depth) {
  auto count_star = binder.TryRewriteQualifiedCountStar(aggr, nullptr);
  if (count_star) {
    return BindAggregate(downCast<FunctionExpression>(*count_star), func,
                         depth);
  }
  if (inside_try) {
    throw BinderException(
      "aggregates are not allowed inside the TRY expression");
  }
  // PG-compat: report "nested" before the FILTER-specific message. The
  // canonical PG error for `COUNT(x) FILTER (WHERE SUM(y) > 5)` is
  // "aggregate function calls cannot be nested", not the FILTER-specific
  // variant DuckDB introduced.
  if (inside_aggregate) {
    throw BinderException(aggr, "aggregate function calls cannot be nested");
  }
  if (inside_aggregate_filter) {
    throw BinderException(aggr,
                          "aggregate functions are not allowed in FILTER");
  }
  // first bind the child of the aggregate expression (if any)
  this->bound_aggregate = true;
  std::unique_ptr<Expression> bound_filter;
  ErrorData error;

  inside_aggregate_filter = true;
  this->inside_aggregate = true;
  auto initial_bound_column_count = GetBoundColumns().size();
  // Now we bind the filter (if any)
  std::unique_ptr<Expression> bound_filter_child;
  if (aggr.Filter()) {
    bound_filter_child = BindChild(aggr.FilterMutable(), 0, error);
  }
  inside_aggregate_filter = false;

  // Handle ordered-set aggregates by moving the single ORDER BY expression to
  // the front of the children.
  // https://www.postgresql.org/docs/current/functions-aggregate.html#FUNCTIONS-ORDEREDSET-TABLE
  // We also have to handle ORDER BY in the argument list, so note how many
  // arguments we should have and only inject the ordering expression if there
  // are too few.
  idx_t ordered_set_agg = 0;
  bool negate_fractions = false;
  bool orders_input = false;
  if (aggr.OrderBy() && aggr.OrderBy()->orders.size() == 1) {
    const auto& func_name = aggr.FunctionName();
    if (func_name == "mode") {
      ordered_set_agg = 1;
    } else if (func_name == "quantile_cont" || func_name == "quantile_disc") {
      ordered_set_agg = 2;
      negate_fractions = binder.ResolveOrder(aggr.OrderBy()->orders[0]).type ==
                         OrderType::DESCENDING;
      orders_input = aggr.GetArguments().size() < ordered_set_agg ||
                     aggr.GetArguments()[0].GetExpression().Equals(
                       *aggr.OrderBy()->orders[0].expression);
    }
  }

  std::vector<std::unique_ptr<Expression>> bound_arguments;
  for (idx_t i = 0; i < aggr.GetArguments().size(); ++i) {
    auto& child = aggr.GetArgumentsMutable()[i];
    bound_arguments.push_back(
      BindChild(child.GetExpressionMutable(), 0, error));
  }

  // Bind the ORDER BYs, if any
  std::vector<std::unique_ptr<Expression>> bound_orders;
  if (aggr.OrderBy() && !aggr.OrderBy()->orders.empty()) {
    for (auto& order : aggr.OrderByMutable()->orders) {
      if (order.expression->GetExpressionType() ==
          ExpressionType::VALUE_CONSTANT) {
        auto& const_expr = downCast<ConstantExpression>(*order.expression);
        if (const_expr.GetLiteral().kind != LiteralKind::INTEGER) {
          auto order_by_non_integer_literal =
            Settings::Get<OrderByNonIntegerLiteralSetting>(context);
          if (!order_by_non_integer_literal) {
            throw BinderException(
              *order.expression,
              "ORDER BY non-integer literal has no effect.\n* SET "
              "order_by_non_integer_literal=true to "
              "allow this behavior.\n\nPerhaps you misplaced ORDER BY; ORDER "
              "BY must appear "
              "after all regular arguments of the aggregate.");
          }
        }
      }
      bound_orders.push_back(BindChild(order.expression, 0, error));
    }
  }

  if (!error.HasError() && ordered_set_agg && !bound_arguments.empty()) {
    NegatePercentileFractions(
      context, bound_arguments.back(),
      negate_fractions &&
        (orders_input || bound_arguments[0]->Equals(*bound_orders[0])));
  }

  inside_aggregate = false;
  TruncateBoundColumns(initial_bound_column_count);
  if (error.HasError()) {
    // the arguments decided that this level owns the aggregate, so a child that
    // does not bind here is an error
    return BindResult(std::move(error));
  }

  if (aggr.Filter()) {
    bound_filter = BoundCastExpression::AddCastToType(
      binder, std::move(bound_filter_child), LogicalType::BOOLEAN);
  }

  // all children bound successfully - collect them (with their explicit names,
  // if any) into the full argument list. The positional/named split and (for
  // legacy calls) the alias capture are resolved later, per candidate overload.
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments;

  if (ordered_set_agg) {
    const bool order_sensitive = (aggr.FunctionName() == "mode");
    // Inject missing ordering arguments as positional arguments
    if (aggr.GetArguments().size() < ordered_set_agg) {
      for (auto& bound_order : bound_orders) {
        if (order_sensitive) {
          arguments.emplace_back(std::string(), bound_order->Copy());
        } else {
          arguments.emplace_back(std::string(), std::move(bound_order));
        }
      }
    }
    if (!order_sensitive) {
      aggr.OrderByMutable()->orders.clear();
    }
  }

  for (idx_t arg_idx = 0; arg_idx < aggr.GetArgumentsMutable().size();
       arg_idx++) {
    auto& arg = aggr.GetArgumentsMutable()[arg_idx];
    auto bound_arg = std::move(bound_arguments[arg_idx]);
    if (!arg.GetName().empty()) {
      bound_arg->SetAlias(arg.GetName());
    }
    arguments.emplace_back(arg.GetName(), std::move(bound_arg));
  }

  // Bind any sort columns, unless the aggregate is order-insensitive
  std::unique_ptr<BoundOrderModifier> order_bys;
  if (!aggr.OrderBy()->orders.empty()) {
    order_bys = std::make_unique<BoundOrderModifier>();
    for (idx_t order_idx = 0; order_idx < aggr.OrderBy()->orders.size();
         order_idx++) {
      auto order_expr = std::move(bound_orders[order_idx]);
      PushCollation(context, order_expr, order_expr->GetReturnType());
      const auto [type, nulls] =
        binder.ResolveOrder(aggr.OrderBy()->orders[order_idx]);
      order_bys->orders.emplace_back(type, nulls, std::move(order_expr));
    }
  }

  // If the aggregate is DISTINCT then the ORDER BYs need to be functional
  // dependencies of the arguments.
  if (aggr.Distinct() && order_bys) {
    std::vector<std::reference_wrapper<Expression>> arg_refs;
    arg_refs.reserve(arguments.size());
    for (auto& arg : arguments) {
      arg_refs.emplace_back(*arg.second);
    }
    bool in_args = true;
    for (const auto& order_by : order_bys->orders) {
      in_args &= IsFunctionallyDependent(order_by.expression, arg_refs);
    }

    if (!in_args) {
      throw BinderException(
        "In a DISTINCT aggregate, ORDER BY expressions must appear in the "
        "argument list");
    }
  }

  // Bind the function
  FunctionBinder function_binder(binder);
  auto aggregate = function_binder.BindAggregateFunction(
    func, std::move(arguments), error, std::move(bound_filter),
    aggr.Distinct() ? AggregateType::DISTINCT : AggregateType::NON_DISTINCT);
  // No function found, throw an error
  if (!aggregate) {
    error.AddQueryLocation(aggr);
    error.Throw();
  }

  // If the function cannot be used as an aggregate, but can be used as a window
  // function, throw a specific error message
  if (!aggregate->Function().CanAggregate() &&
      aggregate->Function().CanWindow()) {
    auto msg =
      absl::StrCat("Function ", SQLQuotedIdentifier::ToString(func.header.name),
                   " can only be used as a window function");
    error = BinderException(msg);
    error.AddQueryLocation(aggr);
    error.Throw();
  }

  // attach the ORDER BY before the state export: an ordered aggregate's
  // exported type depends on the ORDER BY keys
  aggregate->GetOrderBysMutable() = std::move(order_bys);
  if (aggr.ExportState()) {
    aggregate = ExportAggregateFunction::Bind(std::move(aggregate));
  }

  // check for all the aggregates if this aggregate already exists
  ProjectionIndex aggr_index;
  if (aggregate->IsVolatile()) {
    const auto location = aggr.GetQueryLocation();
    const auto place = aggr.Place();
    for (auto& volatile_aggregate : node.volatile_aggregates) {
      if (volatile_aggregate.location == location &&
          volatile_aggregate.place == place &&
          node.aggregates[volatile_aggregate.index]->Equals(*aggregate)) {
        aggr_index = volatile_aggregate.index;
        break;
      }
    }
    if (!aggr_index.IsValid()) {
      aggr_index =
        ColumnBinding::PushExpression(node.aggregates, std::move(aggregate));
      node.volatile_aggregates.push_back({location, place, aggr_index});
    }
  } else {
    auto entry = node.aggregate_map.find(*aggregate);
    if (entry == node.aggregate_map.end()) {
      // new aggregate: insert into aggregate list
      auto& aggr_ref = *aggregate;
      aggr_index =
        ColumnBinding::PushExpression(node.aggregates, std::move(aggregate));
      node.aggregate_map[aggr_ref] = aggr_index;
    } else {
      // duplicate aggregate: simplify refer to this aggregate
      aggr_index = entry->second;
    }
  }
  auto& bound_aggr = *node.aggregates[aggr_index];

  // now create a column reference referring to the aggregate
  auto colref = std::make_unique<BoundColumnRefExpression>(
    aggr.GetAlias().empty() ? Identifier(bound_aggr.ToString())
                            : aggr.GetAlias(),
    bound_aggr.GetReturnType(), ColumnBinding(node.aggregate_index, aggr_index),
    depth);
  // move the aggregate expression into the set of bound aggregates
  return BindResult(std::move(colref));
}

}  // namespace duckdb
