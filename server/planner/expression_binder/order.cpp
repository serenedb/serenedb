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

#include "server/planner/expression_binder/order.hpp"

#include <limits>
#include <utility>

#include "iresearch/runtime/client_config.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/collate.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/parameter.hpp"
#include "server/parser/expression/positional_reference.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/expression_binder/select_bind_state.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

OrderBinder::OrderBinder(std::vector<std::reference_wrapper<Binder>> binders,
                         SelectBindState& bind_state)
  : binders(std::move(binders)), extra_list(nullptr), bind_state(bind_state) {}
OrderBinder::OrderBinder(std::vector<std::reference_wrapper<Binder>> binders,
                         SelectNode& node, SelectBindState& bind_state)
  : binders(std::move(binders)), bind_state(bind_state) {
  this->extra_list = &node.select_list;
}

std::unique_ptr<Expression> OrderBinder::CreateProjectionReference(
  ParsedExpression& expr, const idx_t index) {
  Identifier alias;
  if (extra_list && index < extra_list->size()) {
    alias = extra_list->at(index)->GetAlias();
  } else {
    if (!expr.GetAlias().empty()) {
      alias = expr.GetAlias();
    }
  }
  auto result =
    std::make_unique<BoundConstantExpression>(Value::UBIGINT(index));
  result->SetAlias(std::move(alias));
  result->SetQueryLocation(expr.GetQueryLocation());
  return std::move(result);
}

std::unique_ptr<Expression> OrderBinder::CreateExtraReference(
  std::unique_ptr<ParsedExpression> expr) {
  if (!extra_list) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("CreateExtraReference called without extra_list"));
  }
  bind_state.projection_map[*expr] = extra_list->size();
  auto result = CreateProjectionReference(*expr, extra_list->size());
  extra_list->push_back(std::move(expr));
  return result;
}

optional_idx OrderBinder::TryGetProjectionReference(
  ParsedExpression& expr) const {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::CONSTANT: {
      auto& constant = downCast<ConstantExpression>(expr);
      // ORDER BY a constant
      int64_t order_value;
      if (!constant.GetLiteral().TryGetInt64(order_value)) {
        // non-integral expression
        // ORDER BY <constant> has no effect
        // this is disabled by default (matching Postgres) - but we can control
        // this with a setting
        auto order_by_non_integer_literal =
          Settings::Get<OrderByNonIntegerLiteralSetting>(
            binders[0].get().context);
        if (!order_by_non_integer_literal) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_SYNTAX_ERROR),
            ERR_MSG(
              query_component,
              " non-integer literal has no effect.\n* SET "
              "order_by_non_integer_literal=true to allow this behavior."),
            CURSOR_POS(expr));
        }
        break;
      }
      if (order_value <= 0) {
        return static_cast<idx_t>(std::numeric_limits<int64_t>::max());
      }
      binders[0].get().NotePositions(bind_state.sources,
                                     static_cast<idx_t>(order_value));
      return static_cast<idx_t>(order_value - 1);
    }
    case ExpressionClass::COLUMN_REF: {
      auto& colref = downCast<ColumnRefExpression>(expr);
      if (!ExpressionBinder::IsPotentialAlias(colref)) {
        break;
      }
      auto& binder = binders[0].get();
      auto output = bind_state.FindOutputExactly(binder, colref);
      if (!output && (!extra_list || colref.IsQualified() ||
                      !binder.bind_context.Knows(colref.GetColumnName()))) {
        output = bind_state.FindOutput(binder, colref);
      }
      return output ? optional_idx(output.position) : optional_idx();
    }
    case ExpressionClass::POSITIONAL_REFERENCE: {
      auto& posref = downCast<PositionalReferenceExpression>(expr);
      return bind_state.ItemAt(binders[0], posref.Index() - 1);
    }
    default:
      break;
  }
  return optional_idx();
}

void OrderBinder::SetQueryComponent(std::string component) {
  if (component.empty()) {
    query_component = "ORDER BY";
  } else {
    query_component = std::move(component);
  }
}

std::unique_ptr<Expression> OrderBinder::CreateTarget(
  ParsedExpression& expr, std::string_view collation) const {
  const auto index = TryGetProjectionReference(expr);
  if (!index.IsValid()) {
    return nullptr;
  }
  const bool by_number = expr.GetExpressionClass() == ExpressionClass::CONSTANT;
  child_list_t<Value> values;
  values.emplace_back(by_number ? kPosition : kItem,
                      Value::UBIGINT(index.GetIndex()));
  values.emplace_back("collation", Value(collation));
  auto result =
    std::make_unique<BoundConstantExpression>(Value::STRUCT(std::move(values)));
  result->SetAlias(expr.GetAlias());
  result->SetQueryLocation(expr.GetQueryLocation());
  return std::move(result);
}

std::unique_ptr<Expression> OrderBinder::Bind(
  std::unique_ptr<ParsedExpression> expr) {
  // in the ORDER BY clause we do not bind children
  // we bind ONLY to the select list
  // if there is no matching entry in the SELECT list already, we add the
  // expression to the SELECT list and refer the new expression the new entry
  // will then be bound later during the binding of the SELECT list we also
  // don't do type resolution here: this only happens after the SELECT list has
  // been bound
  switch (expr->GetExpressionClass()) {
    case ExpressionClass::CONSTANT: {
      // ORDER BY constant
      // is the ORDER BY expression a constant integer? (e.g. ORDER BY 1)
      return CreateTarget(*expr, {});
    }
    case ExpressionClass::COLUMN_REF:
    case ExpressionClass::POSITIONAL_REFERENCE: {
      // COLUMN REF expression
      // check if we can bind it to an alias in the select list
      auto index = TryGetProjectionReference(*expr);
      if (index.IsValid()) {
        return CreateProjectionReference(*expr, index.GetIndex());
      }
      break;
    }
    case ExpressionClass::PARAMETER: {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Parameter not supported in ", query_component, " clause"),
        CURSOR_POS(*expr));
    }
    case ExpressionClass::COLLATE: {
      auto& collation = downCast<CollateExpression>(*expr);
      if (auto target =
            CreateTarget(*collation.ChildMutable(), collation.Collation())) {
        return target;
      }
      break;
    }
    default:
      break;
  }
  // general case
  // first bind the table names of this entry
  for (auto& binder : binders) {
    ExpressionBinder::QualifyColumnNames(binder.get(), expr);
  }
  // first check if the ORDER BY clause already points to an entry in the
  // projection list
  auto entry = bind_state.projection_map.find(*expr);
  if (entry != bind_state.projection_map.end()) {
    if (entry->second == DConstants::INVALID_INDEX) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_AMBIGUOUS_COLUMN),
                      ERR_MSG("Ambiguous reference to column"));
    }
    // there is a matching entry in the projection list
    // just point to that entry
    if (auto recorder = binders[0].get().GetRecorder()) {
      recorder->SameAs(*expr, entry->first.get());
    }
    bind_state.NoteItem(binders[0], entry->second);
    return CreateProjectionReference(*expr, entry->second);
  }
  if (!extra_list) {
    // no extra list specified: we cannot push an extra ORDER BY clause
    THROW_SQL_ERROR(
      ERR_CODE(expr->GetExpressionClass() == ExpressionClass::COLUMN_REF
                 ? ERRCODE_UNDEFINED_COLUMN
                 : ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Could not ORDER BY column \"", expr->ToString(),
              "\": add the expression/function to every SELECT, or move the "
              "UNION into a FROM clause."),
      CURSOR_POS(*expr));
  }
  // otherwise we need to push the ORDER BY entry into the select list
  return CreateExtraReference(std::move(expr));
}

}  // namespace duckdb
