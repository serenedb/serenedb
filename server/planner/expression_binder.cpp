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

#include "server/planner/expression_binder.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/time/clock.h>

#include <utility>

#include "iresearch/runtime/client_config.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/function/match_recognize.hpp"
#include "server/parser/expression/array_operator.hpp"
#include "server/parser/expression/between.hpp"
#include "server/parser/expression/case.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/collate.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/comparison.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/lambdaref.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/parameter.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"

namespace duckdb {

BindResult::BindResult(irs::pg::SqlErrorData error)
  : error(std::make_unique<irs::pg::SqlErrorData>(std::move(error))) {}

BindResult::BindResult(absl::FunctionRef<void(irs::pg::SqlErrorData&)> fill)
  : BindResult(irs::pg::MakeSqlErrorData(fill)) {}

bool ExpressionBinder::IsArgumentReference(const ColumnRefExpression& col_ref) {
  if (col_ref.IsMacroArgument()) {
    return true;
  }
  return !col_ref.IsQualified() && IsLambdaParameter(col_ref.GetColumnName());
}

static bool GivesText(const BindResult& result) {
  return !result.HasError() &&
         result.expression->GetReturnType().id() == LogicalTypeId::VARCHAR;
}

BindResult ExpressionBinder::BindExpression(
  std::unique_ptr<ParsedExpression>& expr, idx_t depth, bool root_expression) {
  static constexpr idx_t INTERRUPT_INTERVAL = 256;
  StackDepth::Check();
  SDB_IF_FAILURE("slow_expression_bind") {
    absl::SleepFor(absl::Milliseconds(1));
  }
  if (++binds_since_interrupt_check >= INTERRUPT_INTERVAL) {
    binds_since_interrupt_check = 0;
    context.InterruptCheck();
  }

  const auto forgets_texts = [&](auto&& bind) {
    const auto texts = binder.CountTexts();
    auto result = bind();
    if (GivesText(result)) {
      binder.ForgetTextsAfter(texts);
    }
    return result;
  };
  auto& expr_ref = *expr;
  switch (expr_ref.GetExpressionClass()) {
    case ExpressionClass::ARRAY_OPERATOR:
      return BindExpression(downCast<ArrayOperatorExpression>(expr_ref), depth);
    case ExpressionClass::BETWEEN:
      return BindExpression(downCast<BetweenExpression>(expr_ref), depth);
    case ExpressionClass::CASE:
      return forgets_texts([&] {
        return BindExpression(downCast<CaseExpression>(expr_ref), depth);
      });
    case ExpressionClass::CAST: {
      const auto texts = binder.CountTexts();
      auto result = BindExpression(downCast<CastExpression>(expr_ref), depth);
      if (GivesText(result)) {
        binder.CastTextsAfter(texts);
      }
      return result;
    }
    case ExpressionClass::COLLATE:
      return BindExpression(downCast<CollateExpression>(expr_ref), depth);
    case ExpressionClass::COLUMN_REF:
      return BindExpression(downCast<ColumnRefExpression>(expr_ref), depth,
                            root_expression, expr);
    case ExpressionClass::LAMBDA_REF:
      return BindExpression(downCast<LambdaRefExpression>(expr_ref), depth);
    case ExpressionClass::COMPARISON:
      return BindExpression(downCast<ComparisonExpression>(expr_ref), depth);
    case ExpressionClass::CONJUNCTION:
      return BindExpression(downCast<ConjunctionExpression>(expr_ref), depth);
    case ExpressionClass::CONSTANT:
      return BindExpression(downCast<ConstantExpression>(expr_ref), depth);
    case ExpressionClass::DEFAULT:
      return BIND_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("DEFAULT is not allowed in this context"),
                        CURSOR_POS(expr_ref));
    case ExpressionClass::TYPE:
      return BindExpression(downCast<TypeExpression>(expr_ref), depth);
    case ExpressionClass::FUNCTION: {
      auto& function = downCast<FunctionExpression>(expr_ref);
      if (IsUnnestFunction(function.FunctionName())) {
        // special case, not in catalog
        return BindUnnest(function, depth, root_expression);
      }
      if (function.FunctionName() == MATCH_RECOGNIZE_RUNNING_MARKER ||
          function.FunctionName() == MATCH_RECOGNIZE_FINAL_MARKER) {
        // RUNNING and FINAL say how much of a match the call below them reads,
        // and only the MEASURES binder knows what a match is
        return BIND_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("RUNNING and FINAL are only meaningful in the MEASURES of a "
                  "MATCH_RECOGNIZE"),
          CURSOR_POS(function));
      }
      return forgets_texts(
        [&] { return BindExpression(function, depth, expr); });
    }
    case ExpressionClass::LAMBDA: {
      const std::vector<LogicalType> function_child_types;
      return BindExpression(downCast<LambdaExpression>(expr_ref), depth,
                            function_child_types, nullptr, nullptr);
    }
    case ExpressionClass::PATTERN:
      // a row pattern is matched by MATCH_RECOGNIZE rather than evaluated, so
      // it is not an expression anywhere an expression is expected
      return BIND_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                        ERR_MSG("A row pattern is only meaningful in the "
                                "PATTERN clause of MATCH_RECOGNIZE"),
                        CURSOR_POS(expr_ref));
    case ExpressionClass::OPERATOR:
      return forgets_texts([&] {
        return BindExpression(downCast<OperatorExpression>(expr_ref), depth);
      });
    case ExpressionClass::SUBQUERY:
      return BindExpression(downCast<SubqueryExpression>(expr_ref), depth);
    case ExpressionClass::PARAMETER:
      return BindExpression(downCast<ParameterExpression>(expr_ref), depth);
    case ExpressionClass::POSITIONAL_REFERENCE:
      return BindPositionalReference(expr, depth, root_expression);
    case ExpressionClass::STAR:
      return BindStar(downCast<StarExpression>(expr_ref), depth,
                      root_expression);
    case ExpressionClass::WINDOW:
      // a binder that does not handle windows itself reports that they are
      // unsupported here
      return BindUnsupportedExpression(expr_ref, depth, ERRCODE_WINDOWING_ERROR,
                                       UnsupportedWindowMessage());
    default:
      return BIND_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unimplemented expression class in "
                "ExpressionBinder::BindExpression: ",
                magic_enum::enum_name(expr_ref.GetExpressionClass())));
  }
}

BindResult ExpressionBinder::DispatchToScope(
  idx_t scope, std::unique_ptr<ParsedExpression>& expr_ptr, idx_t base_depth) {
  auto result =
    ScopeAt(scope).BindExpression(expr_ptr, base_depth + scope, false);
  if (!result.HasError()) {
    // the reference reaches out of this scope: record it as a correlated column
    // of this binder
    ExtractCorrelatedExpressions(binder, *result.expression);
  }
  return result;
}

BindResult ExpressionBinder::BindInEnclosingScope(
  ColumnRefExpression& col_ref, idx_t depth,
  std::unique_ptr<ParsedExpression>& expr_ptr, ColumnError local_error) {
  auto bind_error = std::move(local_error);
  // the index of a scope is a depth, so a scope pushed or popped while the
  // search is running would shift every index underneath it
  [[maybe_unused]] const auto initial_scope_count = ScopeCount();
  const auto order = SearchOrder(1);
  std::span<const idx_t> scopes{order};
  while (!scopes.empty()) {
    D_ASSERT(ScopeCount() == initial_scope_count);
    auto resolution = ResolveColumn(col_ref, scopes);
    if (!resolution.found) {
      // no scope reaches the name: report it against every scope that was
      // searched
      CombineErrors(col_ref.GetColumnName(), bind_error,
                    std::move(resolution.error));
      break;
    }
    // bind the qualified form the scope produced, so that it is recognised by
    // that scope, e.g. a reference to one of its groups. The original is kept
    // so the search can go on.
    auto original = std::move(expr_ptr);
    if (resolution.qualified) {
      expr_ptr = std::move(resolution.qualified);
    } else {
      expr_ptr = original->Copy();
    }
    auto result = DispatchToScope(resolution.depth, expr_ptr, depth);
    if (!result.HasError()) {
      return result;
    }
    // the scope reaches the name but cannot bind it, e.g. a column shadowing a
    // table alias, so the scopes outside it still get their turn
    expr_ptr = std::move(original);
    bind_error = {.error = std::move(result.error)};
    scopes = scopes.subspan(resolution.place + 1);
  }
  SetLocation(*bind_error.error, col_ref);
  return BindResult(std::move(bind_error.error));
}

std::unique_ptr<Expression> ExpressionBinder::BindChild(
  std::unique_ptr<ParsedExpression>& expr, idx_t depth,
  std::unique_ptr<irs::pg::SqlErrorData>& error) {
  if (!expr) {
    return nullptr;
  }
  auto result = Bind(expr, depth);
  if (result.HasError()) {
    if (!error) {
      error = std::move(result.error);
    }
    return nullptr;
  }
  return std::move(result.expression);
}

void ExpressionBinder::ExtractCorrelatedExpressions(Binder& binder,
                                                    const Expression& expr) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& colref) {
      if (colref.Depth() > 0) {
        binder.AddCorrelatedColumn(CorrelatedColumnInfo(colref));
      }
    });
}

std::unique_ptr<Expression> ExpressionBinder::Bind(
  std::unique_ptr<ParsedExpression>& expr,
  optional_ptr<LogicalType> result_type, bool root_expression) {
  // bind the main expression - a name that reaches out of this scope is
  // resolved where it occurs
  std::unique_ptr<Expression> result;
  try {
    auto bind_result = Bind(expr, 0, root_expression);
    if (bind_result.HasError()) {
      irs::ThrowSqlError(std::move(*bind_result.error));
    }
    result = std::move(bind_result.expression);
  } catch (const irs::ParameterNotResolved&) {
    if (!binder.TryAssumeResultType()) {
      throw;
    }
    result = BoundParameterExpression::OfResult(Identifier{"unknown"},
                                                LogicalTypeId::UNKNOWN);
  }
  if (target_type.id() != LogicalTypeId::INVALID) {
    // the binder has a specific target type: add a cast to that type
    result = BoundCastExpression::AddCastToType(binder, std::move(result),
                                                target_type);
  } else if (result->GetReturnType().id() == LogicalTypeId::UNKNOWN &&
             !binder.TryAssumeResultType()) {
    throw irs::ParameterNotResolved{};
  }
  if (result_type) {
    *result_type = result->GetReturnType();
  }
  return result;
}

static void CarryOver(BindResult& result, QueryLocation location,
                      const Identifier& alias) {
  if (result.HasError()) {
    return;
  }
  result.expression->SetQueryLocation(location);
  if (!alias.empty()) {
    result.expression->SetAlias(alias);
  }
}

BindResult ExpressionBinder::Bind(std::unique_ptr<ParsedExpression>& expr,
                                  idx_t depth, bool root_expression) {
  if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
    auto& column = downCast<ColumnRefExpression>(*expr);
    if (column.MacroParameter().IsValid() || column.IsMacroArgument()) {
      return BindParameter(expr, depth, root_expression);
    }
  }
  const auto location = expr->GetQueryLocation();
  const auto alias = expr->GetAlias();
  auto result = BindExpression(expr, depth, root_expression);
  CarryOver(result, location, alias);
  return result;
}

IRS_NO_INLINE BindResult ExpressionBinder::BindParameter(
  std::unique_ptr<ParsedExpression>& expr, idx_t depth, bool root_expression) {
  const auto location = expr->GetQueryLocation();
  const auto alias = expr->GetAlias();
  auto& column = downCast<ColumnRefExpression>(*expr);
  BindResult result;
  if (column.MacroParameter().IsValid() && !MatchesGroup(*expr)) {
    auto resolution = ResolveMacroParameter(column);
    if (!resolution.found) {
      const auto site = binder.global_binder_state
                          ->macro_parameters[column.MacroParameter().GetIndex()]
                          .site;
      const auto lambdas_of_body = lambda_bindings;
      if (!column.IsMacroArgument()) {
        lambda_bindings = nullptr;
      }
      absl::Cleanup restore = [&] { lambda_bindings = lambdas_of_body; };
      expr = MacroParameterArgument(column);
      const auto written = binder.Inside(site);
      return Bind(expr, depth, root_expression);
    }
    expr = std::move(resolution.qualified);
    result = resolution.depth == 0
               ? BindExpression(expr, depth, root_expression)
               : DispatchToScope(resolution.depth, expr, depth);
    CarryOver(result, location, alias);
    return result;
  }
  if (column.IsMacroArgument() && !column.IsQualified()) {
    const auto& arguments = binder.global_binder_state->bound_macro_arguments;
    if (const auto bound = arguments.find(column.GetColumnName());
        bound != arguments.end()) {
      result = BindResult(BindMacroArgument(bound->second));
      CarryOver(result, location, alias);
      return result;
    }
  }
  result = BindExpression(expr, depth, root_expression);
  CarryOver(result, location, alias);
  return result;
}

BindResult ExpressionBinder::BindUnsupportedExpression(
  ParsedExpression& expr, idx_t depth, int errcode,
  const std::string& message) {
  // we always prefer to throw an error if it occurs in a child expression
  // since that error might be more descriptive
  // bind all children
  std::unique_ptr<irs::pg::SqlErrorData> error;
  ParsedExpressionIterator::EnumerateChildren(
    expr, [&](std::unique_ptr<ParsedExpression>& child) {
      // the children are bound only to surface their errors - the expression
      // itself is unsupported
      (void)BindChild(child, depth, error);
    });
  if (error) {
    return BindResult(std::move(error));
  }
  return BIND_ERROR(ERR_CODE(errcode), ERR_MSG(message), CURSOR_POS(expr));
}

bool ExpressionBinder::IsSelectListSetReturningFunction(
  const Identifier& function_name) {
  // UNNEST is a binder special form with its own dispatch; callers that can
  // encounter it must check IsUnnestFunction before consulting this predicate
  D_ASSERT(!IsUnnestFunction(function_name));
  return function_name == "generate_series";
}

bool ExpressionBinder::IsLambdaParameter(const Identifier& name) const {
  return lambda_bindings &&
         absl::c_any_of(*lambda_bindings, [&](const DummyBinding& lambda) {
           return lambda.FindParameter(name) != nullptr;
         });
}

bool ExpressionBinder::IsPotentialAlias(const ColumnRefExpression& colref) {
  // traditional alias (unqualified), or qualified with table name "alias"
  if (!colref.IsQualified()) {
    return true;
  }
  if (colref.ColumnNames().size() == 2) {
    return colref.ColumnNames()[0] == "alias";
  }
  return false;
}

}  // namespace duckdb
