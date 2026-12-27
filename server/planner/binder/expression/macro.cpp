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

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <memory>
#include <span>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/binder_exception.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/kind.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/parser/expression/case.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/positional_reference.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/keyword_reference.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/result_modifier.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/empty.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/body_error.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression/subquery.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/expression_binder/select_bind_state.hpp"
#include "server/planner/operator/secure_view.hpp"
#include "server/planner/routine.hpp"
#include "server/planner/routine_body.hpp"

namespace duckdb {
namespace {

using sdb::catalog::FunctionDefinition;
using sdb::catalog::Kind;
using sdb::catalog::Object;

constexpr idx_t MAX_ARGUMENT_LITERAL_SIZE = 1 << 12;

bool HasNamedType(const LogicalType& type) {
  return TypeVisitor::Contains(
    type, [](const LogicalType& part) { return part.IsNamed(); });
}

bool IsTrivialMacroArgument(const ParsedExpression& argument) {
  switch (argument.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF: {
      auto& column = downCast<ColumnRefExpression>(argument);
      return column.IsQualified() || !column.IsMacroArgument();
    }
    case ExpressionClass::CONSTANT:
    case ExpressionClass::LAMBDA_REF:
    case ExpressionClass::PARAMETER:
    case ExpressionClass::STAR:
    case ExpressionClass::LAMBDA:
    case ExpressionClass::DEFAULT:
      return true;
    case ExpressionClass::CAST:
      return downCast<CastExpression>(argument).Child().GetExpressionClass() ==
             ExpressionClass::CONSTANT;
    case ExpressionClass::FUNCTION: {
      auto& function = downCast<FunctionExpression>(argument);
      return function.FunctionName() == "struct_pack" &&
             absl::c_all_of(
               function.GetArguments(), [](const FunctionArgument& field) {
                 return field.GetExpression().GetExpressionClass() ==
                        ExpressionClass::COLUMN_REF;
               });
    }
    default:
      return false;
  }
}

void ResolvePositionalReferences(std::unique_ptr<ParsedExpression>& expr,
                                 BindContext& bind_context) {
  switch (expr->GetExpressionClass()) {
    case ExpressionClass::POSITIONAL_REFERENCE: {
      auto column = bind_context.PositionToColumn(
        downCast<PositionalReferenceExpression>(*expr));
      column->SetAlias(expr->GetAlias());
      column->SetQueryLocation(expr->GetQueryLocation());
      expr = std::move(column);
      return;
    }
    case ExpressionClass::SUBQUERY:
      return;
    default:
      ParsedExpressionIterator::EnumerateChildren(
        *expr, [&](std::unique_ptr<ParsedExpression>& child) {
          ResolvePositionalReferences(child, bind_context);
        });
      return;
  }
}

optional_ptr<const ParsedExpression> SingleItemOf(
  const ParsedExpression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::SUBQUERY) {
    return nullptr;
  }
  auto& subquery = downCast<SubqueryExpression>(expr);
  auto& node = *subquery.Subquery()->node;
  if (subquery.GetSubqueryType() != SubqueryType::SCALAR ||
      node.type != QueryNodeType::SELECT_NODE) {
    return nullptr;
  }
  auto& select = downCast<SelectNode>(node);
  if (!select.cte_map.map.empty() || select.select_list.size() != 1 ||
      !select.modifiers.empty() ||
      select.from_table->type != TableReferenceType::EMPTY_FROM ||
      select.where_clause || !select.groups.group_expressions.empty() ||
      !select.groups.grouping_sets.empty() || select.having || select.qualify ||
      select.sample ||
      select.aggregate_handling != AggregateHandling::STANDARD_HANDLING) {
    return nullptr;
  }
  return *select.select_list[0];
}

std::unique_ptr<ParsedExpression> InvokeOver(
  std::vector<std::string> names, std::unique_ptr<ParsedExpression> body,
  std::vector<std::unique_ptr<ParsedExpression>> values) {
  auto alias = body->GetAlias();
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  arguments.reserve(values.size() + 1);
  arguments.push_back(
    std::make_unique<LambdaExpression>(std::move(names), std::move(body)));
  std::move(values.begin(), values.end(), std::back_inserter(arguments));
  auto invoke = FunctionExpression::Builtin("invoke", std::move(arguments));
  invoke->SetAlias(std::move(alias));
  return invoke;
}

bool ReferencesColumn(
  std::unique_ptr<ParsedExpression>& expr,
  const std::function<bool(const ColumnRefExpression&)>& matches) {
  if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
    return matches(downCast<ColumnRefExpression>(*expr));
  }
  bool found = false;
  auto visit = [&](std::unique_ptr<ParsedExpression>& child) {
    found = found || ReferencesColumn(child, matches);
  };
  if (expr->GetExpressionClass() == ExpressionClass::SUBQUERY) {
    ParsedExpressionIterator::EnumerateQueryNodeChildren(
      *downCast<SubqueryExpression>(*expr).SubqueryMutable()->node, visit);
  }
  ParsedExpressionIterator::EnumerateChildren(*expr, visit);
  return found;
}

optional_idx ParameterPosition(const ColumnRefExpression& column_ref,
                               DummyBinding& parameters) {
  auto& names = column_ref.ColumnNames();
  if (names.size() == 2 && names[0].StartsWith(DummyBinding::DUMMY_NAME) &&
      parameters.FindParameter(column_ref, 1)) {
    return 1;
  }
  if (names.size() > 1 && parameters.IsQualifier(column_ref) &&
      parameters.FindParameter(column_ref, 1)) {
    return 1;
  }
  if (parameters.FindParameter(column_ref, 0)) {
    return 0;
  }
  return optional_idx();
}

bool IsWritten(const ColumnRefExpression& column) {
  return column.IsMacroArgument() && column.MacroParameter().IsValid();
}

bool NamesColumn(const ParsedExpression& argument, const Identifier& name,
                 const std::vector<MacroParameterReference>& written) {
  bool found = false;
  ParsedExpressionIterator::VisitExpressionClass(
    argument, ExpressionClass::COLUMN_REF, [&](const ParsedExpression& child) {
      auto& column = downCast<ColumnRefExpression>(child);
      found =
        found ||
        (IsWritten(column)
           ? NamesColumn(*written[column.MacroParameter().GetIndex()].argument,
                         name, written)
           : !column.resolved &&
               absl::EqualsIgnoreCase(column.ColumnNames().front(), name));
    });
  ParsedExpressionIterator::VisitExpressionClass(
    argument, ExpressionClass::FUNCTION, [&](const ParsedExpression& child) {
      auto& call = downCast<FunctionExpression>(child).GetQualifiedName();
      found = found || absl::EqualsIgnoreCase(
                         call.place.empty() ? call.schema : call.place, name);
    });
  return found;
}

void RenameCaught(
  LambdaExpression& lambda,
  const std::vector<std::unique_ptr<ParsedExpression>>& arguments,
  const std::vector<MacroParameterReference>& written) {
  for (auto& name : lambda.ParameterNames()) {
    if (absl::c_any_of(arguments,
                       [&](const std::unique_ptr<ParsedExpression>& argument) {
                         return NamesColumn(*argument, name, written);
                       })) {
      lambda.RenameParameter(
        name, Identifier(absl::StrCat("0_", name.GetIdentifierName())));
    }
  }
}

[[noreturn]] void ThrowNotOfBody(Binder& binder,
                                 std::span<const Identifier> column) {
  if (column.size() == 1) {
    throw BinderException::ColumnNotFound(column.front(), {}, false);
  }
  const auto table =
    column.first(std::min<size_t>(column.size() - 1, kTableNameParts));
  BindContext{binder}.NotFound(QualifiedNameView{table}).Throw();
}

bool FindsColumns(ExpressionBinder& caller, ParsedExpression& argument,
                  std::vector<identifier_set_t>& lambda_params) {
  switch (argument.GetExpressionClass()) {
    case ExpressionClass::SUBQUERY:
      return true;
    case ExpressionClass::COLUMN_REF: {
      auto& column = downCast<ColumnRefExpression>(argument);
      return caller.BindsAnywhere(column) ||
             column.MacroParameter().IsValid() || IsKeyword(column) ||
             LambdaExpression::IsLambdaParameter(lambda_params, column) ||
             caller.ResolveColumn(column, caller.SearchOrder(0), false).found;
    }
    case ExpressionClass::LAMBDA: {
      auto& lambda = downCast<LambdaExpression>(argument);
      lambda_params.push_back(lambda.ParameterNames());
      const bool found =
        FindsColumns(caller, *lambda.RightMutable(), lambda_params);
      lambda_params.pop_back();
      return found;
    }
    default:
      break;
  }
  bool found = true;
  ParsedExpressionIterator::EnumerateChildren(
    argument, [&](ParsedExpression& child) {
      found = found && FindsColumns(caller, child, lambda_params);
    });
  return found;
}

bool FindsColumns(ExpressionBinder& caller, ParsedExpression& argument) {
  std::vector<identifier_set_t> lambda_params;
  return FindsColumns(caller, argument, lambda_params);
}

template<typename Matches>
bool HasCall(const ParsedExpression& expr, const Matches& matches) {
  if (expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
      matches(downCast<FunctionExpression>(expr))) {
    return true;
  }
  bool found = false;
  ParsedExpressionIterator::EnumerateChildren(
    expr, [&](const ParsedExpression& child) {
      found = found || HasCall(child, matches);
    });
  return found;
}

bool ContainsSubquery(const ParsedExpression& expr) {
  bool found = false;
  ParsedExpressionIterator::VisitExpressionClass(
    expr, ExpressionClass::SUBQUERY,
    [&](const ParsedExpression&) { found = true; });
  return found;
}

bool ContainsBoundSubquery(const Expression& expr) {
  bool found = expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY;
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    found = found || ContainsBoundSubquery(child);
  });
  return found;
}

void ShiftCorrelation(Expression& expr, idx_t levels) {
  D_ASSERT(expr.GetExpressionClass() != ExpressionClass::BOUND_SUBQUERY);
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    downCast<BoundColumnRefExpression>(expr).DepthMutable() += levels;
  }
  ExpressionIterator::EnumerateChildren(
    expr, [&](Expression& child) { ShiftCorrelation(child, levels); });
}

std::unique_ptr<SubqueryRef> ValuesTable(
  const Identifier& alias, const std::vector<Identifier>& names,
  std::vector<std::unique_ptr<ParsedExpression>> values) {
  auto node = std::make_unique<SelectNode>();
  node->from_table = std::make_unique<EmptyTableRef>();
  node->select_list.reserve(values.size());
  for (idx_t i = 0; i < values.size(); i++) {
    values[i]->SetAlias(names[i]);
    node->select_list.push_back(std::move(values[i]));
  }
  return std::make_unique<SubqueryRef>(
    std::make_unique<SelectStatement>(std::move(node)), alias);
}

std::unique_ptr<ParsedExpression> RowOfCall(
  const Object& function, idx_t positional, const DummyBinding& binding,
  std::vector<std::unique_ptr<ParsedExpression>>& arguments) {
  std::vector<FunctionArgument> passed;
  passed.reserve(arguments.size());
  for (idx_t i = 0; i < arguments.size(); i++) {
    if (i < positional) {
      passed.emplace_back(std::move(arguments[i]));
    } else {
      passed.emplace_back(binding.GetColumnNames()[i], std::move(arguments[i]));
    }
  }
  auto call = std::make_unique<FunctionExpression>(
    Identifier(function.header.name), std::move(passed));
  call->reference.oid = function.header.oid;
  const Identifier alias("0_row");
  auto row = std::make_unique<TableFunctionRef>();
  row->function = std::move(call);
  row->alias = alias;
  row->in_select_list = true;
  auto subquery = SubqueryExpression::Scalar(SelectNode::Of(
    std::make_unique<ColumnRefExpression>(alias), std::move(row)));
  subquery->SetPerCall();
  return std::move(subquery);
}

bool IsExactType(const LogicalType& result) {
  return result.IsValid() &&
         !TypeVisitor::Contains(result, [](const LogicalType& type) {
           switch (type.id()) {
             case LogicalTypeId::INVALID:
             case LogicalTypeId::SQLNULL:
             case LogicalTypeId::UNKNOWN:
             case LogicalTypeId::ANY:
             case LogicalTypeId::TEMPLATE:
             case LogicalTypeId::UNBOUND:
             case LogicalTypeId::DECIMAL:
             case LogicalTypeId::TIMESTAMP:
             case LogicalTypeId::TIMESTAMP_SEC:
             case LogicalTypeId::TIMESTAMP_MS:
             case LogicalTypeId::TIMESTAMP_NS:
               return true;
             default:
               return false;
           }
         });
}

bool NamesOnlyParameters(ParsedExpression& expr, DummyBinding& parameters,
                         std::vector<identifier_set_t>& lambda_params,
                         bool& names_parameter) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::SUBQUERY:
      return true;
    case ExpressionClass::COLUMN_REF: {
      auto& column_ref = downCast<ColumnRefExpression>(expr);
      if (LambdaExpression::IsLambdaParameter(lambda_params, column_ref)) {
        return true;
      }
      const bool parameter =
        ParameterPosition(column_ref, parameters).IsValid();
      names_parameter |= parameter;
      return parameter;
    }
    case ExpressionClass::LAMBDA: {
      auto& lambda = downCast<LambdaExpression>(expr);
      lambda_params.push_back(lambda.ParameterNames());
      const bool only = NamesOnlyParameters(*lambda.RightMutable(), parameters,
                                            lambda_params, names_parameter);
      lambda_params.pop_back();
      return only;
    }
    default:
      break;
  }
  bool only = true;
  ParsedExpressionIterator::EnumerateChildren(
    expr, [&](ParsedExpression& child) {
      only = NamesOnlyParameters(child, parameters, lambda_params,
                                 names_parameter) &&
             only;
    });
  return only;
}

const MacroParameterUse* UseOf(const MacroBodyUse& use,
                               const FunctionArgument& argument,
                               idx_t position) {
  if (argument.HasName()) {
    const auto match = FindName(use.names, argument.GetName());
    if (!match) {
      return nullptr;
    }
    position = match.position;
  }
  if (position >= use.names.size()) {
    return nullptr;
  }
  const auto found = use.parameters.find(use.names[position]);
  return found == use.parameters.end() ? nullptr : &found->second;
}

bool Accepts(const MacroBodyUse& use, const FunctionExpression& function) {
  const auto& arguments = function.GetArguments();
  return arguments.size() <= use.parameters.size() &&
         absl::c_all_of(arguments, [&](const FunctionArgument& argument) {
           return !argument.HasName() || UseOf(use, argument, 0);
         });
}

bool AggregatesOnlyParameters(ParsedExpression& expr, DummyBinding& parameters,
                              std::vector<identifier_set_t>& lambda_params) {
  bool names_parameter = false;
  return NamesOnlyParameters(expr, parameters, lambda_params,
                             names_parameter) &&
         names_parameter;
}

void PutWindowOver(std::unique_ptr<ParsedExpression>& aggregate,
                   std::unique_ptr<ParsedExpression> window) {
  auto& call = downCast<FunctionExpression>(*aggregate);
  auto& over = downCast<WindowExpression>(*window);
  over.SetQualifiedName(call.GetQualifiedName());
  over.reference = call.reference;
  over.node = call.node;
  over.GetArgumentsMutable() = std::move(call.GetArgumentsMutable());
  if (!over.Distinct()) {
    over.DistinctMutable() = call.Distinct();
  }
  over.FilterMutable() = ConjunctionExpression::Conjoin(
    std::move(over.FilterMutable()), std::move(call.FilterMutable()));
  if (auto& order = call.OrderByMutable(); order && !order->orders.empty()) {
    over.ArgOrdersMutable() = std::move(order->orders);
  }
  aggregate = std::move(window);
}

}  // namespace

MacroFunctionLookup ExpressionBinder::LookupMacroFunction(
  const FunctionExpression& function) {
  auto& name = function.FunctionName();
  if (IsUnnestFunction(name) || IsSelectListSetReturningFunction(name)) {
    return {MacroFunctionKind::SET_RETURNING, {}};
  }
  auto found = binder.FindFunctions(function);
  if (found.function) {
    switch (found.function->header.kind) {
      case Kind::ScalarFunction: {
        const auto& overloads =
          found.function->As<sdb::catalog::ScalarFunctionDefinition>()
            .functions.functions;
        const bool is_volatile =
          absl::c_any_of(overloads, [](const auto& overload) {
            return overload->GetStability() == FunctionStability::VOLATILE;
          });
        return {is_volatile ? MacroFunctionKind::VOLATILE_FUNCTION
                            : MacroFunctionKind::FUNCTION,
                {}};
      }
      case Kind::Aggregate:
        return {MacroFunctionKind::AGGREGATE, {}};
      default:
        return {};
    }
  }
  auto& routines = found.routines;
  routines.erase(
    std::remove_if(routines.begin(), routines.end(),
                   [](const Object* routine) {
                     return ReturnsSet(routine->As<FunctionDefinition>());
                   }),
    routines.end());
  if (routines.empty()) {
    return {};
  }
  return {MacroFunctionKind::MACRO, std::move(routines)};
}

void ExpressionBinder::AnalyzeMacroBody(
  ParsedExpression& expr, bool shareable, bool aggregated, bool in_subquery,
  std::vector<identifier_set_t>& lambda_params, DummyBinding& parameters,
  MacroBodyUse& use) {
  auto analyze = [&](ParsedExpression& child, bool child_shareable,
                     bool child_aggregated) {
    AnalyzeMacroBody(child, child_shareable, child_aggregated, in_subquery,
                     lambda_params, parameters, use);
  };
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF: {
      auto& column_ref = downCast<ColumnRefExpression>(expr);
      if (LambdaExpression::IsLambdaParameter(lambda_params, column_ref)) {
        return;
      }
      auto position = ParameterPosition(column_ref, parameters);
      if (!position.IsValid()) {
        return;
      }
      auto parameter = use.parameters.find(
        *parameters.FindParameter(column_ref, position.GetIndex()));
      if (parameter == use.parameters.end()) {
        return;
      }
      parameter->second.references++;
      parameter->second.shareable &= shareable;
      parameter->second.aggregated |= aggregated;
      parameter->second.caller_aggregated |= aggregated && !in_subquery;
      parameter->second.caller_plain |= !aggregated || in_subquery;
      for (auto& names : lambda_params) {
        parameter->second.lambda_names.insert(names.begin(), names.end());
      }
      return;
    }
    case ExpressionClass::FUNCTION: {
      auto& function = downCast<FunctionExpression>(expr);
      UnfoldParameterDotCall(function, parameters);
      const auto lookup = LookupMacroFunction(function);
      sdb::catalog::Functions overloads;
      switch (lookup.kind) {
        case MacroFunctionKind::FUNCTION:
          break;
        case MacroFunctionKind::VOLATILE_FUNCTION:
          use.is_volatile = true;
          break;
        case MacroFunctionKind::MACRO:
          for (const auto* overload : lookup.overloads) {
            auto& overload_use = GetMacroBodyUse(*overload);
            use.is_volatile |= overload_use.is_volatile;
            use.lambda_body &= overload_use.lambda_body;
            use.level_independent &= overload_use.level_independent;
            use.subquery |= overload_use.subquery;
            if (Accepts(overload_use, function)) {
              overloads.push_back(overload);
              use.aggregates |= !in_subquery && overload_use.aggregates;
              use.has_window |= !in_subquery && overload_use.has_window;
              use.returns_set |= !in_subquery && overload_use.returns_set;
            }
          }
          if (overloads.empty()) {
            shareable = false;
          }
          break;
        case MacroFunctionKind::AGGREGATE:
          aggregated = aggregated || AggregatesOnlyParameters(expr, parameters,
                                                              lambda_params);
          use.aggregates |= !in_subquery;
          use.lambda_body = false;
          use.level_independent = false;
          shareable = false;
          break;
        case MacroFunctionKind::SET_RETURNING:
          use.returns_set |= !in_subquery;
          [[fallthrough]];
        case MacroFunctionKind::OTHER:
          use.lambda_body = false;
          use.level_independent = false;
          shareable = false;
          break;
      }
      idx_t position = 0;
      for (auto& argument : function.GetArgumentsMutable()) {
        auto& child = *argument.GetExpressionMutable();
        bool child_shareable = shareable;
        bool inner_aggregated = false;
        for (const auto* overload : overloads) {
          const auto* parameter =
            UseOf(GetMacroBodyUse(*overload), argument, position);
          child_shareable &= parameter && parameter->shareable;
          inner_aggregated |= parameter && parameter->aggregated;
        }
        if (!argument.HasName()) {
          position++;
        }
        const bool child_aggregated =
          aggregated ||
          (inner_aggregated &&
           AggregatesOnlyParameters(child, parameters, lambda_params));
        analyze(child, child_shareable, child_aggregated);
      }
      if (function.Filter()) {
        analyze(*function.FilterMutable(), false, aggregated);
      }
      if (function.OrderBy()) {
        for (auto& order : function.OrderByMutable()->orders) {
          analyze(*order.expression, false, aggregated);
        }
      }
      return;
    }
    case ExpressionClass::LAMBDA: {
      auto& lambda = downCast<LambdaExpression>(expr);
      lambda_params.push_back(lambda.ParameterNames());
      analyze(*lambda.RightMutable(), shareable, aggregated);
      lambda_params.pop_back();
      return;
    }
    case ExpressionClass::SUBQUERY: {
      use.lambda_body = false;
      use.subquery = true;
      auto& subquery = downCast<SubqueryExpression>(expr).Subquery();
      const auto level_independent = use.level_independent;
      ParsedExpressionIterator::EnumerateQueryNodeChildren(
        *subquery->node, [&](std::unique_ptr<ParsedExpression>& child) {
          AnalyzeMacroBody(*child, false, false, true, lambda_params,
                           parameters, use);
        });
      use.level_independent = level_independent;
      ParsedExpressionIterator::EnumerateChildren(
        expr,
        [&](ParsedExpression& child) { analyze(child, false, aggregated); });
      return;
    }
    case ExpressionClass::WINDOW:
      use.has_window |= !in_subquery;
      [[fallthrough]];
    case ExpressionClass::STAR:
      use.lambda_body = false;
      use.level_independent = false;
      ParsedExpressionIterator::EnumerateChildren(
        expr,
        [&](ParsedExpression& child) { analyze(child, false, aggregated); });
      return;
    case ExpressionClass::CASE: {
      auto& case_expr = downCast<CaseExpression>(expr);
      for (idx_t check = 1;
           case_expr.Operand() && check < case_expr.CaseChecks().size();
           check++) {
        analyze(*case_expr.OperandMutable(), shareable, aggregated);
      }
      ParsedExpressionIterator::EnumerateChildren(
        expr, [&](ParsedExpression& child) {
          analyze(child, shareable, aggregated);
        });
      return;
    }
    default:
      ParsedExpressionIterator::EnumerateChildren(
        expr, [&](ParsedExpression& child) {
          analyze(child, shareable, aggregated);
        });
      return;
  }
}

const MacroBodyUse& ExpressionBinder::GetMacroBodyUse(const Object& function) {
  auto& scope = binder.ScopeOf(function);
  const auto [cached, is_new] =
    scope.uses.try_emplace(function.definition.get());
  auto& use = cached->second;
  if (!is_new) {
    return use;
  }
  std::vector<std::unique_ptr<ParsedExpression>> arguments;
  const auto binding = BindParameters(function, arguments);
  auto& parameters = *binding;
  use.is_volatile = true;
  use.lambda_body = false;
  use.level_independent = false;
  use.subquery = true;
  use.query_body = true;
  use.names = parameters.GetColumnNames();

  const auto inside = binder.Inside(scope);
  const auto body = [&]() -> optional_ptr<const RoutineBody> {
    try {
      return RoutineBody::Of(function);
    } catch (const std::exception&) {
      return nullptr;
    }
  }();
  if (!body || !body->expression) {
    return use;
  }
  const auto analyze = [&](const ParsedExpression& expression,
                           bool query_body) {
    MacroBodyUse result;
    result.names = use.names;
    result.query_body = query_body;
    result.body = &expression;
    for (auto& parameter : result.names) {
      result.parameters[parameter];
    }
    auto copy = expression.Copy();
    QualifyParameters(binder, parameters, copy);
    std::vector<identifier_set_t> lambda_params;
    AnalyzeMacroBody(*copy, true, false, false, lambda_params, parameters,
                     result);
    return result;
  };
  const auto item = SingleItemOf(*body->expression);
  if (item && !(body->from_query && ContainsSubquery(*item))) {
    auto result = analyze(*item, false);
    if (result.level_independent) {
      result.select_item = body->from_query ? nullptr : item.get();
      use = std::move(result);
      return use;
    }
  }
  use = analyze(*body->expression, body->from_query);
  if (!use.level_independent && !IsMacro(function.As<FunctionDefinition>())) {
    auto query = SubqueryExpression::Scalar(SelectNode::Of(
      body->expression->Copy(), std::make_unique<EmptyTableRef>()));
    use = analyze(*query, true);
    use.as_query = std::move(query);
  }
  return use;
}

void ExpressionBinder::ShareAliasReferences(
  std::unique_ptr<ParsedExpression>& expr, SelectBindState& bind_state) {
  std::vector<Identifier> names;
  ParsedExpressionIterator::VisitExpressionClass(
    *expr, ExpressionClass::COLUMN_REF, [&](const ParsedExpression& child) {
      auto& column_ref = downCast<ColumnRefExpression>(child);
      auto& name = column_ref.GetColumnName();
      if (!column_ref.IsQualified() && bind_state.alias_map.Contains(name) &&
          !absl::c_linear_search(names, name)) {
        names.push_back(name);
      }
    });
  if (names.empty()) {
    return;
  }
  DummyBinding aliases(
    std::vector<LogicalType>(names.size(), LogicalType::UNKNOWN), names,
    std::string());
  MacroBodyUse use;
  for (auto& name : names) {
    use.parameters[name];
  }
  std::vector<identifier_set_t> lambda_params;
  AnalyzeMacroBody(*expr, true, false, false, lambda_params, aliases, use);
  if (!use.lambda_body) {
    return;
  }
  std::vector<Identifier> shared;
  for (auto& name : names) {
    auto& parameter = use.parameters[name];
    if (parameter.references < 2 || !parameter.shareable) {
      continue;
    }
    bool captured = false;
    auto& aliased =
      *bind_state
         .original_expressions[bind_state.alias_map.FindExactly(name).position];
    ParsedExpressionIterator::VisitExpressionClass(
      aliased, ExpressionClass::COLUMN_REF, [&](const ParsedExpression& child) {
        auto& column_name =
          downCast<ColumnRefExpression>(child).GetColumnName();
        captured |= parameter.lambda_names.count(column_name) > 0;
      });
    if (!captured) {
      shared.push_back(name);
    }
  }
  if (shared.empty()) {
    return;
  }
  std::vector<std::string> parameter_names;
  std::vector<std::unique_ptr<ParsedExpression>> references;
  for (idx_t i = 0; i < shared.size(); i++) {
    parameter_names.push_back(absl::StrCat(
      "0_alias_", binder.global_binder_state->shared_macro_arguments++));
    references.push_back(std::make_unique<ColumnRefExpression>(
      Identifier(parameter_names.back())));
  }
  DummyBinding binding(
    std::vector<LogicalType>(shared.size(), LogicalType::UNKNOWN), shared,
    std::string());
  binding.arguments = &references;
  auto outer_binding = macro_binding;
  macro_binding = &binding;
  ReplaceMacroParameters(expr, lambda_params);
  macro_binding = outer_binding;
  std::vector<std::unique_ptr<ParsedExpression>> values;
  values.reserve(shared.size());
  for (auto& name : shared) {
    values.push_back(std::make_unique<ColumnRefExpression>(name));
  }
  expr =
    InvokeOver(std::move(parameter_names), std::move(expr), std::move(values));
}

BindResult ExpressionBinder::BindMacroArgumentType(
  std::unique_ptr<ParsedExpression>& argument, idx_t depth) {
  auto& probing = binder.global_binder_state->macro_type_probing;
  probing++;
  absl::Cleanup end_probe = [&probing] { probing--; };
  return Bind(argument, depth);
}

std::vector<bool> ExpressionBinder::MacroArgumentsBindInPlace(
  FunctionExpression& function, std::span<const Object* const> overloads,
  std::vector<std::optional<MacroArgumentScan>>& scans) {
  std::vector<bool> result;
  if (!TakesTypes(overloads)) {
    return result;
  }
  auto& arguments = function.GetArgumentsMutable();
  result.reserve(arguments.size());
  idx_t position = 0;
  for (idx_t i = 0; i < arguments.size(); i++) {
    auto& expression = *arguments[i].GetExpressionMutable();
    const bool named = arguments[i].HasName();
    bool in_place = absl::c_all_of(overloads, [&](const Object* overload) {
      auto& use = GetMacroBodyUse(*overload);
      if (!named && position >= use.names.size()) {
        return true;
      }
      if (!use.body) {
        return false;
      }
      const auto* parameter = UseOf(use, arguments[i], position);
      return parameter && !parameter->caller_aggregated &&
             (parameter->shareable || use.query_body || use.subquery);
    });
    if (in_place) {
      auto& scan = ScanMacroArgument(expression, scans[i]);
      in_place = !scan.blocked && !scan.set_returning && !scan.subquery;
    }
    if (!named) {
      position++;
    }
    result.push_back(in_place);
  }
  return result;
}

void ExpressionBinder::UnfoldParameterDotCall(FunctionExpression& function,
                                              DummyBinding& parameters) {
  const auto& name = function.GetQualifiedName();
  if (!name.schema.empty() &&
      (name.place.empty() ||
       absl::EqualsIgnoreCase(name.place, parameters.dummy_name)) &&
      parameters.FindParameter(name.schema) &&
      FindCall(binder, function).takes_qualifier) {
    TakeQualifier(function, QualifierOf(binder, function));
  }
}

idx_t ExpressionBinder::MacroParameterReferenceFor(
  MacroCall& call, const ColumnRefExpression& colref, idx_t names) {
  auto index = macro_binding->GetBindingIndex(
    *macro_binding->FindParameter(colref, names - 1));
  if (call.references.empty()) {
    call.references.resize(2 * macro_binding->GetColumnNames().size());
  }
  auto& reference = call.references[index * 2 + names - 1];
  if (!reference.IsValid()) {
    const bool is_apart = !call.in_queries.empty() && call.in_queries[index];
    auto argument =
      (is_apart ? *call.in_queries[index] : *(*macro_binding->arguments)[index])
        .Copy();
    MaterializeMacroParameters(argument);
    auto& parameters = binder.global_binder_state->macro_parameters;
    reference = parameters.size();
    parameters.push_back({std::move(argument), names,
                          macro_binding->GetColumnNames()[index], call.site});
  }
  return reference.GetIndex();
}

void ExpressionBinder::MaterializeMacroParameters(
  std::unique_ptr<ParsedExpression>& expr) {
  switch (expr->GetExpressionClass()) {
    case ExpressionClass::SUBQUERY:
      return;
    case ExpressionClass::COLUMN_REF: {
      auto& column = downCast<ColumnRefExpression>(*expr);
      if (!column.MacroParameter().IsValid() || IsWritten(column)) {
        return;
      }
      if (ResolveMacroParameter(column).found) {
        column.SetMacroParameter(optional_idx());
      } else {
        const auto& parameters = binder.global_binder_state->macro_parameters;
        const auto site = parameters[column.MacroParameter().GetIndex()].site;
        expr = AsWritten(MacroParameterArgument(column), site);
      }
      return;
    }
    default:
      ParsedExpressionIterator::EnumerateChildren(
        *expr, [&](std::unique_ptr<ParsedExpression>& child) {
          MaterializeMacroParameters(child);
        });
      return;
  }
}

std::unique_ptr<ParsedExpression> ExpressionBinder::AsWritten(
  std::unique_ptr<ParsedExpression> argument, const CallSite& site) {
  if (BindsAnywhere(*argument)) {
    return argument;
  }
  if (argument->GetExpressionClass() == ExpressionClass::LAMBDA) {
    auto& body = downCast<LambdaExpression>(*argument).RightMutable();
    body = AsWritten(std::move(body), site);
    return argument;
  }
  MaterializeMacroParameters(argument);
  auto& parameters = binder.global_binder_state->macro_parameters;
  auto reference =
    ColumnRefExpression::MacroArgument(Identifier("0_macro_written"));
  reference->SetMacroParameter(parameters.size());
  reference->SetAlias(argument->GetAlias());
  reference->SetQueryLocation(argument->GetQueryLocation());
  parameters.push_back({.argument = std::move(argument), .site = site});
  return reference;
}

void ExpressionBinder::ReplaceMacroParameters(
  std::unique_ptr<ParsedExpression>& expr,
  std::vector<identifier_set_t>& lambda_params, optional_ptr<MacroCall> call,
  bool in_query) {
  switch (expr->GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF: {
      // If the expression is a column reference, we replace it with its
      // argument.
      auto& col_ref = downCast<ColumnRefExpression>(*expr);
      if (col_ref.MacroParameter().IsValid() ||
          LambdaExpression::IsLambdaParameter(lambda_params, col_ref)) {
        return;
      }
      if (call && in_query) {
        auto position = ParameterPosition(col_ref, *macro_binding);
        if (!position.IsValid()) {
          return;
        }
        if (auto recorder = binder.GetRecorder();
            recorder && position.GetIndex() == 1) {
          recorder->Column(col_ref.node, macro_binding->function, 1);
        }
        const auto& name =
          *macro_binding->FindParameter(col_ref, position.GetIndex());
        const auto& argument =
          *(*macro_binding->arguments)[macro_binding->GetBindingIndex(name)];
        if (argument.GetExpressionClass() == ExpressionClass::LAMBDA) {
          expr = argument.Copy();
          return;
        }
        col_ref.SetMacroParameter(
          MacroParameterReferenceFor(*call, col_ref, position.GetIndex() + 1));
        return;
      }

      bool bind_macro_parameter = false;
      if (col_ref.IsQualified()) {
        // the table qualifier is the component directly before the column name
        auto& names = col_ref.ColumnNames();
        if (names[names.size() - 2].StartsWith(DummyBinding::DUMMY_NAME)) {
          bind_macro_parameter = true;
        }
      } else {
        bind_macro_parameter = macro_binding->FindParameter(col_ref, 0);
      }

      if (bind_macro_parameter) {
        expr = macro_binding->ParamToArg(col_ref);
      } else if (call) {
        ThrowNotOfBody(binder, col_ref.ColumnNames());
      }
      return;
    }
    case ExpressionClass::POSITIONAL_REFERENCE:
      if (call && !in_query) {
        BindContext{binder}.PositionToColumn(
          downCast<PositionalReferenceExpression>(*expr));
      }
      return;
    case ExpressionClass::STAR:
      if (auto& star = downCast<StarExpression>(*expr);
          call && !in_query && !star.RelationName().empty()) {
        ThrowNotOfBody(binder,
                       std::vector{star.RelationName(), Identifier("*")});
      }
      break;
    case ExpressionClass::FUNCTION:
      if (call && in_query) {
        UnfoldParameterDotCall(downCast<FunctionExpression>(*expr),
                               *macro_binding);
      }
      break;
    case ExpressionClass::LAMBDA: {
      auto& lambda = downCast<LambdaExpression>(*expr);
      if (macro_binding->arguments) {
        RenameCaught(lambda, *macro_binding->arguments,
                     binder.global_binder_state->macro_parameters);
      }
      lambda_params.push_back(lambda.ParameterNames());
      ReplaceMacroParameters(lambda.RightMutable(), lambda_params, call,
                             in_query);
      lambda_params.pop_back();
      return;
    }
    case ExpressionClass::SUBQUERY: {
      auto& sq = (downCast<SubqueryExpression>(*expr)).Subquery();
      ParsedExpressionIterator::EnumerateQueryNodeChildren(
        *sq->node, [&](std::unique_ptr<ParsedExpression>& child) {
          ReplaceMacroParameters(child, lambda_params, call, true);
        });
      break;
    }
    default:
      break;
  }

  ParsedExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<ParsedExpression>& child) {
      ReplaceMacroParameters(child, lambda_params, call, in_query);
    });
}

// Find aggregate expression children
void ExpressionBinder::FindAggregateExprs(
  std::unique_ptr<ParsedExpression>& expr,
  std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>>&
    exprs) {
  if (expr->GetExpressionClass() == ExpressionClass::FUNCTION &&
      IsAggregate(downCast<FunctionExpression>(*expr))) {
    exprs.push_back(expr);
    return;
  }
  ParsedExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<ParsedExpression>& child_expr) {
      FindAggregateExprs(child_expr, exprs);
    });
}

void ExpressionBinder::ScanMacroArgument(ParsedExpression& argument,
                                         MacroArgumentScan& scan) {
  switch (argument.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF: {
      auto& column = downCast<ColumnRefExpression>(argument);
      if (IsWritten(column)) {
        const auto& written =
          binder.global_binder_state
            ->macro_parameters[column.MacroParameter().GetIndex()];
        auto& expression = *written.argument;
        const auto inside = binder.Inside(written.site);
        ScanMacroArgument(expression, scan);
        return;
      }
      if (column.IsMacroArgument()) {
        const auto& kept = binder.global_binder_state->bound_macro_arguments;
        const auto value = kept.find(column.GetColumnName());
        scan.is_volatile |=
          value != kept.end() && value->second.expression->IsVolatile();
      }
      scan.constant = false;
      scan.names.insert(column.ColumnNames()[0]);
      return;
    }
    case ExpressionClass::LAMBDA_REF:
    case ExpressionClass::POSITIONAL_REFERENCE:
      scan.constant = false;
      return;
    case ExpressionClass::PARAMETER:
      scan.constant = false;
      scan.has_parameter = true;
      return;
    case ExpressionClass::SUBQUERY: {
      scan.constant = false;
      scan.lambda_body = false;
      scan.subquery = true;
      auto& subquery = downCast<SubqueryExpression>(argument).SubqueryMutable();
      ParsedExpressionIterator::EnumerateQueryNodeChildren(
        *subquery->node, [&](std::unique_ptr<ParsedExpression>& child) {
          if (!scan.blocked) {
            ScanMacroArgument(*child, scan);
          }
        });
      break;
    }
    case ExpressionClass::WINDOW:
      scan.constant = false;
      scan.lambda_body = false;
      break;
    case ExpressionClass::STAR:
      scan.blocked = true;
      scan.lambda_body = false;
      return;
    case ExpressionClass::FUNCTION: {
      const auto lookup =
        LookupMacroFunction(downCast<FunctionExpression>(argument));
      switch (lookup.kind) {
        case MacroFunctionKind::FUNCTION:
          break;
        case MacroFunctionKind::VOLATILE_FUNCTION:
          scan.constant = false;
          scan.is_volatile = true;
          break;
        case MacroFunctionKind::MACRO:
          for (const auto* overload : lookup.overloads) {
            auto& overload_use = GetMacroBodyUse(*overload);
            scan.lambda_body &= overload_use.lambda_body;
            scan.subquery |= overload_use.subquery;
            scan.is_volatile |= overload_use.is_volatile;
            scan.constant &=
              !overload_use.is_volatile && !overload_use.subquery;
          }
          break;
        case MacroFunctionKind::AGGREGATE:
          scan.constant = false;
          scan.lambda_body = false;
          break;
        case MacroFunctionKind::SET_RETURNING:
          scan.constant = false;
          scan.lambda_body = false;
          scan.set_returning = true;
          break;
        case MacroFunctionKind::OTHER:
          scan.blocked = true;
          scan.lambda_body = false;
          return;
      }
      break;
    }
    default:
      break;
  }
  ParsedExpressionIterator::EnumerateChildren(
    argument, [&](ParsedExpression& child) {
      if (!scan.blocked) {
        ScanMacroArgument(child, scan);
      }
    });
}

const MacroArgumentScan& ExpressionBinder::ScanMacroArgument(
  ParsedExpression& argument, std::optional<MacroArgumentScan>& scan) {
  if (!scan) {
    ScanMacroArgument(argument, scan.emplace());
  }
  return *scan;
}

bool ExpressionBinder::IsSetReturningFunction(
  const FunctionExpression& function) {
  auto& name = function.FunctionName();
  if (IsUnnestFunction(name) || IsSelectListSetReturningFunction(name)) {
    return true;
  }
  const auto found = binder.FindFunctions(function);
  return found && !found.function &&
         absl::c_all_of(found.BeforeBuiltin(), [](const Object* routine) {
           return ReturnsSet(routine->As<FunctionDefinition>());
         });
}

bool ExpressionBinder::BodyHas(const FunctionExpression& function,
                               bool MacroBodyUse::* what) {
  return absl::c_any_of(LookupMacroFunction(function).overloads,
                        [&](const Object* overload) {
                          const auto& use = GetMacroBodyUse(*overload);
                          return use.*what && Accepts(use, function);
                        });
}

bool ExpressionBinder::IsAggregate(const FunctionExpression& function) {
  return LookupMacroFunction(function).kind == MacroFunctionKind::AGGREGATE;
}

bool ExpressionBinder::Aggregates(const FunctionExpression& function) {
  return IsAggregate(function) || BodyHas(function, &MacroBodyUse::aggregates);
}

bool ExpressionBinder::HasSetReturningFunction(const ParsedExpression& expr) {
  return HasCall(expr, [&](const FunctionExpression& function) {
    return IsSetReturningFunction(function) ||
           BodyHas(function, &MacroBodyUse::returns_set);
  });
}

bool ExpressionBinder::HasAggregate(const ParsedExpression& expr) {
  return HasCall(expr, [&](const FunctionExpression& function) {
    return Aggregates(function);
  });
}

bool ExpressionBinder::HasWindowFunction(const ParsedExpression& expr) {
  return expr.IsWindow() ||
         HasCall(expr, [&](const FunctionExpression& function) {
           return BodyHas(function, &MacroBodyUse::has_window);
         });
}

bool ExpressionBinder::ReturnsAtMostOneRow(SelectNode& node,
                                           bool from_parameters_only) {
  if (absl::c_any_of(node.select_list,
                     [&](const std::unique_ptr<ParsedExpression>& item) {
                       return HasSetReturningFunction(*item);
                     })) {
    return false;
  }
  if (node.groups.grouping_sets.size() > 1) {
    return false;
  }
  if (from_parameters_only) {
    return true;
  }
  if (!node.groups.group_expressions.empty() ||
      !node.groups.grouping_sets.empty() ||
      node.aggregate_handling != AggregateHandling::STANDARD_HANDLING) {
    return false;
  }
  return absl::c_any_of(node.select_list,
                        [&](const std::unique_ptr<ParsedExpression>& item) {
                          return HasAggregate(*item);
                        }) &&
         absl::c_none_of(node.select_list,
                         [&](const std::unique_ptr<ParsedExpression>& item) {
                           return HasWindowFunction(*item);
                         });
}

std::vector<bool> ExpressionBinder::BindSubqueryBodyArguments(
  const MacroBodyUse& use, DummyBinding& binding,
  std::vector<std::unique_ptr<ParsedExpression>>& arguments,
  std::vector<std::optional<MacroArgumentScan>>& scans,
  std::vector<std::unique_ptr<Expression>>& prebound, MacroCall& call,
  bool takes_names, idx_t depth) {
  auto& names = binding.GetColumnNames();
  std::vector<bool> values(arguments.size(), false);
  for (idx_t i = 0; i < arguments.size(); i++) {
    auto parameter = use.parameters.find(names[i]);
    D_ASSERT(parameter != use.parameters.end());
    auto& argument = arguments[i];
    const auto argument_class = argument->GetExpressionClass();
    const bool in_both =
      parameter->second.caller_aggregated && parameter->second.caller_plain;
    const bool aggregated = parameter->second.caller_aggregated && !in_both;
    if (parameter->second.references == 0 ||
        (argument_class != ExpressionClass::COLUMN_REF &&
         argument_class != ExpressionClass::FUNCTION &&
         IsTrivialMacroArgument(*argument))) {
      continue;
    }
    auto& scan = ScanMacroArgument(*argument, scans[i]);
    if (takes_names && (scan.blocked || !FindsColumns(*this, *argument))) {
      continue;
    }
    if (scan.subquery) {
      if (use.level_independent) {
        LiftCallerExpressions(argument, depth);
        values[i] = true;
      } else if (!takes_names && parameter->second.caller_plain) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG(
            "an argument with a subquery is not supported for parameter \"",
            names[i], "\""),
          ERR_DETAIL("The macro aggregates the rows of its caller and has a "
                     "query of its own."),
          CURSOR_POS(argument->GetQueryLocation().CursorPosition()));
      }
      continue;
    }
    std::unique_ptr<Expression> bound;
    if (prebound[i]) {
      bound = std::move(prebound[i]);
    } else {
      ErrorData error;
      bound = aggregated ? BindAggregateInput(*argument, depth, error)
                         : BindSubqueryArgument(*argument, depth, error);
      if (!bound) {
        if (!takes_names || in_both) {
          error.Throw();
        }
        continue;
      }
    }
    if (scan.has_parameter &&
        bound->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      continue;
    }
    if (ContainsBoundSubquery(*bound)) {
      values[i] = use.level_independent;
      continue;
    }
    auto literal = scan.has_parameter ? nullptr : LiteralOf(*bound);
    if (in_both && !literal) {
      call.in_queries.resize(arguments.size());
      call.in_queries[i] = binder.KeepBound(std::move(bound), *this);
      continue;
    }
    if (literal) {
      argument = std::move(literal);
      continue;
    }
    values[i] = !aggregated && use.level_independent && bound->IsVolatile();
    argument = binder.KeepBound(std::move(bound), *this);
  }
  return values;
}

std::unique_ptr<ParsedExpression> ExpressionBinder::LiteralOf(
  const Expression& bound, bool of_caller) {
  Value value;
  if (!bound.IsFoldable() || HasNamedType(bound.GetReturnType()) ||
      !ExpressionExecutor::TryEvaluateFoldable(context, bound, value,
                                               MAX_ARGUMENT_LITERAL_SIZE)) {
    return nullptr;
  }
  auto literal = ConstantExpression::FromValue(value);
  if (of_caller) {
    binder.NoteCaller(*literal);
  }
  return literal;
}

std::unique_ptr<ParsedExpression> ExpressionBinder::DefaultArgument(
  const Object& function, const ParsedExpression& value,
  const LogicalType& type) {
  auto& scope = binder.Scope();
  auto& own = binder.ScopeOf(function);
  const bool is_here = own.directory == scope.directory;
  if (is_here &&
      &RunsIn(binder, binder.View().PlaceOf(function)) == scope.runs_in) {
    return value.Copy();
  }
  auto bound = [&] {
    const auto inside = binder.Inside(is_here ? scope : own);
    return binder.BindDefault(function, value, type);
  }();
  auto literal = LiteralOf(*bound, false);
  return literal ? std::move(literal) : binder.KeepBound(std::move(bound));
}

void ExpressionBinder::LiftCallerExpressions(
  std::unique_ptr<ParsedExpression>& expr, idx_t depth) {
  switch (expr->GetExpressionClass()) {
    case ExpressionClass::SUBQUERY:
      return;
    case ExpressionClass::WINDOW:
      break;
    case ExpressionClass::FUNCTION:
      if (LookupMacroFunction(downCast<FunctionExpression>(*expr)).kind ==
          MacroFunctionKind::SET_RETURNING) {
        break;
      }
      [[fallthrough]];
    default:
      if (!MatchesGroup(*expr)) {
        ParsedExpressionIterator::EnumerateChildren(
          *expr, [&](std::unique_ptr<ParsedExpression>& child) {
            LiftCallerExpressions(child, depth);
          });
        return;
      }
      break;
  }
  ErrorData error;
  auto bound = BindSubqueryArgument(*expr, depth, error);
  if (!bound) {
    error.Throw();
  }
  expr = binder.KeepBound(std::move(bound), *this);
}

std::unique_ptr<Expression> ExpressionBinder::BindSubqueryArgument(
  const ParsedExpression& argument, idx_t depth, ErrorData& error) {
  const bool binding_argument = binding_subquery_argument;
  binding_subquery_argument = true;
  absl::Cleanup restore = [&] { binding_subquery_argument = binding_argument; };
  auto parsed = argument.Copy();
  return BindChild(parsed, depth, error);
}

std::unique_ptr<Expression> ExpressionBinder::BindAggregateInput(
  const ParsedExpression& input, idx_t depth, ErrorData& error) {
  return BindSubqueryArgument(input, depth, error);
}

void ExpressionBinder::BindInCaller(std::unique_ptr<ParsedExpression>& expr,
                                    idx_t depth) {
  if (BindsAnywhere(*expr)) {
    return;
  }
  ErrorData error;
  auto bound = BindSubqueryArgument(*expr, depth, error);
  if (!bound) {
    error.Throw();
  }
  expr = binder.KeepBound(std::move(bound), *this);
}

bool ExpressionBinder::BindsAnywhere(const ParsedExpression& argument) {
  switch (argument.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF:
      return IsArgumentReference(downCast<ColumnRefExpression>(argument));
    case ExpressionClass::CONSTANT:
    case ExpressionClass::PARAMETER:
    case ExpressionClass::LAMBDA_REF:
    case ExpressionClass::DEFAULT:
    case ExpressionClass::CAST:
    case ExpressionClass::COLLATE:
    case ExpressionClass::COMPARISON:
    case ExpressionClass::CONJUNCTION:
    case ExpressionClass::OPERATOR:
    case ExpressionClass::ARRAY_OPERATOR:
    case ExpressionClass::BETWEEN:
    case ExpressionClass::CASE:
      break;
    default:
      return false;
  }
  bool anywhere = true;
  ParsedExpressionIterator::EnumerateChildren(
    argument, [&](const ParsedExpression& child) {
      anywhere = anywhere && BindsAnywhere(child);
    });
  return anywhere;
}

bool ExpressionBinder::BindAnywhere(
  const std::vector<std::unique_ptr<ParsedExpression>>& arguments) {
  return absl::c_all_of(arguments,
                        [&](const std::unique_ptr<ParsedExpression>& argument) {
                          return BindsAnywhere(*argument);
                        });
}

static void RecordUnused(ExpressionBinder& caller,
                         const ParsedExpression& argument, idx_t depth) {
  if (!caller.GetBinder().GetRecorder()) {
    return;
  }
  auto copy = argument.Copy();
  ErrorData error;
  if (!caller.BindChild(copy, depth, error)) {
    error.Throw();
  }
}

std::unique_ptr<SubqueryRef> ExpressionBinder::BindTableMacroArguments(
  BodyScope& scope, QueryNode& body, DummyBinding& binding,
  std::vector<std::unique_ptr<ParsedExpression>>& arguments,
  const CallSite& site, bool takes_names, bool writes) {
  auto& names = binding.GetColumnNames();
  MacroBodyUse use;
  for (auto& name : names) {
    use.parameters[name];
  }
  {
    const auto inside = binder.Inside(scope);
    std::vector<identifier_set_t> lambda_params;
    ParsedExpressionIterator::EnumerateQueryNodeChildren(
      body, [&](std::unique_ptr<ParsedExpression>& child) {
        AnalyzeMacroBody(*child, true, false, false, lambda_params, binding,
                         use);
      });
  }
  optional_ptr<const ExpressionBinder> owner;
  if (binder.HasEnclosingScope()) {
    owner = binder.GetInnermostScope();
  }
  absl::Cleanup correlate_where_read = [&, correlated_columns =
                                             binder.correlated_columns] {
    binder.correlated_columns = correlated_columns;
  };
  const Identifier alias(
    absl::StrCat(DummyBinding::VALUES_NAME,
                 binder.global_binder_state->shared_macro_arguments++));
  std::vector<Identifier> value_names;
  std::vector<std::unique_ptr<ParsedExpression>> values;
  for (idx_t i = 0; i < arguments.size(); i++) {
    auto& argument = arguments[i];
    const auto references = use.parameters[names[i]].references;
    if (references == 0 && takes_names) {
      RecordUnused(*this, *argument, 0);
      continue;
    }
    if (argument->GetExpressionClass() == ExpressionClass::LAMBDA) {
      argument = AsWritten(std::move(argument), site);
      continue;
    }
    MacroArgumentScan scan;
    ScanMacroArgument(*argument, scan);
    const bool runs_elsewhere =
      writes ? argument->GetExpressionClass() != ExpressionClass::CONSTANT
             : scan.subquery || scan.is_volatile;
    if ((BindsAnywhere(*argument) && !runs_elsewhere) ||
        (takes_names && (scan.blocked || !FindsColumns(*this, *argument)))) {
      continue;
    }
    bool computed_once = true;
    std::unique_ptr<ParsedExpression> value;
    if (scan.blocked) {
      value = AsWritten(std::move(argument), site);
    } else {
      ErrorData error;
      auto bound = BindSubqueryArgument(*argument, 0, error);
      if (!bound) {
        if (!takes_names) {
          error.Throw();
        }
        continue;
      }
      if (scan.has_parameter &&
          bound->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
        continue;
      }
      if (auto literal = scan.has_parameter ? nullptr : LiteralOf(*bound)) {
        argument = std::move(literal);
        continue;
      }
      if (ContainsBoundSubquery(*bound)) {
        value = AsWritten(std::move(argument), site);
      } else {
        computed_once =
          runs_elsewhere || bound->IsVolatile() ||
          (references > 1 && !bound->IsFoldable() && !scan.has_parameter &&
           !IsTrivialMacroArgument(*argument) &&
           bound->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF);
        value = binder.KeepBound(std::move(bound), owner, 1);
      }
    }
    if (computed_once) {
      value_names.emplace_back(
        absl::StrCat("0_", names[i].GetIdentifierName()));
      values.push_back(std::move(value));
      value = ColumnRefExpression::MacroArgument(value_names.back(), alias);
    }
    argument = std::move(value);
  }
  if (values.empty()) {
    return nullptr;
  }
  return ValuesTable(alias, value_names, std::move(values));
}

std::unique_ptr<Expression> ExpressionBinder::BindMacroArgument(
  const BoundMacroArgument& argument) {
  auto result = argument.expression->Copy();
  for (idx_t scope = 1; scope < ScopeCount(); scope++) {
    if (&ScopeAt(scope) == argument.owner.get()) {
      SDB_ASSERT(argument.depth <= scope);
      ShiftCorrelation(*result, scope - argument.depth);
      ExtractCorrelatedExpressions(binder, *result);
      break;
    }
  }
  return result;
}

void ExpressionBinder::ExpandSubqueryArguments(
  DummyBinding& binding,
  std::vector<std::unique_ptr<ParsedExpression>>& arguments,
  const std::vector<bool>& bound_once, std::unique_ptr<ParsedExpression>& expr,
  bool sql_function, MacroCall& call) {
  const Identifier alias(
    absl::StrCat(DummyBinding::VALUES_NAME,
                 binder.global_binder_state->shared_macro_arguments++));
  auto& names = binding.GetColumnNames();
  std::vector<Identifier> value_names;
  std::vector<std::unique_ptr<ParsedExpression>> values;
  for (idx_t i = 0; i < arguments.size(); i++) {
    if (!bound_once[i]) {
      continue;
    }
    value_names.emplace_back(absl::StrCat("0_", names[i].GetIdentifierName()));
    values.push_back(AsWritten(std::move(arguments[i]), call.site));
    arguments[i] =
      ColumnRefExpression::MacroArgument(value_names.back(), alias);
  }
  macro_binding = &binding;
  std::vector<identifier_set_t> lambda_params;
  ReplaceMacroParameters(expr, lambda_params, call);
  if (expr->GetExpressionClass() == ExpressionClass::SUBQUERY) {
    auto& subquery = downCast<SubqueryExpression>(*expr);
    const auto subquery_type = subquery.GetSubqueryType();
    if (subquery_type == SubqueryType::SCALAR ||
        subquery_type == SubqueryType::EXISTS) {
      AddSqlFunctionParameters(expr, alias, value_names, std::move(values),
                               sql_function);
      return;
    }
  }
  auto node = std::make_unique<SelectNode>();
  node->select_list.push_back(std::move(expr));
  node->from_table = ValuesTable(alias, value_names, std::move(values));
  auto subquery = SubqueryExpression::Scalar(std::move(node));
  subquery->SetPerCall();
  expr = std::move(subquery);
}

void ExpressionBinder::AddSqlFunctionParameters(
  std::unique_ptr<ParsedExpression>& expr, const Identifier& alias,
  const std::vector<Identifier>& names,
  std::vector<std::unique_ptr<ParsedExpression>> arguments, bool sql_function) {
  auto has_limit = [](const QueryNode& query) {
    return absl::c_any_of(
      query.modifiers, [](const std::unique_ptr<ResultModifier>& modifier) {
        return modifier->type == ResultModifierType::LIMIT_MODIFIER;
      });
  };
  auto add_limit = [](QueryNode& query) {
    auto limit = std::make_unique<LimitModifier>();
    limit->limit = ConstantExpression::Integer(1);
    query.modifiers.push_back(std::move(limit));
  };
  auto wrap = [](std::unique_ptr<QueryNode>& query) -> SelectNode& {
    auto inner = std::make_unique<SelectStatement>();
    inner->node = std::move(query);
    auto wrapper = std::make_unique<SelectNode>();
    wrapper->select_list.push_back(std::make_unique<StarExpression>());
    wrapper->from_table = std::make_unique<SubqueryRef>(std::move(inner));
    auto& result = *wrapper;
    query = std::move(wrapper);
    return result;
  };
  auto& body = downCast<SubqueryExpression>(*expr).SubqueryMutable()->node;
  bool first_row = !sql_function;
  if (body->type != QueryNodeType::SELECT_NODE) {
    if (sql_function && !has_limit(*body)) {
      add_limit(*body);
      first_row = true;
    }
    wrap(body);
  }
  auto& node = downCast<SelectNode>(*body);
  const bool from_parameters_only =
    !node.from_table || node.from_table->type == TableReferenceType::EMPTY_FROM;
  if (!first_row && !ReturnsAtMostOneRow(node, from_parameters_only)) {
    if (has_limit(node)) {
      wrap(body);
    }
    add_limit(*body);
  }
  if (arguments.empty()) {
    return;
  }
  auto parameters_ref = ValuesTable(alias, names, std::move(arguments));
  auto exclude_parameters = [&](SelectNode& select) {
    for (auto& item : select.select_list) {
      if (item->GetExpressionClass() != ExpressionClass::STAR) {
        continue;
      }
      auto& star = downCast<StarExpression>(*item);
      if (!star.RelationName().empty()) {
        continue;
      }
      for (auto& name : names) {
        star.ExcludeListMutable().insert(QualifiedColumnName(alias, name));
      }
    }
  };
  bool outside = MayAggregate(node);
  auto is_parameter = [&](const ColumnRefExpression& column) {
    auto& column_names = column.ColumnNames();
    return column_names.size() > 1 &&
           column_names[column_names.size() - 2] == alias;
  };
  auto find_parameters = [&](std::unique_ptr<ParsedExpression>& child) {
    outside =
      outside ||
      ReferencesColumn(child, [&](const ColumnRefExpression& column) {
        if (!column.MacroParameter().IsValid()) {
          return is_parameter(column);
        }
        auto& argument =
          *binder.global_binder_state
             ->macro_parameters[column.MacroParameter().GetIndex()]
             .argument;
        return argument.GetExpressionClass() == ExpressionClass::COLUMN_REF &&
               is_parameter(downCast<ColumnRefExpression>(argument));
      });
  };
  for (auto& cte : node.cte_map.map) {
    ParsedExpressionIterator::EnumerateQueryNodeChildren(
      *cte.second->query_node, find_parameters);
  }
  if (!from_parameters_only) {
    ParsedExpressionIterator::EnumerateTableRefChildren(*node.from_table,
                                                        find_parameters);
  }
  if (outside) {
    auto& wrapper = wrap(body);
    exclude_parameters(wrapper);
    auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
    join->left = std::move(parameters_ref);
    join->right = std::move(wrapper.from_table);
    wrapper.from_table = std::move(join);
    return;
  }
  exclude_parameters(node);
  if (from_parameters_only) {
    node.from_table = std::move(parameters_ref);
    return;
  }
  auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
  join->left = std::move(parameters_ref);
  join->right = std::move(node.from_table);
  node.from_table = std::move(join);
}

bool ExpressionBinder::MayAggregate(SelectNode& node) {
  if (!node.groups.group_expressions.empty() ||
      !node.groups.grouping_sets.empty() || node.having ||
      node.aggregate_handling != AggregateHandling::STANDARD_HANDLING) {
    return true;
  }
  bool found = false;
  std::function<void(ParsedExpression&)> visit = [&](ParsedExpression& expr) {
    switch (expr.GetExpressionClass()) {
      case ExpressionClass::SUBQUERY:
        found = true;
        return;
      case ExpressionClass::FUNCTION: {
        const auto lookup =
          LookupMacroFunction(downCast<FunctionExpression>(expr));
        if (lookup.kind == MacroFunctionKind::AGGREGATE ||
            lookup.kind == MacroFunctionKind::SET_RETURNING ||
            lookup.kind == MacroFunctionKind::OTHER) {
          found = true;
          return;
        }
        found = found ||
                absl::c_any_of(lookup.overloads, [&](const Object* overload) {
                  return !GetMacroBodyUse(*overload).level_independent;
                });
        break;
      }
      default:
        break;
    }
    if (!found) {
      ParsedExpressionIterator::EnumerateChildren(expr, visit);
    }
  };
  for (auto& item : node.select_list) {
    visit(*item);
  }
  if (node.qualify) {
    visit(*node.qualify);
  }
  ParsedExpressionIterator::EnumerateQueryNodeModifiers(
    node, [&](std::unique_ptr<ParsedExpression>& child) { visit(*child); });
  return found;
}

UnfoldedRoutine ExpressionBinder::UnfoldMacroExpression(
  FunctionExpression& function, std::span<const Object* const> overloads,
  std::unique_ptr<ParsedExpression>& expr, idx_t depth) {
  for (auto& argument : function.GetArgumentsMutable()) {
    ResolvePositionalReferences(argument.GetExpressionMutable(),
                                binder.bind_context);
  }
  const bool is_window = expr->GetExpressionClass() == ExpressionClass::WINDOW;
  std::vector<std::optional<MacroArgumentScan>> scans(
    function.GetArguments().size());
  RoutineArguments how{.lambda_bindings = lambda_bindings};
  if (!is_window) {
    how.binder = this;
    how.bind_in_place = MacroArgumentsBindInPlace(function, overloads, scans);
  }
  const bool binding_argument = binding_subquery_argument;
  binding_subquery_argument =
    binding_argument ||
    (!is_window && absl::c_any_of(overloads, [&](const Object* overload) {
      const auto& overload_use = GetMacroBodyUse(*overload);
      return overload_use.query_body || overload_use.subquery;
    }));
  absl::Cleanup restore_binding_argument = [&] {
    binding_subquery_argument = binding_argument;
  };
  auto call = ChooseRoutine(binder, overloads, function, depth, how);
  std::move(restore_binding_argument).Invoke();
  const auto& routine = *call.function;
  const auto& definition = routine.As<FunctionDefinition>();
  if (definition.type == FunctionDefinition::Type::Procedure) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG(function.FunctionName(), "() is a procedure"),
                    ERR_HINT("To call a procedure, use CALL."),
                    CURSOR_POS(function.GetQueryLocation().CursorPosition()));
  }
  if (is_window && definition.type != FunctionDefinition::Type::ScalarMacro) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("OVER specified, but ", function.FunctionName(),
              " is not a window function nor an aggregate function"),
      CURSOR_POS(function.GetQueryLocation().CursorPosition()));
  }
  binder.Call(routine, function.node);
  auto& scope = binder.ScopeOf(routine);
  UnfoldedRoutine result{.function = &routine, .scope = scope};
  if (binder.global_binder_state->macro_type_probing && !is_window &&
      IsExactType(ResultTypeOf(definition))) {
    result.probed = true;
    return result;
  }

  auto& positional_arguments = call.arguments;
  auto& prebound = call.bound;
  const auto new_macro_binding = BindParameters(routine, positional_arguments);
  scans.resize(call.positional);
  scans.resize(positional_arguments.size());

  const auto query_location = function.GetQueryLocation();
  const bool own_scope = &scope != &binder.Scope();
  const bool takes_names = binder.TakesNames(definition, scope);
  MacroCall references{.site = binder.GetCallSite()};
  const auto write = [&](std::unique_ptr<ParsedExpression>& written) {
    if (written && (own_scope ||
                    written->GetExpressionClass() == ExpressionClass::LAMBDA)) {
      written = AsWritten(std::move(written), references.site);
    }
  };
  const auto& body = RoutineBody::Of(routine);
  const bool distinct = !is_window && function.Distinct();
  optional_ptr<const MacroBodyUse> use;
  if (!is_window) {
    use = GetMacroBodyUse(routine);
  }
  bool inline_body = use && use->select_item;
  for (idx_t i = 0; inline_body && i < positional_arguments.size(); i++) {
    auto& scan = ScanMacroArgument(*positional_arguments[i], scans[i]);
    inline_body = !scan.blocked && !scan.set_returning;
  }
  std::unique_ptr<ParsedExpression> window;
  std::unique_ptr<ParsedExpression> filter;
  std::unique_ptr<OrderModifier> order_by;
  if (is_window) {
    window = std::move(expr);
    auto& over = downCast<WindowExpression>(*window);
    absl::c_for_each(over.PartitionsMutable(), write);
    for (auto* orders : {&over.OrderByMutable(), &over.ArgOrdersMutable()}) {
      absl::c_for_each(*orders,
                       [&](OrderByNode& order) { write(order.expression); });
    }
    write(over.FilterMutable());
    write(over.StartExprMutable());
    write(over.EndExprMutable());
    expr = body.expression->Copy();
  } else {
    filter = std::move(function.FilterMutable());
    order_by = std::move(function.OrderByMutable());
    write(filter);
    if (order_by) {
      absl::c_for_each(order_by->orders,
                       [&](OrderByNode& order) { write(order.expression); });
    }
    expr = use->body->Copy();
    expr->ClearAlias();
  }
  ParsedExpressionIterator::VisitExpressionClassMutable(
    *expr, ExpressionClass::SUBQUERY, [](ParsedExpression& subquery) {
      downCast<SubqueryExpression>(subquery).SetOfBody();
    });
  const bool ordered = order_by && !order_by->orders.empty();
  const bool call_modifiers = distinct || filter || ordered;
  std::vector<std::reference_wrapper<std::unique_ptr<ParsedExpression>>>
    aggregates;
  {
    const auto inside = binder.Inside(scope);
    QualifyParameters(binder, *new_macro_binding, expr);
    if (window) {
      FindAggregateExprs(expr, aggregates);
    }
  }
  if (window && aggregates.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("Window function macro bodies must contain exactly "
                            "one aggregate function"),
                    CURSOR_POS(window->GetQueryLocation().CursorPosition()));
  }

  for (idx_t i = 0; use && i < positional_arguments.size(); i++) {
    if (use->parameters.find(new_macro_binding->GetColumnNames()[i])
          ->second.references == 0) {
      RecordUnused(*this, *positional_arguments[i], depth);
    }
  }

  std::vector<idx_t> shared_positions;
  std::vector<std::string> shared_names;
  std::vector<std::unique_ptr<ParsedExpression>> shared_parsed;
  if (use && !call_modifiers &&
      (use->query_body || use->subquery || ContainsSubquery(*expr))) {
    const auto values = BindSubqueryBodyArguments(
      *use, *new_macro_binding, positional_arguments, scans, prebound,
      references, takes_names, depth);
    const bool computed_once = absl::c_linear_search(values, true);
    if (body.writes && (computed_once || !BindAnywhere(positional_arguments))) {
      result.scope = nullptr;
      expr = RowOfCall(routine, call.positional, *new_macro_binding,
                       positional_arguments);
      return result;
    }
    if (use->query_body || computed_once) {
      absl::c_for_each(positional_arguments, write);
      const auto inside = binder.Inside(scope);
      InBody(routine, [&] {
        ExpandSubqueryArguments(*new_macro_binding, positional_arguments,
                                values, expr, use->query_body, references);
      });
      return result;
    }
  } else if (use) {
    const bool can_share =
      (!use->select_item || inline_body) && use->lambda_body;
    const bool is_builtin = sdb::catalog::IsBuiltin(routine.header.oid);
    auto& names = new_macro_binding->GetColumnNames();
    for (idx_t i = 0; i < positional_arguments.size(); i++) {
      auto& argument = positional_arguments[i];
      auto parameter = use->parameters.find(names[i]);
      D_ASSERT(parameter != use->parameters.end());
      const bool prebound_argument = i < prebound.size() && prebound[i];
      if (parameter->second.references == 0 ||
          IsTrivialMacroArgument(*argument)) {
        continue;
      }
      const bool runs_per_element =
        is_builtin && !parameter->second.lambda_names.empty();
      if (parameter->second.references == 1 && !prebound_argument &&
          !runs_per_element) {
        continue;
      }
      auto& scan = ScanMacroArgument(*argument, scans[i]);
      if (scan.blocked || scan.set_returning ||
          (parameter->second.references == 1 && !prebound_argument &&
           !scan.is_volatile)) {
        continue;
      }
      const bool share = can_share && parameter->second.shareable;
      if (!share && !scan.constant && !prebound_argument) {
        continue;
      }
      auto parsed = argument->Copy();
      ErrorData error;
      std::unique_ptr<Expression> bound;
      if (prebound_argument) {
        bound = std::move(prebound[i]);
      } else {
        bound = BindChild(parsed, depth, error);
      }
      if (!bound || (scan.has_parameter &&
                     bound->GetReturnType().id() == LogicalTypeId::UNKNOWN)) {
        continue;
      }
      if (auto literal = LiteralOf(*bound)) {
        argument = std::move(literal);
        continue;
      }
      if (!share) {
        if (prebound_argument && (!use->select_item || inline_body) &&
            parameter->second.shareable && scan.lambda_body) {
          argument = binder.KeepBound(std::move(bound), *this);
        }
        continue;
      }
      shared_positions.push_back(i);
      shared_parsed.push_back(std::move(parsed));
      result.shared_arguments.push_back(std::move(bound));
    }
    for (idx_t i = 0;
         i < positional_arguments.size() && !shared_positions.empty(); i++) {
      auto parameter = use->parameters.find(names[i]);
      D_ASSERT(parameter != use->parameters.end());
      auto& argument = positional_arguments[i];
      if (parameter->second.references == 0 ||
          IsTrivialMacroArgument(*argument) ||
          absl::c_linear_search(shared_positions, i)) {
        continue;
      }
      auto& scan = ScanMacroArgument(*argument, scans[i]);
      if (scan.lambda_body) {
        continue;
      }
      std::unique_ptr<Expression> bound;
      auto parsed = argument->Copy();
      if (!scan.blocked && !scan.set_returning && parameter->second.shareable) {
        ErrorData error;
        bound = BindChild(parsed, depth, error);
      }
      if (!bound) {
        shared_positions.clear();
        shared_parsed.clear();
        result.shared_arguments.clear();
        break;
      }
      shared_positions.push_back(i);
      shared_parsed.push_back(std::move(parsed));
      result.shared_arguments.push_back(std::move(bound));
    }
    const auto lambda_depth = lambda_bindings ? lambda_bindings->size() : 0;
    for (auto i : shared_positions) {
      auto name = absl::StrCat("0_macro_argument_", lambda_depth, "_",
                               shared_names.size());
      positional_arguments[i] =
        std::make_unique<ColumnRefExpression>(Identifier(name));
      shared_names.push_back(std::move(name));
    }
  }

  if (use && use->query_body) {
    SDB_ASSERT(call_modifiers);
    ThrowNoModifiers(routine.header, query_location);
  }

  // now replace the parameters
  for (idx_t i = 0; i < positional_arguments.size(); i++) {
    if (!absl::c_linear_search(shared_positions, i)) {
      write(positional_arguments[i]);
    }
  }
  const auto inside = binder.Inside(scope);
  macro_binding = new_macro_binding.get();
  std::vector<identifier_set_t> lambda_params;
  InBody(routine,
         [&] { ReplaceMacroParameters(expr, lambda_params, references); });
  if (window) {
    PutWindowOver(aggregates.front(), std::move(window));
  }
  if (call_modifiers) {
    FindAggregateExprs(expr, aggregates);
    if (aggregates.empty() || (distinct && aggregates.size() != 1)) {
      ThrowNoModifiers(routine.header, query_location);
    }
    for (auto& aggregate : aggregates) {
      auto& target = downCast<FunctionExpression>(*aggregate.get());
      target.DistinctMutable() = target.Distinct() || distinct;
      if (filter) {
        target.FilterMutable() = ConjunctionExpression::Conjoin(
          std::move(target.FilterMutable()), filter->Copy());
      }
      if (ordered) {
        auto prefix = order_by->Copy();
        auto& call_orders = downCast<OrderModifier>(*prefix).orders;
        auto& orders = target.OrderByMutable()->orders;
        orders.insert(orders.begin(),
                      std::make_move_iterator(call_orders.begin()),
                      std::make_move_iterator(call_orders.end()));
      }
    }
  }
  if (shared_names.empty()) {
    return result;
  }
  binder.global_binder_state->shared_macro_arguments += shared_names.size();
  expr = InvokeOver(std::move(shared_names), std::move(expr),
                    std::move(shared_parsed));
  expr->SetQueryLocation(query_location);
  return result;
}

BindResult ExpressionBinder::BindMacro(
  FunctionExpression& function, std::span<const Object* const> overloads,
  idx_t depth, std::unique_ptr<ParsedExpression>& expr) {
  const bool constant_candidate =
    overloads.size() == 1 && function.GetArguments().empty() &&
    expr->GetExpressionClass() == ExpressionClass::FUNCTION;
  auto& constants = binder.Scope().constants;
  if (constant_candidate) {
    const auto& routine = *overloads.front();
    if (const auto constant = constants.find(routine.header.oid);
        constant != constants.end()) {
      if (auto recorder = binder.GetRecorder()) {
        recorder->Found(function.node, routine);
      }
      return BindResult(
        std::make_unique<BoundConstantExpression>(constant->second));
    }
  }

  auto unfolded = UnfoldMacroExpression(function, overloads, expr, depth);
  const auto& routine = *unfolded.function;
  const auto& definition = routine.As<FunctionDefinition>();
  const auto declared = ResultTypeOf(definition);
  if (unfolded.probed) {
    return BindResult(std::make_unique<BoundReferenceExpression>(declared, 0));
  }
  if (!unfolded.scope) {
    return Bind(expr, depth);
  }
  const bool shielded =
    definition.security_definer && binder.ReadsAsAnother(*unfolded.scope);
  const auto inside = binder.Inside(*unfolded.scope);
  auto result = InBody(routine, [&] {
    auto& values = unfolded.shared_arguments;
    if (values.empty()) {
      // bind the unfolded macro
      auto outer_lambda_bindings = lambda_bindings;
      absl::Cleanup restore_lambda_bindings = [&] {
        lambda_bindings = outer_lambda_bindings;
      };
      if (constant_candidate) {
        lambda_bindings = nullptr;
      }
      return Bind(expr, depth);
    }
    auto& invoke = downCast<FunctionExpression>(*expr);
    std::vector<std::unique_ptr<Expression>> children;
    std::vector<LogicalType> child_types;
    children.reserve(values.size() + 1);
    child_types.reserve(values.size() + 1);
    children.push_back(nullptr);
    child_types.push_back(LogicalType::LAMBDA);
    for (auto& value : values) {
      child_types.push_back(value->GetReturnType());
      children.push_back(std::move(value));
    }
    auto& lambda = downCast<LambdaExpression>(
      *invoke.GetArgumentsMutable()[0].GetExpressionMutable());
    const auto* builtin = sdb::catalog::Builtins::Get().Find(
      Kind::ScalarFunction, invoke.FunctionName());
    return BindLambdaFunction(invoke, *builtin, lambda, 0, std::move(children),
                              std::move(child_types), depth);
  });
  if (result.HasError()) {
    return result;
  }
  if (shielded) {
    ExpressionIterator::EnumerateExpression(
      result.expression, [&](std::unique_ptr<Expression>& child) {
        if (child->GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
          auto& plan =
            downCast<BoundSubqueryExpression>(*child).SubqueryMutable().plan;
          plan = std::make_unique<LogicalSecureView>(routine.header.name,
                                                     std::move(plan));
        }
      });
  }
  if (declared.IsValid() &&
      ResultNeedsCast(result.expression->GetReturnType(), declared)) {
    result.expression = BoundCastExpression::AddCastToType(
      binder, std::move(result.expression), declared);
  }
  if (constant_candidate && result.expression->IsFoldable() &&
      !result.expression->IsVolatile()) {
    Value value;
    if (ExpressionExecutor::TryEvaluateFoldable(context, *result.expression,
                                                value)) {
      constants.emplace(routine.header.oid, value);
      return BindResult(
        std::make_unique<BoundConstantExpression>(std::move(value)));
    }
  }
  return result;
}

}  // namespace duckdb
