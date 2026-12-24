////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/str_cat.h>

#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "catalog/definition.h"
#include "catalog/kind.h"
#include "catalog/object.h"
#include "catalog/oid.h"
#include "iresearch/function/window/rows_functions.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/body_error.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/operator/logical_secure_view.hpp"
#include "iresearch/planner/routine.hpp"
#include "iresearch/planner/routine_body.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using sdb::catalog::FunctionDefinition;
using sdb::catalog::Kind;
using sdb::catalog::Object;

std::unique_ptr<SubqueryRef> TableOf(std::unique_ptr<QueryNode> node,
                                     Identifier alias = {}) {
  auto statement = std::make_unique<SelectStatement>();
  statement->node = std::move(node);
  return std::make_unique<SubqueryRef>(std::move(statement), std::move(alias));
}

std::unique_ptr<SelectNode> SelectFrom(std::unique_ptr<ParsedExpression> item,
                                       std::unique_ptr<TableRef> from) {
  auto node = std::make_unique<SelectNode>();
  node->select_list.push_back(std::move(item));
  node->from_table = std::move(from);
  return node;
}

std::unique_ptr<QueryNode> RowsBeside(std::unique_ptr<TableRef> values,
                                      std::unique_ptr<TableRef> rows,
                                      const Identifier& alias) {
  auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
  join->left = std::move(values);
  join->right = std::move(rows);
  return SelectFrom(std::make_unique<StarExpression>(alias), std::move(join));
}

std::unique_ptr<QueryNode> OneRowOf(std::unique_ptr<QueryNode> rows) {
  auto first = SelectFrom(std::make_unique<StarExpression>(),
                          TableOf(std::move(rows)));
  auto limit = std::make_unique<LimitModifier>();
  limit->limit = ConstantExpression::Integer(1);
  first->modifiers.push_back(std::move(limit));
  auto join = std::make_unique<JoinRef>();
  join->type = JoinType::LEFT;
  join->left = std::make_unique<EmptyTableRef>();
  join->right = TableOf(std::move(first));
  join->condition = ConstantExpression::Boolean(true);
  return SelectFrom(std::make_unique<StarExpression>(), std::move(join));
}

std::unique_ptr<QueryNode> WithResultNames(std::unique_ptr<QueryNode> rows,
                                           const Object& function) {
  const auto& name = function.header.name;
  auto from = TableOf(std::move(rows), Identifier{name});
  for (const auto& column : function.As<FunctionDefinition>().result) {
    from->column_name_alias.emplace_back(column.name.empty() ? name
                                                             : column.name);
  }
  return SelectFrom(std::make_unique<StarExpression>(), std::move(from));
}

std::unique_ptr<QueryNode> WithOrdinality(std::unique_ptr<QueryNode> rows) {
  auto number = std::make_unique<WindowExpression>(
    QualifiedName{Identifier{RowNumberFun::Name}});
  number->reference.builtin = Kind::WindowFunction;
  number->SetAlias("ordinality");
  auto result = SelectFrom(std::make_unique<StarExpression>(),
                           TableOf(std::move(rows)));
  result->select_list.push_back(std::move(number));
  return result;
}

std::vector<LogicalType> TypesOf(const BoundStatement& query,
                                 const FunctionDefinition& function) {
  auto types = query.types;
  if (function.result.size() <= types.size()) {
    for (size_t i = 0; i < function.result.size(); ++i) {
      if (ResultNeedsCast(types[i], function.result[i].type)) {
        types[i] = function.result[i].type;
      }
    }
  }
  return types;
}

Identifier NameByAlias(const FunctionDefinition& function,
                       const TableFunctionRef& ref,
                       std::vector<Identifier>& names) {
  if (function.result.size() != 1 || ref.alias.empty() ||
      !ref.column_name_alias.empty() || names.empty()) {
    return {};
  }
  return function.result.front().name.empty()
           ? std::exchange(names.front(), ref.alias)
           : ref.alias;
}

void PlaceArguments(ExpressionBinder& binder, QueryNode& body,
                    optional_ptr<const ExpressionBinder> caller) {
  std::vector<identifier_set_t> lambda_params;
  MacroCall references{caller, {}};
  ParsedExpressionIterator::EnumerateQueryNodeChildren(
    body, [&](std::unique_ptr<ParsedExpression>& child) {
      binder.ReplaceMacroParameters(child, lambda_params, references, true);
    });
}

}  // namespace

BoundStatement Binder::BindBody(const Object& function, RoutineBody body) {
  std::vector<std::unique_ptr<ParsedExpression>> references;
  const auto parameters = BindParameters(function, references);
  references.reserve(parameters->GetColumnCount());
  for (const auto& name : parameters->GetColumnNames()) {
    references.push_back(std::make_unique<ColumnRefExpression>(
      name, parameters->GetBindingAlias()));
  }
  auto node = body.query
                ? std::move(body.query)
                : SelectFrom(std::move(body.expression),
                             std::make_unique<EmptyTableRef>());
  const auto child = CreateBinder(context, this);
  child->macro_binding = parameters.get();
  ExpressionBinder binder{*child, context};
  binder.macro_binding = parameters.get();
  PlaceArguments(binder, *node, nullptr);
  return child->BindNode(*node);
}

UnfoldedQuery Binder::UnfoldRoutine(
  FunctionExpression& call, std::span<const Object* const> overloads) {
  const auto location = call.GetQueryLocation().CursorPosition();
  auto chosen = ChooseRoutine(*this, overloads, call, 0);
  if (!chosen.error.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG(chosen.error), CURSOR_POS(location));
  }
  const auto& function = *chosen.function;
  const auto& definition = function.As<FunctionDefinition>();
  const bool is_procedure =
    definition.type == FunctionDefinition::Type::Procedure;
  if (is_procedure && !allow_procedure_call) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG(call.FunctionName(), "() is a procedure"),
                    ERR_HINT("To call a procedure, use CALL."),
                    CURSOR_POS(location));
  }
  if (!is_procedure && allow_procedure_call &&
      !sdb::catalog::IsBuiltin(function.header.oid)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG(call.FunctionName(), "() is not a procedure"),
                    ERR_HINT("To call a function, use SELECT."),
                    CURSOR_POS(location));
  }
  Call(function, call.node);

  auto& body_scope = ScopeOf(function);
  const bool own_scope = &body_scope != scope;
  auto& arguments = chosen.arguments;
  const auto parameters = BindParameters(function, arguments);
  ExpressionBinder binder{*this, context};
  if (own_scope) {
    binder.FoldArguments(arguments);
    if (!binder.BindAnywhere(arguments)) {
      const Identifier name{function.header.name};
      const Identifier values{
        absl::StrCat(DummyBinding::VALUES_NAME,
                     global_binder_state->shared_macro_arguments++)};
      std::vector<FunctionArgument> passed;
      auto lifted = ExpressionBinder::LiftArguments(
        values, chosen.positional, *parameters, arguments, passed);
      auto inner =
        std::make_unique<FunctionExpression>(name, std::move(passed));
      inner->reference.oid = function.header.oid;
      auto rows = std::make_unique<TableFunctionRef>();
      rows->function = std::move(inner);
      rows->alias = name;
      return {
        .function = &function,
        .node = RowsBeside(std::move(lifted), std::move(rows), name),
      };
    }
  }

  binder.macro_binding = parameters.get();
  optional_ptr<const ExpressionBinder> caller;
  if (HasEnclosingScope()) {
    caller = GetInnermostScope();
  }
  const auto& body = RoutineBody::Of(function);
  UnfoldedQuery result{.function = &function, .scope = body_scope};
  auto& node = result.node;
  std::unique_ptr<TableRef> values;
  if (body.query) {
    node = body.query->Copy();
    if (body.expression) {
      node = OneRowOf(std::move(node));
    } else if (!own_scope) {
      values = binder.BindTableMacroArguments(*node, *parameters, arguments);
    }
  } else {
    auto value = body.expression->Copy();
    if (definition.result.size() > 1) {
      auto fields = std::make_unique<StarExpression>();
      fields->ExpressionMutable() = std::make_unique<CastExpression>(
        ResultTypeOf(definition), std::move(value));
      value = std::move(fields);
    } else {
      if (body.from_query) {
        binder.ExpandSubqueryArguments(
          *parameters, arguments, std::vector<bool>(arguments.size(), true),
          value, true, caller);
      }
      const bool is_named =
        !definition.result.empty() && !definition.result.front().name.empty();
      value->SetAlias(is_named ? definition.result.front().name
                               : function.header.name);
    }
    node = SelectFrom(std::move(value), std::make_unique<EmptyTableRef>());
    if (body.from_query) {
      return result;
    }
  }
  PlaceArguments(binder, *node, caller);
  if (values) {
    const Identifier rows{"0_macro_body"};
    node = RowsBeside(std::move(values), TableOf(std::move(node), rows), rows);
  }
  if (body.query && !definition.result.empty()) {
    node = WithResultNames(std::move(node), function);
  }
  return result;
}

BoundStatement Binder::BindRoutine(TableFunctionRef& ref,
                                   std::span<const Object* const> overloads) {
  auto unfolded =
    UnfoldRoutine(ref.function->Cast<FunctionExpression>(), overloads);
  const auto& function = *unfolded.function;
  const auto& definition = function.As<FunctionDefinition>();
  if (ref.with_ordinality == OrdinalityType::WITH_ORDINALITY) {
    unfolded.node = WithOrdinality(std::move(unfolded.node));
  }

  const auto child = CreateBinder(context, this);
  child->alias = ref.alias.empty() ? Identifier{"unnamed_query"} : ref.alias;
  auto query = [&] {
    if (!unfolded.scope) {
      child->allow_procedure_call = allow_procedure_call;
      return child->BindNode(*unfolded.node);
    }
    child->cte_barrier = unfolded.scope.get() != scope;
    child->Enter(*unfolded.scope);
    return InBody(function, [&] { return child->BindNode(*unfolded.node); });
  }();
  if (unfolded.scope && definition.security_definer) {
    query.plan = std::make_unique<LogicalSecureView>(function.header.name,
                                                     std::move(query.plan));
  }
  auto types = TypesOf(query, definition);
  query.plan =
    CastLogicalOperatorToTypes(query.types, types, std::move(query.plan));
  query.types = std::move(types);
  const auto column = NameByAlias(definition, ref, query.names);
  const auto index = query.plan->GetRootIndex();
  bind_context.AddSubquery(
    index,
    ref.alias.empty() ? Identifier{absl::StrCat("unnamed_query", index.index)}
                      : ref.alias,
    ref.column_name_alias, query);
  if (!column.empty()) {
    bind_context.AddColumnAlias(index, column, 0);
  }
  MoveCorrelatedExpressions(*child);
  return query;
}

}  // namespace duckdb
