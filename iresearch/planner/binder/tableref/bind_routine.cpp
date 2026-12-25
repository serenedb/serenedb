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

#include <absl/algorithm/container.h>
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
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/body_error.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/macro_arguments.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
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
  return std::make_unique<SubqueryRef>(
    std::make_unique<SelectStatement>(std::move(node)), std::move(alias));
}

std::unique_ptr<QueryNode> RowsBeside(std::unique_ptr<TableRef> values,
                                      std::unique_ptr<TableRef> rows,
                                      const Identifier& alias,
                                      bool in_select_list) {
  auto join = std::make_unique<JoinRef>(JoinRefType::CROSS);
  join->left = std::move(values);
  join->right = std::move(rows);
  join->left_per_outer_row = in_select_list;
  return SelectNode::Of(std::make_unique<StarExpression>(alias),
                        std::move(join));
}

void ReadFrom(const SubqueryRef& values,
              std::vector<std::unique_ptr<ParsedExpression>>& arguments) {
  const auto& columns =
    values.subquery->node->Cast<SelectNode>().select_list;
  for (size_t i = 0; i < arguments.size(); ++i) {
    auto value = std::make_unique<SubqueryExpression>();
    value->GetSubqueryTypeMutable() = SubqueryType::SCALAR;
    value->SubqueryMutable() =
      std::make_unique<SelectStatement>(SelectNode::Of(
        std::make_unique<ColumnRefExpression>(columns[i]->GetAlias()),
        std::make_unique<BaseTableRef>(QualifiedName{values.alias})));
    arguments[i] = std::move(value);
  }
}

bool IsLiteral(const std::unique_ptr<ParsedExpression>& argument) {
  return argument->GetExpressionClass() == ExpressionClass::CONSTANT;
}

std::unique_ptr<QueryNode> OneRowOf(std::unique_ptr<QueryNode> rows) {
  auto first = SelectNode::AllOf(TableOf(std::move(rows)));
  auto limit = std::make_unique<LimitModifier>();
  limit->limit = ConstantExpression::Integer(1);
  first->modifiers.push_back(std::move(limit));
  auto join = std::make_unique<JoinRef>();
  join->type = JoinType::LEFT;
  join->left = std::make_unique<EmptyTableRef>();
  join->right = TableOf(std::move(first));
  join->condition = ConstantExpression::Boolean(true);
  return SelectNode::AllOf(std::move(join));
}

std::unique_ptr<QueryNode> WithResultNames(std::unique_ptr<QueryNode> rows,
                                           const FunctionDefinition& function,
                                           const Identifier& name) {
  auto from = TableOf(std::move(rows), name);
  for (const auto& column : function.result) {
    from->column_name_alias.emplace_back(column.name.empty() ? name
                                                             : column.name);
  }
  return SelectNode::AllOf(std::move(from));
}

std::unique_ptr<QueryNode> FieldsOf(std::unique_ptr<QueryNode> rows,
                                    const LogicalType& type) {
  const Identifier table{"0_rows"};
  const Identifier row{"0_row"};
  auto from = TableOf(std::move(rows), table);
  from->column_name_alias.push_back(row);
  auto fields = std::make_unique<StarExpression>();
  fields->ExpressionMutable() = std::make_unique<CastExpression>(
    type, std::make_unique<ColumnRefExpression>(row, table));
  return SelectNode::Of(std::move(fields), std::move(from));
}

std::unique_ptr<QueryNode> WithOrdinality(std::unique_ptr<QueryNode> rows) {
  auto number = std::make_unique<WindowExpression>(
    QualifiedName{Identifier{RowNumberFun::Name}});
  number->reference.builtin = Kind::WindowFunction;
  number->SetAlias("ordinality");
  auto result = SelectNode::AllOf(TableOf(std::move(rows)));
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
  const bool is_named = absl::c_any_of(
    function.result, [](const auto& column) { return !column.name.empty(); });
  if (function.type == FunctionDefinition::Type::TableMacro || is_named ||
      ref.alias.empty() || !ref.column_name_alias.empty() || names.empty()) {
    return {};
  }
  return std::exchange(names.front(), ref.alias);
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
                : SelectNode::Of(std::move(body.expression),
                                 std::make_unique<EmptyTableRef>());
  const auto child = CreateBinder(context, this);
  child->macro_binding = parameters.get();
  ExpressionBinder binder{*child, context};
  binder.macro_binding = parameters.get();
  PlaceArguments(binder, *node, nullptr);
  return child->BindNode(*node);
}

UnfoldedQuery Binder::UnfoldRoutine(
  TableFunctionRef& ref, std::span<const Object* const> overloads) {
  auto& call = ref.function->Cast<FunctionExpression>();
  const auto location = call.GetQueryLocation().CursorPosition();
  auto chosen = ChooseRoutine(*this, overloads, call, 0);
  if (!chosen.error.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG(chosen.error), CURSOR_POS(location));
  }
  const auto& function = *chosen.function;
  const auto& definition = function.As<FunctionDefinition>();
  const auto& name = call.FunctionName();
  const bool is_procedure =
    definition.type == FunctionDefinition::Type::Procedure;
  if (is_procedure && !allow_procedure_call) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG(name, "() is a procedure"),
                    ERR_HINT("To call a procedure, use CALL."),
                    CURSOR_POS(location));
  }
  if (!is_procedure && allow_procedure_call &&
      !sdb::catalog::IsBuiltin(function.header.oid)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG(name, "() is not a procedure"),
                    ERR_HINT("To call a function, use SELECT."),
                    CURSOR_POS(location));
  }
  Call(function, call.node);

  auto& body_scope = ScopeOf(function);
  const auto& body = RoutineBody::Of(function);
  UnfoldedQuery result{.function = &function, .scope = body_scope};
  auto& arguments = chosen.arguments;
  const auto parameters = BindParameters(function, arguments);
  ExpressionBinder binder{*this, context};
  const bool own_scope = &body_scope != scope;
  const bool own_names = own_scope || !IsMacro(definition);
  if (own_names) {
    binder.FoldArguments(arguments);
    if (body.writes ? !absl::c_all_of(arguments, IsLiteral)
        : own_scope ? NeedCaller(binder, body_scope, arguments)
                    : binder.RunsOutside(arguments)) {
      const Identifier values{
        absl::StrCat(DummyBinding::VALUES_NAME,
                     global_binder_state->shared_macro_arguments++)};
      std::vector<FunctionArgument> passed;
      auto lifted = ExpressionBinder::LiftArguments(
        values, chosen.positional, *parameters, arguments, passed);
      if (!body.writes) {
        auto inner =
          std::make_unique<FunctionExpression>(name, std::move(passed));
        inner->reference.oid = function.header.oid;
        auto rows = std::make_unique<TableFunctionRef>();
        rows->function = std::move(inner);
        rows->alias = name;
        rows->in_select_list = ref.in_select_list;
        return {
          .function = &function,
          .node = RowsBeside(std::move(lifted), std::move(rows), name,
                             ref.in_select_list),
        };
      }
      ReadFrom(*lifted, arguments);
      result.values = std::move(lifted);
    } else {
      binder.KeepArguments(arguments);
    }
  }

  binder.macro_binding = parameters.get();
  optional_ptr<const ExpressionBinder> caller;
  if (HasEnclosingScope()) {
    caller = GetInnermostScope();
  }
  auto& node = result.node;
  std::unique_ptr<TableRef> values;
  if (body.query) {
    node = body.query->Copy();
    if (body.expression) {
      node = OneRowOf(std::move(node));
    } else if (!result.values) {
      values = binder.BindTableMacroArguments(body_scope, *node, *parameters,
                                              arguments);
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
          *parameters, arguments,
          std::vector<bool>(arguments.size(), !result.values), value, true,
          caller);
      }
      const bool is_named =
        !definition.result.empty() && !definition.result.front().name.empty();
      value->SetAlias(is_named ? definition.result.front().name : name);
    }
    node = SelectNode::Of(std::move(value), std::make_unique<EmptyTableRef>());
    if (body.from_query) {
      return result;
    }
  }
  PlaceArguments(binder, *node, caller);
  if (values) {
    const Identifier rows{"0_macro_body"};
    node = RowsBeside(std::move(values), TableOf(std::move(node), rows), rows,
                      ref.in_select_list);
  }
  if (body.query && !definition.result.empty()) {
    node = WithResultNames(std::move(node), definition, name);
  }
  return result;
}

BoundStatement Binder::BindRoutine(TableFunctionRef& ref,
                                   std::span<const Object* const> overloads) {
  auto unfolded = UnfoldRoutine(ref, overloads);
  const auto& function = *unfolded.function;
  const auto& definition = function.As<FunctionDefinition>();
  const bool returns_row = !ref.in_select_list &&
                           definition.result.size() == 1 &&
                           IsRowType(definition.result.front().type);
  if (returns_row && unfolded.scope) {
    unfolded.node = FieldsOf(std::move(unfolded.node),
                             definition.result.front().type);
  }
  const bool with_ordinality =
    ref.with_ordinality == OrdinalityType::WITH_ORDINALITY;
  if (with_ordinality) {
    unfolded.node = WithOrdinality(std::move(unfolded.node));
  }

  const auto child = CreateBinder(context, this);
  child->alias = ref.alias.empty() ? Identifier{"unnamed_query"} : ref.alias;
  BoundStatement values;
  TableIndex values_index;
  if (const auto& given = unfolded.values) {
    const auto outside = CreateBinder(context, this);
    values = outside->BindNode(*given->subquery->node);
    MoveCorrelatedExpressions(*outside);
    values_index = GenerateTableIndex();
    child->bind_context.AddCTEBinding(values_index, given->alias, values.names,
                                      values.types);
  }
  auto query = [&] {
    if (!unfolded.scope) {
      child->allow_procedure_call = allow_procedure_call;
      return child->BindNode(*unfolded.node);
    }
    if (unfolded.scope.get() != scope || !IsMacro(definition)) {
      child->StartBody();
    }
    child->Enter(*unfolded.scope);
    auto rows =
      InBody(function, [&] { return child->BindNode(*unfolded.node); });
    for (auto& source : rows.sources) {
      source.key.clear();
    }
    return rows;
  }();
  if (unfolded.scope && definition.security_definer &&
      ReadsAsAnother(*unfolded.scope)) {
    query.plan = std::make_unique<LogicalSecureView>(function.header.name,
                                                     std::move(query.plan));
  }
  if (const auto& given = unfolded.values) {
    query.plan = std::make_unique<LogicalMaterializedCTE>(
      given->alias, values_index, values.types.size(), std::move(values.plan),
      std::move(query.plan), CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
  }
  Identifier column;
  if (!returns_row) {
    auto types = TypesOf(query, definition);
    query.plan =
      CastLogicalOperatorToTypes(query.types, types, std::move(query.plan));
    query.types = std::move(types);
    column = NameByAlias(definition, ref, query.names);
  }
  const auto index = query.plan->GetRootIndex();
  auto& binding = bind_context.AddSubquery(
    index,
    ref.alias.empty() ? Identifier{absl::StrCat("unnamed_query", index.index)}
                      : ref.alias,
    ref.column_name_alias, query);
  if (ref.alias.empty()) {
    binding.function =
      ref.function->Cast<FunctionExpression>().FunctionName();
  }
  binding.row_is_value =
    query.types.size() == 1 && !with_ordinality && !returns_row &&
    (ref.in_select_list ||
     definition.type != FunctionDefinition::Type::TableMacro);
  if (!column.empty()) {
    binding.AddColumnAlias(column, 0);
  }
  MoveCorrelatedExpressions(*child);
  return query;
}

}  // namespace duckdb
