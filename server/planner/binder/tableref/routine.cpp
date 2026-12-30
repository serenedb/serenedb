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

#include "server/planner/routine.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/kind.hpp"
#include "server/catalog/names.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/function/window/functions.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/empty.hpp"
#include "server/parser/tableref/join.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/body_error.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/secure_view.hpp"
#include "server/planner/routine_body.hpp"
#include "server/planner/table_binding.hpp"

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

void ReadFrom(const Identifier& values,
              std::vector<std::unique_ptr<ParsedExpression>>& arguments) {
  for (auto& argument : arguments) {
    if (argument->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
      continue;
    }
    const auto& column = downCast<ColumnRefExpression>(*argument);
    if (column.IsQualified() && column.ColumnNames().front() == values) {
      argument = SubqueryExpression::Scalar(SelectNode::Of(
        std::make_unique<ColumnRefExpression>(column.GetColumnName()),
        std::make_unique<BaseTableRef>(QualifiedName{values})));
    }
  }
}

std::unique_ptr<QueryNode> DeclaredRows(const FunctionDefinition& function,
                                        const Identifier& name) {
  auto rows = std::make_unique<SelectNode>();
  rows->from_table = std::make_unique<EmptyTableRef>();
  for (const auto& column : function.result) {
    auto value =
      std::make_unique<CastExpression>(column.type, ConstantExpression::Null());
    value->SetAlias(column.name.empty() ? name : column.name);
    rows->select_list.push_back(std::move(value));
  }
  return rows;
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
                       const TableFunctionRef& ref, ColumnNames& names) {
  const bool is_named = absl::c_any_of(
    function.result, [](const auto& column) { return !column.name.empty(); });
  if (function.type == FunctionDefinition::Type::TableMacro ||
      function.returns_record || is_named || ref.alias.empty() ||
      !ref.column_name_alias.empty() || names.bound.empty()) {
    return {};
  }
  return names.RenameFirst(ref.alias);
}

void PlaceArguments(ExpressionBinder& binder, QueryNode& body,
                    const CallSite& site) {
  std::vector<identifier_set_t> lambda_params;
  MacroCall references{.site = site};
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
  auto node = body.query ? std::move(body.query)
                         : SelectNode::Of(std::move(body.expression),
                                          std::make_unique<EmptyTableRef>());
  const auto child = CreateBinder(context, this);
  child->macro_binding = parameters.get();
  ExpressionBinder binder{*child, context};
  binder.macro_binding = parameters.get();
  PlaceArguments(binder, *node, {});
  return child->BindNode(*node);
}

bool Binder::LeavesBodyOf(const FunctionDefinition& function) const {
  return global_binder_state->leaves_text_bodies &&
         function.type == FunctionDefinition::Type::Function &&
         std::holds_alternative<std::string>(function.body);
}

UnfoldedQuery Binder::UnfoldRoutine(TableFunctionRef& ref,
                                    std::span<const Object* const> overloads) {
  auto& call = downCast<FunctionExpression>(*ref.function);
  const auto location = call.GetQueryLocation();
  auto chosen = ChooseRoutine(*this, overloads, call, 0);
  const auto& function = *chosen.function;
  const auto& definition = function.As<FunctionDefinition>();
  const auto& name = call.FunctionName();
  const bool is_procedure =
    definition.type == FunctionDefinition::Type::Procedure;
  if (is_procedure && !allow_procedure_call) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG(name, "() is a procedure"),
      ERR_HINT("To call a procedure, use CALL."), CURSOR_POS(location));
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
  ExpressionBinder binder{*this, context};
  auto& node = result.node;
  if (LeavesBodyOf(definition) && !definition.result.empty() &&
      absl::c_all_of(definition.result, [](const auto& column) {
        return IsExactType(column.type);
      })) {
    node = DeclaredRows(definition, name);
  } else if (body.query) {
    node = body.query->Copy();
    if (body.expression) {
      node = OneRowOf(std::move(node));
    }
  } else {
    auto value = body.expression->Copy();
    const bool takes_first = [&] {
      const auto inside = Inside(body_scope);
      return !IsMacro(definition) && !definition.returns_set &&
             binder.HasSetReturningFunction(*value);
    }();
    if (definition.result.size() > 1 || definition.returns_record) {
      auto fields = std::make_unique<StarExpression>();
      fields->ExpressionMutable() =
        definition.returns_record
          ? std::move(value)
          : std::make_unique<CastExpression>(ResultTypeOf(definition),
                                             std::move(value));
      value = std::move(fields);
    } else {
      if (body.from_query) {
        const auto inside = Inside(body_scope);
        binder.AddSqlFunctionParameters(value, {}, {}, {}, true);
      }
      const bool is_named =
        !definition.result.empty() && !definition.result.front().name.empty();
      value->SetAlias(is_named ? definition.result.front().name : name);
    }
    node = SelectNode::Of(std::move(value), std::make_unique<EmptyTableRef>());
    if (takes_first) {
      node = OneRowOf(std::move(node));
    }
  }

  auto& arguments = chosen.arguments;
  const auto parameters = BindParameters(function, arguments);
  auto site = GetCallSite();
  auto values = binder.BindTableMacroArguments(
    body_scope, *node, *parameters, arguments, site,
    TakesNames(definition, body_scope), body.writes);
  if (values && body.writes) {
    ReadFrom(values->alias, arguments);
    result.values = std::move(values);
    site = {};
  }
  binder.macro_binding = parameters.get();
  {
    const auto inside = Inside(body_scope);
    PlaceArguments(binder, *node, site);
  }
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
  if (returns_row) {
    unfolded.node =
      FieldsOf(std::move(unfolded.node), definition.result.front().type);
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
  child->StartBody();
  child->Enter(*unfolded.scope);
  auto query =
    InBody(function, [&] { return child->BindNode(*unfolded.node); });
  if (definition.security_definer && ReadsAsAnother(*unfolded.scope)) {
    query.plan = std::make_unique<LogicalSecureView>(function.header.name,
                                                     std::move(query.plan));
  }
  if (const auto& given = unfolded.values) {
    query.plan = std::make_unique<LogicalMaterializedCTE>(
      given->alias, values_index, values.types.size(), std::move(values.plan),
      std::move(query.plan), CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
  }
  std::vector<sdb::catalog::Oid> oids;
  if (returns_row) {
    oids = sdb::catalog::ColumnsOfRow(View(), definition.result.front().type);
  } else {
    auto types = TypesOf(query, definition);
    query.plan =
      CastLogicalOperatorToTypes(query.types, types, std::move(query.plan));
    query.types = std::move(types);
  }
  if (with_ordinality) {
    query.names.pop_back();
  }
  const bool gives_value =
    query.names.size() == 1 && !returns_row &&
    (ref.in_select_list ||
     definition.type != FunctionDefinition::Type::TableMacro);
  const auto node = gives_value ? 0 : ref.node;
  auto shown =
    ColumnsOfCall(ref, node, query.names,
                  std::span{query.types}.first(query.names.size()), oids);
  const auto column =
    returns_row ? Identifier{} : NameByAlias(definition, ref, shown.names);
  const auto& aliases = ref.column_name_alias;
  if (with_ordinality) {
    shown.Append(OrdinalityName(shown.names.bound, aliases),
                 LogicalType::BIGINT);
  }
  const auto index = query.plan->GetRootIndex();
  const auto alias = ref.alias.empty()
                       ? Identifier{absl::StrCat("unnamed_query", index.index)}
                       : ref.alias;
  auto binding = std::make_unique<Binding>(
    BindingType::BASE, alias, std::move(shown.types),
    AliasColumnNames(alias, std::move(shown.names), aliases), index);
  binding->given = std::move(shown.given);
  binding->node = node;
  binding->row_is_value = gives_value && !with_ordinality;
  if (ref.alias.empty()) {
    binding->function =
      downCast<FunctionExpression>(*ref.function).FunctionName();
  }
  if (!column.empty()) {
    binding->AddColumnAlias(column, 0);
  }
  query.names = binding->GetColumnDisplayNames();
  query.sources.clear();
  NotePositions(bind_context.AddBinding(std::move(binding)), aliases.size());
  MoveCorrelatedExpressions(*child);
  return query;
}

}  // namespace duckdb
