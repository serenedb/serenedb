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

#include "iresearch/planner/routine_body.hpp"

#include <absl/functional/overload.h>
#include <fast_float/fast_float.h>

#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "catalog/definition.h"
#include "catalog/kind.h"
#include "catalog/object.h"
#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/expression/case_expression.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/parameter_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/routine.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using sdb::catalog::FunctionDefinition;

std::unique_ptr<QueryNode> ParseBody(std::string_view text) {
  auto parser = Parser::GetBuiltinParser();
  parser.ParseQuery(text);
  if (parser.statements.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
      ERR_MSG("Function body must contain exactly one statement"));
  }
  auto& statement = *parser.statements.front();
  auto body = [&] -> std::unique_ptr<QueryNode> {
    switch (statement.type) {
      case StatementType::SELECT_STATEMENT:
        return std::move(statement.Cast<SelectStatement>().node);
      case StatementType::INSERT_STATEMENT:
        return std::move(statement.Cast<InsertStatement>().node);
      case StatementType::UPDATE_STATEMENT:
        return std::move(statement.Cast<UpdateStatement>().node);
      case StatementType::DELETE_STATEMENT:
        return std::move(statement.Cast<DeleteStatement>().node);
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("Unsupported statement type in SQL function/procedure body: ",
                  text));
    }
  }();
  ForgetText(*body);
  return body;
}

std::unique_ptr<ParsedExpression> ParameterReference(const Identifier& name) {
  return std::make_unique<ColumnRefExpression>(
    name, QualifiedName{DummyBinding::DUMMY_NAME});
}

void NameParameters(std::unique_ptr<ParsedExpression>& expression,
                    std::span<const Identifier> names) {
  if (!expression) {
    return;
  }
  if (expression->GetExpressionClass() == ExpressionClass::PARAMETER) {
    const std::string_view written =
      expression->Cast<ParameterExpression>().Identifier();
    size_t position = 0;
    const auto* end = written.data() + written.size();
    const auto [parsed, error] =
      fast_float::from_chars(written.data(), end, position);
    if (error == std::errc{} && parsed == end && position >= 1 &&
        position <= names.size()) {
      auto parameter = ParameterReference(names[position - 1]);
      parameter->SetAlias(expression->GetAlias());
      parameter->SetQueryLocation(expression->GetQueryLocation());
      expression = std::move(parameter);
    }
    return;
  }
  const auto name = [&](std::unique_ptr<ParsedExpression>& child) {
    NameParameters(child, names);
  };
  if (expression->GetExpressionClass() == ExpressionClass::SUBQUERY) {
    ParsedExpressionIterator::EnumerateQueryNodeChildren(
      *expression->Cast<SubqueryExpression>().SubqueryMutable()->node, name);
  }
  ParsedExpressionIterator::EnumerateChildren(*expression, name);
}

std::unique_ptr<SelectStatement> StatementOf(std::unique_ptr<QueryNode> node) {
  auto statement = std::make_unique<SelectStatement>();
  statement->node = std::move(node);
  return statement;
}

std::unique_ptr<ParsedExpression> ScalarSubquery(
  std::unique_ptr<QueryNode> node) {
  auto subquery = std::make_unique<SubqueryExpression>();
  subquery->GetSubqueryTypeMutable() = SubqueryType::SCALAR;
  subquery->SubqueryMutable() = StatementOf(std::move(node));
  return subquery;
}

std::unique_ptr<QueryNode> RowOf(std::unique_ptr<ParsedExpression> expression,
                                 bool record) {
  auto row = std::make_unique<SelectNode>();
  if (record) {
    auto fields = std::make_unique<StarExpression>();
    fields->ExpressionMutable() = std::move(expression);
    expression = std::move(fields);
  }
  row->select_list.push_back(std::move(expression));
  row->from_table = std::make_unique<EmptyTableRef>();
  return row;
}

std::unique_ptr<QueryNode> RecordOf(
  std::unique_ptr<QueryNode> body,
  std::span<const sdb::catalog::ResultColumn> columns) {
  const Identifier alias{"0_record"};
  auto from = std::make_unique<SubqueryRef>(StatementOf(std::move(body)), alias);
  std::vector<std::unique_ptr<ParsedExpression>> fields;
  fields.reserve(columns.size());
  from->column_name_alias.reserve(columns.size());
  for (const auto& column : columns) {
    auto field = std::make_unique<ColumnRefExpression>(column.name, alias);
    field->SetAlias(column.name);
    fields.push_back(std::move(field));
    from->column_name_alias.emplace_back(column.name);
  }
  auto record = std::make_unique<SelectNode>();
  record->select_list.push_back(
    FunctionExpression::Builtin("struct_pack", std::move(fields)));
  record->from_table = std::move(from);
  return record;
}

std::unique_ptr<ParsedExpression> NullOf(const LogicalType& type) {
  return std::make_unique<CastExpression>(type, ConstantExpression::Null());
}

std::unique_ptr<QueryNode> RunForNothing(std::unique_ptr<QueryNode> body,
                                         const LogicalType& type) {
  const Identifier alias{"0_void_body"};
  std::vector<std::unique_ptr<ParsedExpression>> row;
  row.push_back(std::make_unique<ColumnRefExpression>(alias));
  std::vector<std::unique_ptr<ParsedExpression>> hash;
  hash.push_back(FunctionExpression::Builtin("hash", std::move(row)));
  auto all_rows_read = std::make_unique<CaseExpression>();
  all_rows_read->CaseChecksMutable().push_back({
    .when_expr = std::make_unique<OperatorExpression>(
      ExpressionType::OPERATOR_IS_NULL,
      FunctionExpression::Builtin("max", std::move(hash),
                                  sdb::catalog::Kind::Aggregate)),
    .then_expr = NullOf(type),
  });
  all_rows_read->ElseMutable() = NullOf(type);
  auto node = std::make_unique<SelectNode>();
  node->select_list.push_back(std::move(all_rows_read));
  node->from_table =
    std::make_unique<SubqueryRef>(StatementOf(std::move(body)), alias);
  return node;
}

std::unique_ptr<ParsedExpression> HasNullArgument(
  std::span<const Identifier> names) {
  std::vector<std::unique_ptr<ParsedExpression>> nulls;
  nulls.reserve(names.size());
  for (const auto& name : names) {
    nulls.push_back(std::make_unique<OperatorExpression>(
      ExpressionType::OPERATOR_IS_NULL, ParameterReference(name)));
  }
  if (nulls.size() == 1) {
    return std::move(nulls.front());
  }
  return std::make_unique<ConjunctionExpression>(ExpressionType::CONJUNCTION_OR,
                                                 std::move(nulls));
}

std::unique_ptr<QueryNode> UnlessNull(std::unique_ptr<QueryNode> body,
                                      std::span<const Identifier> names) {
  auto node = std::make_unique<SelectNode>();
  node->select_list.push_back(std::make_unique<StarExpression>());
  node->from_table = std::make_unique<SubqueryRef>(StatementOf(std::move(body)));
  node->where_clause = std::make_unique<OperatorExpression>(
    ExpressionType::OPERATOR_NOT, HasNullArgument(names));
  return node;
}

std::unique_ptr<ParsedExpression> UnlessNull(
  std::unique_ptr<ParsedExpression> body, std::span<const Identifier> names) {
  auto checked = std::make_unique<CaseExpression>();
  checked->CaseChecksMutable().push_back({
    .when_expr = HasNullArgument(names),
    .then_expr = ConstantExpression::Null(),
  });
  checked->ElseMutable() = std::move(body);
  return checked;
}

}  // namespace

RoutineBody::RoutineBody(const FunctionDefinition& definition) {
  std::visit(absl::Overload{
               [&](const std::string& text) { query = ParseBody(text); },
               [&](const sdb::catalog::StoredExpression& tree) {
                 expression = tree->Copy();
               },
               [&](const std::vector<sdb::catalog::StoredQuery>& queries) {
                 query = queries.back()->Copy();
               },
             },
             definition.body);
  if (definition.type == FunctionDefinition::Type::ScalarMacro ||
      definition.type == FunctionDefinition::Type::TableMacro) {
    return;
  }

  std::vector<Identifier> names;
  names.reserve(definition.parameters.size());
  for (const auto& parameter : InputsOf(definition)) {
    names.push_back(NameOf(parameter, names.size()));
  }
  if (query) {
    ParsedExpressionIterator::EnumerateQueryNodeChildren(
      *query, [&](std::unique_ptr<ParsedExpression>& child) {
        NameParameters(child, names);
      });
  } else {
    NameParameters(expression, names);
  }

  const auto& result = definition.result;
  const bool record = result.size() > 1;
  const bool strict = definition.strict && !names.empty();
  const bool returns_nothing =
    result.size() == 1 && !definition.returns_set && IsVoid(result[0].type);
  if (expression && definition.returns_set) {
    query = RowOf(std::move(expression), record);
  }
  if (!query) {
    if (returns_nothing) {
      expression = NullOf(result[0].type);
    } else if (strict) {
      expression = UnlessNull(std::move(expression), names);
    }
    return;
  }
  const bool scalar = !result.empty() && !definition.returns_set;
  auto rows = scalar && record ? query->Copy() : nullptr;
  if (rows) {
    query = RecordOf(std::move(query), result);
  } else if (returns_nothing) {
    query = RunForNothing(std::move(query), result[0].type);
  }
  if (strict) {
    query = UnlessNull(std::move(query), names);
    if (rows) {
      rows = UnlessNull(std::move(rows), names);
    }
  }
  if (scalar) {
    expression = ScalarSubquery(std::move(query));
    query = std::move(rows);
    from_query = true;
  }
}

const RoutineBody& RoutineBody::Of(const sdb::catalog::Object& function) {
  const auto& definition = function.As<FunctionDefinition>();
  return definition.prepared.Of(definition);
}

RoutineSlot& RoutineSlot::operator=(const RoutineSlot& other) {
  if (this != &other) {
    std::default_delete<const RoutineBody>{}(
      _body.exchange(nullptr, std::memory_order_relaxed));
  }
  return *this;
}

RoutineSlot::~RoutineSlot() {
  std::default_delete<const RoutineBody>{}(
    _body.load(std::memory_order_relaxed));
}

const RoutineBody& RoutineSlot::Of(const FunctionDefinition& definition) const {
  const auto* body = _body.load(std::memory_order_acquire);
  if (!body) {
    auto made = std::make_unique<const RoutineBody>(definition);
    if (_body.compare_exchange_strong(body, made.get(),
                                      std::memory_order_acq_rel,
                                      std::memory_order_acquire)) {
      body = made.release();
    }
  }
  return *body;
}

}  // namespace duckdb
