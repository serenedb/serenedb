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

#include "catalog/builtin_text.hpp"
#include "catalog/definition.hpp"
#include "catalog/kind.hpp"
#include "catalog/object.hpp"
#include "catalog/oid.hpp"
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
#include "iresearch/parser/query_node/query_outputs.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/statement/visit_query.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/routine.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using sdb::catalog::FunctionDefinition;

std::unique_ptr<QueryNode> ParseBody(std::string_view text,
                                     ParserOptions options) {
  Parser parser{options};
  parser.ParseQuery(text);
  if (parser.statements.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_FUNCTION_DEFINITION),
      ERR_MSG("Function body must contain exactly one statement"));
  }
  std::unique_ptr<QueryNode> body;
  VisitQuery(*parser.statements.front(),
             [&](auto& node) { body = std::move(node); });
  if (!body) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Unsupported statement type in SQL function/procedure body: ",
              text));
  }
  ForgetText(*body);
  return body;
}

std::unique_ptr<ParsedExpression> ParseValue(std::string_view text,
                                             ParserOptions options) {
  auto value = Parser{options}.ParseSingleExpression(text);
  ForgetText(*value);
  return value;
}

std::unique_ptr<ParsedExpression> ParameterReference(const Identifier& name) {
  return std::make_unique<ColumnRefExpression>(
    name, QualifiedName{DummyBinding::DUMMY_NAME});
}

size_t PositionOf(const ParameterExpression& parameter) {
  const std::string_view written = parameter.Identifier();
  size_t position = 0;
  const auto* end = written.data() + written.size();
  const auto [parsed, error] =
    fast_float::from_chars(written.data(), end, position);
  return error == std::errc{} && parsed == end ? position : 0;
}

void NameParameters(std::unique_ptr<ParsedExpression>& expression,
                    std::span<const Identifier> names) {
  if (!expression) {
    return;
  }
  if (expression->GetExpressionClass() == ExpressionClass::PARAMETER) {
    const auto& written = downCast<ParameterExpression>(*expression);
    const auto position = PositionOf(written);
    if (position == 0 || position > names.size()) {
      ThrowNoParameter(written);
    }
    auto parameter = ParameterReference(names[position - 1]);
    parameter->SetAlias(expression->GetAlias());
    parameter->SetQueryLocation(expression->GetQueryLocation());
    expression = std::move(parameter);
    return;
  }
  const auto name = [&](std::unique_ptr<ParsedExpression>& child) {
    NameParameters(child, names);
  };
  if (expression->GetExpressionClass() == ExpressionClass::SUBQUERY) {
    ParsedExpressionIterator::EnumerateQueryNodeChildren(
      *downCast<SubqueryExpression>(*expression).SubqueryMutable()->node, name);
  }
  ParsedExpressionIterator::EnumerateChildren(*expression, name);
}

std::unique_ptr<QueryNode> RowOf(std::unique_ptr<ParsedExpression> expression,
                                 bool record) {
  if (record) {
    auto fields = std::make_unique<StarExpression>();
    fields->ExpressionMutable() = std::move(expression);
    expression = std::move(fields);
  }
  return SelectNode::Of(std::move(expression),
                        std::make_unique<EmptyTableRef>());
}

std::unique_ptr<QueryNode> RecordOf(std::unique_ptr<QueryNode> body,
                                    const LogicalType& row) {
  const Identifier alias{"record"};
  auto from = std::make_unique<SubqueryRef>(
    std::make_unique<SelectStatement>(std::move(body)), alias);
  const auto& columns = StructType::GetChildTypes(row);
  std::vector<std::unique_ptr<ParsedExpression>> fields;
  fields.reserve(columns.size());
  from->column_name_alias.reserve(columns.size());
  for (const auto& [name, _] : columns) {
    auto field = std::make_unique<ColumnRefExpression>(name, alias);
    field->SetAlias(name);
    fields.push_back(std::move(field));
    from->column_name_alias.push_back(name);
  }
  return SelectNode::Of(
    FunctionExpression::Builtin("struct_pack", std::move(fields)),
    std::move(from));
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
  return SelectNode::Of(
    std::move(all_rows_read),
    std::make_unique<SubqueryRef>(
      std::make_unique<SelectStatement>(std::move(body)), alias));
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
  auto node = SelectNode::AllOf(std::make_unique<SubqueryRef>(
    std::make_unique<SelectStatement>(std::move(body))));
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

bool Writes(const QueryNode& body) {
  switch (body.type) {
    case QueryNodeType::INSERT_QUERY_NODE:
    case QueryNodeType::UPDATE_QUERY_NODE:
    case QueryNodeType::DELETE_QUERY_NODE:
    case QueryNodeType::MERGE_QUERY_NODE:
      return true;
    default:
      return absl::c_any_of(body.cte_map.map, [](const auto& cte) {
        return Writes(*cte.second->query_node);
      });
  }
}

}  // namespace

RoutineBody::RoutineBody(const FunctionDefinition& definition,
                         bool is_builtin) {
  std::visit(absl::Overload{
               [&](const std::string& text) {
                 const ParserOptions options{
                   .integer_division = definition.integer_division,
                 };
                 if (definition.type == FunctionDefinition::Type::ScalarMacro) {
                   expression = is_builtin
                                  ? sdb::catalog::ParseBuiltinExpression(text)
                                  : ParseValue(text, options);
                 } else {
                   query = is_builtin ? sdb::catalog::ParseBuiltinQuery(text)
                                      : ParseBody(text, options);
                 }
               },
               [&](const sdb::catalog::StoredExpression& tree) {
                 expression = tree->Copy();
               },
               [&](const std::vector<sdb::catalog::StoredQuery>& queries) {
                 query = queries.back()->Copy();
               },
             },
             definition.body);

  const auto names = InputNamesOf(definition);
  const std::span<const Identifier> positions =
    IsMacro(definition) ? std::span<const Identifier>{} : names;
  if (query) {
    writes = Writes(*query);
    for (auto& [_, cte] : query->cte_map.map) {
      cte->is_at_top_of_body = true;
    }
    ParsedExpressionIterator::EnumerateQueryNodeChildren(
      *query, [&](std::unique_ptr<ParsedExpression>& child) {
        NameParameters(child, positions);
      });
  } else {
    NameParameters(expression, positions);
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
  if (rows || GivesFields(definition, *query)) {
    query = RecordOf(std::move(query), ResultTypeOf(definition));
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
    expression = SubqueryExpression::Scalar(std::move(query));
    query = std::move(rows);
    from_query = true;
  }
}

bool GivesFields(const FunctionDefinition& function, const QueryNode& body) {
  const auto& result = function.result;
  if (result.size() != 1 || !IsRowType(result.front().type)) {
    return false;
  }
  const auto* node = &body;
  while (node->type == QueryNodeType::SET_OPERATION_NODE) {
    node = downCast<SetOperationNode>(*node).children.front().get();
  }
  const auto* outputs = OutputsOf(*node);
  return outputs && !outputs->empty() &&
         (outputs->size() > 1 ||
          outputs->front()->GetExpressionClass() == ExpressionClass::STAR);
}

const RoutineBody& RoutineBody::Of(const sdb::catalog::Object& function) {
  const auto& definition = function.As<FunctionDefinition>();
  return definition.prepared.Get([&] {
    return RoutineBody{definition,
                       sdb::catalog::IsBuiltin(function.header.oid)};
  });
}

void ThrowNoParameter(const ParameterExpression& parameter) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_PARAMETER),
                  ERR_MSG("there is no parameter $", parameter.Identifier()),
                  CURSOR_POS(parameter.GetQueryLocation().CursorPosition()));
}

}  // namespace duckdb
