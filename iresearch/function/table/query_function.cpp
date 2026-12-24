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

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/function/table/range.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/file_ref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

std::unique_ptr<TableRef> ReplaceQuery(ClientContext& context,
                                       TableFunctionBindInput& input) {
  Parser parser{context};
  parser.ParseQuery(StringValue::Get(input.inputs[0]));
  auto& statements = parser.statements;
  if (statements.size() == 1 &&
      statements.front()->type == StatementType::SELECT_STATEMENT) {
    return std::make_unique<SubqueryRef>(
      irs::utils::downCast<SelectStatement>(std::move(statements.front())));
  }
  if (statements.size() > 1 &&
      statements.front()->type == StatementType::CREATE_STATEMENT &&
      statements.back()->type == StatementType::SELECT_STATEMENT) {
    throw ParserException(
      "PIVOT statements without explicit IN clauses are not supported in "
      "query() function. Please specify the pivot values explicitly, e.g.: "
      "PIVOT ... ON col IN (val1, val2, ...)");
  }
  throw ParserException("Expected a single SELECT statement");
}

bool IsFilePath(std::string_view text) {
  bool quoted = false;
  return absl::c_any_of(text, [&](char c) {
    quoted ^= c == '"';
    return !quoted && (c == '/' || c == '\\');
  });
}

std::unique_ptr<QueryNode> SelectAll(const Value& relation) {
  const auto& text = StringValue::Get(relation);
  auto select = std::make_unique<SelectNode>();
  select->select_list.push_back(std::make_unique<StarExpression>());
  if (IsFilePath(text)) {
    select->from_table = std::make_unique<FileRef>(text);
  } else {
    select->from_table =
      std::make_unique<BaseTableRef>(QualifiedName::Parse(text));
  }
  return select;
}

std::unique_ptr<TableRef> ReplaceTables(ClientContext&,
                                        TableFunctionBindInput& input) {
  if (absl::c_any_of(input.inputs,
                     [](const Value& value) { return value.IsNull(); })) {
    throw BinderException("Cannot use NULL as function argument");
  }
  const auto& relations = input.inputs[0];
  auto select = std::make_unique<SelectStatement>();
  if (relations.type().id() == LogicalTypeId::VARCHAR) {
    select->node = SelectAll(relations);
    return std::make_unique<SubqueryRef>(std::move(select));
  }
  std::vector<std::unique_ptr<QueryNode>> children;
  for (const auto& relation : ListValue::GetChildren(relations)) {
    if (relation.IsNull()) {
      throw BinderException("Cannot use NULL as function argument");
    }
    children.push_back(SelectAll(relation));
  }
  if (children.empty()) {
    throw InvalidInputException("Input list is empty");
  }
  const bool by_name =
    input.inputs.size() == 2 && input.inputs[1].GetValue<bool>();
  select->node =
    children.size() == 1
      ? std::move(children.front())
      : std::make_unique<SetOperationNode>(by_name
                                             ? SetOperationType::UNION_BY_NAME
                                             : SetOperationType::UNION,
                                           std::move(children), true);
  return std::make_unique<SubqueryRef>(std::move(select));
}

TableFunction Tables(FunctionSignature signature) {
  TableFunction function{std::move(signature), nullptr, nullptr};
  function.bind_replace = ReplaceTables;
  return function;
}

}  // namespace

void QueryTableFunction::RegisterFunction(BuiltinFunctions& builtins) {
  TableFunction query{
    "query",
    FunctionSignature{}.AddPositionalOnly("query", LogicalType::VARCHAR),
    nullptr, nullptr};
  query.bind_replace = ReplaceQuery;
  builtins.AddFunction(std::move(query));

  TableFunctionSet tables{"query_table"};
  for (const bool is_list : {false, true}) {
    auto signature =
      is_list ? FunctionSignature{}.AddPositionalOnly(
                  "table_names", LogicalType::LIST(LogicalType::VARCHAR))
              : FunctionSignature{}.AddPositionalOnly("table_name",
                                                      LogicalType::VARCHAR);
    tables.AddFunction(Tables(signature));
    signature.AddPositionalOnly("by_name", LogicalType::BOOLEAN);
    tables.AddFunction(Tables(std::move(signature)));
  }
  builtins.AddFunction(std::move(tables));
}

}  // namespace duckdb
