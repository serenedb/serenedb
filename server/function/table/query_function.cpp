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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/table/range.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/query_node/set_operation.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/base_table.hpp"
#include "server/parser/tableref/file_ref.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/definition_recorder.hpp"

namespace duckdb {
namespace {

[[noreturn]] void ThrowNullArgument() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                  ERR_MSG("Cannot use NULL as function argument"));
}

std::unique_ptr<TableRef> ReplaceQuery(ClientContext& context,
                                       TableFunctionBindInput& input) {
  if (input.inputs[0].IsNull()) {
    ThrowNullArgument();
  }
  Parser parser{context};
  try {
    parser.ParseQuery(StringValue::Get(input.inputs[0]));
  } catch (const irs::SqlError& error) {
    irs::pg::ThrowWithContext("query()", error);
  }
  auto& statements = parser.statements;
  if (statements.size() == 1 &&
      statements.front()->type == StatementType::SELECT_STATEMENT) {
    auto select = downCast<SelectStatement>(std::move(statements.front()));
    ForgetText(*select->node);
    return std::make_unique<SubqueryRef>(std::move(select));
  }
  if (statements.size() > 1 &&
      statements.front()->type == StatementType::CREATE_STATEMENT &&
      statements.back()->type == StatementType::SELECT_STATEMENT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(
        "PIVOT statements without explicit IN clauses are not supported in "
        "query() function. Please specify the pivot values explicitly, e.g.: "
        "PIVOT ... ON col IN (val1, val2, ...)"));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("Expected a single SELECT statement"));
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

std::unique_ptr<QueryNode> UnionAll(const Value& relations, bool by_name) {
  std::vector<std::unique_ptr<QueryNode>> children;
  for (const auto& relation : ListValue::GetChildren(relations)) {
    if (relation.IsNull()) {
      ThrowNullArgument();
    }
    children.push_back(SelectAll(relation));
  }
  if (children.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Input list is empty"));
  }
  if (children.size() == 1) {
    return std::move(children.front());
  }
  return std::make_unique<SetOperationNode>(
    by_name ? SetOperationType::UNION_BY_NAME : SetOperationType::UNION,
    std::move(children), true);
}

std::unique_ptr<TableRef> ReplaceTables(ClientContext&,
                                        TableFunctionBindInput& input) {
  if (absl::c_any_of(input.inputs,
                     [](const Value& value) { return value.IsNull(); })) {
    ThrowNullArgument();
  }
  const auto& relations = input.inputs[0];
  auto node = relations.type().id() == LogicalTypeId::VARCHAR
                ? SelectAll(relations)
                : UnionAll(relations, input.inputs.size() == 2 &&
                                        BooleanValue::Get(input.inputs[1]));
  return std::make_unique<SubqueryRef>(
    std::make_unique<SelectStatement>(std::move(node)));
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
