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
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <memory>
#include <utility>

#include "catalog/session.h"
#include "iresearch/common/enums/debug_statement_verification.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/serializer/binary_deserializer.hpp"
#include "iresearch/common/serializer/binary_serializer.hpp"
#include "iresearch/common/serializer/memory_stream.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/parameter_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/statement/delete_statement.hpp"
#include "iresearch/parser/statement/execute_statement.hpp"
#include "iresearch/parser/statement/explain_statement.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/statement/prepare_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using Constants = identifier_map_t<std::unique_ptr<ParsedExpression>>;

const std::unique_ptr<ParsedExpression>* NavigationOffset(
  ParsedExpression& expression) {
  static constexpr std::string_view kNavigation[] = {"first", "last", "next",
                                                     "prev"};
  if (expression.GetExpressionClass() != ExpressionClass::FUNCTION) {
    return nullptr;
  }
  auto& function = expression.Cast<FunctionExpression>();
  auto& arguments = function.GetArgumentsMutable();
  if (arguments.size() != 2 || !function.GetQualifiedName().schema.empty() ||
      !absl::c_linear_search(kNavigation, function.FunctionName())) {
    return nullptr;
  }
  return &arguments[1].GetExpressionMutable();
}

void TakeConstants(std::unique_ptr<ParsedExpression>& expression,
                   Constants& constants) {
  if (expression->GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
    const auto* offset = NavigationOffset(*expression);
    ParsedExpressionIterator::EnumerateChildren(
      *expression, [&](std::unique_ptr<ParsedExpression>& child) {
        if (&child != offset) {
          TakeConstants(child, constants);
        }
      });
    return;
  }
  const auto alias = expression->GetAlias();
  expression->ClearAlias();
  auto known = absl::c_find_if(constants, [&](const auto& constant) {
    return constant.second->Equals(*expression);
  });
  if (known == constants.end()) {
    known = constants
              .emplace(Identifier{absl::StrCat(constants.size() + 1)},
                       std::move(expression))
              .first;
  }
  auto parameter = std::make_unique<ParameterExpression>();
  parameter->IdentifierMutable() = known->first;
  parameter->SetAlias(alias);
  expression = std::move(parameter);
}

std::unique_ptr<SQLStatement> Reparsed(ClientContext& context,
                                       SQLStatement& statement) {
  Parser parser{context};
  parser.ParseQuery(statement.ToString());
  return std::move(parser.statements[0]);
}

template<typename Statement, typename Node>
std::unique_ptr<SQLStatement> RoundTrip(SQLStatement& statement) {
  Allocator allocator;
  MemoryStream stream{allocator};
  SerializationOptions options;
  options.storage_compatibility = StorageCompatibility::SereneDBLatest();
  const QueryNode& node = *statement.Cast<Statement>().node;
  BinarySerializer::Serialize(node, stream, options);
  stream.Rewind();
  auto result = std::make_unique<Statement>();
  result->node = irs::utils::downCast<Node>(
    BinaryDeserializer::Deserialize<QueryNode>(stream));
  return result;
}

std::unique_ptr<SQLStatement> Stored(SQLStatement& statement) {
  switch (statement.type) {
    case StatementType::SELECT_STATEMENT:
      return RoundTrip<SelectStatement, QueryNode>(statement);
    case StatementType::INSERT_STATEMENT:
      return RoundTrip<InsertStatement, InsertQueryNode>(statement);
    case StatementType::DELETE_STATEMENT:
      return RoundTrip<DeleteStatement, DeleteQueryNode>(statement);
    case StatementType::UPDATE_STATEMENT:
      return RoundTrip<UpdateStatement, UpdateQueryNode>(statement);
    default:
      return nullptr;
  }
}

bool TakesArguments(const SQLStatement& statement,
                    const QueryParameters& parameters) {
  return !statement.named_param_map.empty() ||
         (parameters.statement_args && !parameters.statement_args->empty());
}

}  // namespace

std::unique_ptr<SQLStatement> ClientContext::VerifyPrepared(
  ClientContextLock& lock, SQLStatement& statement) {
  Constants constants;
  auto select = std::make_unique<SelectStatement>(
    statement.Cast<SelectStatement>().node->Copy());
  ParsedExpressionIterator::EnumerateQueryNodeChildren(
    *select->node, [&](std::unique_ptr<ParsedExpression>& child) {
      TakeConstants(child, constants);
    });
  for (const auto& constant : constants) {
    select->named_param_map[constant.first] = 0;
  }
  const Identifier name{absl::StrCat(
    "sdb_verified_", UUID::ToString(UUID::GenerateRandomUUID()))};
  auto prepare = std::make_unique<PrepareStatement>();
  prepare->name = name;
  prepare->statement = std::move(select);
  QueryParameters parameters;
  parameters.result_eagerness = ResultEagerness::FORCED;
  const auto prepared =
    RunStatement(lock, std::move(prepare), parameters, false);
  if (prepared->HasError()) {
    if (prepared->GetErrorType() == ExceptionType::INTERNAL) {
      prepared->ThrowError("Failed prepare during verify: ");
    }
    return nullptr;
  }
  auto execute = std::make_unique<ExecuteStatement>();
  execute->name = name;
  execute->named_values = std::move(constants);
  return execute;
}

std::unique_ptr<SQLStatement> ClientContext::VerifyExplained(
  ClientContextLock& lock, SQLStatement& statement, bool as_sql, bool strict) {
  const auto shared = as_sql && _session->AutoCommit();
  if (shared) {
    _session->SetAutoCommit(false);
  }
  const absl::Cleanup end = [&, profiles = config.enable_profiler,
                             collector = config.get_result_collector] {
    config.enable_profiler = profiles;
    config.get_result_collector = collector;
    if (shared && _session->Aborted()) {
      _session->Rollback(*this);
    } else if (shared) {
      _session->SetAutoCommit(true);
    }
  };
  config.enable_profiler = false;
  config.get_result_collector = nullptr;

  auto explain = std::make_unique<ExplainStatement>(
    statement.Copy(),
    as_sql ? ExplainType::EXPLAIN_SQL : ExplainType::EXPLAIN_STANDARD);
  explain->allow_unsupported_sql = as_sql && !strict;
  QueryParameters parameters;
  parameters.result_eagerness = ResultEagerness::FORCED;
  const auto explained =
    RunStatement(lock, std::move(explain), parameters, false);
  explained->ThrowIfError();
  if (!as_sql) {
    return nullptr;
  }
  const auto chunk = explained->Fetch();
  if (!chunk || chunk->size() == 0) {
    D_ASSERT(!strict);
    return nullptr;
  }
  Parser parser{*this};
  parser.ParseQuery(
    chunk->GetValue(chunk->ColumnCount() - 1, 0).GetValue<std::string>());
  if (parser.statements.size() != 1 ||
      parser.statements[0]->type != StatementType::SELECT_STATEMENT ||
      !parser.statements[0]->named_param_map.empty()) {
    THROW_SQL_ERROR(ERR_MSG("SQL export verification did not produce one "
                            "parameter-free SELECT"));
  }
  return std::move(parser.statements[0]);
}

void ClientContext::StatementVerification(
  ClientContextLock& lock, std::unique_ptr<SQLStatement>& statement,
  const QueryParameters& parameters) {
  const auto verification = ArmedDebugStatementVerification();
  const auto selects = statement->type == StatementType::SELECT_STATEMENT;
  auto verified = [&] -> std::unique_ptr<SQLStatement> {
    switch (verification) {
      case DebugStatementVerification::NONE:
        return nullptr;
      case DebugStatementVerification::COPY_STATEMENT:
        return statement->type == StatementType::LOGICAL_PLAN_STATEMENT
                 ? nullptr
                 : statement->Copy();
      case DebugStatementVerification::REPARSE_STATEMENT:
        return Reparsed(*this, *statement);
      case DebugStatementVerification::SERIALIZE_STATEMENT:
        return Stored(*statement);
      case DebugStatementVerification::PREPARED_STATEMENT:
        return selects && !TakesArguments(*statement, parameters)
                 ? VerifyPrepared(lock, *statement)
                 : nullptr;
      case DebugStatementVerification::EXPLAIN_STATEMENT:
        return statement->type == StatementType::EXPLAIN_STATEMENT ||
                   TakesArguments(*statement, parameters)
                 ? nullptr
                 : VerifyExplained(lock, *statement, false, false);
      case DebugStatementVerification::EXPLAIN_SQL:
      case DebugStatementVerification::EXPLAIN_SQL_STRICT:
        return selects && !TakesArguments(*statement, parameters)
                 ? VerifyExplained(
                     lock, *statement, true,
                     verification ==
                       DebugStatementVerification::EXPLAIN_SQL_STRICT)
                 : nullptr;
    }
  }();
  if (verified) {
    verified->query = std::move(statement->query);
    statement = std::move(verified);
  }
}

}  // namespace duckdb
