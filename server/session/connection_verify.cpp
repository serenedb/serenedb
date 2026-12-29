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

#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "server/catalog/session.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/parameter.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/parser.hpp"
#include "server/parser/query_node/delete.hpp"
#include "server/parser/query_node/insert.hpp"
#include "server/parser/query_node/update.hpp"
#include "server/parser/statement/delete.hpp"
#include "server/parser/statement/execute.hpp"
#include "server/parser/statement/explain.hpp"
#include "server/parser/statement/insert.hpp"
#include "server/parser/statement/prepare.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/statement/update.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/debug_statement_verification.hpp"

namespace sdb {
namespace {

using Constants =
  duckdb::identifier_map_t<std::unique_ptr<duckdb::ParsedExpression>>;

const std::unique_ptr<duckdb::ParsedExpression>* NavigationOffset(
  duckdb::ParsedExpression& expression) {
  static constexpr std::string_view kNavigation[] = {"first", "last", "next",
                                                     "prev"};
  if (expression.GetExpressionClass() != duckdb::ExpressionClass::FUNCTION) {
    return nullptr;
  }
  auto& function = irs::utils::downCast<duckdb::FunctionExpression>(expression);
  auto& arguments = function.GetArgumentsMutable();
  if (arguments.size() != 2 || !function.GetQualifiedName().schema.empty() ||
      !absl::c_linear_search(kNavigation, function.FunctionName())) {
    return nullptr;
  }
  return &arguments[1].GetExpressionMutable();
}

void TakeConstants(std::unique_ptr<duckdb::ParsedExpression>& expression,
                   Constants& constants) {
  if (expression->GetExpressionType() !=
      duckdb::ExpressionType::VALUE_CONSTANT) {
    const auto* offset = NavigationOffset(*expression);
    duckdb::ParsedExpressionIterator::EnumerateChildren(
      *expression, [&](std::unique_ptr<duckdb::ParsedExpression>& child) {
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
              .emplace(duckdb::Identifier{absl::StrCat(constants.size() + 1)},
                       std::move(expression))
              .first;
  }
  auto parameter = std::make_unique<duckdb::ParameterExpression>();
  parameter->IdentifierMutable() = known->first;
  parameter->SetAlias(alias);
  expression = std::move(parameter);
}

std::unique_ptr<duckdb::SQLStatement> Reparsed(
  ConnectionContext& context, duckdb::SQLStatement& statement) {
  duckdb::Parser parser{context};
  parser.ParseQuery(statement.ToString());
  return std::move(parser.statements[0]);
}

template<typename Statement, typename Node>
std::unique_ptr<duckdb::SQLStatement> RoundTrip(
  duckdb::SQLStatement& statement) {
  duckdb::Allocator allocator;
  duckdb::MemoryStream stream{allocator};
  const duckdb::QueryNode& node =
    *irs::utils::downCast<Statement>(statement).node;
  duckdb::BinarySerializer::Serialize(node, stream);
  stream.Rewind();
  auto result = std::make_unique<Statement>();
  result->node = irs::utils::downCast<Node>(
    duckdb::BinaryDeserializer::Deserialize<duckdb::QueryNode>(stream));
  return result;
}

std::unique_ptr<duckdb::SQLStatement> Stored(duckdb::SQLStatement& statement) {
  switch (statement.type) {
    case duckdb::StatementType::SELECT_STATEMENT:
      return RoundTrip<duckdb::SelectStatement, duckdb::QueryNode>(statement);
    case duckdb::StatementType::INSERT_STATEMENT:
      return RoundTrip<duckdb::InsertStatement, duckdb::InsertQueryNode>(
        statement);
    case duckdb::StatementType::DELETE_STATEMENT:
      return RoundTrip<duckdb::DeleteStatement, duckdb::DeleteQueryNode>(
        statement);
    case duckdb::StatementType::UPDATE_STATEMENT:
      return RoundTrip<duckdb::UpdateStatement, duckdb::UpdateQueryNode>(
        statement);
    default:
      return nullptr;
  }
}

bool TakesArguments(const duckdb::SQLStatement& statement,
                    const duckdb::QueryParameters& parameters) {
  return !statement.named_param_map.empty() ||
         (parameters.statement_args && !parameters.statement_args->empty());
}

}  // namespace

std::unique_ptr<duckdb::SQLStatement> ConnectionContext::VerifyPrepared(
  ConnectionLock& lock, duckdb::SQLStatement& statement) {
  Constants constants;
  auto select = std::make_unique<duckdb::SelectStatement>(
    irs::utils::downCast<duckdb::SelectStatement>(statement).node->Copy());
  duckdb::ParsedExpressionIterator::EnumerateQueryNodeChildren(
    *select->node, [&](std::unique_ptr<duckdb::ParsedExpression>& child) {
      TakeConstants(child, constants);
    });
  for (const auto& constant : constants) {
    select->named_param_map[constant.first] = 0;
  }
  const duckdb::Identifier name{
    absl::StrCat("sdb_verified_",
                 duckdb::UUID::ToString(duckdb::UUID::GenerateRandomUUID()))};
  auto prepare = std::make_unique<duckdb::PrepareStatement>();
  prepare->name = name;
  prepare->statement = std::move(select);
  duckdb::QueryParameters parameters;
  parameters.result_eagerness = duckdb::ResultEagerness::FORCED;
  const auto prepared =
    RunStatement(lock, std::move(prepare), parameters, false);
  if (prepared->HasError()) {
    if (prepared->GetErrorObject().errcode == ERRCODE_INTERNAL_ERROR) {
      prepared->ThrowIfError("Failed prepare during verify: ");
    }
    return nullptr;
  }
  auto execute = std::make_unique<duckdb::ExecuteStatement>();
  execute->name = name;
  execute->named_values = std::move(constants);
  return execute;
}

std::unique_ptr<duckdb::SQLStatement> ConnectionContext::VerifyExplained(
  ConnectionLock& lock, duckdb::SQLStatement& statement, bool as_sql,
  bool strict) {
  const auto shared = as_sql && _session->AutoCommit();
  if (shared) {
    _session->SetAutoCommit(false);
  }
  const absl::Cleanup end = [&, profiles = config.enable_profiler,
                             collector = get_result_collector] {
    config.enable_profiler = profiles;
    get_result_collector = collector;
    if (shared && _session->Aborted()) {
      _session->Rollback(*this);
    } else if (shared) {
      _session->SetAutoCommit(true);
    }
  };
  config.enable_profiler = false;
  get_result_collector = nullptr;

  auto explain = std::make_unique<duckdb::ExplainStatement>(
    statement.Copy(), as_sql ? duckdb::ExplainType::EXPLAIN_SQL
                             : duckdb::ExplainType::EXPLAIN_STANDARD);
  explain->allow_unsupported_sql = as_sql && !strict;
  duckdb::QueryParameters parameters;
  parameters.result_eagerness = duckdb::ResultEagerness::FORCED;
  const auto explained =
    RunStatement(lock, std::move(explain), parameters, false);
  explained->ThrowIfError();
  if (!as_sql) {
    return nullptr;
  }
  const auto chunk = explained->Fetch();
  if (!chunk || chunk->size() == 0) {
    SDB_ASSERT(!strict);
    return nullptr;
  }
  duckdb::Parser parser{*this};
  parser.ParseQuery(
    chunk->GetValue(chunk->ColumnCount() - 1, 0).GetValue<std::string>());
  if (parser.statements.size() != 1 ||
      parser.statements[0]->type != duckdb::StatementType::SELECT_STATEMENT ||
      !parser.statements[0]->named_param_map.empty()) {
    THROW_SQL_ERROR(
      ERR_MSG("SQL export verification did not produce one "
              "parameter-free SELECT"));
  }
  return std::move(parser.statements[0]);
}

void ConnectionContext::StatementVerification(
  ConnectionLock& lock, std::unique_ptr<duckdb::SQLStatement>& statement,
  const duckdb::QueryParameters& parameters) {
  if (statement->type == duckdb::StatementType::LOGICAL_PLAN_STATEMENT) {
    return;
  }
  const auto verification = duckdb::ArmedDebugStatementVerification();
  const auto selects =
    statement->type == duckdb::StatementType::SELECT_STATEMENT;
  auto verified = [&] -> std::unique_ptr<duckdb::SQLStatement> {
    switch (verification) {
      case duckdb::DebugStatementVerification::NONE:
        return nullptr;
      case duckdb::DebugStatementVerification::COPY_STATEMENT:
        return statement->Copy();
      case duckdb::DebugStatementVerification::REPARSE_STATEMENT:
        return Reparsed(*this, *statement);
      case duckdb::DebugStatementVerification::SERIALIZE_STATEMENT:
        return Stored(*statement);
      case duckdb::DebugStatementVerification::PREPARED_STATEMENT:
        return selects && !TakesArguments(*statement, parameters)
                 ? VerifyPrepared(lock, *statement)
                 : nullptr;
      case duckdb::DebugStatementVerification::EXPLAIN_STATEMENT:
        return statement->type == duckdb::StatementType::EXPLAIN_STATEMENT ||
                   TakesArguments(*statement, parameters)
                 ? nullptr
                 : VerifyExplained(lock, *statement, false, false);
      case duckdb::DebugStatementVerification::EXPLAIN_SQL:
      case duckdb::DebugStatementVerification::EXPLAIN_SQL_STRICT:
        return selects && !TakesArguments(*statement, parameters)
                 ? VerifyExplained(
                     lock, *statement, true,
                     verification ==
                       duckdb::DebugStatementVerification::EXPLAIN_SQL_STRICT)
                 : nullptr;
    }
  }();
  if (verified) {
    verified->query = std::move(statement->query);
    statement = std::move(verified);
  }
}

}  // namespace sdb
