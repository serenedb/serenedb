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

#include "iresearch/main/connection.hpp"

#include "iresearch/main/parse_iterator.hpp"
#include "iresearch/parser/parsed_data/transaction_info.hpp"
#include "pg/connection_context.hpp"

namespace duckdb {

Connection::Connection()
  : Connection{sdb::SessionIdentity{.login = sdb::EmbeddedLogin()}} {}

Connection::Connection(const sdb::SessionIdentity& identity)
  : context{std::make_shared<sdb::ConnectionContext>(identity)} {}

std::vector<std::unique_ptr<SQLStatement>> Connection::ExtractStatements(
  std::string_view query) {
  std::vector<std::unique_ptr<SQLStatement>> statements;
  ParseIterator parser{*context, query};
  while (parser.Peek()) {
    statements.push_back(parser.GetStatement());
  }
  return statements;
}

void Connection::BeginTransaction() {
  context->RunTransaction(
    TransactionInfo{.type = TransactionType::BEGIN_TRANSACTION});
}

void Connection::Commit() {
  context->RunTransaction(TransactionInfo{.type = TransactionType::COMMIT});
}

void Connection::Rollback() {
  context->RunTransaction(TransactionInfo{.type = TransactionType::ROLLBACK});
}

}  // namespace duckdb
