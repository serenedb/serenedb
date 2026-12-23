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

#include "network/pg/simple_query.h"

#include <iresearch/main/client_context.hpp>
#include <iresearch/main/parse_iterator.hpp>
#include <utility>

#include "network/pg/protocol_state.h"
#include "pg/connection_context.h"

namespace sdb::network::pg {

void SimpleQuery::Parse(std::string_view query) {
  std::vector<std::unique_ptr<duckdb::SQLStatement>> statements;
  if (!query.empty()) {
    duckdb::ParseIterator parser{_context, query};
    for (_statement = 1; parser.Peek(); ++_statement) {
      statements.push_back(parser.GetStatement());
    }
  }
  _statement = 0;
  Take(std::move(statements));
}

void SimpleQuery::Take(
  std::vector<std::unique_ptr<duckdb::SQLStatement>> statements) {
  _parsed = std::move(statements);
  _implicit = _scope == ImplicitTransaction::PerQuery && _parsed.size() > 1;
}

bool SimpleQuery::Next(Step& step) {
  while (_peeled == _peel.size()) {
    if (_raw == _parsed.size()) {
      return false;
    }
    auto& raw = _parsed[_raw++];
    _statement = _raw;
    if (!_txn.GuardNotAborted(*raw)) {
      ThrowAbortedTransaction();
    }
    _peel.clear();
    _peeled = 0;
    const auto command = sdb::pg::BuildCommandTag(*raw, _context);
    _peel.push_back(std::move(raw));
    _context.PreprocessStatements(_peel, nullptr, false);
    if (_peel.empty()) {
      step = {.tag = command};
      return true;
    }
    _tag = sdb::pg::ExpandedCommandTag(command, _peel, _context);
    _implicit = (_implicit && _scope == ImplicitTransaction::PerQuery) ||
                _peel.size() > 1;
  }
  auto& statement = _peel[_peeled++];
  step.type = statement->type;
  step.tag = _tag;
  step.ends_raw = _peeled == _peel.size();
  step.last = step.ends_raw && _raw == _parsed.size();
  _connection.SetInTransactionBlock(_implicit ||
                                    !_context.transaction.IsAutoCommit());
  if (_implicit && step.type != duckdb::StatementType::TRANSACTION_STATEMENT) {
    _txn.Arm();
  }
  step.statement = std::move(statement);
  return true;
}

bool SimpleQuery::Commits(const Step& step) const {
  const bool ends =
    _scope == ImplicitTransaction::PerQuery ? step.last : step.ends_raw;
  return ends && _implicit &&
         step.type != duckdb::StatementType::TRANSACTION_STATEMENT;
}

}  // namespace sdb::network::pg
