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

#pragma once

#include <cstddef>
#include <cstdint>
#include <iresearch/common/enums/statement_type.hpp>
#include <iresearch/parser/sql_statement.hpp>
#include <memory>
#include <string_view>
#include <vector>

#include "pg/command_tag.h"

namespace duckdb {

class ClientContext;

}  // namespace duckdb
namespace sdb {

class ConnectionContext;

}  // namespace sdb
namespace sdb::network::pg {

class ImplicitTxnState;

class SimpleQuery {
 public:
  enum class ImplicitTransaction : uint8_t {
    PerQuery,
    PerStatement,
  };

  struct Step {
    std::unique_ptr<duckdb::SQLStatement> statement;
    duckdb::StatementType type = duckdb::StatementType::INVALID_STATEMENT;
    sdb::pg::CommandTag tag;
    bool ends_raw = false;
    bool last = false;
  };

  SimpleQuery(duckdb::ClientContext& context, ConnectionContext& connection,
              ImplicitTxnState& txn, ImplicitTransaction scope)
    : _context{context}, _connection{connection}, _txn{txn}, _scope{scope} {}

  void Parse(std::string_view query);

  void Take(std::vector<std::unique_ptr<duckdb::SQLStatement>> statements);

  bool Empty() const noexcept { return _parsed.empty(); }

  size_t Statement() const noexcept { return _statement; }

  bool Next(Step& step);

  bool Commits(const Step& step) const;

 private:
  duckdb::ClientContext& _context;
  ConnectionContext& _connection;
  ImplicitTxnState& _txn;
  std::vector<std::unique_ptr<duckdb::SQLStatement>> _parsed;
  std::vector<std::unique_ptr<duckdb::SQLStatement>> _peel;
  sdb::pg::CommandTag _tag;
  size_t _raw = 0;
  size_t _peeled = 0;
  size_t _statement = 0;
  const ImplicitTransaction _scope;
  bool _implicit = false;
};

}  // namespace sdb::network::pg
