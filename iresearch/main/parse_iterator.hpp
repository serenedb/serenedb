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

#include <memory>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/peg/matcher_token.hpp"
#include "iresearch/parser/sql_statement.hpp"
#include "iresearch/parser/token_iterator.hpp"

namespace duckdb {

class ClientContext;

class ParseIterator final {
 public:
  ParseIterator(ClientContext& context, std::string_view sql);

  ParseIterator(const ParseIterator&) = delete;
  ParseIterator& operator=(const ParseIterator&) = delete;

  bool Peek();
  bool HasMore() const { return _statement || _next.HasMoreStatements(); }
  std::unique_ptr<SQLStatement> GetStatement() {
    return std::exchange(_statement, nullptr);
  }

 private:
  ClientContext& _context;
  std::vector<char> _stripped;
  std::string_view _sql;
  std::optional<Parser> _parser;
  std::vector<MatcherToken> _tokens;
  TokenIterator _next;
  idx_t _next_offset = 0;
  std::unique_ptr<SQLStatement> _statement;
};

}  // namespace duckdb
