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

#include "iresearch/main/parse_iterator.hpp"

#include "iresearch/common/profiler.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/peg/compiled_grammar.hpp"
#include "iresearch/parser/peg/tokenizer/parser_tokenizer.hpp"

namespace duckdb {
namespace {

TokenIterator Tokenize(std::string_view sql,
                       std::vector<MatcherToken>& tokens) {
  ParserTokenizerBehavior behavior{sql, tokens};
  CompiledGrammar::Base().GetTokenizer().TokenizeInput(behavior);
  return TokenIterator::FromTokenizer(tokens);
}

}  // namespace

ParseIterator::ParseIterator(ClientContext& context, std::string_view sql)
  : _context{context},
    _sql{Parser::NormalizeSQLString(sql, _stripped)},
    _parser{context},
    _next{Tokenize(_sql, _tokens)} {}

bool ParseIterator::Peek() {
  if (_statement) {
    return true;
  }
  _parser.SetOptions(_context.GetParserOptions());
  Profiler timer;
  timer.Start();
  while (!_statement && !_next.AtEnd()) {
    _statement = _parser.ParseTopLevelStatement(_next);
  }
  if (!_statement) {
    return false;
  }
  timer.End();
  _context.parser_timer = timer;
  const auto start = _statement->stmt_location.offset;
  const auto next = _next.Current();
  const auto end = next && next->type != TokenType::END_OF_INPUT
                     ? next->offset
                     : _sql.size();
  _statement->query = _sql.substr(start, end - start);
  _statement->stmt_location = QueryLocation{0, _statement->query.size()};
  return true;
}

}  // namespace duckdb
