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

#include "server/session/parse_iterator.hpp"

#include "iresearch/utils/system/profiler.hpp"
#include "server/parser/peg/compiled_grammar.hpp"
#include "server/parser/peg/tokenizer/parser.hpp"
#include "server/session/connection_context.hpp"

namespace duckdb {
namespace {

TokenIterator Tokenize(std::string_view sql,
                       std::vector<MatcherToken>& tokens) {
  Parser::VerifyUTF8(sql);
  ParserTokenizerBehavior behavior{sql, tokens};
  const auto& tokenizer = CompiledGrammar::Base().GetTokenizer();
  tokenizer.TokenizeInput(behavior);
  return {tokens, tokenizer.literal_table};
}

}  // namespace

ParseIterator::ParseIterator(sdb::ConnectionContext& context,
                             std::string_view sql)
  : _context{context},
    _sql{sql},
    _parser{context},
    _next{Tokenize(_sql, _tokens)} {}

bool ParseIterator::Peek() {
  if (_statement) {
    return true;
  }
  if (!_parser) {
    return false;
  }
  _parser->SetOptions(_context.GetParserOptions());
  Profiler timer;
  timer.Start();
  _statement = _parser->ParseNextStatement(_next, _sql, _next_offset);
  if (_next.AtEnd()) {
    _parser.reset();
  }
  if (!_statement) {
    return false;
  }
  timer.End();
  _context.parser_timer = timer;
  return true;
}

}  // namespace duckdb
