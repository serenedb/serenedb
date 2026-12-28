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

ParseIterator::Parsed ParseIterator::Parse() {
  Parsed parsed{.position = _next.Position(), .offset = _next_offset};
  if (!_parser) {
    return parsed;
  }
  _options = _context.GetParserOptions();
  _parser->SetOptions(_options);
  parsed.timer.Start();
  parsed.statement = _parser->ParseNextStatement(_next, _sql, _next_offset);
  parsed.timer.End();
  if (_next.AtEnd()) {
    _parser.reset();
  }
  return parsed;
}

size_t ParseIterator::ParseAhead() {
  for (auto parsed = Parse(); parsed.statement; parsed = Parse()) {
    _ahead.push_back(std::move(parsed));
  }
  return _ahead.size();
}

bool ParseIterator::Peek() {
  if (_statement) {
    return true;
  }
  if (_taken < _ahead.size() && _context.GetParserOptions() != _options) {
    const auto& next = _ahead[_taken];
    _next.SetPosition(next.position);
    _next_offset = next.offset;
    _parser.emplace(_context);
    _ahead.clear();
    _taken = 0;
  }
  auto parsed = _taken < _ahead.size() ? std::move(_ahead[_taken++]) : Parse();
  if (!parsed.statement) {
    return false;
  }
  _statement = std::move(parsed.statement);
  _context.parser_timer = parsed.timer;
  return true;
}

}  // namespace duckdb
