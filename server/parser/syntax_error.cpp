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

#include "server/parser/syntax_error.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <array>
#include <ranges>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/distance/string_distance.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "server/parser/peg/compiled_grammar.hpp"
#include "server/parser/token_iterator.hpp"

namespace duckdb {
namespace {

using Tokens = std::span<const MatcherToken>;
using Words = std::span<const std::string_view>;

constexpr std::string_view kAnyTokens = "...";
constexpr std::string_view kAnyToken = "*";
constexpr size_t kMostCorrectedTokens = 10'000;

class Pattern {
 public:
  constexpr Pattern(const auto& text) : _text{text} {
    for (const auto word : std::views::split(_text, ' ')) {
      _words[_size++] = std::string_view{word};
      if (_words[_size - 1] == kAnyTokens) {
        _clause = _size;
      }
    }
  }

  std::string_view Text() const { return _text; }
  bool FromStart() const { return _clause == 0; }
  Words Before() const {
    return Words{_words}.first(FromStart() ? 0 : _clause - 1);
  }
  Words Clause() const {
    return Words{_words}.subspan(_clause, _size - _clause);
  }

 private:
  std::string_view _text;
  std::array<std::string_view, 9> _words;
  uint8_t _size = 0;
  uint8_t _clause = 0;
};

struct MissingSyntax {
  std::string_view NameOrPattern() const {
    return name.empty() ? absl::StripPrefix(
                            absl::StripSuffix(pattern.Text(), " *"), "... ")
                        : name;
  }

  Pattern pattern;
  std::string_view name = {};
  std::string_view hint = {};
  bool after_call = false;
};

constexpr std::string_view kAnalyzerHint =
  "Write the analyzer after AS, as in CREATE TEXT SEARCH DICTIONARY name AS "
  "split_text(case := 'lower').";
constexpr std::string_view kGlobalHint =
  "Leave GLOBAL out: a temporary table belongs to its session.";

constexpr Pattern kObjectVerbs[] = {
  "ALTER", "COMMENT ON", "CREATE", "CREATE OR REPLACE", "DROP",
};

constexpr std::string_view kMissingObjects[] = {
  "ACCESS METHOD",
  "AGGREGATE",
  "CAST",
  "COLLATION",
  "CONVERSION",
  "EVENT TRIGGER",
  "FOREIGN DATA WRAPPER",
  "FOREIGN TABLE",
  "LANGUAGE",
  "LARGE OBJECT",
  "MATERIALIZED VIEW",
  "OPERATOR CLASS",
  "OPERATOR FAMILY",
  "OPERATOR *",
  "PUBLICATION",
  "RULE",
  "STATISTICS",
  "TEXT SEARCH CONFIGURATION",
  "TEXT SEARCH PARSER",
  "TEXT SEARCH TEMPLATE",
  "TRANSFORM",
  "USER MAPPING *",
};

constexpr std::string_view kJsonFunctions[] = {
  "JSON",        "JSON_ARRAY",     "JSON_ARRAYAGG",
  "JSON_EXISTS", "JSON_OBJECT",    "JSON_OBJECTAGG",
  "JSON_QUERY",  "JSON_SERIALIZE", "JSON_VALUE",
};

constexpr MissingSyntax kMissingJsonClauses[] = {
  {"* * ON EMPTY", "ON EMPTY"},
  {"* * ON ERROR", "ON ERROR"},
  {"* ON EMPTY", "ON EMPTY"},
  {"* ON ERROR", "ON ERROR"},
  {"ABSENT ON NULL"},
  {"FORMAT JSON"},
  {"KEEP QUOTES"},
  {"NULL ON NULL"},
  {"OMIT QUOTES"},
  {"PASSING"},
  {"RETURNING"},
  {"RETURNING *"},
  {"WITH * ARRAY WRAPPER", "WITH WRAPPER"},
  {"WITH * WRAPPER", "WITH WRAPPER"},
  {"WITH UNIQUE", "WITH UNIQUE KEYS"},
  {"WITH WRAPPER"},
  {"WITHOUT ARRAY WRAPPER", "WITHOUT WRAPPER"},
  {"WITHOUT UNIQUE", "WITHOUT UNIQUE KEYS"},
  {"WITHOUT WRAPPER"},
};

constexpr MissingSyntax kMissingSyntax[] = {
  {"ALTER SYSTEM"},
  {"ALTER TEXT SEARCH DICTIONARY * (",
   "ALTER TEXT SEARCH DICTIONARY ... (...)"},
  {"ALTER TRIGGER"},
  {"ANALYZE ONLY"},
  {"COMMIT PREPARED"},
  {"CREATE CONSTRAINT TRIGGER"},
  {"CREATE DEFAULT CONVERSION"},
  {"CREATE EXTENSION"},
  {"CREATE GLOBAL *", "CREATE GLOBAL TEMPORARY TABLE", kGlobalHint},
  {"CREATE TABLE * USING *", "CREATE TABLE ... USING"},
  {"CREATE TEXT SEARCH DICTIONARY * (",
   "CREATE TEXT SEARCH DICTIONARY ... (...)", kAnalyzerHint},
  {"CREATE TRUSTED LANGUAGE"},
  {"CREATE TYPE * (", "CREATE TYPE ... (...)"},
  {"CREATE UNLOGGED SEQUENCE"},
  {"CREATE UNLOGGED TABLE"},
  {"DO"},
  {"DROP INDEX CONCURRENTLY"},
  {"IMPORT FOREIGN SCHEMA"},
  {"PREPARE TRANSACTION *"},
  {"REFRESH MATERIALIZED VIEW"},
  {"RELEASE *", "RELEASE SAVEPOINT"},
  {"ROLLBACK PREPARED"},
  {"ROLLBACK TO", "ROLLBACK TO SAVEPOINT"},
  {"SAVEPOINT *"},
  {"SECURITY LABEL"},
  {"SET XML OPTION"},
  {"VACUUM ONLY"},
  {"ALTER INDEX ... ALTER COLUMN"},
  {"ALTER INDEX ... ATTACH PARTITION"},
  {"ALTER SEQUENCE ... SET LOGGED"},
  {"ALTER SEQUENCE ... SET UNLOGGED"},
  {"ALTER SERVER ... VERSION"},
  {"ALTER TABLE ALTER ... RESET (",
   "ALTER TABLE ... ALTER COLUMN ... RESET (...)"},
  {"ALTER TABLE ALTER ... SET (", "ALTER TABLE ... ALTER COLUMN ... SET (...)"},
  {"ALTER TABLE ... , PERIOD *", "PERIOD in a foreign key"},
  {"ALTER TABLE ... ADD NOT NULL", "NOT NULL as a table constraint"},
  {"ALTER TABLE ... ATTACH PARTITION"},
  {"ALTER TABLE ... CLUSTER ON"},
  {"ALTER TABLE ... DETACH PARTITION"},
  {"ALTER TABLE ... DISABLE RULE"},
  {"ALTER TABLE ... DROP EXPRESSION"},
  {"ALTER TABLE ... ENABLE RULE"},
  {"ALTER TABLE ... EXCLUDE (", "EXCLUDE"},
  {"ALTER TABLE ... INCLUDE"},
  {"ALTER TABLE ... INHERIT"},
  {"ALTER TABLE ... NOT OF"},
  {"ALTER TABLE ... OF"},
  {"ALTER TABLE ... REPLICA IDENTITY"},
  {"ALTER TABLE ... SET ACCESS METHOD"},
  {"ALTER TABLE ... SET EXPRESSION"},
  {"ALTER TABLE ... SET LOGGED"},
  {"ALTER TABLE ... SET STATISTICS"},
  {"ALTER TABLE ... SET STORAGE"},
  {"ALTER TABLE ... SET UNLOGGED"},
  {"ALTER TABLE ... SET WITHOUT CLUSTER"},
  {"ALTER TABLE ... USING INDEX"},
  {"ALTER TYPE ... ADD ATTRIBUTE"},
  {"ALTER TYPE ... ALTER ATTRIBUTE"},
  {"ALTER TYPE ... DROP ATTRIBUTE"},
  {"ALTER TYPE ... RENAME ATTRIBUTE"},
  {"ALTER TYPE ... SET (", "ALTER TYPE ... SET (...)"},
  {"ALTER VIEW ... ALTER *", "ALTER VIEW ... ALTER COLUMN"},
  {"COPY ... PROGRAM *"},
  {"CREATE ... BEGIN ATOMIC DELETE"},
  {"CREATE ... BEGIN ATOMIC INSERT"},
  {"CREATE ... BEGIN ATOMIC MERGE"},
  {"CREATE ... BEGIN ATOMIC UPDATE"},
  {"CREATE INDEX ... NULLS FIRST",
   "NULLS FIRST without ASC or DESC in an index"},
  {"CREATE INDEX ... NULLS LAST", "NULLS LAST without ASC or DESC in an index"},
  {"CREATE INDEX ... ON ONLY"},
  {"CREATE SCHEMA ... CREATE"},
  {"CREATE TABLE ... ) USING *", "CREATE TABLE ... USING"},
  {"CREATE TABLE ... , PERIOD *", "PERIOD in a foreign key"},
  {"CREATE TABLE ... COMPRESSION"},
  {"CREATE TABLE ... EXCLUDE (", "EXCLUDE"},
  {"CREATE TABLE ... INCLUDE"},
  {"CREATE TABLE ... INHERITS"},
  {"CREATE TABLE ... OF"},
  {"CREATE TABLE ... PARTITION BY HASH"},
  {"CREATE TABLE ... PARTITION BY LIST"},
  {"CREATE TABLE ... PARTITION BY RANGE"},
  {"CREATE TABLE ... PARTITION OF"},
  {"CREATE TABLE ... STORAGE"},
  {"CREATE TRIGGER ... EXECUTE FUNCTION"},
  {"CREATE TRIGGER ... EXECUTE PROCEDURE"},
  {"CREATE TRIGGER ... OR"},
  {"CREATE TRIGGER ... TRUNCATE"},
  {"CREATE TRIGGER ... WHEN"},
  {"CREATE TYPE AS RANGE ... COLLATION =", "CREATE TYPE ... AS RANGE"},
  {"EXPLAIN ... CREATE MATERIALIZED VIEW", "CREATE MATERIALIZED VIEW"},
  {"EXPLAIN ... DECLARE *", "EXPLAIN DECLARE"},
  {"INSERT ... [", "Assigning to an array element"},
  {"SELECT ... INTO UNLOGGED *"},
  {"UPDATE ... [", "Assigning to an array element"},
  {"... CHECK ... ) DEFERRABLE", "DEFERRABLE on a CHECK constraint"},
  {"... CHECK ... ) INITIALLY DEFERRED",
   "INITIALLY DEFERRED on a CHECK constraint"},
  {"... COLLATION FOR"},
  {"... CONSTRAINT * NOT NULL", "NOT NULL as a table constraint"},
  {"... ) ENFORCED", "ENFORCED"},
  {"... EXCLUDE USING *"},
  {"... FOR KEY SHARE"},
  {"... FOR NO KEY UPDATE"},
  {"... FOR SHARE"},
  {"... FOR UPDATE"},
  {.pattern = "... FROM ... ) AS (",
   .name = "A column definition list",
   .after_call = true},
  {.pattern = "... FROM ... ) AS * ( * *",
   .name = "A column definition list",
   .after_call = true},
  {"... GENERATED ALWAYS AS (",
   "GENERATED ALWAYS AS (...) after a constraint of the column"},
  {"... IS JSON"},
  {"... IS NOT JSON"},
  {"... JSON_ARRAY ( SELECT *", "JSON_ARRAY(SELECT ...)"},
  {"... JSON_OBJECT ... :", "JSON_OBJECT(key : value)"},
  {"... JSON_OBJECT ... VALUE", "JSON_OBJECT(key VALUE value)"},
  {"... JSON_OBJECTAGG ... :", "JSON_OBJECTAGG(key : value)"},
  {"... JSON_OBJECTAGG ... VALUE", "JSON_OBJECTAGG(key VALUE value)"},
  {"... JSON_TABLE ... AS * COLUMNS", "JSON_TABLE"},
  {"... JSON_TABLE ... AS * PASSING", "JSON_TABLE"},
  {"... JSON_TABLE ... COLUMNS (", "JSON_TABLE"},
  {"... JSON_TABLE ... PASSING", "JSON_TABLE"},
  {"... MATCH FULL"},
  {"... NO INHERIT"},
  {"... NOT ENFORCED"},
  {"... NULLS DISTINCT"},
  {"... NULLS NOT DISTINCT"},
  {"... ON DELETE SET DEFAULT (", "ON DELETE SET DEFAULT (...)"},
  {"... ON DELETE SET NULL (", "ON DELETE SET NULL (...)"},
  {"... ON LANGUAGE *"},
  {"... ON LARGE OBJECT"},
  {"... ON LARGE OBJECTS"},
  {"... ON PARAMETER *"},
  {"... RECURSIVE ... ) CYCLE *", "CYCLE"},
  {"... ROWS FROM"},
  {"... SEARCH BREADTH FIRST"},
  {"... SEARCH DEPTH FIRST"},
  {"... SECOND (", "SECOND with a precision"},
  {"... TABLESAMPLE * ( *", "TABLESAMPLE with an expression"},
  {"... TABLESPACE *"},
  {"... USING INDEX TABLESPACE *"},
  {"... VARIADIC *", "VARIADIC in a function call"},
  {"... WHERE CURRENT OF"},
  {"... WITH CASCADED CHECK OPTION"},
  {"... WITH CHECK OPTION"},
  {"... WITH LOCAL CHECK OPTION"},
  {"... WITH TIES"},
  {"... WITHOUT OIDS"},
  {"... WITHOUT OVERLAPS"},
  {"... XMLELEMENT (", "XMLELEMENT"},
  {"... XMLEXISTS (", "XMLEXISTS"},
  {"... XMLPARSE (", "XMLPARSE"},
  {"... XMLPI (", "XMLPI"},
  {"... XMLROOT (", "XMLROOT"},
  {"... XMLSERIALIZE (", "XMLSERIALIZE"},
  {"... XMLTABLE (", "XMLTABLE"},
};

bool StandAt(Tokens tokens, idx_t begin, Words words) {
  return begin + words.size() <= tokens.size() &&
         absl::c_equal(words, tokens.subspan(begin, words.size()),
                       [](std::string_view word, const MatcherToken& token) {
                         return word == kAnyToken ||
                                absl::EqualsIgnoreCase(token.text, word);
                       });
}

bool LeadTo(Tokens before, Words words) {
  if (words.empty()) {
    return true;
  }
  const bool from_start = words.front() != kAnyTokens;
  if (from_start && !StandAt(before, 0, words.first(1))) {
    return false;
  }
  auto rest = before.subspan(from_start ? 1 : 0);
  for (const auto word : words.subspan(1)) {
    const auto found = absl::c_find_if(rest, [&](const MatcherToken& token) {
      return absl::EqualsIgnoreCase(token.text, word);
    });
    if (found == rest.end()) {
      return false;
    }
    rest = rest.subspan(found - rest.begin() + 1);
  }
  return true;
}

Tokens FindAround(idx_t failed, Tokens tokens, const Pattern& pattern) {
  const auto clause = pattern.Clause();
  for (idx_t begin = failed - std::min(failed, clause.size() - 1);
       begin <= failed; ++begin) {
    if (StandAt(tokens, begin, clause) &&
        (pattern.FromStart() ? begin == 0
                             : LeadTo(tokens.first(begin), pattern.Before()))) {
      return tokens.subspan(begin, clause.size());
    }
  }
  return {};
}

bool IsKeyword(const MatcherToken& token) {
  return token.token_class == TokenClass::WORD &&
         CompiledGrammar::Base().GetKeywordHelper().IsKeyword(token.text);
}

bool IsReserved(std::string_view word) {
  const auto category =
    CompiledGrammar::Base().GetKeywordHelper().GetKeywordCategory(word);
  return category == KeywordCategory::KEYWORD_RESERVED ||
         category == KeywordCategory::KEYWORD_TYPE_FUNC;
}

Tokens BeforeEnclosingParen(Tokens tokens) {
  idx_t closed = 0;
  for (idx_t place = tokens.size(); place-- > 0;) {
    const auto text = tokens[place].text;
    if (text == ")") {
      ++closed;
    } else if (text == "(" && closed != 0) {
      --closed;
    } else if (text == "(") {
      return tokens.first(place);
    }
  }
  return {};
}

bool InCall(Tokens before) {
  const auto called = BeforeEnclosingParen(before);
  return !called.empty() && called.back().token_class == TokenClass::WORD &&
         !IsKeyword(called.back());
}

std::string_view EnclosingJsonFunction(Tokens before) {
  for (auto called = BeforeEnclosingParen(before); !called.empty();
       called = BeforeEnclosingParen(called)) {
    const auto* function =
      absl::c_find_if(kJsonFunctions, [&](std::string_view name) {
        return absl::EqualsIgnoreCase(called.back().text, name);
      });
    if (function != std::end(kJsonFunctions)) {
      return *function;
    }
  }
  return {};
}

void RefuseMissing(Tokens tokens, idx_t failed) {
  Tokens found;
  std::string name;
  std::string_view hint;
  const auto look_for = [&](const MissingSyntax& missing) {
    const auto place = FindAround(failed, tokens, missing.pattern);
    if (place.size() <= found.size() ||
        (missing.after_call &&
         !InCall(tokens.first(place.data() - tokens.data())))) {
      return;
    }
    found = place;
    name = missing.NameOrPattern();
    hint = missing.hint;
  };
  absl::c_for_each(kMissingSyntax, look_for);
  for (const auto& verb : kObjectVerbs) {
    if (StandAt(tokens, 0, verb.Clause())) {
      for (const auto object : kMissingObjects) {
        look_for({.pattern = absl::StrCat(verb.Text(), " ", object)});
      }
    }
  }
  if (const auto function = EnclosingJsonFunction(tokens.first(failed));
      !function.empty()) {
    for (const auto& clause : kMissingJsonClauses) {
      look_for({
        .pattern = absl::StrCat("... ", clause.pattern.Text()),
        .name = absl::StrCat(function, " ... ", clause.NameOrPattern()),
      });
    }
  }
  if (found.empty()) {
    return;
  }
  const auto start =
    absl::c_find_if_not(found, [](const MatcherToken& token) {
      return token.text == "(" || token.text == ")" || token.text == ",";
    })->offset;
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(name, " is not supported by SereneDB yet"), ERR_HINT(hint),
    CURSOR_POS(QueryLocation(
      start, found.back().offset + found.back().text.size() - start)));
}

bool IsTypo(std::string_view written, std::string_view word) {
  const int64_t limit = std::clamp<size_t>(written.size() / 3, 1, 3);
  return written.size() > 1 &&
         irs::EditDistance(irs::kDamerauLevenshtein, irs::TextUnit::ByteToLower,
                           written, word, limit) <= limit;
}

class Correction {
 public:
  Correction(Tokens tokens, idx_t failed)
    : _tokens{tokens.begin(), tokens.end()}, _failed{failed} {}

  std::string Hint() {
    for (const auto place : {_failed, _failed - 1}) {
      if (MayBeName(place) && ParsesQuoted(place)) {
        const auto word = _tokens[place].text;
        return absl::StrCat("\"", word, "\" is a ",
                            IsReserved(word) ? "reserved word" : "keyword",
                            ": write it in double quotes to use it as a name.");
      }
    }
    auto meant = MeantAt(_failed);
    if (meant.empty() && _failed != 0 && !IsKeyword(_tokens[_failed - 1])) {
      meant = MeantAt(_failed - 1);
    }
    return meant.empty() ? std::string{}
                         : absl::StrCat("Did you mean \"", meant, "\"?");
  }

 private:
  bool Parses(idx_t& reached) {
    TokenIterator iterator{_tokens, Literals()};
    ParseResultAllocator memory{Allocator::DefaultAllocator()};
    return MatchStatement(CompiledGrammar::Base().GetMatchProgram(), iterator,
                          memory, reached) != nullptr;
  }

  bool MayBeName(idx_t place) const {
    const auto before = place != 0 && place < _tokens.size()
                          ? _tokens[place - 1].text
                          : std::string_view{};
    const bool is_listed = before == "," || before == "(" ||
                           absl::EqualsIgnoreCase(before, "SELECT");
    const bool is_called =
      place + 1 < _tokens.size() && _tokens[place + 1].text == "(";
    return is_listed ? !is_called : place == _failed;
  }

  bool ParsesQuoted(idx_t place) {
    const auto written = _tokens;
    bool parses = false;
    while (!parses && place < _tokens.size() && IsKeyword(_tokens[place])) {
      _tokens[place].text = "\"x\"";
      _tokens[place].symbol = static_cast<uint16_t>(TokenClass::WORD);
      idx_t reached = 0;
      parses = Parses(reached);
      if (reached <= place) {
        break;
      }
      place = reached;
    }
    _tokens = written;
    return parses;
  }

  std::string_view MeantAt(idx_t place) {
    auto& token = _tokens[place];
    if (token.token_class != TokenClass::WORD || token.text.starts_with('"')) {
      return {};
    }
    const auto written = token;
    std::string_view meant;
    for (const auto& literal : Literals().Literals()) {
      if (literal.info.LiteralId() == 0 ||
          !absl::ascii_isalpha(literal.text.front()) ||
          !IsTypo(written.text, literal.text)) {
        continue;
      }
      token.text = literal.text;
      token.symbol = TokenSymbol::Of(literal.info, TokenClass::WORD);
      idx_t reached = 0;
      if (Parses(reached)) {
        meant = literal.text;
        break;
      }
    }
    token = written;
    return meant;
  }

  static const GrammarLiteralTable& Literals() {
    return CompiledGrammar::Base().GetKeywordHelper().GetLiteralTable();
  }

  std::vector<MatcherToken> _tokens;
  idx_t _failed;
};

}  // namespace

void ThrowSyntaxError(Tokens tokens, idx_t failed) {
  failed = std::min(failed, tokens.size() - 1);
  RefuseMissing(tokens, failed);
  const auto& token = tokens[failed];
  const auto hint = tokens.size() > kMostCorrectedTokens
                      ? std::string{}
                      : Correction{tokens, failed}.Hint();
  if (token.type == TokenType::END_OF_INPUT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("syntax error at end of input"), ERR_HINT(hint),
                    CURSOR_POS(QueryLocation(token.offset, 0)));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                  ERR_MSG("syntax error at or near \"", token.text, "\""),
                  ERR_HINT(hint),
                  CURSOR_POS(QueryLocation(token.offset, token.text.size())));
}

}  // namespace duckdb
