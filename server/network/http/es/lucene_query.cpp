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

#include "network/http/es/lucene_query.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <iterator>

#include "network/http/es/dsl_error.hpp"
#include "network/http/es/lucene_regexp.hpp"

namespace sdb::network::http::es {
namespace {

using Kind = LuceneQuery::Kind;
using Occur = LuceneQuery::Occur;

// Deeper parentheses would exhaust the stack.
constexpr size_t kMaxDepth = 200;

std::string ToText(std::u32string_view points) {
  std::string out;
  for (const auto cp : points) {
    AppendCodePoint(out, cp);
  }
  return out;
}

// A text as the clause of its field, or its words as clauses of their own.
std::optional<LuceneQuery> MakeText(std::optional<std::string> field,
                                    std::string_view text, bool conjunction,
                                    LuceneWords words) {
  auto parts = words(Kind::Text, field, text);
  if (parts.empty()) {
    return std::nullopt;
  }
  if (parts.size() == 1) {
    return LuceneQuery{.field = std::move(field),
                       .text = std::move(parts.front())};
  }
  LuceneQuery out{.kind = Kind::Bool};
  for (auto& part : parts) {
    out.clauses.emplace_back(
      conjunction ? Occur::Must : Occur::Should,
      LuceneQuery{.field = field, .text = std::move(part)});
  }
  return out;
}

enum class TokenKind : uint8_t {
  End,
  And,
  Or,
  Not,
  Plus,
  Minus,
  BareOperator,
  Open,
  Close,
  Colon,
  Star,
  Caret,
  Number,
  Quoted,
  Term,
  Fuzzy,
  Prefix,
  Wildcard,
  Regexp,
  RangeOpen,
  RangeTo,
  RangeQuoted,
  RangeText,
  RangeClose,
};

struct Token {
  TokenKind kind = TokenKind::End;
  std::u32string_view image;
};

// Lucene's classic query syntax, as Elasticsearch extends it.
class QueryStringParser {
 public:
  QueryStringParser(std::string_view query, bool conjunction, LuceneWords words)
    : _query{query},
      _points{ToCodePoints(query)},
      _conjunction{conjunction},
      _words{words} {}

  std::optional<LuceneQuery> Parse() {
    Tokenize();
    if (Peek().kind == TokenKind::End) {
      return std::nullopt;
    }
    auto out = Query(std::nullopt);
    Expect(TokenKind::End);
    return out;
  }

 private:
  [[noreturn]] void Refuse() const {
    Fail(absl::StrCat("Failed to parse query [", _query, "]"),
         "query_shard_exception");
  }

  static bool IsSpace(char32_t cp) {
    return std::u32string_view{U" \t\n\r\u3000"}.contains(cp);
  }

  static bool StartsTerm(char32_t cp) {
    return !IsSpace(cp) &&
           !std::u32string_view{U"+-!():^[]\"{}~*?\\/"}.contains(cp);
  }

  // The end of the characters a term is made of, with its wildcards or not.
  size_t TermEnd(size_t pos, bool wildcards) const {
    while (pos < _points.size()) {
      const auto cp = _points[pos];
      if (cp == U'\\') {
        if (pos + 1 == _points.size()) {
          Refuse();
        }
        pos += 2;
      } else if (StartsTerm(cp) || cp == U'-' || cp == U'+' ||
                 (wildcards && (cp == U'*' || cp == U'?'))) {
        ++pos;
      } else {
        break;
      }
    }
    return pos;
  }

  // The end of a text between delimiters. One behind a backslash ends it only
  // when no other does.
  std::optional<size_t> DelimitedEnd(size_t pos, char32_t delimiter) const {
    std::optional<size_t> out;
    for (++pos; pos < _points.size(); ++pos) {
      if (_points[pos] == delimiter) {
        out = pos + 1;
        if (_points[pos - 1] != U'\\') {
          break;
        }
      }
    }
    return out;
  }

  void Add(TokenKind kind, size_t& pos, size_t end) {
    _tokens.push_back(
      {kind, std::u32string_view{_points}.substr(pos, end - pos)});
    pos = end;
  }

  void Tokenize() {
    bool in_range = false;
    size_t pos = 0;
    while (pos < _points.size()) {
      const auto cp = _points[pos];
      if (IsSpace(cp)) {
        ++pos;
      } else if (in_range) {
        in_range = TokenizeRange(pos);
      } else if (cp == U'[' || cp == U'{') {
        Add(TokenKind::RangeOpen, pos, pos + 1);
        in_range = true;
      } else {
        TokenizeOne(pos);
      }
    }
    _tokens.push_back({});
  }

  bool TokenizeRange(size_t& pos) {
    if (_points[pos] == U']' || _points[pos] == U'}') {
      Add(TokenKind::RangeClose, pos, pos + 1);
      return false;
    }
    auto end = pos;
    while (end < _points.size() &&
           !std::u32string_view{U" ]}"}.contains(_points[end])) {
      ++end;
    }
    if (_points[pos] == U'"') {
      if (const auto quoted = DelimitedEnd(pos, U'"');
          quoted && *quoted >= end && *quoted > pos + 2) {
        Add(TokenKind::RangeQuoted, pos, *quoted);
        return true;
      }
    }
    const bool to =
      std::u32string_view{_points}.substr(pos, end - pos) == U"TO";
    Add(to ? TokenKind::RangeTo : TokenKind::RangeText, pos, end);
    return true;
  }

  void TokenizeOne(size_t& pos) {
    const auto cp = _points[pos];
    switch (cp) {
      case U'(':
        return Add(TokenKind::Open, pos, pos + 1);
      case U')':
        return Add(TokenKind::Close, pos, pos + 1);
      case U':':
        return Add(TokenKind::Colon, pos, pos + 1);
      case U'+':
      case U'-':
      case U'!':
        if (pos + 1 < _points.size() && IsSpace(_points[pos + 1])) {
          return Add(TokenKind::BareOperator, pos, pos + 1);
        }
        return Add(cp == U'+'   ? TokenKind::Plus
                   : cp == U'-' ? TokenKind::Minus
                                : TokenKind::Not,
                   pos, pos + 1);
      case U'^': {
        Add(TokenKind::Caret, pos, pos + 1);
        const auto digits = [&](size_t from) {
          while (from < _points.size() && _points[from] >= U'0' &&
                 _points[from] <= U'9') {
            ++from;
          }
          return from;
        };
        auto end = digits(pos);
        if (end == pos) {
          Refuse();
        }
        if (end < _points.size() && _points[end] == U'.' &&
            digits(end + 1) > end + 1) {
          end = digits(end + 1);
        }
        return Add(TokenKind::Number, pos, end);
      }
      case U'~':
        return Add(TokenKind::Fuzzy, pos, TermEnd(pos + 1, false));
      case U'"': {
        auto end = pos + 1;
        while (end < _points.size() && _points[end] != U'"') {
          end += _points[end] == U'\\' ? 2 : 1;
        }
        if (end >= _points.size()) {
          Refuse();
        }
        return Add(TokenKind::Quoted, pos, end + 1);
      }
      case U'/': {
        const auto end = DelimitedEnd(pos, U'/');
        if (!end) {
          Refuse();
        }
        return Add(TokenKind::Regexp, pos, *end);
      }
      default:
        break;
    }
    const auto end = TermEnd(pos, true);
    if (end == pos) {
      Refuse();
    }
    const auto image = std::u32string_view{_points}.substr(pos, end - pos);
    const auto plain = TermEnd(pos, false);
    const auto kind = image == U"AND" || image == U"&&"  ? TokenKind::And
                      : image == U"OR" || image == U"||" ? TokenKind::Or
                      : image == U"NOT"                  ? TokenKind::Not
                      : image == U"*"                    ? TokenKind::Star
                      : plain == end                     ? TokenKind::Term
                      : plain + 1 == end && _points[plain] == U'*'
                        ? TokenKind::Prefix
                        : TokenKind::Wildcard;
    Add(kind, pos, end);
  }

  const Token& Peek(size_t ahead = 0) const {
    return _tokens[std::min(_next + ahead, _tokens.size() - 1)];
  }

  Token Next() {
    const auto out = Peek();
    ++_next;
    return out;
  }

  bool Match(TokenKind kind) {
    if (Peek().kind != kind) {
      return false;
    }
    ++_next;
    return true;
  }

  Token Expect(TokenKind kind) {
    if (Peek().kind != kind) {
      Refuse();
    }
    return Next();
  }

  std::string Unescape(std::u32string_view image) const {
    std::string out;
    for (size_t i = 0; i < image.size(); ++i) {
      if (image[i] != U'\\') {
        AppendCodePoint(out, image[i]);
        continue;
      }
      if (++i == image.size()) {
        Refuse();
      }
      if (image[i] != U'u') {
        AppendCodePoint(out, image[i]);
        continue;
      }
      const auto digits = ToText(image.substr(i + 1, 4));
      uint32_t cp = 0;
      if (digits.size() != 4 || !absl::c_all_of(digits, absl::ascii_isxdigit) ||
          !absl::SimpleHexAtoi(digits, &cp) || (cp >= 0xD800 && cp < 0xE000)) {
        Refuse();
      }
      AppendCodePoint(out, cp);
      i += 4;
    }
    return out;
  }

  // Whether the term there continues a text that Lucene analyzes as a whole.
  bool Joins(size_t ahead) const {
    static constexpr TokenKind kSplits[] = {
      TokenKind::Colon, TokenKind::Star, TokenKind::Caret,
      TokenKind::Fuzzy, TokenKind::And,  TokenKind::Or,
    };
    return Peek(ahead).kind == TokenKind::Term &&
           !absl::c_linear_search(kSplits, Peek(ahead + 1).kind);
  }

  std::optional<LuceneQuery> Query(const std::optional<std::string>& field) {
    if (++_depth > kMaxDepth) {
      Fail(absl::StrCat("a query may nest ", kMaxDepth, " parentheses"));
    }
    LuceneQuery::Clauses clauses;
    std::optional<LuceneQuery> first;
    for (bool begins = true;; begins = false) {
      if (Peek().kind == TokenKind::Term && Joins(1)) {
        auto query = JoinedText(field);
        if (begins) {
          first = query;
        }
        if (!query) {
          continue;
        }
        const auto occur = _conjunction ? Occur::Must : Occur::Should;
        if (query->kind != Kind::Bool) {
          clauses.emplace_back(occur, std::move(*query));
          continue;
        }
        for (auto& [_, clause] : query->clauses) {
          clauses.emplace_back(occur, std::move(clause));
        }
        continue;
      }
      auto conjunction = TokenKind::End;
      if (!begins) {
        if (Peek().kind == TokenKind::End || Peek().kind == TokenKind::Close) {
          break;
        }
        if (Peek().kind == TokenKind::And || Peek().kind == TokenKind::Or) {
          conjunction = Next().kind;
        }
      }
      auto modifier = TokenKind::End;
      if (Peek().kind == TokenKind::Plus || Peek().kind == TokenKind::Minus ||
          Peek().kind == TokenKind::Not) {
        modifier = Next().kind;
      }
      auto query = Clause(field);
      if (begins && modifier == TokenKind::End) {
        first = query;
      }
      AddClause(clauses, conjunction, modifier, std::move(query));
    }
    --_depth;
    if (clauses.empty()) {
      return std::nullopt;
    }
    if (clauses.size() == 1 && first) {
      return first;
    }
    return LuceneQuery{.kind = Kind::Bool, .clauses = std::move(clauses)};
  }

  void AddClause(LuceneQuery::Clauses& clauses, TokenKind conjunction,
                 TokenKind modifier, std::optional<LuceneQuery> query) const {
    if (!clauses.empty() && clauses.back().first != Occur::MustNot) {
      if (conjunction == TokenKind::And) {
        clauses.back().first = Occur::Must;
      } else if (conjunction == TokenKind::Or && _conjunction) {
        clauses.back().first = Occur::Should;
      }
    }
    if (!query) {
      return;
    }
    const bool prohibited =
      modifier == TokenKind::Not || modifier == TokenKind::Minus;
    const bool required = _conjunction ? conjunction != TokenKind::Or
                                       : conjunction == TokenKind::And ||
                                           modifier == TokenKind::Plus;
    clauses.emplace_back(prohibited ? Occur::MustNot
                         : required ? Occur::Must
                                    : Occur::Should,
                         std::move(*query));
  }

  std::optional<LuceneQuery> JoinedText(
    const std::optional<std::string>& field) {
    auto text = Unescape(Next().image);
    do {
      absl::StrAppend(&text, " ", Unescape(Next().image));
    } while (Joins(0));
    return MakeText(field, text, _conjunction, _words);
  }

  std::optional<LuceneQuery> Clause(std::optional<std::string> field) {
    if (Peek(1).kind == TokenKind::Colon &&
        (Peek().kind == TokenKind::Term || Peek().kind == TokenKind::Star)) {
      field = Unescape(Next().image);
      Expect(TokenKind::Colon);
    }
    if (!Match(TokenKind::Open)) {
      return Term(field);
    }
    auto out = Query(field);
    Expect(TokenKind::Close);
    const auto boost = Boost();
    if (out && boost) {
      out->boost *= *boost;
    }
    return out;
  }

  std::optional<double> Boost() {
    if (!Match(TokenKind::Caret)) {
      return std::nullopt;
    }
    double out = 0;
    if (!absl::SimpleAtod(ToText(Expect(TokenKind::Number).image), &out)) {
      Refuse();
    }
    return out;
  }

  std::optional<LuceneQuery> Term(const std::optional<std::string>& field) {
    const auto token = Next();
    if (token.kind == TokenKind::RangeOpen) {
      return Range(field, token);
    }
    auto boost = Boost();
    std::optional<std::string> fuzziness;
    if (Peek().kind == TokenKind::Fuzzy) {
      fuzziness = ToText(Next().image.substr(1));
      if (!boost) {
        boost = Boost();
      }
    }
    auto out = Leaf(field, token, fuzziness);
    if (out && boost) {
      out->boost *= *boost;
    }
    return out;
  }

  std::optional<LuceneQuery> Leaf(const std::optional<std::string>& field,
                                  const Token& token,
                                  const std::optional<std::string>& fuzziness) {
    const auto image = token.image;
    switch (token.kind) {
      case TokenKind::Star:
      case TokenKind::Wildcard:
        if (field == "*" && image == U"*") {
          return LuceneQuery{.kind = Kind::MatchAll};
        }
        return LuceneQuery{
          .kind = Kind::Wildcard, .field = field, .text = ToText(image)};
      case TokenKind::Regexp:
        return LuceneQuery{.kind = Kind::Regexp,
                           .field = field,
                           .text = ToText(image.substr(1, image.size() - 2))};
      case TokenKind::Prefix:
        return Whole({.kind = Kind::Prefix,
                      .field = field,
                      .text = Unescape(image.substr(0, image.size() - 1))});
      case TokenKind::Quoted: {
        LuceneQuery out{.kind = Kind::Phrase,
                        .field = field,
                        .text = Unescape(image.substr(1, image.size() - 2))};
        // Lucene ignores what isn't a number here.
        if (double slop = 0; fuzziness && absl::SimpleAtod(*fuzziness, &slop)) {
          out.slop = static_cast<int64_t>(std::clamp(slop, -1e9, 1e9));
        }
        return Whole(std::move(out));
      }
      case TokenKind::Term:
      case TokenKind::BareOperator: {
        auto text = Unescape(image);
        if (fuzziness) {
          return LuceneQuery{.kind = Kind::Fuzzy,
                             .field = field,
                             .text = std::move(text),
                             .fuzziness = *fuzziness};
        }
        return MakeText(field, text, _conjunction, _words);
      }
      default:
        Refuse();
    }
  }

  std::optional<LuceneQuery> Whole(LuceneQuery query) const {
    if (_words(query.kind, query.field, query.text).empty()) {
      return std::nullopt;
    }
    return query;
  }

  LuceneQuery Range(const std::optional<std::string>& field,
                    const Token& open) {
    LuceneQuery out{.kind = Kind::Range,
                    .field = field,
                    .low = Bound(),
                    .includes_low = open.image == U"["};
    Expect(TokenKind::RangeTo);
    out.high = Bound();
    out.includes_high = Expect(TokenKind::RangeClose).image == U"]";
    out.boost = Boost().value_or(1);
    return out;
  }

  std::optional<std::string> Bound() {
    const auto token = Next();
    auto image = token.image;
    if (token.kind == TokenKind::RangeQuoted) {
      image = image.substr(1, image.size() - 2);
    } else if (token.kind != TokenKind::RangeText &&
               token.kind != TokenKind::RangeTo) {
      Refuse();
    }
    if (image == U"*") {
      return std::nullopt;
    }
    return Unescape(image);
  }

  std::string_view _query;
  std::u32string _points;
  bool _conjunction;
  LuceneWords _words;
  std::vector<Token> _tokens;
  size_t _next = 0;
  size_t _depth = 0;
};

// Lucene's SimpleQueryParser. It takes any text: an operator out of place is
// ignored.
class SimpleQueryParser {
 public:
  SimpleQueryParser(std::string_view query, uint16_t flags, bool conjunction,
                    LuceneWords words)
    : _points{ToCodePoints(query)},
      _flags{flags},
      _conjunction{conjunction},
      _words{words} {}

  std::optional<LuceneQuery> Parse() { return Query(0, _points.size()); }

 private:
  struct State {
    std::optional<LuceneQuery> top;
    std::optional<Occur> current;
    std::optional<Occur> previous;
    size_t negations = 0;
    size_t pos = 0;
    size_t end = 0;
  };

  bool Has(SimpleQueryFlags flag) const { return (_flags & flag) != 0; }

  bool At(size_t pos, char32_t cp, SimpleQueryFlags flag) const {
    return Has(flag) && _points[pos] == cp;
  }

  bool AtSpace(size_t pos) const {
    return Has(kSimpleWhitespace) &&
           std::u32string_view{U" \t\n\r"}.contains(_points[pos]);
  }

  bool EndsToken(size_t pos) const {
    return At(pos, U'"', kSimplePhrase) || At(pos, U'|', kSimpleOr) ||
           At(pos, U'+', kSimpleAnd) || At(pos, U'(', kSimplePrecedence) ||
           At(pos, U')', kSimplePrecedence) || AtSpace(pos);
  }

  std::optional<LuceneQuery> Query(size_t begin, size_t end) {
    if (++_depth > kMaxDepth) {
      Fail(absl::StrCat("a query may nest ", kMaxDepth, " parentheses"));
    }
    State state{.pos = begin, .end = end};
    while (state.pos < state.end) {
      if (At(state.pos, U'-', kSimpleNot)) {
        ++state.negations;
        ++state.pos;
        continue;
      }
      if (At(state.pos, U'(', kSimplePrecedence)) {
        Group(state);
      } else if (At(state.pos, U'"', kSimplePhrase)) {
        Phrase(state);
      } else if (At(state.pos, U'+', kSimpleAnd) ||
                 At(state.pos, U'|', kSimpleOr)) {
        if (!state.current && state.top) {
          state.current =
            _points[state.pos] == U'+' ? Occur::Must : Occur::Should;
        }
        ++state.pos;
      } else if (At(state.pos, U')', kSimplePrecedence) || AtSpace(state.pos)) {
        ++state.pos;
      } else {
        Token(state);
      }
      state.negations = 0;
    }
    --_depth;
    return std::move(state.top);
  }

  void Group(State& state) {
    const auto start = ++state.pos;
    size_t depth = 1;
    for (; state.pos < state.end; ++state.pos) {
      if (At(state.pos, U'\\', kSimpleEscape)) {
        ++state.pos;
      } else if (_points[state.pos] == U'(') {
        ++depth;
      } else if (_points[state.pos] == U')' && --depth == 0) {
        break;
      }
    }
    if (state.pos >= state.end) {
      state.pos = start;
    } else if (state.pos == start) {
      state.current.reset();
      ++state.pos;
    } else {
      Add(state, Query(start, state.pos));
      ++state.pos;
    }
  }

  void Phrase(State& state) {
    const auto start = ++state.pos;
    std::u32string text;
    bool near = false;
    for (; state.pos < state.end; ++state.pos) {
      if (At(state.pos, U'\\', kSimpleEscape)) {
        if (++state.pos == state.end) {
          break;
        }
      } else if (_points[state.pos] == U'"') {
        if (state.pos + 1 < state.end && At(state.pos + 1, U'~', kSimpleNear)) {
          ++state.pos;
          near = state.pos + 1 < state.end;
        }
        break;
      }
      text.push_back(_points[state.pos]);
    }
    if (state.pos >= state.end) {
      state.pos = start;
      return;
    }
    if (state.pos == start) {
      state.current.reset();
      ++state.pos;
      return;
    }
    LuceneQuery phrase{.kind = Kind::Phrase, .text = ToText(text)};
    if (near) {
      phrase.slop = Edits(state);
    }
    Add(state, Whole(std::move(phrase)));
    ++state.pos;
  }

  void Token(State& state) {
    std::u32string text;
    bool prefix = false;
    bool fuzzy = false;
    for (; state.pos < state.end; ++state.pos) {
      if (At(state.pos, U'\\', kSimpleEscape)) {
        prefix = false;
        if (++state.pos == state.end) {
          break;
        }
      } else if (EndsToken(state.pos)) {
        break;
      } else if (!text.empty() && At(state.pos, U'~', kSimpleFuzzy)) {
        fuzzy = true;
        break;
      } else {
        prefix = !text.empty() && At(state.pos, U'*', kSimplePrefix);
      }
      text.push_back(_points[state.pos]);
    }
    if (text.empty()) {
      return;
    }
    if (fuzzy) {
      if (const auto edits = std::min<int64_t>(Edits(state), 2); edits > 0) {
        Add(state, LuceneQuery{.kind = Kind::Fuzzy,
                               .text = ToText(text),
                               .fuzziness = absl::StrCat(edits)});
        return;
      }
    } else if (prefix) {
      text.pop_back();
      Add(state, Whole({.kind = Kind::Prefix, .text = ToText(text)}));
      return;
    }
    Add(state, MakeText(std::nullopt, ToText(text), _conjunction, _words));
  }

  // The number behind a ~, 2 without one and 0 for anything else.
  int64_t Edits(State& state) const {
    std::u32string digits;
    for (++state.pos; state.pos < state.end && !EndsToken(state.pos);
         ++state.pos) {
      digits.push_back(_points[state.pos]);
    }
    if (digits.empty()) {
      return 2;
    }
    int32_t out = 0;
    return absl::SimpleAtoi(ToText(digits), &out) ? std::max(out, 0) : 0;
  }

  std::optional<LuceneQuery> Whole(LuceneQuery query) const {
    if (_words(query.kind, query.field, query.text).empty()) {
      return std::nullopt;
    }
    return query;
  }

  void Add(State& state, std::optional<LuceneQuery> branch) const {
    if (!branch) {
      return;
    }
    if (state.negations % 2 == 1) {
      LuceneQuery negation{.kind = Kind::Bool};
      negation.clauses.emplace_back(Occur::MustNot, std::move(*branch));
      negation.clauses.emplace_back(Occur::Should,
                                    LuceneQuery{.kind = Kind::MatchAll});
      branch = std::move(negation);
    }
    if (!state.top) {
      state.top = std::move(branch);
    } else {
      const auto occur =
        state.current.value_or(_conjunction ? Occur::Must : Occur::Should);
      if (state.previous != occur) {
        LuceneQuery parent{.kind = Kind::Bool};
        parent.clauses.emplace_back(occur, std::move(*state.top));
        state.top = std::move(parent);
      }
      state.top->clauses.emplace_back(occur, std::move(*branch));
      state.previous = occur;
    }
    state.current.reset();
  }

  std::u32string _points;
  uint16_t _flags;
  bool _conjunction;
  LuceneWords _words;
  size_t _depth = 0;
};

}  // namespace

std::optional<LuceneQuery> ParseQueryString(std::string_view query,
                                            bool conjunction,
                                            LuceneWords words) {
  return QueryStringParser{query, conjunction, words}.Parse();
}

uint16_t ParseSimpleQueryFlags(std::string_view flags) {
  static constexpr std::pair<std::string_view, uint16_t> kFlags[] = {
    {"ALL", kSimpleAll},       {"NONE", 0},
    {"AND", kSimpleAnd},       {"NOT", kSimpleNot},
    {"OR", kSimpleOr},         {"PREFIX", kSimplePrefix},
    {"PHRASE", kSimplePhrase}, {"PRECEDENCE", kSimplePrecedence},
    {"ESCAPE", kSimpleEscape}, {"WHITESPACE", kSimpleWhitespace},
    {"FUZZY", kSimpleFuzzy},   {"NEAR", kSimpleNear},
    {"SLOP", kSimpleNear},
  };
  if (flags.empty()) {
    return kSimpleAll;
  }
  uint16_t out = 0;
  for (const std::string_view name : absl::StrSplit(flags, '|')) {
    const auto* const flag = absl::c_find_if(kFlags, [&](const auto& entry) {
      return absl::EqualsIgnoreCase(entry.first, name);
    });
    if (flag == std::end(kFlags)) {
      Fail(absl::StrCat("Unknown simple_query_string flag [", name, "]"));
    }
    out |= flag->second;
  }
  return out;
}

std::optional<LuceneQuery> ParseSimpleQueryString(std::string_view query,
                                                  uint16_t flags,
                                                  bool conjunction,
                                                  LuceneWords words) {
  if (absl::StripAsciiWhitespace(query) == "*") {
    return LuceneQuery{.kind = Kind::MatchAll};
  }
  return SimpleQueryParser{query, flags, conjunction, words}.Parse();
}

}  // namespace sdb::network::http::es
