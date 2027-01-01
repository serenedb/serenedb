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

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/cast/array_tokenizer.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::idx_t;

constexpr idx_t kRounds = 400'000;

class RandomText {
 public:
  explicit RandomText(uint64_t seed, std::string_view alphabet)
    : _rng{seed}, _alphabet{alphabet}, _letter{0, alphabet.size() - 1} {}

  std::string_view Next(std::string_view wrap = {}) {
    const auto length = _length(_rng);
    auto* out = _buffer;
    if (!wrap.empty()) {
      *out++ = wrap.front();
    }
    for (idx_t i = 0; i < length; ++i) {
      *out++ = _alphabet[_letter(_rng)];
    }
    if (!wrap.empty()) {
      *out++ = wrap.back();
    }
    return {_buffer, out};
  }

 private:
  std::mt19937_64 _rng;
  std::string_view _alphabet;
  std::uniform_int_distribution<idx_t> _length{0, 24};
  std::uniform_int_distribution<idx_t> _letter;
  char _buffer[26];
};

using Parts = std::vector<std::string_view>;

enum class ObjectKind : uint8_t {
  Map,
  Struct,
};

class DuckDBReference {
 public:
  explicit DuckDBReference(std::string_view text) : _text{text} {}

  bool SplitList(char custom_delimiter, Parts& out) {
    SkipWhitespace();
    if (_pos == _text.size() || (_text[_pos] != '[' && _text[_pos] != '{')) {
      return false;
    }
    const char close = _text[_pos] == '[' ? ']' : '}';
    const char delimiter = _text[_pos] == '[' ? ',' : custom_delimiter;
    ++_pos;
    SkipWhitespace();
    while (_pos < _text.size()) {
      std::string_view part;
      if (!ReadPart(delimiter, close, part)) {
        return false;
      }
      if (_text[_pos] != close || !part.empty() || !out.empty()) {
        out.push_back(part);
      }
      if (_text[_pos] == close) {
        return Finished();
      }
      ++_pos;
      SkipWhitespace();
    }
    return false;
  }

  bool SplitObject(ObjectKind kind, Parts& keys, Parts& values) {
    SkipWhitespace();
    if (_pos == _text.size() ||
        (_text[_pos] != '{' &&
         (kind != ObjectKind::Struct || _text[_pos] != '('))) {
      return false;
    }
    const char close = _text[_pos++] == '{' ? '}' : ')';
    SkipWhitespace();
    if (_pos < _text.size() && _text[_pos] == close) {
      return Finished();
    }
    while (_pos < _text.size()) {
      std::string_view part;
      if (close == '}') {
        const bool name = kind == ObjectKind::Struct;
        const char separator = name ? ':' : '=';
        if (!ReadPart(separator, separator, part, name) ||
            (name && part.empty())) {
          return false;
        }
        keys.push_back(part);
        ++_pos;
        SkipWhitespace();
      }
      if (!ReadPart(',', close, part)) {
        return false;
      }
      values.push_back(part);
      if (_text[_pos] == close) {
        return Finished();
      }
      ++_pos;
      SkipWhitespace();
      if (close == ')' && _pos < _text.size() && _text[_pos] == ')') {
        return Finished();
      }
    }
    return false;
  }

 private:
  void SkipWhitespace() {
    while (_pos < _text.size() && absl::ascii_isspace(_text[_pos])) {
      ++_pos;
      _escaped = false;
    }
  }

  bool Finished() {
    ++_pos;
    SkipWhitespace();
    return _pos == _text.size();
  }

  bool SkipToCloseQuotes() {
    const char quote = _text[_pos++];
    while (_pos < _text.size()) {
      const char c = _text[_pos];
      if (c == quote && !_escaped) {
        return true;
      }
      _escaped = c == '\\' && !_escaped;
      ++_pos;
    }
    return false;
  }

  bool SkipToClose() {
    std::string brackets;
    while (_pos < _text.size()) {
      const char c = _text[_pos];
      if (c == '"' || c == '\'') {
        if (!_escaped && !SkipToCloseQuotes()) {
          return false;
        }
      } else if (c == '{') {
        brackets += '}';
      } else if (c == '(') {
        brackets += ')';
      } else if (c == '[') {
        brackets += ']';
      } else if (c == brackets.back()) {
        brackets.pop_back();
        if (brackets.empty()) {
          return true;
        }
      }
      _escaped = c == '\\';
      ++_pos;
    }
    return false;
  }

  bool ReadPart(char delimiter, char close, std::string_view& out,
                bool name = false) {
    size_t start = std::string_view::npos;
    size_t end = 0;
    while (_pos < _text.size() && _text[_pos] != delimiter &&
           _text[_pos] != close) {
      const char c = _text[_pos];
      const bool escaped_name = name && _escaped;
      if (escaped_name || !absl::ascii_isspace(c)) {
        if (start == std::string_view::npos) {
          start = _pos;
        }
        if (c == '"' || c == '\'') {
          if (!_escaped && !SkipToCloseQuotes()) {
            return false;
          }
        } else if (!name && (c == '{' || c == '(' || c == '[')) {
          if (!SkipToClose()) {
            return false;
          }
        }
        end = _pos + 1;
      }
      _escaped = c == '\\' && !escaped_name;
      ++_pos;
    }
    if (_pos == _text.size()) {
      return false;
    }
    out = start == std::string_view::npos ? std::string_view{}
                                          : _text.substr(start, end - start);
    return true;
  }

  std::string_view _text;
  size_t _pos = 0;
  bool _escaped = false;
};

std::string Unescaped(std::string_view text) {
  std::string out;
  std::string brackets;
  char quote = '\0';
  for (size_t i = 0; i < text.size(); ++i) {
    const char c = text[i];
    const bool quote_follows =
      i + 1 < text.size() && (text[i + 1] == '"' || text[i + 1] == '\'');
    if (c == '\\' && (quote || (brackets.empty() && quote_follows))) {
      if (!brackets.empty()) {
        out += c;
      }
      if (i + 1 < text.size()) {
        out += text[++i];
      }
      continue;
    }
    if (c == '"' || c == '\'') {
      if (!quote || quote == c) {
        quote = quote ? '\0' : c;
        if (brackets.empty()) {
          continue;
        }
      }
    } else if (!quote) {
      if (c == '[' || c == '{' || c == '(') {
        brackets += c == '[' ? ']' : c == '{' ? '}' : ')';
      } else if (!brackets.empty() && c == brackets.back()) {
        brackets.pop_back();
      }
    }
    out += c;
  }
  return out;
}

void CheckPlain(std::string_view part, bool plain, std::string_view text) {
  if (plain) {
    ASSERT_EQ(Unescaped(part), part) << text;
  } else {
    ASSERT_NE(part.find_first_of("\"'\\"), std::string_view::npos) << text;
  }
}

TEST(ArrayTokenizerTest, DuckDBListsMatchTheScalarScanner) {
  RandomText samples{42, "[]{}()\"'\\,; a1\t"};
  Parts expected;
  Parts actual;
  for (idx_t round = 0; round < kRounds; ++round) {
    const auto text = samples.Next(round % 2        ? ""
                                   : round % 4 == 0 ? "[]"
                                                    : "{}");
    for (const char delimiter : {',', ';'}) {
      expected.clear();
      actual.clear();
      const bool expected_ok =
        DuckDBReference{text}.SplitList(delimiter, expected);
      const bool ok = duckdb::SplitDuckDBList(
        text, delimiter,
        [&](std::string_view element, bool plain) {
          actual.push_back(element);
          CheckPlain(element, plain, text);
        },
        [] {});
      ASSERT_EQ(ok, expected_ok) << text << " delimiter=" << delimiter;
      if (ok) {
        ASSERT_EQ(actual, expected) << text << " delimiter=" << delimiter;
      }
    }
  }
}

TEST(ArrayTokenizerTest, DuckDBListNestingBeyondTheInlineStack) {
  std::string nested(300, '[');
  nested.append(300, ']');
  const auto text = absl::StrCat("[", nested, ", x]");
  Parts expected;
  Parts actual;
  ASSERT_TRUE(DuckDBReference{text}.SplitList(',', expected));
  ASSERT_TRUE(duckdb::SplitDuckDBList(
    text, ',',
    [&](std::string_view element, bool plain) {
      actual.push_back(element);
      EXPECT_TRUE(plain);
    },
    [] {}));
  EXPECT_EQ(actual, expected);
}

TEST(ArrayTokenizerTest, DuckDBListPartsMatchTheScalarUnescaping) {
  RandomText samples{7, "[]\"'\\, a[]\"'\\"};
  duckdb::CastParameters parameters;
  Parts expected;
  for (idx_t round = 0; round < kRounds; ++round) {
    const duckdb::string_t text{samples.Next("[]")};
    duckdb::Vector vector{duckdb::LogicalType::VARCHAR, text.GetSize()};
    duckdb::NestedTextParts parts{vector};
    expected.clear();
    idx_t count = 0;
    const bool ok = duckdb::SplitListText(text, ',', count, parts, parameters);
    ASSERT_EQ(ok, DuckDBReference{text.AsView()}.SplitList(',', expected));
    if (!ok) {
      continue;
    }
    ASSERT_EQ(count, expected.size()) << text.AsView();
    const auto* const values =
      duckdb::FlatVector::GetData<duckdb::string_t>(vector);
    for (idx_t i = 0; i < count; ++i) {
      ASSERT_EQ(values[i].AsView(), Unescaped(expected[i])) << text.AsView();
    }
  }
}

struct LastKey {
  std::string text;
  size_t name_size = 0;
};

void CheckObjects(RandomText& samples, ObjectKind kind) {
  Parts expected_keys;
  Parts expected_values;
  Parts keys;
  Parts values;
  std::string_view text;
  const auto key = [&](std::string_view name, bool plain = false) {
    keys.push_back(name);
    if (kind == ObjectKind::Map) {
      CheckPlain(name, plain, text);
    }
    return true;
  };
  std::array<LastKey, 16> last_keys;
  const auto known = [&](std::string_view rest) -> idx_t {
    const auto& last = last_keys[keys.size()];
    if (last.text.empty() || !rest.starts_with(last.text)) {
      return 0;
    }
    keys.push_back(rest.substr(0, last.name_size));
    return last.text.size();
  };
  const auto name = [&](std::string_view part, std::string_view text) {
    last_keys[keys.size()] = {std::string{text}, part.size()};
    keys.push_back(part);
    return true;
  };
  const auto value = [&](std::string_view part, bool plain) {
    values.push_back(part);
    CheckPlain(part, plain, text);
    return true;
  };
  for (idx_t round = 0; round < kRounds; ++round) {
    const auto wrap = [&]() -> std::string_view {
      if (kind == ObjectKind::Map) {
        return round % 2 == 0 ? "{}" : "";
      }
      return round % 3 == 0 ? "{}" : round % 3 == 1 ? "()" : "";
    }();
    text = samples.Next(wrap);
    expected_keys.clear();
    expected_values.clear();
    keys.clear();
    values.clear();
    const bool expected_ok =
      DuckDBReference{text}.SplitObject(kind, expected_keys, expected_values);
    const bool ok = kind == ObjectKind::Map
                      ? duckdb::SplitDuckDBMap(text, key, value, [] {})
                      : duckdb::SplitDuckDBStruct(text, known, name, value);
    ASSERT_EQ(ok, expected_ok) << text;
    if (ok) {
      ASSERT_EQ(keys, expected_keys) << text;
      ASSERT_EQ(values, expected_values) << text;
    }
  }
}

TEST(ArrayTokenizerTest, DuckDBMapsMatchTheScalarScanner) {
  RandomText samples{11, "[]{}()\"'\\,= a1"};
  CheckObjects(samples, ObjectKind::Map);
}

TEST(ArrayTokenizerTest, DuckDBStructsMatchTheScalarScanner) {
  RandomText samples{13, "[]{}()\"'\\,: a1"};
  CheckObjects(samples, ObjectKind::Struct);
}

struct PostgresPart {
  std::string_view raw;
  bool group;

  bool operator==(const PostgresPart&) const = default;
};

bool PostgresReference(std::string_view body, char delimiter,
                       std::vector<PostgresPart>& out) {
  size_t i = 0;
  const size_t n = body.size();
  while (i < n && absl::ascii_isspace(body[i])) {
    ++i;
  }
  if (i == n) {
    return true;
  }
  while (true) {
    while (i < n && absl::ascii_isspace(body[i])) {
      ++i;
    }
    const size_t start = i;
    const bool group = i < n && body[i] == '{';
    size_t end = start;
    if (group) {
      int32_t depth = 0;
      bool in_quote = false;
      for (; i < n; ++i) {
        const char c = body[i];
        if (c == '\\' && i + 1 < n) {
          ++i;
        } else if (c == '"') {
          in_quote = !in_quote;
        } else if (in_quote) {
          continue;
        } else if (c == '{') {
          ++depth;
        } else if (c == '}' && --depth == 0) {
          ++i;
          break;
        }
      }
      if (depth != 0) {
        return false;
      }
      end = i;
    } else if (i < n && body[i] == '"') {
      ++i;
      bool closed = false;
      for (; i < n; ++i) {
        if (body[i] == '\\' && i + 1 < n) {
          ++i;
        } else if (body[i] == '"') {
          ++i;
          closed = true;
          break;
        }
      }
      if (!closed) {
        return false;
      }
      end = i;
    } else {
      // PostgreSQL keeps escaped whitespace in the element (#2765). The
      // pinned scanner trimmed it and left a dangling backslash.
      for (; i < n && body[i] != delimiter; ++i) {
        if (body[i] == '\\' && i + 1 < n) {
          ++i;
        } else if (absl::ascii_isspace(body[i])) {
          continue;
        }
        end = i + 1;
      }
    }
    out.emplace_back(body.substr(start, end - start), group);
    while (i < n && absl::ascii_isspace(body[i])) {
      ++i;
    }
    if (i >= n) {
      return true;
    }
    if (body[i] != delimiter) {
      return false;
    }
    ++i;
  }
}

TEST(ArrayTokenizerTest, PostgresKeepsOnlyEscapedTrailingWhitespace) {
  constexpr std::string_view kBody = "a\\ ,b\\  ,\\ ,d ,e\\\\ ,f\\\t ";
  const Parts expected = {"a\\ ", "b\\ ", "\\ ", "d", "e\\\\", "f\\\t"};
  Parts actual;
  ASSERT_TRUE(duckdb::SplitPostgresArray(kBody, ',',
                                         [&](std::string_view raw, bool group) {
                                           EXPECT_FALSE(group);
                                           actual.push_back(raw);
                                           return true;
                                         }));
  EXPECT_EQ(actual, expected);
}

TEST(ArrayTokenizerTest, PostgresArraysMatchTheScalarScanner) {
  RandomText samples{7, "{}\"\\,; a1\t"};
  std::vector<PostgresPart> expected;
  std::vector<PostgresPart> actual;
  for (idx_t round = 0; round < kRounds; ++round) {
    const auto text = samples.Next();
    for (char delimiter : {',', ';'}) {
      expected.clear();
      actual.clear();
      const bool expected_ok = PostgresReference(text, delimiter, expected);
      const bool ok = duckdb::SplitPostgresArray(
        text, delimiter, [&](std::string_view raw, bool group) {
          actual.emplace_back(raw, group);
          return true;
        });
      ASSERT_EQ(ok, expected_ok)
        << "round=" << round << " text=" << text << " delimiter=" << delimiter;
      if (ok) {
        ASSERT_EQ(actual, expected) << "round=" << round << " text=" << text
                                    << " delimiter=" << delimiter;
      }
    }
  }
}

}  // namespace
