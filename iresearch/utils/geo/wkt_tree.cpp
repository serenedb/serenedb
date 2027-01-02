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

#include "iresearch/utils/geo/wkt_tree.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

#include <cmath>
#include <system_error>
#include <utility>

namespace irs::geo {
namespace {

class Parser {
 public:
  explicit Parser(std::string_view text) noexcept : _text{text} {}

  std::expected<WktNode, std::string> Parse() {
    SkipSpace();
    WktNode root;
    if (!Read(root, 0)) {
      return std::unexpected{
        _error.empty() ? std::string{"Expected a definition at position 0"}
                       : std::move(_error)};
    }
    const auto end = _at;
    WktNode height;
    if (_at != _text.size() && !root.children.empty() &&
        !(Take(',', true) && Read(height, 0) && height.Is("VERTCS") &&
          _at == _text.size())) {
      return std::unexpected{absl::StrCat("Unexpected text at position ", end)};
    }
    return root;
  }

 private:
  bool Read(WktNode& node, size_t depth) {
    constexpr size_t kMostDepth = 100;
    if (depth > kMostDepth) {
      return Fail("WKT input is too deeply nested to parse");
    }
    return Text(node) || (_error.empty() && Keyword(node, depth)) ||
           (_error.empty() && Number(node));
  }

  bool Text(WktNode& node) {
    if (!Take('"')) {
      return false;
    }
    const auto start = _at;
    node.kind = WktNode::Kind::Text;
    while (_at != _text.size()) {
      const auto end = _text.find('"', _at);
      if (end == std::string_view::npos) {
        break;
      }
      node.text += _text.substr(_at, end - _at);
      _at = end + 1;
      if (_at == _text.size() || _text[_at] != '"') {
        SkipSpace();
        return true;
      }
      node.text += '"';
      ++_at;
    }
    return Fail(
      absl::StrCat("Unterminated string starting at position ", start));
  }

  bool Keyword(WktNode& node, size_t depth) {
    const auto start = _at;
    while (_at != _text.size() &&
           (absl::ascii_isalpha(_text[_at]) || _text[_at] == '_' ||
            (_at != start && absl::ascii_isdigit(_text[_at])))) {
      ++_at;
    }
    if (_at == start) {
      return false;
    }
    node.text = _text.substr(start, _at - start);
    SkipSpace();
    const bool is_square = Take('[', true);
    if (!is_square && !Take('(', true)) {
      return true;
    }
    do {
      WktNode child;
      if (!Read(child, depth + 1)) {
        if (!_error.empty()) {
          return false;
        }
        break;
      }
      node.children.push_back(std::move(child));
    } while (Take(',', true));
    const auto close = is_square ? ']' : ')';
    if (Take(close, true)) {
      return true;
    }
    return Fail(absl::StrCat(
      "Expected '", std::string_view{&close, 1}, "' but got ",
      _at == _text.size() ? std::string{"end of input"}
                          : absl::StrCat("'", _text.substr(_at, 1), "'"),
      " at position ", _at));
  }

  bool Number(WktNode& node) {
    const auto [end, error] = fast_float::from_chars(
      _text.data() + _at, _text.data() + _text.size(), node.number);
    if (error != std::errc{} || !std::isfinite(node.number)) {
      return false;
    }
    node.kind = WktNode::Kind::Number;
    _at = end - _text.data();
    SkipSpace();
    return true;
  }

  bool Take(char c, bool skips_space = false) noexcept {
    if (_at == _text.size() || _text[_at] != c) {
      return false;
    }
    ++_at;
    if (skips_space) {
      SkipSpace();
    }
    return true;
  }

  void SkipSpace() noexcept {
    while (_at != _text.size() && absl::ascii_isspace(_text[_at])) {
      ++_at;
    }
  }

  bool Fail(std::string error) {
    _error = std::move(error);
    return false;
  }

  std::string_view _text;
  std::string _error;
  size_t _at = 0;
};

}  // namespace

bool WktNode::Is(std::string_view keyword) const noexcept {
  return kind == Kind::Keyword && absl::EqualsIgnoreCase(text, keyword);
}

std::string WktNode::Identifier() const {
  const auto* id = Child("ID", "AUTHORITY");
  if (!id || id->children.size() < 2 || id->TextAt(0).empty()) {
    return {};
  }
  const auto code = id->TextAt(1);
  const auto number = id->NumberAt(1, -1);
  if (code.empty() && !(number >= 0 && number < 1e9)) {
    return {};
  }
  return code.empty()
           ? absl::StrCat(id->TextAt(0), ":", static_cast<uint64_t>(number))
           : absl::StrCat(id->TextAt(0), ":", code);
}

std::expected<WktNode, std::string> ParseWkt(std::string_view text) {
  return Parser{text}.Parse();
}

}  // namespace irs::geo
