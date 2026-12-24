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

#include "network/http/es/lucene_regexp.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <re2/re2.h>

#include <iresearch/utils/string.hpp>
#include <iresearch/utils/utf8_character_utils.hpp>
#include <iresearch/utils/utf8_utils.hpp>
#include <optional>

#include "network/http/es/dsl_error.h"

namespace sdb::network::http::es {
namespace {

constexpr size_t kMaxRegexpLength = 1000;

[[noreturn]] void FailRegexp(std::string_view reason) {
  Fail(absl::StrCat("failed to create query: ", reason),
       "query_shard_exception");
}

std::string Quoted(char32_t cp) {
  return cp < 0x80 && absl::ascii_isalnum(cp)
           ? std::string(1, static_cast<char>(cp))
           : absl::StrCat("\\x{", absl::Hex(static_cast<uint32_t>(cp)), "}");
}

// The characters that equal cp when case doesn't count.
std::u32string CaseVariants(char32_t cp) {
  using irs::utf8_utils::CharToLowerSimple;
  using irs::utf8_utils::CharToUpperSimple;
  const char32_t lower = CharToLowerSimple(CharToUpperSimple(cp));
  std::u32string out{cp};
  const auto add = [&](char32_t variant) {
    if (!out.contains(variant)) {
      out.push_back(variant);
    }
  };
  add(lower);
  add(CharToUpperSimple(lower));
  if (lower == U'k') {
    add(U'\u212a');
  } else if (lower == U's') {
    add(U'\u017f');
  }
  return out;
}

class RegexpParser {
 public:
  RegexpParser(std::string_view pattern, uint8_t flags, bool any_case,
               absl::FunctionRef<std::string(std::string_view)> normalize)
    : _pattern{ToCodePoints(pattern)},
      _flags{flags},
      _any_case{any_case},
      _normalize{normalize} {}

  std::string Parse() {
    const auto length =
      absl::c_accumulate(_pattern, size_t{0}, [](size_t sum, char32_t cp) {
        return sum + irs::utf8_utils::Utf16LengthFromChar32(cp);
      });
    if (length > kMaxRegexpLength) {
      FailRegexp(absl::StrCat(
        "The length of regex [", length,
        "] used in the Regexp Query request has exceeded the allowed maximum "
        "of [",
        kMaxRegexpLength, "]"));
    }
    if (_pattern.empty()) {
      return "";
    }
    auto out = Union();
    if (More()) {
      FailRegexp(absl::StrCat("end-of-string expected at position ", _pos));
    }
    return out;
  }

 private:
  bool More() const { return _pos < _pattern.size(); }

  bool Peek(std::u32string_view chars) const {
    return More() && chars.contains(_pattern[_pos]);
  }

  bool Match(char32_t cp) {
    if (!More() || _pattern[_pos] != cp) {
      return false;
    }
    ++_pos;
    return true;
  }

  bool Match(char32_t cp, RegexpFlags flag) {
    return (_flags & flag) != 0 && Match(cp);
  }

  void Expect(char32_t cp) {
    if (!Match(cp)) {
      FailRegexp(absl::StrCat("expected '", std::string(1, char(cp)),
                              "' at position ", _pos));
    }
  }

  char32_t Next() {
    if (!More()) {
      FailRegexp("unexpected end-of-string");
    }
    return _pattern[_pos++];
  }

  std::string Union() {
    auto out = Concat();
    if (!Match(U'|')) {
      return out;
    }
    do {
      absl::StrAppend(&out, "|", Concat());
    } while (Match(U'|'));
    return absl::StrCat("(?:", out, ")");
  }

  std::string Concat() {
    std::string out;
    do {
      out += Repeat();
      if (Match(U'&', kRegexpIntersection)) {
        FailUnsupported("&");
      }
    } while (More() && !Peek(U")|"));
    return out;
  }

  std::string Repeat() {
    auto out = Simple();
    while (Peek(U"?*+{")) {
      const auto op = Next();
      out = absl::StrCat("(?:", out, ")");
      if (op != U'{') {
        out.push_back(static_cast<char>(op));
        continue;
      }
      const auto min = Integer();
      std::optional<uint32_t> max = min;
      if (Match(U',')) {
        max = Peek(U"0123456789") ? std::optional{Integer()} : std::nullopt;
      }
      Expect(U'}');
      if (max && *max < min) {
        FailRegexp(absl::StrCat("invalid repetition range(out of order): ", min,
                                "..", *max));
      }
      if (max.value_or(min) > kMaxRegexpLength) {
        FailRegexp(
          absl::StrCat("a repetition is limited to ", kMaxRegexpLength));
      }
      absl::StrAppend(&out, "{", min);
      if (max != min) {
        out.push_back(',');
        if (max) {
          absl::StrAppend(&out, *max);
        }
      }
      out.push_back('}');
    }
    return out;
  }

  uint32_t Integer() {
    if (!Peek(U"0123456789")) {
      FailRegexp(absl::StrCat("integer expected at position ", _pos));
    }
    uint32_t out = 0;
    while (Peek(U"0123456789")) {
      out = std::min<uint32_t>(out * 10 + (Next() - U'0'), 1'000'000);
    }
    return out;
  }

  std::string Simple() {
    if (Match(U'~', kRegexpComplement)) {
      FailUnsupported("~");
    }
    if (Match(U'<', kRegexpInterval)) {
      FailUnsupported("<");
    }
    if (Match(U'.')) {
      return ".";
    }
    if (Match(U'#', kRegexpEmpty)) {
      FailUnsupported("#");
    }
    if (Match(U'@', kRegexpAnyString)) {
      return ".*";
    }
    if (Match(U'"')) {
      std::string out = "(?:";
      while (More() && !Peek(U"\"")) {
        out += Character(Next());
      }
      Expect(U'"');
      return out + ")";
    }
    if (Match(U'(')) {
      if (Match(U')')) {
        return "(?:)";
      }
      auto out = Union();
      Expect(U')');
      return absl::StrCat("(?:", out, ")");
    }
    if (Match(U'[')) {
      return Class();
    }
    if (const auto named = NamedClass(); !named.empty()) {
      return absl::StrCat("[", named, "]");
    }
    return Character(Escaped());
  }

  std::string Class() {
    std::string out = Match(U'^') ? "[^" : "[";
    do {
      if (const auto named = NamedClass(); !named.empty()) {
        out += named;
        continue;
      }
      const auto from = Escaped();
      if (!Match(U'-')) {
        for (const auto cp : ToCodePoints(Normalized(from))) {
          out += Variants(cp);
        }
        continue;
      }
      const auto to = Escaped();
      if (from > to) {
        FailRegexp(absl::StrCat("invalid range: from (", uint32_t{from},
                                ") cannot be > to (", uint32_t{to}, ")"));
      }
      absl::StrAppend(&out, Quoted(from), "-", Quoted(to));
    } while (More() && !Peek(U"]"));
    Expect(U']');
    return out + "]";
  }

  // The content of the class a backslash and a letter stand for. Consumes the
  // backslash also where there is none, as Lucene does.
  std::string_view NamedClass() {
    if (!Match(U'\\')) {
      return "";
    }
    if (!More()) {
      return "";
    }
    switch (_pattern[_pos++]) {
      case U'd':
        return "0-9";
      case U'D':
        return R"(\x{0}-\x{2f}\x{3a}-\x{10ffff})";
      case U's':
        return R"(\x{9}\x{a}\x{d}\x{20})";
      case U'S':
        return R"(\x{0}-\x{8}\x{b}\x{c}\x{e}-\x{1f}\x{21}-\x{10ffff})";
      case U'w':
        return "0-9A-Z_a-z";
      case U'W':
        return R"(\x{0}-\x{2f}\x{3a}-\x{40}\x{5b}-\x{5e}\x{60}\x{7b}-\x{10ffff})";
      case U'\\':
        return R"(\x{5c})";
      default:
        break;
    }
    --_pos;
    if (_pattern[_pos] < 0x80 && absl::ascii_isalpha(_pattern[_pos])) {
      FailRegexp(
        absl::StrCat("invalid character class \\", uint32_t{_pattern[_pos]}));
    }
    return "";
  }

  char32_t Escaped() {
    Match(U'\\');
    return Next();
  }

  std::string Normalized(char32_t cp) const {
    std::string text;
    AppendCodePoint(text, cp);
    return _normalize(text);
  }

  std::string Variants(char32_t cp) const {
    if (!_any_case) {
      return Quoted(cp);
    }
    std::string out;
    for (const auto variant : CaseVariants(cp)) {
      out += Quoted(variant);
    }
    return out;
  }

  std::string Character(char32_t cp) const {
    std::string out;
    for (const auto mapped : ToCodePoints(Normalized(cp))) {
      absl::StrAppend(&out, "[", Variants(mapped), "]");
    }
    return out;
  }

  [[noreturn]] void FailUnsupported(std::string_view op) const {
    Fail(absl::StrCat("the operator [", op,
                      "] of [regexp] is not supported; escape it, or turn it "
                      "off with [flags], to match the character"));
  }

  std::u32string _pattern;
  uint8_t _flags;
  bool _any_case;
  absl::FunctionRef<std::string(std::string_view)> _normalize;
  size_t _pos = 0;
};

}  // namespace

uint8_t ParseRegexpFlags(std::string_view flags) {
  static constexpr std::pair<std::string_view, uint8_t> kFlags[] = {
    {"INTERSECTION", kRegexpIntersection},
    {"COMPLEMENT", kRegexpComplement},
    {"EMPTY", kRegexpEmpty},
    {"ANYSTRING", kRegexpAnyString},
    {"INTERVAL", kRegexpInterval},
    {"NONE", kRegexpNone},
    {"ALL", kRegexpAll},
  };
  if (flags.empty()) {
    return kRegexpAll;
  }
  uint8_t out = 0;
  for (const std::string_view name : absl::StrSplit(flags, '|')) {
    const auto* const flag = absl::c_find_if(kFlags, [&](const auto& entry) {
      return absl::EqualsIgnoreCase(entry.first, name);
    });
    if (flag == std::end(kFlags)) {
      Fail(absl::StrCat("Unknown regexp flag [", name, "]"));
    }
    out |= flag->second;
  }
  return out;
}

std::string RegexpToRe2(
  std::string_view pattern, uint8_t flags, bool any_case,
  absl::FunctionRef<std::string(std::string_view)> normalize) {
  auto out = absl::StrCat(
    "(?s)", RegexpParser{pattern, flags, any_case, normalize}.Parse());
  if (const re2::RE2 regexp{out, re2::RE2::Quiet}; !regexp.ok()) {
    FailRegexp(regexp.error());
  }
  return out;
}

std::u32string ToCodePoints(std::string_view text) {
  std::u32string out;
  const auto bytes = irs::ViewCast<irs::byte_type>(text);
  for (const auto *it = bytes.data(), *end = it + bytes.size(); it != end;) {
    out.push_back(irs::utf8_utils::ToChar32(it, end));
  }
  return out;
}

void AppendCodePoint(std::string& out, char32_t cp) {
  const uint32_t point = cp;
  irs::utf8_utils::FromUTF32({&point, 1}, out);
}

}  // namespace sdb::network::http::es
