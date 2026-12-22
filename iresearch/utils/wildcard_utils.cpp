////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#include "wildcard_utils.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>

#include <span>
#include <tuple>
#include <utility>

#include "iresearch/utils/regexp_utils.hpp"
#include "iresearch/utils/utf8_character_utils.hpp"
#include "iresearch/utils/utf8_utils.hpp"
#include "re2/regexp.h"

namespace irs {
namespace {

constexpr auto kUppersByLower = [] {
  auto table = utf8_utils::kSimpleLowerTable;
  absl::c_sort(table, [](utf8_utils::CaseMap lhs, utf8_utils::CaseMap rhs) {
    return std::tie(lhs.to, lhs.cp) < std::tie(rhs.to, rhs.cp);
  });
  return table;
}();

bool FoldsTo(std::span<const uint32_t> letters) {
  const auto first = static_cast<re2::Rune>(letters.front());
  size_t folded = 0;
  auto rune = first;
  do {
    if (!absl::c_linear_search(letters, static_cast<uint32_t>(rune))) {
      return false;
    }
    ++folded;
    rune = re2::CycleFoldRune(rune);
  } while (rune != first);
  return folded == letters.size();
}

bool AppendLetters(uint32_t letter, std::string& regex) {
  const auto lower = utf8_utils::CharToLowerSimple(letter);
  absl::InlinedVector<uint32_t, 4> letters{lower};
  const auto [begin, end] = absl::c_equal_range(
    kUppersByLower, utf8_utils::CaseMap{.cp = 0, .to = lower},
    [](utf8_utils::CaseMap lhs, utf8_utils::CaseMap rhs) {
      return lhs.to < rhs.to;
    });
  for (const auto& mapping : std::span{begin, end}) {
    letters.push_back(mapping.cp);
  }
  if (FoldsTo(letters)) {
    return false;
  }
  regex += "(?-i:[";
  utf8_utils::FromUTF32(letters, regex);
  regex += "])";
  return true;
}

}  // namespace

WildcardType ComputeWildcardType(bytes_view pattern, bool bytes) noexcept {
  if (pattern.empty()) {
    return WildcardType::Term;
  }

  bool escaped = false;
  bool seen_escaped = false;
  size_t size_any_str = 0;
  size_t curr_any_str = 0;

  const auto* it = pattern.data();
  const auto* end = it + pattern.size();
  for (; it != end; it = bytes ? it + 1 : utf8_utils::Next(it, end)) {
    auto prev_any_str = std::exchange(curr_any_str, 0);
    if (escaped) {
      escaped = false;
      continue;
    }
    switch (*it) {
      case WildcardMatch::kAnyStr:
        if (prev_any_str == size_any_str) {
          curr_any_str = ++size_any_str;
          break;
        }
        [[fallthrough]];
      case WildcardMatch::kAnyChr:
        return WildcardType::Wildcard;
      case WildcardMatch::kEscape:
        escaped = true;
        seen_escaped = true;
        break;
      default:
        break;
    }
  }
  if (size_any_str == 0) {
    return seen_escaped ? WildcardType::TermEscaped : WildcardType::Term;
  }
  if (size_any_str == curr_any_str) {
    return seen_escaped ? WildcardType::PrefixEscaped : WildcardType::Prefix;
  }
  return WildcardType::Wildcard;
}

bytes_view ExtractWildcardPrefix(bytes_view pattern) noexcept {
  bool escaped = false;
  for (size_t i = 0; i < pattern.size(); ++i) {
    if (escaped) {
      escaped = false;
    } else if (pattern[i] == WildcardMatch::kEscape) {
      escaped = true;
    } else if (pattern[i] == WildcardMatch::kAnyStr) {
      return pattern.substr(0, i);
    }
  }
  return pattern;
}

std::string LikeRegexp(std::string_view pattern, bool ignore_case) {
  std::string regex;
  regex.reserve(pattern.size() * 2 + 9);
  regex += ignore_case ? "(?si)\\A" : "(?s)\\A";
  bool escaped = false;
  const auto text = ViewCast<byte_type>(pattern);
  const auto* it = text.data();
  const auto* const end = it + text.size();
  while (it != end) {
    const auto* const begin = it;
    const uint32_t c = ignore_case ? utf8_utils::ToChar32(it, end) : *it++;
    if (escaped) {
      escaped = false;
    } else if (c == WildcardMatch::kEscape) {
      escaped = true;
      continue;
    } else if (c == WildcardMatch::kAnyStr) {
      regex += ".*";
      continue;
    } else if (c == WildcardMatch::kAnyChr) {
      regex += '.';
      continue;
    }
    if (ignore_case && AppendLetters(c, regex)) {
      continue;
    }
    if (it - begin == 1 && IsRegexpMeta(*begin)) {
      regex += '\\';
    }
    regex.append(begin, it);
  }
  regex += "\\z";
  return regex;
}

}  // namespace irs
