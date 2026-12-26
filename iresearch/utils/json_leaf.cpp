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

#include "iresearch/utils/json_leaf.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include <array>
#include <cstddef>

#include "iresearch/json/json_scalar.hpp"

namespace irs {
namespace {

enum class ScalarStart : uint8_t {
  None,
  Skipped,
  Digit,
  Letter,
};

struct ScalarWord {
  std::string_view word;
  JsonLeafKind kind;
};

constexpr ScalarWord kScalarWords[]{
  {"inf", JsonLeafKind::Number}, {"infinity", JsonLeafKind::Number},
  {"nan", JsonLeafKind::Number}, {"t", JsonLeafKind::Bool},
  {"true", JsonLeafKind::Bool},  {"f", JsonLeafKind::Bool},
  {"false", JsonLeafKind::Bool}, {"yes", JsonLeafKind::Bool},
  {"no", JsonLeafKind::Bool},
};

constexpr auto kScalarStarts = [] {
  std::array<ScalarStart, 256> starts{};
  for (const unsigned char start : std::string_view{"- \t\n\v\f\r"}) {
    starts[start] = ScalarStart::Skipped;
  }
  for (const unsigned char start : std::string_view{"0123456789."}) {
    starts[start] = ScalarStart::Digit;
  }
  for (const auto& [word, kind] : kScalarWords) {
    const auto start = static_cast<unsigned char>(word.front());
    starts[start] = ScalarStart::Letter;
    starts[start - 'a' + 'A'] = ScalarStart::Letter;
  }
  return starts;
}();

bool MayBeDecimal(std::string_view text) noexcept {
  const auto skip_digits = [&](size_t at) {
    while (at != text.size() && absl::ascii_isdigit(text[at])) {
      ++at;
    }
    return at;
  };
  auto at = skip_digits(0);
  if (at != text.size() && text[at] == '.') {
    at = skip_digits(at + 1);
  }
  return at == text.size() || text[at] == 'e' || text[at] == 'E';
}

}  // namespace

JsonLeafKind ScalarKindOf(std::string_view text) noexcept {
  for (; !text.empty(); text.remove_prefix(1)) {
    switch (kScalarStarts[static_cast<unsigned char>(text.front())]) {
      case ScalarStart::None:
        return JsonLeafKind::None;
      case ScalarStart::Skipped:
        continue;
      case ScalarStart::Digit:
        return MayBeDecimal(text) ? JsonLeafKind::Number : JsonLeafKind::None;
      case ScalarStart::Letter:
        for (const auto& [word, kind] : kScalarWords) {
          if (text.size() == word.size() &&
              absl::EqualsIgnoreCase(text, word)) {
            return kind;
          }
        }
        return text.back() == ')' ? JsonLeafKind::Number : JsonLeafKind::None;
    }
  }
  return JsonLeafKind::None;
}

JsonLeaf ScalarOfText(std::string_view text) {
  const auto kind = ScalarKindOf(text);
  if (kind == JsonLeafKind::None) {
    return {};
  }
  constexpr bool kStrict = true;
  const duckdb::JsonScalar scalar{
    .kind = duckdb::JsonScalar::Kind::TEXT,
    .text = text,
  };
  if (kind == JsonLeafKind::Number) {
    if (double number; duckdb::JsonScalarNumber(scalar, kStrict, number)) {
      return {.kind = kind, .number = number};
    }
  } else if (bool boolean; duckdb::JsonScalarNumber(scalar, kStrict, boolean)) {
    return {.kind = kind, .boolean = boolean};
  }
  return {};
}

}  // namespace irs
