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

#pragma once

#include <absl/container/inlined_vector.h>

#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "re2/re2.h"
#include "re2/regexp.h"

namespace irs {

struct RegexpDeleter {
  void operator()(re2::Regexp* regexp) const noexcept { regexp->Decref(); }
};

using ParsedRegexp = std::unique_ptr<re2::Regexp, RegexpDeleter>;

inline ParsedRegexp ParseRegexp(std::string_view pattern,
                                const re2::RE2::Options& options) {
  re2::RegexpStatus status;
  return ParsedRegexp{re2::Regexp::Parse(
    pattern, static_cast<re2::Regexp::ParseFlags>(options.ParseFlags()),
    &status)};
}

inline std::span<const re2::Rune> LiteralRunes(re2::Regexp& regexp,
                                               re2::Rune& single) {
  switch (regexp.op()) {
    case re2::kRegexpLiteral:
      single = regexp.rune();
      return {&single, 1};
    case re2::kRegexpLiteralString:
      return {regexp.runes(), static_cast<size_t>(regexp.nrunes())};
    default:
      return {};
  }
}

template<re2::RegexpOp... Nested>
void AppendParts(re2::Regexp* regexp, std::vector<re2::Regexp*>& parts) {
  absl::InlinedVector<re2::Regexp*, 16> left{regexp};
  while (!left.empty()) {
    auto* part = left.back();
    left.pop_back();
    if (((part->op() != Nested) && ...)) {
      parts.push_back(part);
      continue;
    }
    const std::span inner(part->sub(), part->nsub());
    left.insert(left.end(), inner.rbegin(), inner.rend());
  }
}

}  // namespace irs
