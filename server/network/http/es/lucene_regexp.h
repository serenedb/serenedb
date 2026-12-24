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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <string>
#include <string_view>

namespace sdb::network::http::es {

// The operators of a Lucene regular expression that its flags turn off.
enum RegexpFlags : uint8_t {
  kRegexpNone = 0,
  kRegexpIntersection = 1 << 0,
  kRegexpComplement = 1 << 1,
  kRegexpEmpty = 1 << 2,
  kRegexpAnyString = 1 << 3,
  kRegexpInterval = 1 << 4,
  kRegexpAll = (1 << 5) - 1,
};

// "INTERSECTION|EMPTY", in any case.
uint8_t ParseRegexpFlags(std::string_view flags);

// A Lucene regular expression in RE2 syntax, to match a whole term. normalize
// gives a character as the terms have it.
std::string RegexpToRe2(
  std::string_view pattern, uint8_t flags, bool any_case,
  absl::FunctionRef<std::string(std::string_view)> normalize);

std::u32string ToCodePoints(std::string_view text);
void AppendCodePoint(std::string& out, char32_t cp);

}  // namespace sdb::network::http::es
