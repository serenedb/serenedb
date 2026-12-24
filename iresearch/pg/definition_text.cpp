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

#include "iresearch/pg/definition_text.hpp"

#include <absl/strings/match.h>

#include <string_view>

namespace irs::pg {

std::string DefinitionText(std::string printed) {
  if (!absl::StrContains(printed, "//")) {
    return printed;
  }
  auto* const begin = printed.data();
  auto* out = begin;
  char last = '\0';
  char quote = '\0';
  for (const char c : std::string_view{printed}) {
    if (quote != '\0') {
      quote = c == quote ? '\0' : quote;
    } else if (c == '\'' || c == '"') {
      quote = c;
    } else if (c == '/' && last == '/') {
      continue;
    }
    *out++ = last = c;
  }
  printed.resize(out - begin);
  return printed;
}

}  // namespace irs::pg
