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

#include <algorithm>
#include <cstring>
#include <string_view>

namespace irs::pg {
namespace {

char OpenQuote(std::string_view text, char quote) {
  if (text.contains('\'') || text.contains('"')) {
    for (const char c : text) {
      if (quote == '\0' ? c == '\'' || c == '"' : c == quote) {
        quote = quote == '\0' ? c : '\0';
      }
    }
  }
  return quote;
}

}  // namespace

void DivideAsPostgres(std::string& printed) {
  const std::string_view text{printed};
  const auto first_quote = std::min(text.find('\''), text.find('"'));
  auto* out = printed.data();
  size_t done = 0;
  const auto keep_until = [&](size_t end) {
    std::memmove(out, text.data() + done, end - done);
    out += end - done;
    done = end;
  };
  char quote = '\0';
  for (auto at = text.find("//"); at != text.npos; at = text.find("//", done)) {
    if (at > first_quote) {
      quote = OpenQuote(text.substr(done, at - done), quote);
    }
    keep_until(at + 1);
    done += quote == '\0';
  }
  keep_until(text.size());
  printed.resize(out - text.data());
}

}  // namespace irs::pg
