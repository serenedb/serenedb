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

#include <absl/strings/strip.h>

#include <optional>
#include <string_view>

namespace duckdb {

struct RegexOperator {
  static constexpr std::string_view kFunction = "regexp_matches";

  bool negated;
  bool ignores_case;
};

inline std::optional<RegexOperator> FindRegexOperator(std::string_view op) {
  const bool negated = absl::ConsumePrefix(&op, "!");
  if (op != "~" && op != "~*") {
    return std::nullopt;
  }
  return RegexOperator{.negated = negated, .ignores_case = op == "~*"};
}

}  // namespace duckdb
