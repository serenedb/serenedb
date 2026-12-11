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

#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace irs::cloud::xml {

struct Node {
  std::string_view name;
  std::string text;
  std::vector<Node> children;

  const Node* Child(std::string_view child) const noexcept;
  std::optional<std::string_view> Text(std::string_view child) const noexcept;
};

std::optional<Node> Parse(std::string_view input);

void AppendEscaped(std::string& out, std::string_view text);

}  // namespace irs::cloud::xml
