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

#include <cstddef>
#include <cstdint>
#include <expected>
#include <string>
#include <string_view>
#include <vector>

namespace irs::geo {

struct WktNode {
  enum class Kind : uint8_t {
    Keyword,
    Text,
    Number,
  };

  bool Is(std::string_view keyword) const noexcept;

  const WktNode* Child(auto... keywords) const noexcept {
    for (const auto& child : children) {
      if ((child.Is(keywords) || ...)) {
        return &child;
      }
    }
    return nullptr;
  }

  std::string_view TextAt(size_t index) const noexcept {
    return index < children.size() && children[index].kind == Kind::Text
             ? std::string_view{children[index].text}
             : std::string_view{};
  }

  double NumberAt(size_t index, double otherwise = 0) const noexcept {
    return index < children.size() && children[index].kind == Kind::Number
             ? children[index].number
             : otherwise;
  }

  std::string Identifier() const;

  Kind kind = Kind::Keyword;
  std::string text;
  double number = 0;
  std::vector<WktNode> children;
};

std::expected<WktNode, std::string> ParseWkt(std::string_view text);

}  // namespace irs::geo
