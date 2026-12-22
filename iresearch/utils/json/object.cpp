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

#include "iresearch/utils/json/object.hpp"

#include <absl/strings/numbers.h>

namespace irs::cloud {

std::optional<Json> Json::Parse(std::string_view text,
                                duckdb::JSONValueType root) {
  duckdb::JSONParseError error;
  auto document =
    duckdb::JSONDocument::TryParse(text.data(), text.size(), error);
  if (!document) {
    return std::nullopt;
  }
  Json result;
  result._root = document->GetRoot().GetNode();
  result._document = std::move(document);
  if (!result._root || result._root->type != root) {
    return std::nullopt;
  }
  return result;
}

const duckdb::JSONNode* Json::Member(const duckdb::JSONNode* node,
                                     std::string_view key) noexcept {
  if (!node || node->type != duckdb::JSONValueType::OBJECT) {
    return nullptr;
  }
  return node->Get(key);
}

std::string_view Json::Text(const duckdb::JSONNode* node,
                            std::string_view key) noexcept {
  const auto* member = Member(node, key);
  if (!member || member->type != duckdb::JSONValueType::STRING) {
    return {};
  }
  return member->GetString();
}

std::optional<int64_t> Json::Integer(const duckdb::JSONNode* node,
                                     std::string_view key) noexcept {
  const auto* member = Member(node, key);
  if (!member) {
    return std::nullopt;
  }
  switch (member->type) {
    case duckdb::JSONValueType::UNSIGNED_INTEGER:
      return static_cast<int64_t>(member->unsigned_integer);
    case duckdb::JSONValueType::SIGNED_INTEGER:
      return member->signed_integer;
    case duckdb::JSONValueType::DOUBLE:
      return static_cast<int64_t>(member->real);
    case duckdb::JSONValueType::STRING: {
      int64_t value = 0;
      if (absl::SimpleAtoi(member->GetString(), &value)) {
        return value;
      }
      return std::nullopt;
    }
    default:
      return std::nullopt;
  }
}

}  // namespace irs::cloud
