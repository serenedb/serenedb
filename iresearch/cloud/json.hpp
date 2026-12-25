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

#include <cstdint>
#include <iresearch/common/json_document.hpp>
#include <memory>
#include <optional>
#include <string_view>

namespace irs::cloud {

class Json {
 public:
  static std::optional<Json> Parse(
    std::string_view text,
    duckdb::JSONValueType root = duckdb::JSONValueType::OBJECT);

  const duckdb::JSONNode* Root() const noexcept { return _root; }

  static const duckdb::JSONNode* Member(const duckdb::JSONNode* node,
                                        std::string_view key) noexcept;
  static std::string_view Text(const duckdb::JSONNode* node,
                               std::string_view key) noexcept;
  static std::optional<int64_t> Integer(const duckdb::JSONNode* node,
                                        std::string_view key) noexcept;

  std::string_view Text(std::string_view key) const noexcept {
    return Text(_root, key);
  }
  std::optional<int64_t> Integer(std::string_view key) const noexcept {
    return Integer(_root, key);
  }

 private:
  std::unique_ptr<duckdb::JSONDocument> _document;
  const duckdb::JSONNode* _root = nullptr;
};

}  // namespace irs::cloud
