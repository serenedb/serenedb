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

#include <memory>
#include <string_view>
#include <utility>

#include "iresearch/utils/meta/derived.hpp"
#include "server/catalog/kind.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"

namespace sdb::catalog {

Kind KindOfCall(std::string_view name);

std::unique_ptr<duckdb::ParsedExpression> ParseBuiltinExpression(
  std::string_view text);
std::unique_ptr<duckdb::QueryNode> ParseBuiltinQuery(std::string_view text);

class ViewQuery final {
 public:
  using Tree = std::shared_ptr<const duckdb::QueryNode>;

  ViewQuery() = default;
  ViewQuery(Tree stored) noexcept : _stored{std::move(stored)} {}
  explicit ViewQuery(std::string_view builtin) noexcept : _text{builtin} {}

  const Tree& Get() const;
  const duckdb::QueryNode& operator*() const { return *Get(); }
  const duckdb::QueryNode* operator->() const { return Get().get(); }
  explicit operator bool() const noexcept { return _stored || !_text.empty(); }
  bool IsSame(const ViewQuery& other) const noexcept {
    return _stored == other._stored && _text == other._text;
  }

 private:
  Tree _stored;
  std::string_view _text;
  irs::Derived<Tree> _made;
};

}  // namespace sdb::catalog
