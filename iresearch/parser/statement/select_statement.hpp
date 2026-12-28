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
#include <string>
#include <utility>

#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/statement/statement_of.hpp"
#include "iresearch/parser/tableref.hpp"

namespace duckdb {

class Deserializer;
class Serializer;

class SelectStatement final
  : public StatementOf<SelectStatement, StatementType::SELECT_STATEMENT> {
 public:
  SelectStatement() = default;
  explicit SelectStatement(std::unique_ptr<QueryNode> node)
    : node{std::move(node)} {}
  SelectStatement(const SelectStatement& other)
    : StatementOf{other}, node{other.node->Copy()} {}

  std::string ToString() const final { return node->ToString(); }
  bool Equals(const SelectStatement& other) const {
    return node->Equals(other.node.get());
  }

  void Serialize(Serializer& serializer) const;
  static std::unique_ptr<SelectStatement> Deserialize(
    Deserializer& deserializer);

  std::unique_ptr<QueryNode> node;
};

}  // namespace duckdb
