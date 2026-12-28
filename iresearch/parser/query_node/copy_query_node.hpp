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

#include "iresearch/parser/parsed_data/copy_info.hpp"
#include "iresearch/parser/query_node.hpp"

namespace duckdb {

class CopyQueryNode final : public QueryNode {
 public:
  static constexpr auto TYPE = QueryNodeType::COPY_QUERY_NODE;

  explicit CopyQueryNode(std::unique_ptr<CopyInfo> info)
    : QueryNode{TYPE}, info{std::move(info)} {}

  std::string ToString() const final;
  bool Equals(const QueryNode* other) const final;
  std::unique_ptr<QueryNode> Copy() const final;
  void Serialize(Serializer& serializer) const final;

  std::unique_ptr<CopyInfo> info;
};

}  // namespace duckdb
