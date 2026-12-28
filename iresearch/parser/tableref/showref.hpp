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
#include <memory>
#include <string>

#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/tableref.hpp"

namespace duckdb {

enum class ShowType : uint8_t {
  SUMMARY,
  DESCRIBE,
  SHOW,
  SHOW_FROM,
  SHOW_DATABASES,
  SHOW_SCHEMAS,
  SHOW_TABLES,
  SHOW_VARIABLES,
  SHOW_ALL_TABLES,
};

class ShowRef final : public TableRef {
 public:
  static constexpr auto TYPE = TableReferenceType::SHOW_REF;

  ShowRef() : TableRef{TYPE} {}

  std::string ToString() const final;
  bool Equals(const TableRef& other) const final;
  std::unique_ptr<TableRef> Copy() final;
  void Serialize(Serializer& serializer) const final;
  static std::unique_ptr<TableRef> Deserialize(Deserializer& deserializer);
  void VerifyQuery(const Deserializer& deserializer) const;

  ShowType show_type = ShowType::DESCRIBE;
  QualifiedName name;
  std::unique_ptr<QueryNode> query;
};

}  // namespace duckdb
