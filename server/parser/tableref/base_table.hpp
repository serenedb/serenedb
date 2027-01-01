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
#include <utility>

#include "server/parser/qualified_name.hpp"
#include "server/parser/reference.hpp"
#include "server/parser/tableref.hpp"
#include "server/parser/tableref/at_clause.hpp"

namespace duckdb {

class BaseTableRef final : public TableRef {
 public:
  static constexpr auto TYPE = TableReferenceType::BASE_TABLE;

  BaseTableRef() : TableRef{TYPE} {}
  explicit BaseTableRef(QualifiedName name)
    : TableRef{TYPE}, qualified_name{std::move(name)} {}

  const QualifiedName& GetQualifiedName() const noexcept {
    return qualified_name;
  }
  QualifiedName& GetQualifiedNameMutable() noexcept { return qualified_name; }
  void SetQualifiedName(QualifiedName name) {
    qualified_name = std::move(name);
  }
  const Identifier& Table() const noexcept { return qualified_name.name; }

  std::string ToString() const final;
  bool Equals(const TableRef& other) const final;
  std::unique_ptr<TableRef> Copy() const final;
  void Serialize(Serializer& serializer) const final;
  static std::unique_ptr<TableRef> Deserialize(Deserializer& deserializer);

  Reference reference;
  SeenRelation seen;
  uint32_t in_text = 0;
  bool of_copy = false;
  std::unique_ptr<AtClause> at_clause;

 private:
  QualifiedName qualified_name;
};

}  // namespace duckdb
