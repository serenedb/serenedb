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

#include "iresearch/types/name/quoting.hpp"
#include "server/parser/tableref.hpp"

namespace duckdb {

class FileRef final : public TableRef {
 public:
  static constexpr auto TYPE = TableReferenceType::FILE;

  explicit FileRef(std::string path) : TableRef{TYPE}, path{std::move(path)} {}

  std::string ToString() const final {
    return BaseToString(SQLString::ToString(path), column_name_alias);
  }
  bool Equals(const TableRef& other) const final;
  std::unique_ptr<TableRef> Copy() const final;
  void Serialize(Serializer& serializer) const final;
  static std::unique_ptr<TableRef> Deserialize(Deserializer& deserializer);

  std::string path;
};

}  // namespace duckdb
