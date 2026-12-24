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

#include "iresearch/parser/tableref/file_ref.hpp"

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

std::string FileRef::ToString() const {
  return BaseToString(SQLString::ToString(path), column_name_alias);
}

bool FileRef::Equals(const TableRef& other_ref) const {
  if (!TableRef::Equals(other_ref)) {
    return false;
  }
  const auto& other = other_ref.Cast<FileRef>();
  return path == other.path && column_name_alias == other.column_name_alias;
}

std::unique_ptr<TableRef> FileRef::Copy() {
  auto copy = std::make_unique<FileRef>(path);
  copy->column_name_alias = column_name_alias;
  CopyProperties(*copy);
  return copy;
}

}  // namespace duckdb
