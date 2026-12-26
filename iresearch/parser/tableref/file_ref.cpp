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
#include "iresearch/utils/down_cast.hpp"

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::string FileRef::ToString() const {
  return BaseToString(SQLString::ToString(path), column_name_alias);
}

bool FileRef::Equals(const TableRef& other_ref) const {
  return TableRef::Equals(other_ref) && path == downCast<FileRef>(other_ref).path;
}

std::unique_ptr<TableRef> FileRef::Copy() {
  auto copy = std::make_unique<FileRef>(path);
  CopyProperties(*copy);
  return copy;
}

}  // namespace duckdb
