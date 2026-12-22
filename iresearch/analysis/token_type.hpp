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

#include "iresearch/types/logical_type.hpp"

namespace irs::analysis {

inline const duckdb::LogicalType& ElementType(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::LIST:
      return duckdb::ListType::GetChildType(type);
    case duckdb::LogicalTypeId::ARRAY:
      return duckdb::ArrayType::GetChildType(type);
    default:
      return type;
  }
}

inline duckdb::LogicalType ResolveTokenType(const duckdb::LogicalType& values) {
  return ElementType(values).id() == duckdb::LogicalTypeId::BLOB
           ? duckdb::LogicalType::BLOB
           : duckdb::LogicalType::VARCHAR;
}

}  // namespace irs::analysis
