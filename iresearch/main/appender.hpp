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

#include "catalog/object.h"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/vector_size.hpp"

namespace duckdb {

class ClientContext;

class InternalAppender final {
 public:
  InternalAppender(ClientContext& context, const sdb::catalog::Object& table);

  void Append(uint64_t value);
  void Append(string_t value);
  void Append(const Value& value);
  void EndRow();
  void Flush();

 private:
  static constexpr uint64_t kFlushRows = STANDARD_VECTOR_SIZE * 100;

  ClientContext& _context;
  const sdb::catalog::Object& _table;
  ColumnDataCollection _rows;
  DataChunk _chunk;
  uint64_t _column = 0;
};

}  // namespace duckdb
