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

#include "iresearch/main/appender.hpp"

#include <vector>

#include "catalog/definition.h"
#include "connector/duckdb_physical_search_insert.h"
#include "iresearch/common/allocator.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {
namespace {

std::vector<LogicalType> TypesOf(const sdb::catalog::Object& table) {
  const auto& columns = table.As<sdb::catalog::TableDefinition>().columns;
  std::vector<LogicalType> types;
  types.reserve(columns.size());
  for (const auto& column : columns) {
    types.push_back(column.type);
  }
  return types;
}

}  // namespace

InternalAppender::InternalAppender(ClientContext& context,
                                   const sdb::catalog::Object& table)
  : _context{context},
    _table{table},
    _rows{Allocator::DefaultAllocator(), TypesOf(table)} {
  _chunk.Initialize(Allocator::DefaultAllocator(), _rows.Types());
}

void InternalAppender::Append(uint64_t value) {
  auto& column = _chunk.data[_column++];
  D_ASSERT(column.GetType().id() == LogicalTypeId::UBIGINT);
  FlatVector::GetDataMutable<uint64_t>(column)[_chunk.size()] = value;
}

void InternalAppender::Append(string_t value) {
  auto& column = _chunk.data[_column];
  if (column.GetType().id() != LogicalTypeId::VARCHAR) {
    Append(Value{value.GetString()});
    return;
  }
  ++_column;
  FlatVector::GetDataMutable<string_t>(column)[_chunk.size()] =
    StringVector::AddString(column, value.AsView());
}

void InternalAppender::Append(const Value& value) {
  _chunk.data[_column++].SetValue(_chunk.size(), value);
}

void InternalAppender::EndRow() {
  D_ASSERT(_column == _chunk.ColumnCount());
  _column = 0;
  _chunk.SetCardinalityUnsafe(_chunk.size() + 1);
  if (_chunk.size() < STANDARD_VECTOR_SIZE) {
    return;
  }
  _chunk.SetChildCardinality(_chunk.size());
  _rows.Append(_chunk);
  _chunk.Reset();
  if (_rows.Count() >= kFlushRows) {
    Flush();
  }
}

void InternalAppender::Flush() {
  if (_chunk.size() != 0) {
    _chunk.SetChildCardinality(_chunk.size());
    _rows.Append(_chunk);
    _chunk.Reset();
  }
  if (_rows.Count() != 0) {
    sdb::connector::AppendRows(_context, _table, _rows);
    _rows.Reset();
  }
}

}  // namespace duckdb
