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

#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/collection/column_data_scan_states.hpp"

namespace duckdb {

class RowAppender {
 public:
  explicit RowAppender(ColumnDataCollection& collection)
    : _collection{collection} {
    _collection.InitializeScanChunk(Allocator::DefaultAllocator(), _rows);
    _collection.InitializeAppend(_state);
  }

  void Append(const Value& value) {
    _rows.data[_column].Append(value);
    if (++_column != _rows.ColumnCount()) {
      return;
    }
    _column = 0;
    if (_rows.size() == STANDARD_VECTOR_SIZE) {
      _collection.Append(_state, _rows);
      _rows.Reset();
    }
  }

  void Finish() {
    SDB_ASSERT(_column == 0);
    _collection.Append(_state, _rows);
  }

 private:
  ColumnDataCollection& _collection;
  ColumnDataAppendState _state;
  DataChunk _rows;
  idx_t _column = 0;
};

}  // namespace duckdb
