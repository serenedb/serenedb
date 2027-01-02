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

#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/selected_rows.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

class SharedVariants {
 public:
  void NextRows() {
    ++_batch;
    absl::erase_if(_columns, [&](const auto& column) {
      return column.second.batch + 1 < _batch;
    });
  }

  void Rewind(ReadContext& ctx) {
    for (auto& [_, shared] : _columns) {
      shared.state = shared.column->InitScan(ctx);
    }
  }

  void Clear() { _columns.clear(); }

  const duckdb::Vector& Read(const ColumnReader& row_group,
                             const ColumnReader& column, ReadContext& ctx,
                             const SelectedRows& rows) {
    auto& shared = _columns[&row_group];
    if (!shared.column) {
      shared.column = &column;
      shared.state = column.InitScan(ctx);
    }
    if (shared.batch != _batch) {
      shared.batch = _batch;
      column_internal::GatherSelected(
        column, shared.state, rows.anchor, rows.sel, rows.count, rows.span,
        ResetScratch(shared.values, column.Type()));
    }
    return shared.values->vector;
  }

 private:
  struct Column {
    const ColumnReader* column = nullptr;
    ColumnReader::ScanState state;
    std::unique_ptr<ColumnReader::VectorScratch> values;
    uint64_t batch = 0;
  };

  containers::NodeHashMap<const ColumnReader*, Column> _columns;
  uint64_t _batch = 0;
};

}  // namespace irs
