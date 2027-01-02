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
#include <cstring>
#include <memory>
#include <optional>

#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/selected_rows.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

class SharedColumns {
 public:
  void NextWindow() noexcept { ++_window; }

  void Rewind(ReadContext& ctx) {
    for (auto& [_, shared] : _columns) {
      if (shared.column) {
        shared.state = shared.column->InitScan(ctx);
      }
    }
  }

  void Add(const ColumnReader& key) { _columns.try_emplace(&key); }
  bool Has(const ColumnReader& key) const { return _columns.contains(&key); }
  void Drop(const ColumnReader& key) { _columns.erase(&key); }
  void Clear() { _columns.clear(); }

  const duckdb::Vector& Read(const ColumnReader& key,
                             const ColumnReader& column,
                             const duckdb::LogicalType& type, ReadContext& ctx,
                             const SelectedRows& rows) {
    auto& shared = _columns[&key];
    if (!shared.column) {
      shared.column = &column;
      shared.state = column.InitScan(ctx);
    }
    if (shared.window != _window) {
      shared.window = _window;
      shared.ReadAll(rows, type);
      return shared.values->vector;
    }
    if (rows.count == shared.count) {
      return shared.values->vector;
    }
    if (rows.count != shared.left) {
      shared.Keep(rows);
    }
    return *shared.kept;
  }

 private:
  struct Column {
    void ReadAll(const SelectedRows& rows, const duckdb::LogicalType& type) {
      count = rows.count;
      left = rows.count;
      is_dense = rows.count == rows.span;
      if (!is_dense) {
        std::memcpy(column_internal::Allocated(read).data(), rows.sel.data(),
                    count * sizeof(duckdb::sel_t));
      }
      column_internal::GatherSelected(*column, state, rows.anchor,
                                      is_dense ? rows.sel : read, rows.count,
                                      rows.span, ResetScratch(values, type));
    }

    void Keep(const SelectedRows& rows) {
      SDB_ASSERT(rows.count < left);
      left = rows.count;
      auto& places = column_internal::Allocated(positions);
      for (duckdb::idx_t i = 0, at = 0; i < left; ++i) {
        const auto row = rows.sel.get_index(i);
        if (is_dense) {
          at = row;
        } else {
          while (read.get_index(at) != row) {
            ++at;
          }
        }
        places.set_index(i, at);
      }
      kept.emplace(values->vector, places, left);
    }

    const ColumnReader* column = nullptr;
    ColumnReader::ScanState state;
    std::unique_ptr<ColumnReader::VectorScratch> values;
    std::optional<duckdb::Vector> kept;
    duckdb::SelectionVector read;
    duckdb::SelectionVector positions;
    duckdb::idx_t count = 0;
    duckdb::idx_t left = 0;
    uint64_t window = 0;
    bool is_dense = false;
  };

  containers::NodeHashMap<const ColumnReader*, Column> _columns;
  uint64_t _window = 1;
};

}  // namespace irs
