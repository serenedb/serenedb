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

#include <algorithm>
#include <cstddef>
#include <vector>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/sorting/keyed_rows.hpp"
#include "iresearch/common/sorting/known_rows.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/selection_vector.hpp"

namespace irs {

class BoundedRows {
 public:
  BoundedRows(duckdb::Allocator& allocator, const KeyedRows& columns,
              size_t threads, KnownRows& known);

  BoundedRows(const BoundedRows&) = delete;
  BoundedRows& operator=(const BoundedRows&) = delete;

  void Add(const duckdb::DataChunk& rows);
  size_t Bytes() const { return _rows.GetAllocationSize(); }

  template<typename Use>
  void Take(const Use& use) {
    SortBatch();
    DropRows();
    duckdb::DataChunk taken;
    taken.InitializeEmpty(_columns.Types());
    for (auto& batch : _batches) {
      for (size_t at = 0; at < batch.rows.size(); at += STANDARD_VECTOR_SIZE) {
        const size_t count =
          std::min<size_t>(batch.rows.size() - at, STANDARD_VECTOR_SIZE);
        const duckdb::SelectionVector rows{batch.rows.data() + at, count};
        taken.Slice(_rows, rows, count);
        use(taken);
      }
    }
    _batches.clear();
    _rows.Destroy();
    _sorted = 0;
  }

 private:
  void SortBatch();
  size_t DropRows();
  void Compact(size_t left);

  duckdb::Allocator& _allocator;
  const KeyedRows& _columns;
  KnownRows& _known;
  const size_t _batch_rows;

  duckdb::DataChunk _rows;
  BatchSorter _sorter;
  std::vector<SortedBatch> _batches;
  std::vector<KnownRows::Point> _points;
  size_t _sorted = 0;
};

}  // namespace irs
