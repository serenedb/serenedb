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

#include "iresearch/index/flush_order.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iresearch/common/sorting/key_columns.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/function/create_sort_key.hpp>
#include <utility>

#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

TrackedVector<uint32_t> FlushOrder(std::span<const SortKey> spec,
                                   ColWriter& columns, uint64_t rows) {
  std::vector<const ColumnWriter*> keys;
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::OrderModifiers> modifiers;
  keys.reserve(spec.size());
  types.reserve(spec.size());
  modifiers.reserve(spec.size());
  for (const auto& key : spec) {
    auto* column = columns.StagedColumn(key.column);
    if (!column) {
      continue;
    }
    column->PadNullsTo(rows);
    modifiers.emplace_back(key.order, key.null_order);
    types.emplace_back(column->Type());
    keys.emplace_back(column);
  }
  if (keys.empty() || rows < 2) {
    return {};
  }
  KeyColumns sort{types, modifiers, rows, KeyColumns::TextOwner::Caller};
  duckdb::DataChunk chunk;
  chunk.InitializeEmpty(types);
  for (uint64_t first = 0, c = 0; first < rows; ++c) {
    const auto n = static_cast<duckdb::idx_t>(
      std::min<uint64_t>(STANDARD_VECTOR_SIZE, rows - first));
    for (size_t k = 0; k != keys.size(); ++k) {
      const auto& staged = keys[k]->Staged()[c];
      SDB_ASSERT(staged.count == n);
      chunk.data[k].Reference(staged.data);
    }
    chunk.CheckCardinality(n);
    sort.Append(chunk);
    first += n;
  }
  TrackedVector<uint32_t> new2old(rows);
  KeyColumns::Sorter{sort}.Sort(0, rows, new2old.data());
  return new2old;
}

uint64_t FlushOrderBytes(std::span<const SortKey> spec,
                         const ColWriter& columns, uint64_t rows) noexcept {
  if (rows < 2) {
    return 0;
  }
  KeyFootprint keys;
  for (const auto& key : spec) {
    if (const auto* column = columns.StagedColumn(key.column)) {
      const auto& type = column->Type();
      keys.AddColumn(type, type.IsNested() ? column->StagedBytes() : 0);
    }
  }
  if (keys.row_bytes == 0) {
    return 0;
  }
  return keys.ArrayBytes(rows) + keys.SortBytes(rows) + rows * sizeof(uint32_t);
}

void DocOrder::MaskRows(DocumentMaskBuilder& mask, uint32_t from,
                        uint32_t to) const {
  if (Empty()) {
    mask.AddRange(from, to);
    return;
  }
  for (auto row = from; row != to; ++row) {
    mask.Add(NewDoc(row));
  }
}

DocOrder MakeDocOrder(TrackedVector<uint32_t> new2old) {
  DocOrder order;
  if (absl::c_is_sorted(new2old)) {
    return order;
  }
  order.old2doc.resize(new2old.size());
  for (auto doc = doc_limits::kMin; const auto old : new2old) {
    order.old2doc[old] = doc++;
  }
  order.new2old = std::move(new2old);
  return order;
}

}  // namespace irs
